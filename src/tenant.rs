//! Per-database isolation: each tenant owns its own engine, WAL, and background loops.
//!
//! The pgwire database name selects the tenant, and engines are created lazily on first use.
//! Names are sanitized so a tenant can never escape its own data directory.

use std::fs::{File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use tokio_util::sync::CancellationToken;

use crate::engine::Engine;
use crate::limits::*;
use crate::notify::NotifyHub;
use crate::reaper;

/// Keep every other server off `data_dir` for as long as the returned file is open. Two servers on one
/// folder both accept the same time, and a compaction by either throws away what the other has written.
/// The system gives the lock back when the process ends, however it ends.
pub fn lock_data_dir(data_dir: &Path) -> io::Result<File> {
    let lock = File::create(data_dir.join(".lock"))?;
    match lock.try_lock() {
        Ok(()) => Ok(lock),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("another deltat is using {}; stop it before you start this one", data_dir.display()),
        )),
        // Some network file systems have no locks. Refusing there would keep a server down that ran before.
        Err(TryLockError::Error(e)) => {
            tracing::warn!("cannot lock {}, so make sure that no other deltat uses it: {e}", data_dir.display());
            Ok(lock)
        }
    }
}

/// Manages per-tenant engines. Each tenant gets its own Engine + WAL + reaper.
/// Tenant = database name from the pgwire connection.
pub struct TenantManager {
    engines: DashMap<String, Arc<Engine>>,
    data_dir: PathBuf,
    compact_threshold: u64,
    gc_retention_ms: i64,
    max_hold_ttl_ms: i64,
    /// Cancelled when the server is told to stop: a connection then closes once it has answered the
    /// statement it is running.
    pub stopping: CancellationToken,
}

impl TenantManager {
    pub fn new(data_dir: PathBuf, compact_threshold: u64, gc_retention_ms: i64) -> Self {
        Self {
            engines: DashMap::new(),
            data_dir,
            compact_threshold,
            gc_retention_ms,
            max_hold_ttl_ms: DEFAULT_MAX_HOLD_TTL_MS,
            stopping: CancellationToken::new(),
        }
    }

    /// Override the hold-lifetime ceiling every tenant engine is created with (AVAIL-08).
    pub fn with_max_hold_ttl(mut self, max_hold_ttl_ms: i64) -> Self {
        self.max_hold_ttl_ms = max_hold_ttl_ms;
        self
    }

    /// Get or lazily create an engine for the given tenant.
    pub fn get_or_create(&self, tenant: &str) -> std::io::Result<Arc<Engine>> {
        if tenant.len() > MAX_TENANT_NAME_LEN {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "tenant name too long",
            ));
        }

        // Sanitize FIRST, then key the map by the sanitized name. The WAL path is derived from
        // safe_name, so raw names that differ only in stripped punctuation ("prod", "prod!",
        // "pr.od") must resolve to ONE engine on ONE WAL file. Keying by the raw name instead let
        // distinct names collide onto one WAL: separate Engines replaying+appending the same file
        // (cross-tenant exposure) and the compactor's tmp-rename unlinking each other's inode.
        let safe_name = Self::sanitize(tenant)?;

        // Hot path: an already-created tenant needs only a shard read lock.
        if let Some(engine) = self.engines.get(&safe_name)
            && !engine.is_failed()
        {
            return Ok(engine.value().clone());
        }

        // Bound the tenant count before taking the entry's shard write lock below: DashMap::len
        // walks every shard, so calling it while holding an entry guard would deadlock.
        if self.engines.len() >= MAX_TENANTS {
            return Err(std::io::Error::other("too many tenants"));
        }

        // entry() serializes creation per key so Engine construction + background-task spawn happen
        // exactly once. Two racing first-connections would otherwise each build an Engine on the
        // same WAL path and each spawn a reaper/compactor/GC set, and the loser's tasks would leak
        // forever. Engine::new is synchronous, so it runs inside the entry guard directly.
        match self.engines.entry(safe_name.clone()) {
            Entry::Occupied(e) if !e.get().is_failed() => Ok(e.get().clone()),
            // A failed WAL flush stopped this tenant (see the engine's `Writer`): rebuild it from its
            // log, which holds exactly what was acknowledged. The notify hub carries over, so open
            // LISTEN subscriptions keep receiving from the rebuilt engine.
            Entry::Occupied(mut e) => {
                tracing::warn!("tenant {safe_name} stopped after a failed WAL flush; rebuilding it from its log");
                let engine = self.start(&safe_name, e.get().notify.clone())?;
                e.insert(engine.clone());
                Ok(engine)
            }
            Entry::Vacant(e) => {
                let engine = self.start(&safe_name, Arc::new(NotifyHub::new()))?;
                e.insert(engine.clone());
                metrics::gauge!(crate::observability::TENANTS_ACTIVE).set(self.engines.len() as f64);
                Ok(engine)
            }
        }
    }

    /// Build a tenant's engine from its WAL and spawn its reaper, compactor and GC. The tasks of a
    /// stopped engine end on their own (see `reaper`).
    fn start(&self, safe_name: &str, notify: Arc<NotifyHub>) -> std::io::Result<Arc<Engine>> {
        let wal_path = self.data_dir.join(format!("{safe_name}.wal"));
        let engine = Arc::new(Engine::new(wal_path, notify)?.with_max_hold_ttl(self.max_hold_ttl_ms));

        let reaper_engine = engine.clone();
        tokio::spawn(async move {
            reaper::run_reaper(reaper_engine).await;
        });
        let compactor_engine = engine.clone();
        let threshold = self.compact_threshold;
        tokio::spawn(async move {
            reaper::run_compactor(compactor_engine, threshold).await;
        });
        let gc_engine = engine.clone();
        let retention = self.gc_retention_ms;
        tokio::spawn(async move {
            reaper::run_gc(gc_engine, retention).await;
        });
        Ok(engine)
    }

    /// Strip path-traversal characters, keeping only alphanumerics, `_`, and `-`. A name that is
    /// empty after stripping is rejected so it can never map to a bare `.wal` file.
    ///
    /// pub(crate): per-tenant password lookup (auth.rs) must key on the same sanitized name this
    /// module keys engines on, or an alias like "acme!" would bypass tenant "acme"'s credential.
    pub(crate) fn sanitize(tenant: &str) -> std::io::Result<String> {
        let safe_name: String = tenant
            .chars()
            .filter(|c| c.is_alphanumeric() || *c == '_' || *c == '-')
            .collect();
        if safe_name.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "empty tenant name",
            ));
        }
        Ok(safe_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use ulid::Ulid;
    use crate::model::*;

    fn test_data_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("deltat_test_tenant_{}", std::process::id())).join(name);
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn tenant_isolation() {
        let dir = test_data_dir("isolation");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        let eng_a = tm.get_or_create("tenant_a").unwrap();
        let eng_b = tm.get_or_create("tenant_b").unwrap();

        let rid = Ulid::new();

        // Create same resource ID in both tenants
        eng_a.create_resource(rid, None, None, 1, None).await.unwrap();
        eng_b.create_resource(rid, None, None, 1, None).await.unwrap();

        // Add rule in tenant A
        eng_a
            .add_rule(Ulid::new(), rid, Span::new(0, 10000), false)
            .await
            .unwrap();

        // Tenant B's resource should have no rules
        let avail_b = eng_b.compute_availability(rid, 0, 10000, None).await.unwrap();
        assert!(avail_b.is_empty()); // no rules → no availability

        // Tenant A should have availability
        let avail_a = eng_a.compute_availability(rid, 0, 10000, None).await.unwrap();
        assert_eq!(avail_a, vec![Span::new(0, 10000)]);
    }

    #[tokio::test]
    async fn a_tenant_stopped_by_a_failed_flush_is_rebuilt_from_its_log_on_next_use() {
        let tm = TenantManager::new(test_data_dir("rebuild"), 1000, 604_800_000);
        let stopped = tm.get_or_create("t").unwrap();
        let rid = Ulid::new();
        stopped.create_resource(rid, None, None, 1, None).await.unwrap();
        stopped.add_rule(Ulid::new(), rid, Span::new(0, 10_000), false).await.unwrap();
        stopped.wal_faults.fail_next_flush.store(true, std::sync::atomic::Ordering::Relaxed);
        let far = crate::clock::now_ms() + 3_600_000;
        assert!(stopped.place_hold(Ulid::new(), rid, Span::new(1000, 2000), far).await.is_err());
        assert!(stopped.is_failed());

        let rebuilt = tm.get_or_create("t").unwrap();
        assert!(!Arc::ptr_eq(&stopped, &rebuilt), "a stopped engine must not be handed out again");
        assert!(!rebuilt.is_failed());
        assert!(rebuilt.get_resource(&rid).is_some(), "acknowledged state survives");
        assert!(rebuilt.get_holds(rid, &[]).await.unwrap().is_empty(), "the failed hold does not");
        assert!(Arc::ptr_eq(&stopped.notify, &rebuilt.notify), "open subscriptions carry over");
        rebuilt.place_hold(Ulid::new(), rid, Span::new(1000, 2000), far).await.unwrap();
    }

    #[tokio::test]
    async fn tenant_lazy_creation() {
        let dir = test_data_dir("lazy");
        let tm = TenantManager::new(dir.clone(), 1000, 604_800_000);

        // No WAL files should exist yet
        let entries: Vec<_> = fs::read_dir(&dir).unwrap().collect();
        assert!(entries.is_empty());

        // Create a tenant
        let _eng = tm.get_or_create("my_db").unwrap();

        // WAL file should now exist
        assert!(dir.join("my_db.wal").exists());
    }

    #[tokio::test]
    async fn tenant_same_engine_returned() {
        let dir = test_data_dir("same_eng");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        let eng1 = tm.get_or_create("foo").unwrap();
        let eng2 = tm.get_or_create("foo").unwrap();

        // Should be the same Arc
        assert!(Arc::ptr_eq(&eng1, &eng2));
    }

    #[tokio::test]
    async fn tenant_names_colliding_after_sanitize_share_one_engine() {
        let dir = test_data_dir("collide");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        // "prod", "prod!" and "pr.od" all sanitize to "prod". They must resolve to ONE engine on
        // ONE WAL, not distinct engines behind a shared WAL file. Keyed by the raw name (the old
        // behavior) these were three separate Arcs on one "prod.wal".
        let e1 = tm.get_or_create("prod").unwrap();
        let e2 = tm.get_or_create("prod!").unwrap();
        let e3 = tm.get_or_create("pr.od").unwrap();
        assert!(Arc::ptr_eq(&e1, &e2));
        assert!(Arc::ptr_eq(&e1, &e3));

        // Same engine instance => same data: a resource created via one raw name is visible via
        // another that sanitizes to the same key.
        let rid = Ulid::new();
        e1.create_resource(rid, None, None, 1, None).await.unwrap();
        assert!(e2.get_resource(&rid).is_some());
    }

    #[tokio::test]
    async fn tenant_name_sanitized() {
        let dir = test_data_dir("sanitize");
        let tm = TenantManager::new(dir.clone(), 1000, 604_800_000);

        // Path traversal attempt
        let _eng = tm.get_or_create("../evil").unwrap();
        // Should create "evil.wal", not "../evil.wal"
        assert!(dir.join("evil.wal").exists());

        // Empty after sanitization
        let result = tm.get_or_create("../..");
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn tenant_name_too_long() {
        let dir = test_data_dir("name_too_long");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        let long_name = "x".repeat(MAX_TENANT_NAME_LEN + 1);
        let result = tm.get_or_create(&long_name);
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.to_string().contains("tenant name too long"));
    }

    #[tokio::test]
    async fn tenant_name_at_limit() {
        let dir = test_data_dir("name_at_limit");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        // Use a name just under the OS filename limit (256 - ".wal" = 252 is safe)
        // but at our MAX_TENANT_NAME_LEN (256). Since the WAL appends ".wal" (4 chars),
        // the actual test verifies the *length check passes*, then the name gets
        // used as a WAL filename. Use a shorter name that still hits the boundary.
        let name = "x".repeat(MAX_TENANT_NAME_LEN);
        // The length check itself should pass
        assert!(name.len() <= MAX_TENANT_NAME_LEN);
        // But creating the WAL file may fail on OS filename limits, so just verify
        // the length check doesn't reject it, the actual io::Error would be from
        // the OS, not our limit.
        let result = tm.get_or_create(&name);
        // Either succeeds or fails with an OS error (not our "tenant name too long" error)
        if let Err(ref e) = result {
            assert!(!e.to_string().contains("tenant name too long"));
        }
    }

    #[tokio::test]
    async fn tenant_count_limit() {
        let dir = test_data_dir("count_limit");
        let tm = TenantManager::new(dir, 1000, 604_800_000);

        for i in 0..MAX_TENANTS {
            tm.get_or_create(&format!("t{i}")).unwrap();
        }
        let result = tm.get_or_create("one_more");
        assert!(result.is_err());
        let err = result.err().unwrap();
        assert!(err.to_string().contains("too many tenants"));
    }

    #[test]
    fn test_data_dir_dir_is_namespaced_per_process() {
        // Two cargo test processes sharing one dir delete and replay each other's files.
        let path = test_data_dir("pid_probe");
        let dir = path.parent().unwrap().file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            dir.contains(&std::process::id().to_string()),
            "tenant test dir {dir} is shared across processes"
        );
    }
}
