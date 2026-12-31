//! Background maintenance loops: hold expiry, WAL compaction, and past-interval GC.
//!
//! Holds carry an `expires_at`, and the reaper releases them once due so a crashed booker
//! never parks a slot forever. It also compacts the WAL and collects long-past intervals so
//! state and log stay bounded over time.

use std::sync::Arc;
use std::time::Duration;

use tracing::info;

use crate::engine::Engine;

/// Background task that periodically cleans up expired holds. Each loop here ends once its engine
/// has stopped after a failed WAL flush; the tenant manager starts fresh ones for the rebuild.
pub async fn run_reaper(engine: Arc<Engine>) {
    let mut interval = tokio::time::interval(Duration::from_secs(5));
    loop {
        interval.tick().await;
        if engine.is_failed() {
            return;
        }
        expire_due_holds(&engine).await;
        engine.notify.free_unwatched();
    }
}

/// All at once, so that they share a flush. One after another, each would wait for one of its own.
async fn expire_due_holds(engine: &Engine) {
    let due = engine.collect_expired_holds(engine.now_ms());
    let expiring = due.into_iter().map(|(hold_id, _resource_id)| async move {
        match engine.expire_hold(hold_id).await {
            Ok(_) => info!("reaped expired hold {hold_id}"),
            Err(e) => {
                // May already have been released, that's fine
                tracing::debug!("reaper skip {hold_id}: {e}");
            }
        }
    });
    futures::future::join_all(expiring).await;
}

/// Background task that periodically collects past bookings and expired holds. Hourly, because it
/// compacts afterwards, so that a collected booking's label leaves the disk too, and on a busy tenant
/// some booking passes the retention every minute.
pub async fn run_gc(engine: Arc<Engine>, retention_ms: i64) {
    let mut interval = tokio::time::interval(Duration::from_secs(60 * 60));
    loop {
        interval.tick().await;
        if engine.is_failed() {
            return;
        }
        let now = engine.now_ms();
        match engine.gc_past_intervals(now, retention_ms).await {
            Ok(0) => {}
            Ok(collected) => {
                info!("GC collected {collected} intervals");
                match engine.compact_wal().await {
                    Ok(()) => info!("WAL compacted after GC"),
                    Err(e) => tracing::warn!("WAL compaction after GC failed: {e}"),
                }
            }
            Err(e) => tracing::warn!("GC failed: {e}"),
        }
    }
}

/// Background task that compacts the WAL when `compaction_due` says so. Checks every 10 seconds.
pub async fn run_compactor(engine: Arc<Engine>, threshold: u64) {
    let mut interval = tokio::time::interval(Duration::from_secs(10));
    loop {
        interval.tick().await;
        if engine.is_failed() {
            return;
        }
        if compaction_due(&engine, threshold).await {
            match engine.compact_wal().await {
                Ok(()) => info!("WAL compacted"),
                Err(e) => tracing::warn!("WAL compaction failed: {e}"),
            }
        }
    }
}

/// Compaction rewrites everything that still counts and holds up every write meanwhile, so it waits
/// until the log is about twice as long as it needs to be.
async fn compaction_due(engine: &Engine, threshold: u64) -> bool {
    engine.wal_appends_since_compact().await >= threshold.max(engine.store.record_count() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use crate::notify::NotifyHub;
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;
    use ulid::Ulid;

    fn test_wal_path(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("deltat_test_reaper_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        let _ = std::fs::remove_file(&path);
        path
    }

    #[tokio::test]
    async fn reaper_collects_expired_holds() {
        let path = test_wal_path("reaper_collect.wal");
        let notify = Arc::new(NotifyHub::new());
        let engine = Arc::new(Engine::new(path, notify).unwrap());

        let rid = Ulid::new();
        engine
            .create_resource(rid, None, None, 1, None)
            .await
            .unwrap();

        let now = engine.now_ms();
        let hold_id = Ulid::new();

        // Place a hold that expires immediately
        engine
            .place_hold(hold_id, rid, Span::new(1000, 2000), now - 1000)
            .await
            .unwrap();

        let expired = engine.collect_expired_holds(now);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, hold_id);

        // Release it
        engine.release_hold(hold_id).await.unwrap();

        let expired_after = engine.collect_expired_holds(now);
        assert!(expired_after.is_empty());
    }

    #[tokio::test]
    async fn holds_that_run_out_together_wait_for_the_disk_together() {
        let engine = Arc::new(Engine::new(test_wal_path("reaper_together.wal"), Arc::new(NotifyHub::new())).unwrap());
        let now = engine.now_ms();
        for _ in 0..40 {
            let rid = Ulid::new();
            engine.create_resource(rid, None, None, 1, None).await.unwrap();
            engine.place_hold(Ulid::new(), rid, Span::new(1000, 2000), now - 1000).await.unwrap();
        }
        engine.wal_faults.delay_ms.store(20, Ordering::Relaxed);
        let before = engine.wal_faults.flushes.load(Ordering::Relaxed);

        expire_due_holds(&engine).await;

        assert!(engine.collect_expired_holds(engine.now_ms()).is_empty());
        let flushes = engine.wal_faults.flushes.load(Ordering::Relaxed) - before;
        assert!(flushes <= 2, "40 holds waited for {flushes} flushes");
    }

    /// Rewriting a log of 100 records for every 10 changes makes each change cost 10.
    #[tokio::test]
    async fn a_log_is_compacted_once_it_has_doubled_and_not_before() {
        let engine = Engine::new(test_wal_path("reaper_doubled.wal"), Arc::new(NotifyHub::new())).unwrap();
        let resources = |n: usize| (0..n).map(|_| (Ulid::new(), None, None, 1, None)).collect();
        engine.batch_create_resources(resources(100)).await.unwrap();
        engine.compact_wal().await.unwrap();

        engine.batch_create_resources(resources(10)).await.unwrap();
        assert!(!compaction_due(&engine, 10).await, "10 changes to a log of 100 records");

        for id in engine.store.resource_ids().into_iter().take(55) {
            engine.delete_resource(id).await.unwrap();
        }
        assert!(compaction_due(&engine, 10).await, "half of the log is of no use any more");
        assert!(!compaction_due(&engine, 1000).await, "fewer changes than the operator's threshold");
    }

    #[test]
    fn test_wal_path_dir_is_namespaced_per_process() {
        // Two cargo test processes sharing one dir delete and replay each other's files.
        let path = test_wal_path("pid_probe.wal");
        let dir = path.parent().unwrap().file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            dir.contains(&std::process::id().to_string()),
            "reaper test dir {dir} is shared across processes"
        );
    }
}
