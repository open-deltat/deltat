//! Loading many resources or rules in one statement: one wait for the disk, and nothing kept when a
//! row is refused. A calendar import is thousands of rules, and a flush for each made it crawl.

use std::sync::atomic::Ordering;

use crate::engine::*;
use crate::limits::*;
use super::helpers::*;

fn engine(name: &str) -> Engine {
    Engine::new(test_wal_path(name), Arc::new(NotifyHub::new())).unwrap()
}

async fn resources(engine: &Engine, n: usize) -> Vec<Ulid> {
    let ids: Vec<Ulid> = (0..n).map(|_| Ulid::new()).collect();
    for id in &ids {
        engine.create_resource(*id, None, None, 1, None).await.unwrap();
    }
    ids
}

async fn rule_count(engine: &Engine, rid: Ulid) -> usize {
    engine.get_rules(rid).await.unwrap().len()
}

/// How many flushes `work` waited for.
async fn flushes(engine: &Engine, work: impl Future<Output = Result<(), EngineError>>) -> usize {
    let before = engine.wal_faults.flushes.load(Ordering::Relaxed);
    work.await.unwrap();
    engine.wal_faults.flushes.load(Ordering::Relaxed) - before
}

/// Neither shown nor announced until it is on disk: a rule or a resource that a failed flush lost
/// must not have been seen by anyone.
#[tokio::test]
async fn a_batch_that_never_reached_the_disk_is_never_seen() {
    let engine = engine("batch_failed_flush.wal");
    let rid = resources(&engine, 1).await[0];
    let mut heard = engine.notify.subscribe(rid);
    engine.wal_faults.fail_next_flush.store(true, Ordering::Relaxed);

    let rules = engine.batch_add_rules(vec![
        (Ulid::new(), rid, Span::new(0, H), false),
        (Ulid::new(), rid, Span::new(2 * H, 3 * H), true),
    ]);
    let refused = rules.await;

    assert!(matches!(refused, Err(EngineError::WalError(_))), "got {refused:?}");
    assert_eq!(rule_count(&engine, rid).await, 0);
    assert!(heard.try_recv().is_err(), "a lost rule was announced");

    // The tenant is stopped by now, so this flush fails as well.
    let refused = engine.batch_create_resources(vec![(Ulid::new(), Some(rid), None, 1, None)]).await;
    assert!(matches!(refused, Err(EngineError::WalError(_))), "got {refused:?}");
    assert_eq!(engine.store.resource_ids(), vec![rid]);
}

/// People buying two seats each share a wait for the disk, as people buying one do.
#[tokio::test]
async fn batches_sent_at_the_same_time_share_a_flush() {
    let engine = Arc::new(engine("batches_share_a_flush.wal"));
    let seats = resources(&engine, 16).await;
    engine.wal_faults.delay_ms.store(20, Ordering::Relaxed);
    let before = engine.wal_faults.flushes.load(Ordering::Relaxed);

    let orders = seats.chunks(2).map(|pair| {
        let expires_at = engine.now_ms() + H;
        engine.batch_place_holds(pair.iter().map(|seat| (Ulid::new(), *seat, Span::new(0, H), expires_at)).collect())
    });
    futures::future::try_join_all(orders).await.unwrap();

    // The first may leave alone; everything that queues behind it goes together.
    let flushes = engine.wal_faults.flushes.load(Ordering::Relaxed) - before;
    assert!(flushes <= 2, "8 orders waited for {flushes} flushes");
}

// ── Rules ────────────────────────────────────────────────────────

#[tokio::test]
async fn a_batch_of_rules_waits_for_the_disk_once() {
    let engine = engine("batch_rules_flush.wal");
    let ids = resources(&engine, 4).await;
    let rules = (0..40)
        .map(|i| (Ulid::new(), ids[i % 4], Span::new(i as Ms * H, (i as Ms + 1) * H), false))
        .collect();

    assert_eq!(flushes(&engine, engine.batch_add_rules(rules)).await, 1);
    for id in ids {
        assert_eq!(rule_count(&engine, id).await, 10);
    }
}

#[tokio::test]
async fn a_refused_rule_leaves_none_of_its_batch() {
    let engine = engine("batch_rules_none.wal");
    let ids = resources(&engine, 2).await;
    let taken = Ulid::new();
    engine.add_rule(taken, ids[0], Span::new(0, H), false).await.unwrap();
    let ghost = Ulid::new();
    let good = |rid| (Ulid::new(), rid, Span::new(2 * H, 3 * H), false);

    let reused = engine.batch_add_rules(vec![good(ids[1]), (taken, ids[1], Span::new(H, 2 * H), false)]).await;
    let twin = Ulid::new();
    let listed_twice = engine
        .batch_add_rules(vec![(twin, ids[0], Span::new(H, 2 * H), false), (twin, ids[1], Span::new(H, 2 * H), false)])
        .await;
    let unknown = engine.batch_add_rules(vec![good(ids[1]), good(ghost)]).await;

    assert!(matches!(reused, Err(EngineError::AlreadyExists(id)) if id == taken), "got {reused:?}");
    assert!(matches!(listed_twice, Err(EngineError::AlreadyExists(id)) if id == twin), "got {listed_twice:?}");
    assert!(matches!(unknown, Err(EngineError::NotFound(id)) if id == ghost), "got {unknown:?}");
    assert_eq!(rule_count(&engine, ids[0]).await, 1, "only the rule from before");
    assert_eq!(rule_count(&engine, ids[1]).await, 0);
}

/// The interval limit counts the batch itself, or one statement could walk far past it.
#[tokio::test]
async fn a_batch_of_rules_cannot_pass_the_interval_limit() {
    let engine = engine("batch_rules_limit.wal");
    let rid = resources(&engine, 1).await[0];
    let rules = |n: usize| -> Vec<RuleRow> {
        (0..n as Ms).map(|i| (Ulid::new(), rid, Span::new(i * H, (i + 1) * H), false)).collect()
    };

    let too_many = engine.batch_add_rules(rules(MAX_INTERVALS_PER_RESOURCE + 1)).await;
    assert!(matches!(too_many, Err(EngineError::LimitExceeded("too many intervals on resource"))), "got {too_many:?}");
    assert_eq!(rule_count(&engine, rid).await, 0);

    engine.batch_add_rules(rules(MAX_INTERVALS_PER_RESOURCE)).await.expect("exactly the limit fits");
}

/// A crash can keep the first records of a batch and lose the rest. Whatever it keeps must not show
/// time as free that the batch was closing.
#[tokio::test]
async fn closing_rules_reach_the_log_before_opening_ones() {
    let path = test_wal_path("batch_rules_order.wal");
    let engine = Engine::new(path.clone(), Arc::new(NotifyHub::new())).unwrap();
    let rid = resources(&engine, 1).await[0];

    engine
        .batch_add_rules(vec![
            (Ulid::new(), rid, Span::new(9 * H, 17 * H), false),
            (Ulid::new(), rid, Span::new(12 * H, 13 * H), true),
        ])
        .await
        .unwrap();
    drop(engine);

    let closing: Vec<bool> = Wal::replay(&path)
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            Event::RuleAdded { blocking, .. } => Some(*blocking),
            _ => None,
        })
        .collect();
    assert_eq!(closing, vec![true, false]);
}

/// A template import sends a building's hours and its rooms' hours in one statement. The room's rule
/// is judged against the building's, so that one has to be in force first.
#[tokio::test]
async fn a_childs_rule_may_rely_on_its_parents_rule_from_the_same_batch() {
    let engine = engine("batch_rules_lineage.wal");
    let building = resources(&engine, 1).await[0];
    let (floor, room) = (Ulid::new(), Ulid::new());
    engine.create_resource(floor, Some(building), None, 1, None).await.unwrap();
    engine.create_resource(room, Some(floor), None, 1, None).await.unwrap();

    // The floor has no rule of its own: the room inherits the building's hours through it.
    engine
        .batch_add_rules(vec![
            (Ulid::new(), building, Span::new(8 * H, 18 * H), false),
            (Ulid::new(), room, Span::new(9 * H, 17 * H), false),
        ])
        .await
        .unwrap();
    assert_eq!(rule_count(&engine, room).await, 1);

    // The one case that is not all or nothing: the building's rule had to be written before the
    // room's could be judged, so it stays when the room's is refused.
    let refused = engine
        .batch_add_rules(vec![
            (Ulid::new(), building, Span::new(18 * H, 20 * H), false),
            (Ulid::new(), room, Span::new(19 * H, 21 * H), false),
        ])
        .await;
    assert!(matches!(refused, Err(EngineError::NotCoveredByParent { .. })), "got {refused:?}");
    assert_eq!(rule_count(&engine, building).await, 2);
    assert_eq!(rule_count(&engine, room).await, 1);
}

#[tokio::test]
async fn a_batch_of_rules_is_announced_and_survives_a_restart() {
    let path = test_wal_path("batch_rules_replay.wal");
    let engine = Engine::new(path.clone(), Arc::new(NotifyHub::new())).unwrap();
    let rid = resources(&engine, 1).await[0];
    let mut heard = engine.notify.subscribe(rid);

    engine
        .batch_add_rules(vec![
            (Ulid::new(), rid, Span::new(0, H), false),
            (Ulid::new(), rid, Span::new(2 * H, 3 * H), true),
        ])
        .await
        .unwrap();

    assert!(heard.try_recv().is_ok() && heard.try_recv().is_ok(), "each rule is announced");
    assert!(heard.try_recv().is_err(), "and only once");
    drop(engine);
    let reopened = Engine::new(path, Arc::new(NotifyHub::new())).unwrap();
    assert_eq!(rule_count(&reopened, rid).await, 2);
}

// ── Resources ────────────────────────────────────────────────────

#[tokio::test]
async fn a_batch_of_resources_waits_for_the_disk_once() {
    let engine = engine("batch_resources_flush.wal");
    let parent = Ulid::new();
    let rows = std::iter::once((parent, None, None, 1, None))
        .chain((0..39).map(|_| (Ulid::new(), Some(parent), None, 1, None)))
        .collect();

    assert_eq!(flushes(&engine, engine.batch_create_resources(rows)).await, 1);
    assert_eq!(engine.store.get_children(&parent).len(), 39);
}

#[tokio::test]
async fn a_refused_resource_leaves_none_of_its_batch() {
    let engine = engine("batch_resources_none.wal");
    let taken = resources(&engine, 1).await[0];
    let ghost = Ulid::new();
    let good = || (Ulid::new(), None, None, 1, None);
    let twin = Ulid::new();

    let reused = engine.batch_create_resources(vec![good(), (taken, None, None, 1, None)]).await;
    let listed_twice =
        engine.batch_create_resources(vec![(twin, None, None, 1, None), (twin, None, None, 1, None)]).await;
    let orphan = engine.batch_create_resources(vec![good(), (Ulid::new(), Some(ghost), None, 1, None)]).await;
    let no_capacity = engine.batch_create_resources(vec![good(), (Ulid::new(), None, None, 0, None)]).await;

    assert!(matches!(reused, Err(EngineError::AlreadyExists(id)) if id == taken), "got {reused:?}");
    assert!(matches!(listed_twice, Err(EngineError::AlreadyExists(id)) if id == twin), "got {listed_twice:?}");
    assert!(matches!(orphan, Err(EngineError::NotFound(id)) if id == ghost), "got {orphan:?}");
    assert!(matches!(no_capacity, Err(EngineError::LimitExceeded(_))), "got {no_capacity:?}");
    assert_eq!(engine.store.resource_ids(), vec![taken]);
}

/// Depth and the resource limit are judged as if the earlier rows already existed.
#[tokio::test]
async fn a_batch_of_resources_counts_its_own_rows_toward_the_limits() {
    let engine = engine("batch_resources_limits.wal");
    let chain: Vec<Ulid> = (0..=MAX_HIERARCHY_DEPTH + 1).map(|_| Ulid::new()).collect();
    let rows = |ids: &[Ulid]| -> Vec<ResourceRow> {
        ids.iter()
            .enumerate()
            .map(|(i, id)| (*id, i.checked_sub(1).map(|above| ids[above]), None, 1, None))
            .collect()
    };

    let too_deep = engine.batch_create_resources(rows(&chain)).await;
    assert!(matches!(too_deep, Err(EngineError::LimitExceeded("hierarchy too deep"))), "got {too_deep:?}");
    engine.batch_create_resources(rows(&chain[..=MAX_HIERARCHY_DEPTH])).await.expect("the deepest allowed chain");

    let left = MAX_RESOURCES_PER_TENANT - engine.store.resource_count();
    let flat = |n: usize| (0..n).map(|_| (Ulid::new(), None, None, 1, None)).collect::<Vec<ResourceRow>>();
    let too_many = engine.batch_create_resources(flat(left + 1)).await;
    assert!(matches!(too_many, Err(EngineError::LimitExceeded("too many resources"))), "got {too_many:?}");
    engine.batch_create_resources(flat(left)).await.expect("exactly the limit fits");
}
