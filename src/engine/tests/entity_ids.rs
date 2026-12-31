//! A rule, hold or booking id belongs to one thing on one resource, however many clients use it at
//! the same moment.

use super::helpers::*;
use crate::engine::*;

const SPAN: Span = Span { start: H, end: 2 * H };

/// Runs both writes at once, one on each of two resources, and checks that one wins, that the other
/// hears why, and that a restart agrees.
async fn one_of_two<A, B>(wal_name: &str, write: impl FnOnce(Arc<Engine>, Ulid, [Ulid; 2]) -> (A, B))
where
    A: Future<Output = Result<(), EngineError>>,
    B: Future<Output = Result<(), EngineError>>,
{
    let path = test_wal_path(wal_name);
    let engine = Arc::new(Engine::new(path.clone(), Arc::new(NotifyHub::new())).unwrap());
    let (id, resources) = (Ulid::new(), [Ulid::new(), Ulid::new()]);
    for rid in resources {
        engine.create_resource(rid, None, None, 1, None).await.unwrap();
    }

    let (one, other) = write(engine.clone(), id, resources);
    let outcomes = tokio::join!(one, other);

    let refused = match outcomes {
        (Ok(()), Err(refused)) | (Err(refused), Ok(())) => refused,
        both => panic!("one id, two writes, and both were answered {both:?}"),
    };
    assert!(matches!(refused, EngineError::AlreadyExists(taken) if taken == id), "got {refused:?}");
    assert_eq!(uses(&engine, id).await, 1);
    drop(engine);
    let restarted = Engine::new(path, Arc::new(NotifyHub::new())).unwrap();
    assert_eq!(uses(&restarted, id).await, 1, "after a restart");
}

async fn uses(engine: &Engine, id: Ulid) -> usize {
    let mut found = 0;
    for rid in engine.store.resource_ids() {
        let resource = engine.get_resource(&rid).unwrap();
        found += resource.read().await.intervals.iter().filter(|i| i.id == id).count();
    }
    found
}

#[tokio::test]
async fn two_rules_with_one_id_on_two_resources() {
    one_of_two("one_id_rules.wal", |engine, id, [a, b]| {
        let other = engine.clone();
        (async move { engine.add_rule(id, a, SPAN, false).await }, async move { other.add_rule(id, b, SPAN, false).await })
    })
    .await;
}

#[tokio::test]
async fn a_rule_and_a_booking_with_one_id_on_two_resources() {
    one_of_two("one_id_rule_booking.wal", |engine, id, [a, b]| {
        let other = engine.clone();
        (async move { engine.add_rule(id, a, SPAN, false).await }, async move {
            other.confirm_booking(id, b, SPAN, None).await
        })
    })
    .await;
}

/// Whoever is refused because an id is taken asks `settled` whether the disk has it. That is only right
/// if an id is never taken before its record is counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_is_taken_and_its_record_counted_in_one_step() {
    let engine = Arc::new(Engine::new(test_wal_path("one_id_counted.wal"), Arc::new(NotifyHub::new())).unwrap());
    let (id, rid) = (Ulid::new(), Ulid::new());
    engine.create_resource(rid, None, None, 1, None).await.unwrap();

    let writes = {
        let counting = engine.queued.lock().unwrap();
        let writer = engine.clone();
        let writes = tokio::spawn(async move { writer.confirm_booking(id, rid, SPAN, None).await });
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert_eq!(engine.get_resource_for_entity(&id), None, "taken before it was counted");
        drop(counting);
        writes
    };
    writes.await.unwrap().unwrap();
    assert_eq!(engine.get_resource_for_entity(&id), Some(rid));
}

/// Calls `claim_new_ids` directly: a batch gets this far with a taken id only when another thread takes
/// it in the instant after the batch's own check, which no test can time.
#[tokio::test]
async fn a_batch_refused_for_one_id_leaves_its_other_ids_free() {
    let engine = Engine::new(test_wal_path("one_id_batch.wal"), Arc::new(NotifyHub::new())).unwrap();
    let (free, taken, a, b) = (Ulid::new(), Ulid::new(), Ulid::new(), Ulid::new());
    for rid in [a, b] {
        engine.create_resource(rid, None, None, 1, None).await.unwrap();
    }
    engine.confirm_booking(taken, a, SPAN, None).await.unwrap();

    let batch = [free, taken].map(|id| Event::BookingConfirmed { id, resource_id: b, span: SPAN, label: None });
    let refused = engine.claim_new_ids(&batch);

    assert!(matches!(refused, Err(EngineError::AlreadyExists(id)) if id == taken), "got {refused:?}");
    engine.confirm_booking(free, b, SPAN, None).await.expect("the batch took nothing");
    engine.cancel_booking(taken).await.expect("still the booking on the other resource");
}
