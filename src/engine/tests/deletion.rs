//! Deleting a resource ends everything on it, for the running tenant and for the one a restart
//! rebuilds, also when other writes are waiting for it.

use super::helpers::*;
use crate::engine::*;

const SPAN: Span = Span { start: H, end: 2 * H };

async fn tenant_with(wal_name: &str, resources: &[Ulid]) -> (PathBuf, Arc<Engine>) {
    let path = test_wal_path(wal_name);
    let engine = Arc::new(Engine::new(path.clone(), Arc::new(NotifyHub::new())).unwrap());
    for id in resources {
        engine.create_resource(*id, None, None, 1, None).await.unwrap();
    }
    (path, engine)
}

/// Deletes a resource while `write` waits for its lock, and checks that the write is refused and that
/// the id it carried is still free. `write` gets that id, then the resource's.
async fn refused_after_a_delete<F>(wal_name: &str, write: impl FnOnce(Arc<Engine>, Ulid, Ulid) -> F)
where
    F: Future<Output = Result<(), EngineError>> + Send + 'static,
{
    let (id, rid, other) = (Ulid::new(), Ulid::new(), Ulid::new());
    let (_, engine) = tenant_with(wal_name, &[rid, other]).await;

    // The lock is handed out in the order it was asked for: first to the delete, then to the write.
    let resource = engine.get_resource(&rid).unwrap();
    let busy = resource.write().await;
    let deleting = tokio::spawn({
        let engine = engine.clone();
        async move { engine.delete_resource(rid).await }
    });
    tokio::task::yield_now().await;
    let writing = tokio::spawn(write(engine.clone(), id, rid));
    tokio::task::yield_now().await;
    drop(busy);

    deleting.await.unwrap().expect("the resource can be deleted");
    let refusal = writing.await.unwrap().expect_err("a write to a deleted resource was acknowledged");
    assert!(matches!(refusal, EngineError::NotFound(gone) if gone == rid), "got {refusal:?}");
    engine.add_rule(id, other, SPAN, true).await.expect("the refused write leaves its id free");
}

#[tokio::test]
async fn a_rule_that_waited_out_a_delete_is_refused() {
    refused_after_a_delete("delete_rule.wal", async |engine, id, rid| engine.add_rule(id, rid, SPAN, false).await).await;
}

#[tokio::test]
async fn a_booking_that_waited_out_a_delete_is_refused() {
    refused_after_a_delete("delete_booking.wal", async |engine, id, rid| {
        engine.confirm_booking(id, rid, SPAN, None).await
    })
    .await;
}

#[tokio::test]
async fn a_hold_that_waited_out_a_delete_is_refused() {
    refused_after_a_delete("delete_hold.wal", async |engine, id, rid| {
        engine.place_hold(id, rid, SPAN, engine.now_ms() + H).await
    })
    .await;
}

#[tokio::test]
async fn a_batch_that_waited_out_a_delete_is_refused() {
    refused_after_a_delete("delete_batch.wal", async |engine, id, rid| {
        let later = Span::new(3 * H, 4 * H);
        engine.batch_confirm_bookings(vec![(id, rid, SPAN, None), (Ulid::new(), rid, later, None)]).await
    })
    .await;
}

#[tokio::test]
async fn an_update_that_waited_out_a_delete_is_refused() {
    refused_after_a_delete("delete_update.wal", async |engine, _, rid| {
        engine.update_resource(rid, None, Some(2), None).await
    })
    .await;
}

/// The ids on a deleted resource are free again, and they still are after a restart.
#[tokio::test]
async fn a_restart_does_not_take_back_the_ids_of_a_deleted_resource() {
    let (rid, other, booking) = (Ulid::new(), Ulid::new(), Ulid::new());
    let (path, engine) = tenant_with("delete_restart.wal", &[rid, other]).await;
    engine.confirm_booking(booking, rid, SPAN, None).await.unwrap();
    engine.delete_resource(rid).await.unwrap();
    drop(engine);

    let restarted = Engine::new(path, Arc::new(NotifyHub::new())).unwrap();

    restarted.confirm_booking(booking, other, SPAN, None).await.expect("the id is free");
}
