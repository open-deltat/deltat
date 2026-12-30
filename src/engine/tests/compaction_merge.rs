//! A compaction snapshots one resource at a time while writes go on, so the snapshot shows different
//! resources at different instants. Merging it with the writes recorded meanwhile must give exactly
//! the state the engine had when the compaction ended, whatever happened in between.

use std::collections::BTreeMap;

use proptest::prelude::*;

use super::helpers::*;
use crate::engine::*;
use crate::wal::Wal;

const RESOURCES: usize = 2;
const ENTRIES: usize = 3;

fn created(id: Ulid, capacity: u32) -> Event {
    Event::ResourceCreated { id, parent_id: None, name: None, capacity, buffer_after: None }
}

/// What a replayed log amounts to: per resource its capacity and its intervals. Intervals are a list
/// and not a set, because counting one twice is exactly the kind of mistake to catch.
#[derive(Debug, Clone, Default, PartialEq)]
struct World(BTreeMap<Ulid, (u32, Vec<Event>)>);

impl World {
    fn replay(events: &[Event]) -> Self {
        let mut world = Self::default();
        events.iter().for_each(|event| world.apply(event));
        world
    }

    /// The rules of `Engine::new` and `Store::apply_event`: a create resets the resource, an updated
    /// rule is inserted even if it was missing, and an entry on a missing resource is ignored.
    fn apply(&mut self, event: &Event) {
        match event {
            Event::ResourceCreated { id, capacity, .. } => {
                self.0.insert(*id, (*capacity, Vec::new()));
            }
            Event::ResourceUpdated { id, capacity, .. } => {
                if let (Some((current, _)), Some(capacity)) = (self.0.get_mut(id), capacity) {
                    *current = *capacity;
                }
            }
            Event::ResourceDeleted { id } => {
                self.0.remove(id);
            }
            Event::RuleAdded { resource_id, .. }
            | Event::BookingConfirmed { resource_id, .. }
            | Event::HoldPlaced { resource_id, .. } => {
                if let Some((_, intervals)) = self.0.get_mut(resource_id) {
                    intervals.push(event.clone());
                }
            }
            Event::RuleUpdated { id, resource_id, span, blocking } => {
                if let Some((_, intervals)) = self.0.get_mut(resource_id) {
                    intervals.retain(|i| entry_id(i) != Some(*id));
                    let (id, resource_id, span, blocking) = (*id, *resource_id, *span, *blocking);
                    intervals.push(Event::RuleAdded { id, resource_id, span, blocking });
                }
            }
            Event::RuleRemoved { id, resource_id }
            | Event::HoldReleased { id, resource_id }
            | Event::BookingCancelled { id, resource_id } => {
                if let Some((_, intervals)) = self.0.get_mut(resource_id) {
                    intervals.retain(|i| entry_id(i) != Some(*id));
                }
            }
            Event::HoldsCommitted { commits } => {
                commits.iter().flat_map(HoldCommit::events).for_each(|step| self.apply(&step));
            }
        }
    }

    fn entry(&self, id: Ulid) -> Option<&Event> {
        self.0.values().flat_map(|(_, intervals)| intervals).find(|i| entry_id(i) == Some(id))
    }

    fn snapshot_of(&self, id: Ulid) -> Vec<Event> {
        self.0
            .get(&id)
            .map(|(capacity, intervals)| std::iter::once(created(id, *capacity)).chain(intervals.iter().cloned()).collect())
            .unwrap_or_default()
    }

    /// Order inside a resource carries no meaning.
    fn sorted(mut self) -> Self {
        self.0.values_mut().for_each(|(_, intervals)| intervals.sort_by_key(|i| format!("{i:?}")));
        self
    }
}

fn entry_id(event: &Event) -> Option<Ulid> {
    match event {
        Event::RuleAdded { id, .. } | Event::HoldPlaced { id, .. } | Event::BookingConfirmed { id, .. } => Some(*id),
        _ => None,
    }
}

/// The write that `choice` stands for in this world, or `None` where the engine would refuse it: an
/// id is reused only after what it named is gone. `at` makes every span different, so a stale one
/// shows.
fn write(world: &World, choice: u8, resource_id: Ulid, id: Ulid, at: i64) -> Option<Event> {
    let span = Span::new(at * H, (at + 1) * H);
    if !world.0.contains_key(&resource_id) {
        return Some(created(resource_id, 1));
    }
    let Some(entry) = world.entry(id) else {
        return Some(match choice % 6 {
            0 => Event::ResourceDeleted { id: resource_id },
            1 => Event::ResourceUpdated { id: resource_id, name: None, capacity: Some(at as u32 + 2), buffer_after: None },
            2 => Event::RuleAdded { id, resource_id, span, blocking: false },
            3 => Event::HoldPlaced { id, resource_id, span, expires_at: 1_000 * H },
            _ => Event::BookingConfirmed { id, resource_id, span, label: None },
        });
    };
    match entry.clone() {
        Event::RuleAdded { resource_id, .. } if choice.is_multiple_of(2) => {
            Some(Event::RuleUpdated { id, resource_id, span, blocking: true })
        }
        Event::RuleAdded { resource_id, .. } => Some(Event::RuleRemoved { id, resource_id }),
        Event::HoldPlaced { resource_id, span, .. } if choice.is_multiple_of(2) => {
            let booking_id = Ulid::from_parts(at as u64, 99);
            Some(Event::HoldsCommitted {
                commits: vec![HoldCommit { hold_id: id, booking_id, resource_id, span, label: None }],
            })
        }
        Event::HoldPlaced { resource_id, .. } => Some(Event::HoldReleased { id, resource_id }),
        Event::BookingConfirmed { resource_id, .. } => Some(Event::BookingCancelled { id, resource_id }),
        _ => None,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(4_000))]

    /// `opens` writes come before the window. Each resource is then snapshotted after some number of
    /// the writes that follow, all of which are recorded.
    #[test]
    fn merging_a_window_gives_the_state_at_its_end(
        writes in prop::collection::vec((any::<u8>(), 0..RESOURCES, 0..ENTRIES), 1..24),
        opens in 0usize..12,
        snapshot_after in prop::collection::vec(0usize..24, RESOURCES),
    ) {
        let resources: Vec<Ulid> = (0..RESOURCES).map(|n| Ulid::from_parts(1, n as u128)).collect();
        let entries: Vec<Ulid> = (0..ENTRIES).map(|n| Ulid::from_parts(2, n as u128)).collect();
        let mut world = World::default();
        let mut worlds = vec![world.clone()];
        let mut log = Vec::new();
        for (at, (choice, resource, entry)) in writes.into_iter().enumerate() {
            if let Some(event) = write(&world, choice, resources[resource], entries[entry], at as i64 + 1) {
                world.apply(&event);
                worlds.push(world.clone());
                log.push(event);
            }
        }
        let opens = opens.min(log.len());
        // The compactor lists the resources once, when the window opens.
        let snapshot: Vec<Event> = resources
            .iter()
            .zip(&snapshot_after)
            .filter(|(id, _)| worlds[opens].0.contains_key(id))
            .flat_map(|(id, after)| worlds[(opens + after).min(log.len())].snapshot_of(*id))
            .collect();

        let merged = merge_recorded(snapshot, log.split_off(opens));

        prop_assert_eq!(World::replay(&merged).sorted(), world.sorted());
    }
}

/// Runs `during` while a compaction waits for another resource's lock, then restarts from the log.
async fn restart_after_writes_during_compaction(
    wal_name: &str,
    engine_setup: impl AsyncFnOnce(&Engine),
    during: impl AsyncFnOnce(&Engine),
) -> Engine {
    let path = test_wal_path(wal_name);
    let engine = Arc::new(Engine::new(path.clone(), Arc::new(NotifyHub::new())).unwrap());
    let stalled = Ulid::new();
    engine.create_resource(stalled, None, None, 1, None).await.unwrap();
    engine_setup(&engine).await;

    let stalled = engine.get_resource(&stalled).unwrap();
    let guard = stalled.write().await;
    let compactor = tokio::spawn({
        let engine = engine.clone();
        async move { engine.compact_wal().await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    during(&engine).await;
    drop(guard);
    compactor.await.unwrap().unwrap();

    drop(engine);
    Engine::new(path, Arc::new(NotifyHub::new())).unwrap()
}

/// A client may use an id again once what it named is gone. Doing so during a compaction lost the
/// second write, and a lost booking frees a slot that is sold.
#[tokio::test]
async fn an_id_used_again_during_compaction_survives_a_restart() {
    let (rid, booking) = (Ulid::new(), Ulid::new());
    let moved = Span::new(3 * H, 4 * H);

    let rebooked = restart_after_writes_during_compaction(
        "compact_rebook.wal",
        async |engine| {
            engine.create_resource(rid, None, None, 1, None).await.unwrap();
            engine.confirm_booking(booking, rid, Span::new(H, 2 * H), None).await.unwrap();
        },
        async |engine| {
            engine.cancel_booking(booking).await.unwrap();
            engine.confirm_booking(booking, rid, moved, None).await.unwrap();
        },
    )
    .await;
    let bookings = rebooked.get_bookings(rid, &[]).await.unwrap();
    assert_eq!(bookings.iter().map(|b| (b.id, b.start, b.end)).collect::<Vec<_>>(), [(booking, moved.start, moved.end)]);
    rebooked.confirm_booking(Ulid::new(), rid, moved, None).await.expect_err("the slot is sold");

    let recreated = restart_after_writes_during_compaction(
        "compact_recreate.wal",
        async |engine| engine.create_resource(rid, None, None, 1, None).await.unwrap(),
        async |engine| {
            engine.delete_resource(rid).await.unwrap();
            engine.create_resource(rid, None, None, 1, None).await.unwrap();
            engine.confirm_booking(booking, rid, moved, None).await.unwrap();
        },
    )
    .await;
    assert_eq!(recreated.get_bookings(rid, &[]).await.unwrap().len(), 1);
}

/// Nothing stops a client from giving a booking the id of its own resource, so the merge must not
/// take one for the other.
#[test]
fn a_booking_named_like_its_resource_is_kept() {
    let id = Ulid::new();
    let booking = Event::BookingConfirmed { id, resource_id: id, span: Span::new(H, 2 * H), label: None };

    let merged = merge_recorded(vec![created(id, 1)], vec![booking.clone()]);

    assert_eq!(merged, vec![created(id, 1), booking]);
}

#[test]
fn the_merged_log_opens_as_one() {
    let (rid, gone) = (Ulid::new(), Ulid::new());
    let merged = merge_recorded(
        vec![created(rid, 1), created(gone, 1)],
        vec![Event::ResourceDeleted { id: gone }, Event::ResourceDeleted { id: Ulid::new() }],
    );
    assert_eq!(merged, vec![created(rid, 1)], "nothing of a deleted resource is written");

    let path = test_wal_path("compact_merged_opens.wal");
    Wal::open(&path).unwrap().compact(&merged).unwrap();
    assert_eq!(Wal::replay(&path).unwrap(), merged);
}
