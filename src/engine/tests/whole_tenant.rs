//! TEST-02: random command sequences against a whole tenant, compared after every step with a
//! reference model that is too simple to be wrong in the same way as the engine.
//!
//! The model keeps no log, no locks and no index, and answers every question by looking at each tick
//! of a short timeline. A step holds one command, or a few sent at the same moment. For those the
//! engine must have behaved as if they had run one after the other, in some order.
//!
//! `PROPTEST_CASES` scales the run, for example to 20,000 for a soak.

use std::collections::{BTreeMap, BTreeSet};

use futures::future::join_all;
use proptest::prelude::*;

use super::helpers::*;
use crate::clock::TestClock;
use crate::engine::*;
use crate::wal::NoFsync;

const TICK: Ms = 1_000;
/// Every span lies in `0..HORIZON` ticks, and a buffer reaches at most `MAX_BUFFER` ticks past it.
const HORIZON: i64 = 16;
const MAX_BUFFER: i64 = 3;
/// How long a write to the disk takes, and within what time the commands of one step start, both on the
/// runtime's paused clock. A flush of no length would leave no room for anything to happen meanwhile.
const FLUSH_MS: u64 = 3;
const STEP_MS: u64 = 10;
/// The time everybody wants.
const POPULAR: Span = Span { start: 7 * TICK, end: 9 * TICK };
const MAX_TTL: Ms = 6 * TICK;
const RETENTION: Ms = 2 * TICK;
const RESOURCES: u128 = 3;
const IDS: u128 = 12;

type Row = (Ulid, Option<Ulid>, u32, Option<Ms>);

#[derive(Debug, Clone)]
enum Command {
    Create(Vec<Row>),
    Update { id: Ulid, name: Option<Option<String>>, capacity: Option<u32>, buffer: Option<Option<Ms>> },
    Delete(Ulid),
    AddRules(Vec<RuleRow>),
    UpdateRule { id: Ulid, span: Span, blocking: bool },
    RemoveRule(Ulid),
    /// The last field is how long the hold asks to live.
    Hold(Vec<(Ulid, Ulid, Span, Ms)>),
    Release(Ulid),
    Commit(Vec<(Ulid, Ulid)>),
    Book(Vec<(Ulid, Ulid, Span)>),
    Cancel(Ulid),
    /// The log compaction the background task runs.
    Compact,
    /// The reaper's pass over holds that have run out.
    Sweep,
    /// Forget what is long past, as the background task does before it compacts. The engine always goes
    /// through all resources; the model takes them one by one, see `parts`.
    CollectGarbage(Vec<Ulid>),
    MoveClock(Ms),
    Restart,
}

#[derive(Debug, Clone)]
struct Sent {
    /// How many milliseconds into the step, of the runtime's paused clock.
    after_ms: u64,
    /// Whether `aim` picks the ids. Drawn blindly, nearly every one names something that is not there.
    aimed: bool,
    command: Command,
}

/// Commands sent at the same moment.
type Step = Vec<Sent>;

/// Says nothing of itself, because `aim` changes what is really sent. A failure lists that.
#[derive(Clone)]
struct Sequence(Vec<Step>);

impl std::fmt::Debug for Sequence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the {} steps listed above", self.0.len())
    }
}

/// With short names, because a failure is only useful if it can be read.
fn readable(value: &impl std::fmt::Debug) -> String {
    let resources = resources().enumerate().map(|(n, id)| (id, format!("r{n}")));
    let others = ids().skip(1).zip('a'..).map(|(id, letter)| (id, letter.to_string()));
    resources.chain(others).fold(format!("{value:?}"), |text, (id, name)| text.replace(&format!("{id:?}"), &name))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    NotFound,
    AlreadyExists,
    Full,
    Closed,
    NotCoveredByParent,
    HoldExpired,
    Cycle,
    HasChildren,
    Limit,
}

impl From<EngineError> for Refusal {
    fn from(error: EngineError) -> Self {
        match error {
            EngineError::NotFound(_) => Self::NotFound,
            EngineError::AlreadyExists(_) => Self::AlreadyExists,
            EngineError::Conflict(_) | EngineError::CapacityExceeded(_) => Self::Full,
            EngineError::ClosedBySchedule { .. } => Self::Closed,
            EngineError::NotCoveredByParent { .. } => Self::NotCoveredByParent,
            EngineError::HoldExpired(_) => Self::HoldExpired,
            EngineError::CycleDetected(_) => Self::Cycle,
            EngineError::HasChildren(_) => Self::HasChildren,
            EngineError::LimitExceeded(_) => Self::Limit,
            EngineError::WalError(e) => panic!("the log failed: {e}"),
        }
    }
}

// ── The reference model ──────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
struct Entry {
    span: Span,
    kind: IntervalKind,
}

#[derive(Debug, Clone, PartialEq)]
struct Resource {
    parent: Option<Ulid>,
    name: Option<String>,
    capacity: u32,
    buffer: Option<Ms>,
    entries: BTreeMap<Ulid, Entry>,
}

impl Resource {
    fn rule_covers(&self, instant: Ms, kind: &IntervalKind) -> bool {
        self.entries.values().any(|e| e.kind == *kind && e.span.contains_instant(instant))
    }

    fn footprint(&self, span: Span) -> Span {
        Span::new(span.start, span.end + self.buffer.unwrap_or(0))
    }

    /// How many bookings and live holds occupy an instant, turnaround included.
    fn load(&self, instant: Ms, now: Ms) -> usize {
        let counts = |kind: &IntervalKind| match kind {
            IntervalKind::Booking { .. } => true,
            IntervalKind::Hold { expires_at } => *expires_at > now,
            _ => false,
        };
        self.entries.values().filter(|e| counts(&e.kind) && self.footprint(e.span).contains_instant(instant)).count()
    }

    fn overfull(&self, span: Span, now: Ms) -> bool {
        ticks(self.footprint(span)).any(|t| self.load(t, now) > self.capacity as usize)
    }
}

type World = BTreeMap<Ulid, Resource>;

#[derive(Debug, Clone)]
struct Model {
    now: Ms,
    world: World,
}

fn ticks(span: Span) -> impl Iterator<Item = Ms> {
    (span.start..span.end).step_by(TICK as usize)
}

fn booking() -> IntervalKind {
    IntervalKind::Booking { label: None }
}

fn rule_kind(blocking: bool) -> IntervalKind {
    if blocking { IntervalKind::Blocking } else { IntervalKind::NonBlocking }
}

/// The refusals in `reasons` that hold.
fn those(reasons: impl IntoIterator<Item = (bool, Refusal)>) -> Vec<Refusal> {
    reasons.into_iter().filter(|(holds, _)| *holds).map(|(_, reason)| reason).collect()
}

fn repeats(ids: impl IntoIterator<Item = Ulid>) -> bool {
    let mut seen = BTreeSet::new();
    !ids.into_iter().all(|id| seen.insert(id))
}

impl Model {
    /// The resource and its ancestors, nearest first.
    fn chain(&self, id: Ulid) -> Vec<&Resource> {
        std::iter::successors(self.world.get(&id), |r| self.world.get(&r.parent?)).collect()
    }

    /// The opening hours that count: the resource's own, or else those of the nearest ancestor with any.
    fn schedule(&self, id: Ulid) -> Option<&Resource> {
        self.chain(id).into_iter().find(|r| r.entries.values().any(|e| e.kind == IntervalKind::NonBlocking))
    }

    fn closed(&self, id: Ulid, instant: Ms) -> bool {
        self.chain(id).iter().any(|r| r.rule_covers(instant, &IntervalKind::Blocking))
            || self.schedule(id).is_some_and(|r| !r.rule_covers(instant, &IntervalKind::NonBlocking))
    }

    fn free(&self, id: Ulid, instant: Ms) -> bool {
        self.schedule(id).is_some()
            && !self.closed(id, instant)
            && self.world.get(&id).is_some_and(|r| r.load(instant, self.now) < r.capacity as usize)
    }

    fn find(&self, id: Ulid) -> Option<(Ulid, &Entry)> {
        self.world.iter().find_map(|(resource, r)| Some((*resource, r.entries.get(&id)?)))
    }

    fn insert(&mut self, id: Ulid, resource: Ulid, entry: Entry) {
        if let Some(r) = self.world.get_mut(&resource) {
            r.entries.insert(id, entry);
        }
    }

    fn remove(&mut self, id: Ulid) {
        self.world.values_mut().for_each(|r| drop(r.entries.remove(&id)));
    }

    fn remove_if(&mut self, id: Ulid, is_kind: fn(&IntervalKind) -> bool) -> Vec<Refusal> {
        let found = self.find(id).is_some_and(|(_, entry)| is_kind(&entry.kind));
        if found {
            self.remove(id);
        }
        those([(!found, Refusal::NotFound)])
    }

    /// Opening hours must lie inside what the parent has free (AVAIL-09).
    fn uncovered(&self, resource: Ulid, span: Span, blocking: bool) -> bool {
        let parent = self.world.get(&resource).and_then(|r| r.parent);
        !blocking && parent.is_some_and(|parent| !ticks(span).all(|t| self.free(parent, t)))
    }

    /// Carry out a command, or leave everything as it is and return every reason to refuse it. The
    /// engine reports the first one it meets, and which that is, is not part of the contract.
    fn apply(&mut self, command: &Command) -> Vec<Refusal> {
        match command {
            Command::Create(rows) => self.create(rows),
            Command::Update { id, name, capacity, buffer } => {
                let refusals = those([
                    (!self.world.contains_key(id), Refusal::NotFound),
                    (*capacity == Some(0), Refusal::Limit),
                ]);
                if refusals.is_empty() && let Some(r) = self.world.get_mut(id) {
                    r.name = name.clone().unwrap_or(r.name.clone());
                    r.capacity = capacity.unwrap_or(r.capacity);
                    r.buffer = buffer.unwrap_or(r.buffer);
                }
                refusals
            }
            Command::Delete(id) => {
                let refusals = those([
                    (!self.world.contains_key(id), Refusal::NotFound),
                    (self.world.values().any(|r| r.parent == Some(*id)), Refusal::HasChildren),
                ]);
                if refusals.is_empty() {
                    self.world.remove(id);
                }
                refusals
            }
            Command::AddRules(rules) => self.add_rules(rules),
            Command::UpdateRule { id, span, blocking } => {
                let found = self.find(*id).map(|(resource, entry)| (resource, is_rule(&entry.kind)));
                let refusals = those([
                    (!matches!(found, Some((_, true))), Refusal::NotFound),
                    (found.is_some_and(|(r, _)| self.uncovered(r, *span, *blocking)), Refusal::NotCoveredByParent),
                ]);
                if refusals.is_empty() && let Some((resource, _)) = found {
                    self.insert(*id, resource, Entry { span: *span, kind: rule_kind(*blocking) });
                }
                refusals
            }
            Command::RemoveRule(id) => self.remove_if(*id, is_rule),
            Command::Release(id) => self.remove_if(*id, is_hold),
            Command::Cancel(id) => self.remove_if(*id, is_booking),
            Command::Hold(holds) => {
                let kind = |ttl: &Ms| IntervalKind::Hold { expires_at: self.now + (*ttl).min(MAX_TTL) };
                self.allocate(holds.iter().map(|(id, resource, span, ttl)| (*id, *resource, *span, kind(ttl))).collect())
            }
            Command::Book(bookings) => {
                self.allocate(bookings.iter().map(|(id, resource, span)| (*id, *resource, *span, booking())).collect())
            }
            Command::Commit(commits) => self.commit(commits),
            // Neither may change anything a client can see.
            Command::Compact | Command::Restart => Vec::new(),
            Command::Sweep => {
                let now = self.now;
                let ran_out = |e: &Entry| matches!(e.kind, IntervalKind::Hold { expires_at } if expires_at <= now);
                self.world.values_mut().for_each(|r| r.entries.retain(|_, e| !ran_out(e)));
                Vec::new()
            }
            Command::CollectGarbage(resources) => {
                self.collect_garbage(resources);
                Vec::new()
            }
            Command::MoveClock(by) => {
                self.now = (self.now + by).max(0);
                Vec::new()
            }
        }
    }

    fn create(&mut self, rows: &[Row]) -> Vec<Refusal> {
        let mut after = self.clone();
        let mut refusals = Vec::new();
        for (id, parent, capacity, buffer) in rows {
            refusals.extend(those([
                (after.world.contains_key(id), Refusal::AlreadyExists),
                (*parent == Some(*id), Refusal::Cycle),
                (parent.is_some_and(|p| !after.world.contains_key(&p)), Refusal::NotFound),
                (*capacity == 0, Refusal::Limit),
            ]));
            let (parent, name, capacity, buffer) = (*parent, None, *capacity, *buffer);
            after.world.insert(*id, Resource { parent, name, capacity, buffer, entries: BTreeMap::new() });
        }
        if refusals.is_empty() {
            *self = after;
        }
        refusals
    }

    /// How many of these rules are written together. An opening rule that relies on what an earlier one
    /// changed on an ancestor waits until that is written, so other commands can come in between.
    fn written_together(&self, rules: &[RuleRow]) -> usize {
        let relies_on_earlier = |n: &usize| {
            let (_, resource, _, blocking) = rules[*n];
            let parent = |id: &Ulid| self.world.get(id)?.parent;
            let mut ancestors = std::iter::successors(parent(&resource), parent);
            !blocking && ancestors.any(|a| rules[..*n].iter().any(|(_, changed, ..)| *changed == a))
        };
        (1..rules.len()).find(relies_on_earlier).unwrap_or(rules.len())
    }

    /// Adds the rules that are written together, or none of them. `rest` has the others.
    fn add_rules(&mut self, rules: &[RuleRow]) -> Vec<Refusal> {
        let together = &rules[..self.written_together(rules)];
        let refusals = those([
            (repeats(rules.iter().map(|(id, ..)| *id)), Refusal::AlreadyExists),
            (rules.iter().any(|(_, resource, ..)| !self.world.contains_key(resource)), Refusal::NotFound),
            (together.iter().any(|(id, ..)| self.find(*id).is_some()), Refusal::AlreadyExists),
            (together.iter().any(|(_, resource, span, blocking)| self.uncovered(*resource, *span, *blocking)), Refusal::NotCoveredByParent),
        ]);
        if refusals.is_empty() {
            for (id, resource, span, blocking) in together {
                self.insert(*id, *resource, Entry { span: *span, kind: rule_kind(*blocking) });
            }
        }
        refusals
    }

    /// What is left of a command that is written in steps, once its first step is done.
    fn rest(&self, command: &Command) -> Option<Command> {
        let Command::AddRules(rules) = command else { return None };
        let rest = &rules[self.written_together(rules)..];
        (!rest.is_empty()).then(|| Command::AddRules(rest.to_vec()))
    }

    fn allocate(&mut self, wanted: Vec<(Ulid, Ulid, Span, IntervalKind)>) -> Vec<Refusal> {
        let mut with_all = self.clone();
        for (id, resource, span, _) in &wanted {
            with_all.insert(*id, *resource, Entry { span: *span, kind: booking() });
        }
        let on = |resource: &Ulid| with_all.world.get(resource);
        let refusals = those([
            (repeats(wanted.iter().map(|(id, ..)| *id)), Refusal::AlreadyExists),
            (wanted.iter().any(|(id, ..)| self.find(*id).is_some()), Refusal::AlreadyExists),
            (wanted.iter().any(|(_, resource, ..)| on(resource).is_none()), Refusal::NotFound),
            (wanted.iter().any(|(_, resource, span, _)| ticks(*span).any(|t| self.closed(*resource, t))), Refusal::Closed),
            (
                wanted.iter().any(|(_, resource, span, _)| on(resource).is_some_and(|r| r.overfull(*span, self.now))),
                Refusal::Full,
            ),
        ]);
        if refusals.is_empty() {
            for (id, resource, span, kind) in wanted {
                self.insert(id, resource, Entry { span, kind });
            }
        }
        refusals
    }

    fn commit(&mut self, commits: &[(Ulid, Ulid)]) -> Vec<Refusal> {
        let holds: Vec<Option<(Ulid, Entry)>> = commits
            .iter()
            .map(|(hold, _)| self.find(*hold).filter(|(_, e)| is_hold(&e.kind)).map(|(r, e)| (r, e.clone())))
            .collect();
        let found = || holds.iter().flatten();
        let refusals = those([
            (repeats(commits.iter().map(|(hold, _)| *hold)), Refusal::AlreadyExists),
            (repeats(commits.iter().map(|(_, booking)| *booking)), Refusal::AlreadyExists),
            (commits.iter().any(|(_, booking)| self.find(*booking).is_some()), Refusal::AlreadyExists),
            (holds.contains(&None), Refusal::NotFound),
            (
                found().any(|(_, e)| matches!(e.kind, IntervalKind::Hold { expires_at } if expires_at <= self.now)),
                Refusal::HoldExpired,
            ),
            // Only after the clock stepped back: it revives a hold whose span was sold meanwhile.
            (found().any(|(resource, e)| self.world[resource].overfull(e.span, self.now)), Refusal::Full),
        ]);
        if refusals.is_empty() {
            for ((hold, id), (resource, entry)) in commits.iter().zip(holds.into_iter().flatten()) {
                self.remove(*hold);
                self.insert(*id, resource, Entry { span: entry.span, kind: booking() });
            }
        }
        refusals
    }

    fn collect_garbage(&mut self, resources: &[Ulid]) {
        let cutoff = self.now - RETENTION;
        for (_, r) in self.world.iter_mut().filter(|(id, _)| resources.contains(id)) {
            let over = |e: &Entry| match e.kind {
                IntervalKind::Booking { .. } => true,
                IntervalKind::Hold { expires_at } => expires_at <= self.now,
                _ => false,
            } && e.span.end + r.buffer.unwrap_or(0) < cutoff;
            r.entries.retain(|_, e| !over(e));
        }
    }

    /// The runs of ticks in a window where `is_free` says so.
    fn runs(window: Span, is_free: impl Fn(Ms) -> bool) -> Vec<Span> {
        let free: Vec<Span> = ticks(window).filter(|t| is_free(*t)).map(|t| Span::new(t, t + TICK)).collect();
        merge_overlapping(&free)
    }
}

fn is_rule(kind: &IntervalKind) -> bool {
    matches!(kind, IntervalKind::NonBlocking | IntervalKind::Blocking)
}

fn is_hold(kind: &IntervalKind) -> bool {
    matches!(kind, IntervalKind::Hold { .. })
}

fn is_booking(kind: &IntervalKind) -> bool {
    matches!(kind, IntervalKind::Booking { .. })
}

// ── The engine under test ────────────────────────────────────────

struct Tenant {
    path: PathBuf,
    clock: Arc<TestClock>,
    engine: Engine,
}

impl Tenant {
    fn open(path: PathBuf, clock: Arc<TestClock>) -> Self {
        let engine = Engine::with_clock(path.clone(), Arc::new(NotifyHub::new()), clock.clone())
            .expect("the log opens")
            .with_max_hold_ttl(MAX_TTL);
        engine.wal_faults.delay_ms.store(FLUSH_MS, std::sync::atomic::Ordering::Relaxed);
        Self { path, clock, engine }
    }

    fn restart(self) -> Self {
        let Self { path, clock, engine } = self;
        drop(engine);
        Self::open(path, clock)
    }

    async fn run(&self, command: &Command) -> Result<(), EngineError> {
        let engine = &self.engine;
        let now = engine.now_ms();
        match command.clone() {
            Command::Create(rows) => match rows[..] {
                [(id, parent, capacity, buffer)] => engine.create_resource(id, parent, None, capacity, buffer).await,
                _ => {
                    let rows = rows.into_iter().map(|(id, parent, capacity, buffer)| (id, parent, None, capacity, buffer));
                    engine.batch_create_resources(rows.collect()).await
                }
            },
            Command::Update { id, name, capacity, buffer } => engine.update_resource(id, name, capacity, buffer).await,
            Command::Delete(id) => engine.delete_resource(id).await,
            Command::AddRules(rules) => match rules[..] {
                [(id, resource, span, blocking)] => engine.add_rule(id, resource, span, blocking).await,
                _ => engine.batch_add_rules(rules).await,
            },
            Command::UpdateRule { id, span, blocking } => engine.update_rule(id, span, blocking).await.map(drop),
            Command::RemoveRule(id) => engine.remove_rule(id).await.map(drop),
            Command::Hold(holds) => match holds[..] {
                [(id, resource, span, ttl)] => engine.place_hold(id, resource, span, now + ttl).await,
                _ => {
                    let holds = holds.into_iter().map(|(id, resource, span, ttl)| (id, resource, span, now + ttl));
                    engine.batch_place_holds(holds.collect()).await
                }
            },
            Command::Release(id) => engine.release_hold(id).await.map(drop),
            Command::Commit(commits) => match commits[..] {
                [(hold, booking)] => engine.commit_hold(hold, booking, None).await,
                _ => engine.commit_holds(commits.into_iter().map(|(hold, booking)| (hold, booking, None)).collect()).await,
            },
            Command::Book(bookings) => match bookings[..] {
                [(id, resource, span)] => engine.confirm_booking(id, resource, span, None).await,
                _ => {
                    let bookings = bookings.into_iter().map(|(id, resource, span)| (id, resource, span, None));
                    engine.batch_confirm_bookings(bookings.collect()).await
                }
            },
            Command::Cancel(id) => engine.cancel_booking(id).await.map(drop),
            Command::Compact => engine.compact_wal().await,
            Command::Sweep => {
                for (id, _) in engine.collect_expired_holds(now) {
                    engine.expire_hold(id).await?;
                }
                Ok(())
            }
            Command::CollectGarbage(_) => engine.gc_past_intervals(now, RETENTION).await.map(drop),
            Command::MoveClock(by) => {
                self.clock.set((now + by).max(0));
                Ok(())
            }
            Command::Restart => unreachable!("the driver restarts the tenant"),
        }
    }

    /// Everything the engine shows, read the way a client reads it.
    async fn world(&self) -> Result<World, TestCaseError> {
        let mut world = World::new();
        for info in self.engine.list_resources().await {
            let rules = self.engine.get_rules(info.id).await.expect("rules are readable");
            let holds = self.engine.get_holds(info.id, &[]).await.expect("holds are readable");
            let bookings = self.engine.get_bookings(info.id, &[]).await.expect("bookings are readable");
            let shown = rules
                .into_iter()
                .map(|r| (r.id, r.start, r.end, rule_kind(r.blocking)))
                .chain(holds.into_iter().map(|h| (h.id, h.start, h.end, IntervalKind::Hold { expires_at: h.expires_at })))
                .chain(bookings.into_iter().map(|b| (b.id, b.start, b.end, IntervalKind::Booking { label: b.label })));
            let mut entries = BTreeMap::new();
            for (id, start, end, kind) in shown {
                let twice = entries.insert(id, Entry { span: Span::new(start, end), kind });
                prop_assert!(twice.is_none(), "{id} is on {} twice", info.id);
            }
            let (parent, name, capacity, buffer) = (info.parent_id, info.name, info.capacity, info.buffer_after);
            world.insert(info.id, Resource { parent, name, capacity, buffer, entries });
        }
        Ok(world)
    }

    async fn check(&self, model: &Model) -> Result<(), TestCaseError> {
        prop_assert_eq!(&self.world().await?, &model.world);
        for id in ids() {
            let knows = self.engine.get_resource_for_entity(&id);
            prop_assert_eq!(knows, model.find(id).map(|(resource, _)| resource), "where the engine thinks {} is", id);
        }
        let everything = Span::new(0, (HORIZON + MAX_BUFFER) * TICK);
        let resources: Vec<Ulid> = resources().collect();
        for window in [everything, Span::new(5 * TICK, 9 * TICK)] {
            for id in &resources {
                let shown = self.engine.compute_availability(*id, window.start, window.end, None).await;
                let free = Model::runs(window, |t| model.free(*id, t));
                prop_assert_eq!(shown.expect("availability is readable"), free, "availability of {} in {:?}", id, window);
            }
            let shown = self.engine.compute_multi_availability(&resources, window.start, window.end, 2, None).await;
            let free = Model::runs(window, |t| resources.iter().filter(|id| model.free(**id, t)).count() >= 2);
            prop_assert_eq!(shown.expect("availability is readable"), free, "two free at once in {:?}", window);
        }
        Ok(())
    }
}

/// INV-01, asked of the engine's own answers and without the model's verdicts: no write may push an
/// instant past capacity. An instant can already be past it when the capacity was lowered or the
/// clock stepped back, and then no write may add to it.
fn nothing_oversold(before: &World, after: &World, now: Ms) -> Result<(), TestCaseError> {
    for (id, r) in after {
        for t in ticks(Span::new(0, (HORIZON + MAX_BUFFER) * TICK)) {
            let (load, was) = (r.load(t, now), before.get(id).map_or(0, |r| r.load(t, now)));
            prop_assert!(load <= was.max(r.capacity as usize), "{} at {}: {} on capacity {}", id, t, load, r.capacity);
        }
    }
    Ok(())
}

/// A collection passes over the resources one at a time, in any order, so other commands can come in
/// between. It takes only what is long past, so nobody can be misled by half of one.
fn parts(command: &Command) -> Vec<Command> {
    match command {
        Command::CollectGarbage(resources) => resources.iter().map(|id| Command::CollectGarbage(vec![*id])).collect(),
        other => vec![other.clone()],
    }
}

/// The model after these commands, if running them in some order gives each the outcome the engine
/// gave and ends in what the engine now shows.
fn explain(model: &Model, commands: &[(Command, Option<Refusal>)], shown: &World) -> Option<Model> {
    if commands.is_empty() {
        return (model.world == *shown).then(|| model.clone());
    }
    (0..commands.len()).find_map(|next| {
        let mut model = model.clone();
        let mut left = commands.to_vec();
        let (command, outcome) = left.remove(next);
        let rest = model.rest(&command);
        let reasons = model.apply(&command);
        let as_seen = match rest {
            Some(rest) if reasons.is_empty() => {
                left.push((rest, outcome));
                true
            }
            _ => outcome.map_or(reasons.is_empty(), |refusal| reasons.contains(&refusal)),
        };
        if as_seen { explain(&model, &left, shown) } else { None }
    })
}

/// The same command, about things that fit it: a commit names holds, a booking a free id and a resource
/// that exists. Ids in one command differ. Where nothing fits, the ids stay as they were drawn.
fn aim(model: &Model, command: &Command) -> Command {
    fn pick(fitting: impl Iterator<Item = Ulid>, drawn: Ulid) -> Ulid {
        let fitting: Vec<Ulid> = fitting.collect();
        fitting.get(drawn.random() as usize % fitting.len().max(1)).copied().unwrap_or(drawn)
    }
    let mut used = BTreeSet::new();
    let mut id = |drawn: Ulid, fits: fn(Option<&IntervalKind>) -> bool| {
        let fitting = ids().filter(|id| !used.contains(id) && fits(model.find(*id).map(|(_, entry)| &entry.kind)));
        let picked = pick(fitting, drawn);
        used.insert(picked);
        picked
    };
    let resource = |drawn| pick(model.world.keys().copied(), drawn);
    let free = |kind: Option<&IntervalKind>| kind.is_none();
    let rule = |kind: Option<&IntervalKind>| kind.is_some_and(is_rule);
    let hold = |kind: Option<&IntervalKind>| kind.is_some_and(is_hold);
    let booking = |kind: Option<&IntervalKind>| kind.is_some_and(is_booking);

    match command.clone() {
        Command::Create(rows) => {
            let missing = |drawn| pick(resources().filter(|id| !model.world.contains_key(id)), drawn);
            let row = |(id, parent, capacity, buffer): Row| (missing(id), parent.map(resource), capacity, buffer);
            Command::Create(rows.into_iter().map(row).collect())
        }
        Command::Update { id, name, capacity, buffer } => Command::Update { id: resource(id), name, capacity, buffer },
        Command::Delete(id) => Command::Delete(resource(id)),
        Command::AddRules(rules) => {
            Command::AddRules(rules.into_iter().map(|(new, on, span, blocking)| (id(new, free), resource(on), span, blocking)).collect())
        }
        Command::UpdateRule { id: old, span, blocking } => Command::UpdateRule { id: id(old, rule), span, blocking },
        Command::RemoveRule(old) => Command::RemoveRule(id(old, rule)),
        Command::Hold(holds) => {
            Command::Hold(holds.into_iter().map(|(new, on, span, ttl)| (id(new, free), resource(on), span, ttl)).collect())
        }
        Command::Release(old) => Command::Release(id(old, hold)),
        Command::Commit(commits) => {
            let holds = model.world.values().flat_map(|r| r.entries.values()).filter(|e| is_hold(&e.kind)).count();
            let fitting = commits.into_iter().take(holds.max(1));
            Command::Commit(fitting.map(|(old, new)| (id(old, hold), id(new, free))).collect())
        }
        Command::Book(bookings) => {
            Command::Book(bookings.into_iter().map(|(new, on, span)| (id(new, free), resource(on), span)).collect())
        }
        Command::Cancel(old) => Command::Cancel(id(old, booking)),
        other => other,
    }
}

/// Runs the steps on a tenant and on the model, and writes what was sent to `sent`.
async fn agree(Sequence(steps): Sequence, sent: &mut String) -> Result<(), TestCaseError> {
    let path = test_wal_path(&format!("whole_tenant_{}.wal", Ulid::new()));
    let start = 4 * TICK;
    let mut tenant = Tenant::open(path.clone(), Arc::new(TestClock::new(start)));
    let mut model = Model { now: start, world: World::new() };

    for step in steps.into_iter().chain([vec![alone(Command::Restart)]]) {
        let commands: Vec<Command> =
            step.iter().map(|s| if s.aimed { aim(&model, &s.command) } else { s.command.clone() }).collect();
        *sent += &format!("\n    {}", readable(&commands));
        let outcomes: Vec<Option<Refusal>> = if let [Command::Restart] = commands[..] {
            tenant = tenant.restart();
            vec![None]
        } else {
            let outcomes = join_all(step.iter().zip(&commands).map(async |(s, command)| {
                tokio::time::sleep(std::time::Duration::from_millis(s.after_ms)).await;
                tenant.run(command).await
            }));
            outcomes.await.into_iter().map(|outcome| outcome.err().map(Refusal::from)).collect()
        };

        let shown = tenant.world().await?;
        let seen: Vec<(Command, Option<Refusal>)> =
            commands.iter().zip(&outcomes).flat_map(|(c, outcome)| parts(c).into_iter().map(|part| (part, *outcome))).collect();
        let Some(after) = explain(&model, &seen, &shown) else {
            let mut expected = model.clone();
            let reasons: Vec<_> = commands.iter().map(|command| expected.apply(command)).collect();
            return Err(TestCaseError::fail(format!(
                "no order of the last commands explains the engine\nbefore:         {}\n\
                 engine refused: {outcomes:?}\nmodel refuses:  {reasons:?}\nengine shows:   {}\nmodel shows:    {}",
                readable(&model),
                readable(&shown),
                readable(&expected.world),
            )));
        };
        let writes_only = !commands.iter().any(|c| matches!(c, Command::Update { .. } | Command::MoveClock(_) | Command::Restart));
        if writes_only {
            nothing_oversold(&model.world, &shown, after.now)?;
        }
        model = after;
        tenant.check(&model).await?;
    }
    let _ = std::fs::remove_file(path);
    Ok(())
}

// ── Sequences ────────────────────────────────────────────────────

fn resources() -> impl Iterator<Item = Ulid> {
    (0..RESOURCES).map(|n| Ulid::from_parts(1, n))
}

/// The ids that rules, holds and bookings share. The first is also a resource's, which nothing forbids.
fn ids() -> impl Iterator<Item = Ulid> {
    resources().take(1).chain((1..IDS).map(|n| Ulid::from_parts(2, n)))
}

fn resource() -> impl Strategy<Value = Ulid> {
    prop::sample::select(resources().collect::<Vec<_>>())
}

fn id() -> impl Strategy<Value = Ulid> {
    prop::sample::select(ids().collect::<Vec<_>>())
}

fn span(longest: i64) -> impl Strategy<Value = Span> {
    (0..HORIZON, 1..=longest).prop_map(|(start, length)| Span::new(start * TICK, (start + length).min(HORIZON) * TICK))
}

fn rule_span() -> impl Strategy<Value = Span> {
    prop_oneof![Just(Span::new(0, HORIZON * TICK)), span(HORIZON)]
}

fn buffer() -> impl Strategy<Value = Option<Ms>> {
    prop::option::of((0..=MAX_BUFFER).prop_map(|ticks| ticks * TICK))
}

fn three<T: std::fmt::Debug>(one: impl Strategy<Value = T>) -> impl Strategy<Value = Vec<T>> {
    prop::collection::vec(one, 3)
}

/// Mostly one, because the paths for one and for several differ.
fn a_few<T: std::fmt::Debug>(one: impl Strategy<Value = T>) -> impl Strategy<Value = Vec<T>> {
    (prop::collection::vec(one, 1..=3), prop::bool::weighted(0.6)).prop_map(|(mut some, only_one)| {
        some.truncate(if only_one { 1 } else { 3 });
        some
    })
}

/// Where and when each member of a batch goes. One time is popular, and a batch often goes to one
/// resource, or to one time as well, as for three seats at one table: that is what fills a capacity.
fn places() -> impl Strategy<Value = Vec<(Ulid, Span)>> {
    (a_few((resource(), prop_oneof![Just(POPULAR), span(4)])), 0..3u8).prop_map(|(mut places, alike)| {
        let (first_resource, first_span) = places[0];
        for (resource, span) in &mut places {
            *resource = if alike > 0 { first_resource } else { *resource };
            *span = if alike > 1 { first_span } else { *span };
        }
        places
    })
}

/// What clients send, and the background tasks that change the log beside them.
fn concurrent_command() -> impl Strategy<Value = Command> {
    let row = || (resource(), prop::option::of(resource()), 0u32..4, buffer());
    prop_oneof![
        2 => a_few(row()).prop_map(Command::Create),
        2 => (
            resource(),
            prop::option::of(prop::option::of("[a-c]")),
            prop::option::of(0u32..4),
            prop::option::of(buffer()),
        )
            .prop_map(|(id, name, capacity, buffer)| Command::Update { id, name, capacity, buffer }),
        2 => resource().prop_map(Command::Delete),
        4 => a_few((id(), resource(), rule_span(), prop::bool::weighted(0.3))).prop_map(Command::AddRules),
        2 => (id(), rule_span(), any::<bool>()).prop_map(|(id, span, blocking)| Command::UpdateRule { id, span, blocking }),
        2 => id().prop_map(Command::RemoveRule),
        6 => (places(), three(id()), three(0..=MAX_TTL / TICK + 2)).prop_map(|(places, ids, ttls)| {
            let holds = places.into_iter().zip(ids).zip(ttls);
            Command::Hold(holds.map(|(((resource, span), id), ttl)| (id, resource, span, ttl * TICK)).collect())
        }),
        2 => id().prop_map(Command::Release),
        6 => a_few((id(), id())).prop_map(Command::Commit),
        4 => (places(), three(id())).prop_map(|(places, ids)| {
            Command::Book(places.into_iter().zip(ids).map(|((resource, span), id)| (id, resource, span)).collect())
        }),
        2 => id().prop_map(Command::Cancel),
        2 => Just(Command::Compact),
        1 => Just(Command::CollectGarbage(resources().collect())),
    ]
}

fn alone(command: Command) -> Sent {
    Sent { after_ms: 0, aimed: false, command }
}

fn step() -> impl Strategy<Value = Step> {
    let sent = |within_ms, command| {
        (0..within_ms, prop::bool::weighted(0.9), command)
            .prop_map(|(after_ms, aimed, command)| Sent { after_ms, aimed, command })
    };
    let one = prop_oneof![
        8 => concurrent_command(),
        2 => (-6i64..=8).prop_map(|ticks| Command::MoveClock(ticks * TICK)),
        1 => Just(Command::Sweep),
        1 => Just(Command::Restart),
    ];
    // Every other time beside a compaction, which has to carry over whatever is written meanwhile.
    let compaction = prop::option::of(sent(STEP_MS, Just(Command::Compact).boxed()));
    let several = (prop::collection::vec(sent(STEP_MS, concurrent_command().boxed()), 2..=3), compaction)
        .prop_map(|(commands, compaction)| commands.into_iter().chain(compaction).collect::<Step>());
    prop_oneof![
        2 => sent(1, one.boxed()).prop_map(|one| vec![one]),
        // Shuffled, because those that become ready together go on in the order they stand in.
        1 => several.prop_shuffle(),
    ]
}

/// Most sequences start from a tenant with something to book, or nearly every command would be refused.
/// Some start with the popular time sold to the last place, so that a lower capacity leaves it overfull.
fn sequence() -> impl Strategy<Value = Sequence> {
    let parents = (any::<bool>(), prop::option::of(0..2usize));
    let shapes = prop::collection::vec((1u32..4, buffer()), RESOURCES as usize);
    let start = (parents, shapes, any::<bool>(), prop::bool::weighted(0.3));
    let start = start.prop_map(|((second_is_child, third_under), shapes, opens, sold_out)| {
        let all: Vec<Ulid> = resources().collect();
        let places = shapes[0].0 as usize;
        let sold = sold_out.then(|| {
            let bookings = ids().skip(1).take(places).map(|id| (id, all[0], POPULAR));
            vec![alone(Command::Book(bookings.collect()))]
        });
        let parents = [None, second_is_child.then_some(all[0]), third_under.map(|n| all[n])];
        let rows = all.iter().zip(parents).zip(shapes).map(|((id, parent), (capacity, buffer))| (*id, parent, capacity, buffer));
        let hours = opens.then(|| {
            let id = ids().last().expect("there are ids");
            vec![alone(Command::AddRules(vec![(id, all[0], Span::new(0, HORIZON * TICK), false)]))]
        });
        std::iter::once(vec![alone(Command::Create(rows.collect()))]).chain(hours).chain(sold).collect::<Vec<Step>>()
    });
    (prop::option::weighted(0.9, start), prop::collection::vec(step(), 1..40))
        .prop_map(|(start, steps)| Sequence(start.into_iter().flatten().chain(steps).collect()))
}

#[test]
fn a_tenant_agrees_with_a_simple_model_whatever_happens() {
    let _no_fsync = NoFsync::on_this_thread();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap();
    proptest!(|(steps in sequence())| {
        let mut sent = String::new();
        let outcome = runtime.block_on(agree(steps, &mut sent));
        outcome.map_err(|e| TestCaseError::fail(format!("{e}\nsent, one step a line:{sent}\n")))?;
    });
}
