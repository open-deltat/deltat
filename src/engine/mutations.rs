//! The write path: create, delete, add and remove rules, place holds, and book.
//!
//! Every mutation validates against limits and parent coverage, persists to the WAL, and only
//! then applies to memory, so an fsync failure cannot leave a durable-versus-visible split.
//! Batch bookings and hold commits run under one lock so they are all-or-nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use tokio::sync::{oneshot, RwLock};
use ulid::Ulid;

use crate::limits::*;
use crate::model::*;
use crate::notify::{Ended, HoldEnd, Notice};

use super::availability::subtract_intervals;
use super::conflict::{
    check_batch_capacity, check_hold_live, check_no_conflict, check_no_conflict_excluding, check_rules_admit,
    reject_repeats, validate_buffer, validate_capacity, validate_label, validate_span,
    validate_timestamp,
};
use super::offer::{self, Refused};
use super::{Announcement, Engine, EngineError, WalCommand};

/// The rule-collection window for a write that may need to offer alternatives.
///
/// Identical to the candidate span when not offering, so the non-offering path collects exactly
/// what it collects today. Always a superset of `span`, so a candidate longer than the horizon is
/// still fully covered.
fn offer_window(span: &Span, offer_limit: usize) -> Span {
    if offer_limit == 0 {
        return *span;
    }
    let end = span
        .end
        .max(span.start.saturating_add(COUNTER_OFFER_WINDOW_MS))
        .min(MAX_VALID_TIMESTAMP_MS);
    Span::try_new(span.start, end).unwrap_or(*span)
}

/// The resources a multi-resource write touches, write-locked by `Engine::lock_resources`. Holding
/// them across check, append and apply is what makes the write all-or-nothing to every other writer.
type Locked = BTreeMap<Ulid, tokio::sync::OwnedRwLockWriteGuard<ResourceState>>;

impl Engine {
    pub async fn create_resource(
        &self,
        id: Ulid,
        parent_id: Option<Ulid>,
        name: Option<String>,
        capacity: u32,
        buffer_after: Option<Ms>,
    ) -> Result<(), EngineError> {
        self.batch_create_resources(vec![(id, parent_id, name, capacity, buffer_after)]).await
    }

    /// Create several resources under one fsync. A refused row creates none of them. Rows are judged
    /// in list order, so a row may name a parent created earlier in the same batch.
    ///
    /// They stay separate WAL records, so a crash in the middle of the write can keep the first few.
    /// That is safe: the caller was never told they exist, and a parent always precedes its children.
    pub async fn batch_create_resources(
        &self,
        resources: Vec<ResourceRow>,
    ) -> Result<(), EngineError> {
        if resources.len() > MAX_BATCH_SIZE {
            return Err(EngineError::LimitExceeded("batch too large"));
        }
        if resources.is_empty() {
            return Ok(());
        }
        // Serialize against delete (and concurrent creates): the parent-existence and
        // duplicate-id checks below are lock-free, and the WAL fsync sits between them and the
        // index update, so an unserialized delete of a parent in that window would durably
        // orphan its new child (see topology_lock).
        let _topology = self.topology_lock.lock().await;
        if self.store.resource_count() + resources.len() > MAX_RESOURCES_PER_TENANT {
            return Err(EngineError::LimitExceeded("too many resources"));
        }
        let mut earlier_rows = HashMap::new();
        for row in &resources {
            self.check_new_resource(row, &earlier_rows)?;
            earlier_rows.insert(row.0, row.1);
        }

        let events: Vec<Event> = resources
            .iter()
            .cloned()
            .map(|(id, parent_id, name, capacity, buffer_after)| Event::ResourceCreated {
                id,
                parent_id,
                name,
                capacity,
                buffer_after,
            })
            .collect();
        self.wal_append_all(events.clone()).await?;

        for ((id, parent_id, name, capacity, buffer_after), event) in resources.into_iter().zip(&events) {
            let rs = ResourceState::new(id, parent_id, name, capacity, buffer_after);
            self.store.insert_resource(id, Arc::new(RwLock::new(rs)));
            if let Some(pid) = parent_id {
                self.store.add_child(pid, id);
            }
            self.publish(id, parent_id, &Notice::of(event));
        }
        Ok(())
    }

    /// Whether a resource may be created, given the store and the rows of its batch already judged
    /// (id to parent). Call it under `topology_lock`.
    fn check_new_resource(
        &self,
        (id, parent_id, name, capacity, buffer_after): &ResourceRow,
        earlier_rows: &HashMap<Ulid, Option<Ulid>>,
    ) -> Result<(), EngineError> {
        validate_capacity(*capacity)?;
        validate_buffer(*buffer_after)?;
        if name.as_ref().is_some_and(|n| n.len() > MAX_NAME_LEN) {
            return Err(EngineError::LimitExceeded("resource name too long"));
        }
        let exists = |id: &Ulid| earlier_rows.contains_key(id) || self.store.contains_resource(id);
        if exists(id) {
            return Err(EngineError::AlreadyExists(*id));
        }
        let Some(pid) = parent_id else {
            return Ok(());
        };
        // Cheap checks before the O(depth) walk: self-cycle and parent existence.
        if pid == id {
            return Err(EngineError::CycleDetected(*id));
        }
        if !exists(pid) {
            return Err(EngineError::NotFound(*pid));
        }
        // Lock-free walk via the parent index: exact (no try_read truncation under contention) and
        // cannot deadlock against a concurrent batch (C1).
        let ancestors = std::iter::successors(Some(*pid), |above| match earlier_rows.get(above) {
            Some(parent) => *parent,
            None => self.store.get_parent(above),
        });
        if ancestors.take(MAX_HIERARCHY_DEPTH + 1).count() > MAX_HIERARCHY_DEPTH {
            return Err(EngineError::LimitExceeded("hierarchy too deep"));
        }
        Ok(())
    }

    pub async fn delete_resource(&self, id: Ulid) -> Result<(), EngineError> {
        // Serialize against create: has_children below cannot see a child whose create has
        // passed its parent check but not yet indexed itself, so without this lock the delete
        // and the create both succeed and the child is durably orphaned (see topology_lock).
        let _topology = self.topology_lock.lock().await;
        if self.store.has_children(&id) {
            return Err(EngineError::HasChildren(id));
        }
        // Held until the resource is out of the store, so that a write waiting for it finds it gone
        // (see lock_resource).
        let guard = self.lock_resource(id).await?;

        let event = Event::ResourceDeleted { id };
        self.wal_append(&event).await?;
        self.store.remove_resource(&guard);
        self.publish(id, guard.parent_id, &Notice::of(&event));
        // Deliver the deletion to current listeners above, then reclaim the channel so a
        // long-lived tenant does not leak one broadcast sender per ever-deleted resource.
        self.notify.remove(&id);
        Ok(())
    }

    /// Build the refusal, computing alternatives under the guard that just refused.
    ///
    /// Taking `&ResourceState` (which the guard derefs to) rather than the guard itself is what
    /// keeps this synchronous and lock-free: no ancestor is walked, nothing is awaited, and the
    /// acquisition count on a refused statement is identical to today's. Computing against the
    /// same guard and the same `now` that produced the refusal also means the offer cannot hand
    /// back the very span it just refused.
    #[allow(clippy::too_many_arguments)]
    fn refuse(
        &self,
        error: EngineError,
        rs: &ResourceState,
        span: &Span,
        inherited_nb: &[Span],
        inherited_blocking: &[Span],
        ancestor_has_schedule: bool,
        now: Ms,
        window_end: Ms,
        offer_limit: usize,
    ) -> Refused {
        if offer_limit == 0 || !error.is_offerable() {
            return Refused { error, offer: None };
        }
        let ctx = offer::RuleCtx {
            inherited_non_blocking: inherited_nb,
            inherited_blocking,
            ancestor_has_schedule,
        };
        let offer = offer::rank(rs, span, &ctx, now, window_end, offer_limit);
        crate::observability::record_counter_offer(error.kind(), &offer);
        Refused {
            error,
            offer: Some(Box::new(offer)),
        }
    }

    /// An entity id is claimed exactly once, across every resource.
    ///
    /// Nothing downstream catches a reuse. `check_no_conflict` skips expired holds and never
    /// runs at all for a disjoint span, `add_rule` has no conflict check, and
    /// `insert_interval` does not dedupe. A client retrying with the same id therefore used to
    /// insert a SECOND interval carrying it; removing one copy unmaps `entity_to_resource` and
    /// strands the other beyond the reach of release, commit, cancel and the reaper, where it
    /// holds a slot against `MAX_INTERVALS_PER_RESOURCE` and replays from the WAL forever.
    ///
    /// Retries are the normal behaviour of the agent clients this is built for, so this is a
    /// live path and not a theoretical one. Call it under the resource write guard so two
    /// concurrent retries on the same resource serialise against each other, and before the other
    /// checks, so a retry hears that its id is taken and not that it conflicts with itself. It cannot
    /// see a write in flight on another resource, which is what `claim_new_ids` is for.
    fn reject_reused_id(&self, id: Ulid) -> Result<(), EngineError> {
        match self.store.get_resource_for_entity(&id) {
            Some(_) => Err(EngineError::AlreadyExists(id)),
            None => Ok(()),
        }
    }

    /// Give every id these single-resource events introduce to its resource, or none of them if one is
    /// taken. Two resources have two locks, so only taking the id in one step keeps two writes that
    /// carry the same one apart.
    ///
    /// Call it after the last check and right before the append: from there only a failed log can stop
    /// the write, and that stops the tenant, so an id is never left claimed for nothing.
    pub(super) fn claim_new_ids(&self, events: &[Event]) -> Result<(), EngineError> {
        let new: Vec<(Ulid, Ulid)> = events.iter().filter_map(introduced_id).collect();
        let Some(taken) = new.iter().position(|(id, resource_id)| !self.store.claim_entity(*id, *resource_id)) else {
            return Ok(());
        };
        for (id, _) in &new[..taken] {
            self.store.unmap_entity(id);
        }
        Err(EngineError::AlreadyExists(new[taken].0))
    }

    pub async fn add_rule(
        &self,
        id: Ulid,
        resource_id: Ulid,
        span: Span,
        blocking: bool,
    ) -> Result<(), EngineError> {
        self.batch_add_rules(vec![(id, resource_id, span, blocking)]).await
    }

    /// AVAIL-09: a non-blocking rule must lie within the parent's availability, else it would open
    /// time the parent has closed. Blocking rules may close time anywhere and are exempt.
    async fn check_parent_coverage(&self, parent_id: Ulid, span: Span) -> Result<(), EngineError> {
        let parent_free = self
            .compute_availability(parent_id, span.start, span.end, None)
            .await?;
        let uncovered = subtract_intervals(&[span], &parent_free);
        if !uncovered.is_empty() {
            return Err(EngineError::NotCoveredByParent {
                rule_span: span,
                uncovered,
            });
        }
        Ok(())
    }

    /// Add several rules `(id, resource_id, span, blocking)` under one fsync. A refused rule adds none
    /// of them.
    ///
    /// The exception is a batch that opens time on a resource after changing the rules of one of its
    /// ancestors. That opening is judged against the ancestor's new rules (AVAIL-09), so everything
    /// before it is written first, as a step of its own, and stays if a later step is refused.
    pub async fn batch_add_rules(
        &self,
        rules: Vec<RuleRow>,
    ) -> Result<(), EngineError> {
        if rules.len() > MAX_BATCH_SIZE {
            return Err(EngineError::LimitExceeded("batch too large"));
        }
        reject_repeats(rules.iter().map(|(id, ..)| *id))?;
        for (_, resource_id, span, _) in &rules {
            validate_span(span)?;
            if !self.store.contains_resource(resource_id) {
                return Err(EngineError::NotFound(*resource_id));
            }
        }

        let mut step: Vec<RuleRow> = Vec::new();
        let mut changed = BTreeSet::new();
        for rule in rules {
            let (_, resource_id, _, blocking) = rule;
            let relies_on_step = !blocking
                && self
                    .recipients(resource_id, self.store.get_parent(&resource_id))
                    .iter()
                    .skip(1)
                    .any(|ancestor| changed.contains(ancestor));
            if relies_on_step {
                self.add_rules_together(std::mem::take(&mut step)).await?;
                changed.clear();
            }
            changed.insert(resource_id);
            step.push(rule);
        }
        self.add_rules_together(step).await
    }

    /// One step of `batch_add_rules`: check every rule, write all of them with one flush, then apply.
    async fn add_rules_together(&self, mut rules: Vec<RuleRow>) -> Result<(), EngineError> {
        if rules.is_empty() {
            return Ok(());
        }
        // Coverage checks BEFORE taking the write guards: check_parent_coverage locks the parent
        // (and its ancestors), and holding a child's guard across that is the ABBA half of a deadlock
        // with batch_confirm_bookings (C1). parent_id is immutable, read lock-free.
        for (_, resource_id, span, blocking) in &rules {
            if !blocking && let Some(parent_id) = self.store.get_parent(resource_id) {
                self.check_parent_coverage(parent_id, *span).await?;
            }
        }

        let mut locked = self.lock_resources(rules.iter().map(|(_, resource_id, ..)| *resource_id)).await?;
        let mut added: HashMap<Ulid, usize> = HashMap::new();
        for (id, resource_id, ..) in &rules {
            self.reject_reused_id(*id)?;
            *added.entry(*resource_id).or_default() += 1;
        }
        if locked.iter().any(|(id, guard)| guard.intervals.len() + added[id] > MAX_INTERVALS_PER_RESOURCE) {
            return Err(EngineError::LimitExceeded("too many intervals on resource"));
        }

        // A crash in the middle of the write can keep the first records and lose the rest. Closing
        // rules go first, so no opening rule is kept without the closings meant to cut into it. (A
        // lost opening can still leave a resource on its ancestor's wider hours.)
        rules.sort_by_key(|(.., blocking)| !blocking);
        let events: Vec<Event> = rules
            .into_iter()
            .map(|(id, resource_id, span, blocking)| Event::RuleAdded { id, resource_id, span, blocking })
            .collect();
        self.claim_new_ids(&events)?;
        self.wal_append_all(events.clone()).await?;
        for event in &events {
            if let Some(resource_id) = super::event_resource_id(event)
                && let Some(guard) = locked.get_mut(&resource_id)
            {
                self.store.apply_event(guard, event);
                self.publish(resource_id, guard.parent_id, &Notice::of(event));
            }
        }
        Ok(())
    }

    pub async fn remove_rule(&self, id: Ulid) -> Result<Ulid, EngineError> {
        let (resource_id, mut guard) = self.resolve_entity_write(&id).await?;
        // resolve_entity_write matches any entity kind, so without this a booking/hold id would be
        // removed as if it were a rule. The id must resolve to a rule.
        find_interval_of_kind(&guard, &id, is_rule)?;
        let event = Event::RuleRemoved { id, resource_id };
        self.persist_and_apply(resource_id, &mut guard, &event).await?;
        Ok(resource_id)
    }

    pub async fn place_hold(
        &self,
        id: Ulid,
        resource_id: Ulid,
        span: Span,
        expires_at: Ms,
    ) -> Result<(), EngineError> {
        self.place_hold_offering(id, resource_id, span, expires_at, 0)
            .await
            .map_err(EngineError::from)
    }

    /// `place_hold`, but a refusal carries up to `offer_limit` spans the caller could take instead.
    ///
    /// `offer_limit == 0` is exactly today's behaviour, which is what `place_hold` delegates with,
    /// so the offer path is additive and the kill switch is a number rather than a code path.
    pub async fn place_hold_offering(
        &self,
        id: Ulid,
        resource_id: Ulid,
        span: Span,
        expires_at: Ms,
        offer_limit: usize,
    ) -> Result<(), Refused> {
        validate_span(&span)?;
        let expires_at = self.hold_expiry(expires_at)?;
        // T-03 schedule context, collected BEFORE the write guard (holding it while awaiting
        // ancestor locks is the ABBA half of a deadlock, C1); own rules are then read under
        // the guard inside check_rules_admit.
        let parent_id = self.store.get_parent(&resource_id);
        // Widened when offering, so a refusal can enumerate alternatives from rule context that is
        // already being collected here anyway. Admission is unaffected: check_rules_admit ends in
        // subtract_intervals(&[*span], &open), so it depends only on `open` intersected with the
        // candidate, and extra rule coverage outside the candidate cannot change the verdict.
        // Always a superset of `span`, so a candidate longer than the horizon still works.
        let rule_window = offer_window(&span, offer_limit);
        let (inherited_nb, inherited_blocking, ancestor_has_schedule) = self
            .collect_inherited_rules(resource_id, parent_id, &rule_window)
            .await?;
        let guard = self.lock_resource(resource_id).await?;
        self.reject_reused_id(id)?;
        if guard.intervals.len() >= MAX_INTERVALS_PER_RESOURCE {
            return Err(EngineError::LimitExceeded("too many intervals on resource").into());
        }

        let now = self.now_ms();
        if let Err(error) =
            check_rules_admit(&guard, &span, &inherited_nb, &inherited_blocking, ancestor_has_schedule)
                .and_then(|()| check_no_conflict(&guard, &span, now))
        {
            return Err(self.refuse(
                error,
                &guard,
                &span,
                &inherited_nb,
                &inherited_blocking,
                ancestor_has_schedule,
                now,
                rule_window.end,
                offer_limit,
            ));
        }

        self.watch_hold_expiry(expires_at);
        self.persist_early_one(resource_id, guard, Event::HoldPlaced { id, resource_id, span, expires_at })
            .await?;
        metrics::counter!(crate::observability::HOLDS_PLACED_TOTAL).increment(1);
        Ok(())
    }

    /// AVAIL-08: the server clock is the expiry authority. The client's expires_at is a request;
    /// clamping it to now + max_hold_ttl_ms means a skewed or hostile client clock can never park a
    /// hold beyond the operator's ceiling (the reaper only releases holds whose expiry has passed,
    /// so an uncapped far-future hold would squat its span forever).
    fn hold_expiry(&self, requested: Ms) -> Result<Ms, EngineError> {
        validate_timestamp(requested)?;
        Ok(requested.min(self.now_ms().saturating_add(self.max_hold_ttl_ms)))
    }

    /// Called before a hold becomes durable. Lowers the reaper's earliest-expiry watermark so it
    /// will scan once this hold can expire; a removal may leave the bound stale-low, which only
    /// costs a redundant scan, never a missed expiry. Bumps the generation so a reaper scan that
    /// overlaps this placement declines to raise the watermark back over it (see
    /// collect_expired_holds).
    fn watch_hold_expiry(&self, expires_at: Ms) {
        self.earliest_hold_expiry
            .fetch_min(expires_at, std::sync::atomic::Ordering::Relaxed);
        self.hold_generation
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn release_hold(&self, id: Ulid) -> Result<Ulid, EngineError> {
        let resource_id = self.remove_hold(id, HoldEnd::Released).await?;
        metrics::counter!(crate::observability::HOLDS_RELEASED_TOTAL).increment(1);
        Ok(resource_id)
    }

    /// Same removal as `release_hold`, counted as an expiry instead of a release. The reaper
    /// calls this so a reaped hold does not inflate the released count (HOLDS_EXPIRED_TOTAL
    /// documents the abandonment arithmetic that depends on it).
    pub async fn expire_hold(&self, id: Ulid) -> Result<Ulid, EngineError> {
        let resource_id = self.remove_hold(id, HoldEnd::Expired).await?;
        metrics::counter!(crate::observability::HOLDS_EXPIRED_TOTAL).increment(1);
        Ok(resource_id)
    }

    async fn remove_hold(&self, id: Ulid, reason: HoldEnd) -> Result<Ulid, EngineError> {
        let (resource_id, mut guard) = self.resolve_entity_write(&id).await?;
        let span = find_interval_of_kind(&guard, &id, is_hold)?.span;
        let event = Event::HoldReleased { id, resource_id };
        let ended = Ended { span, reason: Some(reason), booking_id: None };
        self.persist_and_apply_ended(resource_id, &mut guard, &event, Some(ended)).await?;
        Ok(resource_id)
    }

    pub async fn commit_hold(
        &self,
        hold_id: Ulid,
        booking_id: Ulid,
        label: Option<String>,
    ) -> Result<(), EngineError> {
        self.commit_holds(vec![(hold_id, booking_id, label)]).await
    }

    pub async fn commit_holds(&self, commits: Vec<(Ulid, Ulid, Option<String>)>) -> Result<(), EngineError> {
        self.commit_holds_offering(commits, 0).await.map_err(EngineError::from)
    }

    /// Turn holds `(hold_id, booking_id, label)` into bookings, all or nothing (AVAIL-07, MCP-K1).
    /// Each booking takes its hold's resource and span, and the holds may sit on different
    /// resources: a camera body, its lens and the crew, or an appointment and the drive to it. One
    /// hold is the same operation with one entry.
    ///
    /// Every resource involved is write-locked before anything is checked, and each hold is
    /// excluded from its own conflict check (it is the caller's reservation), so no competing
    /// booker can win a span between release and booking. The commit is one WAL record, so a crash
    /// keeps all of it or none.
    ///
    /// Only a single hold is offered alternatives, and only when its resource's own schedule is the
    /// whole story (non-blocking rules, no parent): no inherited rule context is collected here,
    /// because collecting it under the guard is the ABBA half of C1 and dropping the guard to collect
    /// would reopen the gap this closes. Every bookable delt.at publishes has that shape. A kit's
    /// alternative is a joint availability question, so a kit is offered none.
    pub async fn commit_holds_offering(
        &self,
        commits: Vec<(Ulid, Ulid, Option<String>)>,
        offer_limit: usize,
    ) -> Result<(), Refused> {
        if commits.is_empty() {
            return Ok(());
        }
        if commits.len() > MAX_BATCH_SIZE {
            return Err(EngineError::LimitExceeded("batch too large").into());
        }
        for (_, _, label) in &commits {
            validate_label(label.as_ref())?;
        }
        reject_repeats(commits.iter().map(|(hold_id, ..)| *hold_id))?;
        reject_repeats(commits.iter().map(|(_, booking_id, _)| *booking_id))?;
        let resource_ids = commits
            .iter()
            .map(|(hold_id, ..)| self.get_resource_for_entity(hold_id).ok_or(EngineError::NotFound(*hold_id)))
            .collect::<Result<Vec<_>, _>>()?;
        let locked = self.lock_resources(resource_ids.iter().copied()).await?;

        let now = self.now_ms();
        let offer_limit = if commits.len() == 1 { offer_limit } else { 0 };
        let mut entries = Vec::with_capacity(commits.len());
        for ((hold_id, booking_id, label), resource_id) in commits.into_iter().zip(resource_ids) {
            let guard = &locked[&resource_id];
            // Checked under the lock: an id released, reaped or never a hold is NotFound here even
            // if it resolved above. The booking takes exactly the held span.
            let hold = find_interval_of_kind(guard, &hold_id, is_hold)?;
            let span = hold.span;
            // Expiry first: the reaper sweeps every few seconds, and without this check a commit
            // that beat the sweep booked with a hold that no longer counts (AVAIL-11).
            // The booking id is caller input, so the reuse hole of confirm_booking applies. Rejected
            // before the append, so the hold survives and a retry with a fresh id still has
            // something to commit.
            // The conflict check is not made redundant by the expiry check: a clock that steps back
            // revives a hold whose span was sold meanwhile. The batch's other holds stay counted in
            // it, which is exact: each becomes a booking of the same span, so the load does not change.
            let admitted = check_hold_live(hold, now)
                .and_then(|()| self.reject_reused_id(booking_id))
                .and_then(|()| check_no_conflict_excluding(guard, &span, now, Some(hold_id)));
            if let Err(error) = admitted {
                let can_offer = guard.parent_id.is_none() && guard.has_non_blocking_rule();
                let limit = if can_offer { offer_limit } else { 0 };
                let window_end = offer_window(&span, limit).end;
                return Err(self.refuse(error, guard, &span, &[], &[], false, now, window_end, limit));
            }
            entries.push(HoldCommit { hold_id, booking_id, resource_id, span, label });
        }

        // A commit swaps a hold for a booking on the same span, so the span is never shown free:
        // it may be applied before it is durable.
        let announce = entries.iter().flat_map(|commit| self.announce_commit(&locked, commit)).collect();
        let count = entries.len() as u64;
        self.persist_early(locked, vec![Event::HoldsCommitted { commits: entries }], announce).await?;
        metrics::counter!(crate::observability::HOLDS_COMMITTED_TOTAL).increment(count);
        metrics::counter!(crate::observability::BOOKINGS_CREATED_TOTAL).increment(count);
        Ok(())
    }

    /// What subscribers hear of a commit entry. The release names the commit and its booking, so a
    /// subscriber never reports the span as free in the instant before the booking arrives.
    fn announce_commit(&self, locked: &Locked, commit: &HoldCommit) -> [Announcement; 2] {
        let parent_id = locked.get(&commit.resource_id).and_then(|guard| guard.parent_id);
        let [release, book] = commit.events();
        let ended = Ended { span: commit.span, reason: Some(HoldEnd::Committed), booking_id: Some(commit.booking_id) };
        [
            self.announcement(commit.resource_id, parent_id, Notice::ended(&release, ended)),
            self.announcement(commit.resource_id, parent_id, Notice::of(&book)),
        ]
    }

    pub async fn confirm_booking(
        &self,
        id: Ulid,
        resource_id: Ulid,
        span: Span,
        label: Option<String>,
    ) -> Result<(), EngineError> {
        self.confirm_booking_offering(id, resource_id, span, label, 0)
            .await
            .map_err(EngineError::from)
    }

    /// `confirm_booking`, but a refusal carries up to `offer_limit` spans the caller could take
    /// instead. See `place_hold_offering`.
    pub async fn confirm_booking_offering(
        &self,
        id: Ulid,
        resource_id: Ulid,
        span: Span,
        label: Option<String>,
        offer_limit: usize,
    ) -> Result<(), Refused> {
        validate_span(&span)?;
        validate_label(label.as_ref())?;
        // T-03 schedule context, collected BEFORE the write guard (C1); see place_hold.
        let parent_id = self.store.get_parent(&resource_id);
        let rule_window = offer_window(&span, offer_limit);
        let (inherited_nb, inherited_blocking, ancestor_has_schedule) = self
            .collect_inherited_rules(resource_id, parent_id, &rule_window)
            .await?;
        let guard = self.lock_resource(resource_id).await?;
        self.reject_reused_id(id)?;
        if guard.intervals.len() >= MAX_INTERVALS_PER_RESOURCE {
            return Err(EngineError::LimitExceeded("too many intervals on resource").into());
        }

        let now = self.now_ms();
        if let Err(error) =
            check_rules_admit(&guard, &span, &inherited_nb, &inherited_blocking, ancestor_has_schedule)
                .and_then(|()| check_no_conflict(&guard, &span, now))
        {
            return Err(self.refuse(
                error,
                &guard,
                &span,
                &inherited_nb,
                &inherited_blocking,
                ancestor_has_schedule,
                now,
                rule_window.end,
                offer_limit,
            ));
        }

        self.persist_early_one(resource_id, guard, Event::BookingConfirmed { id, resource_id, span, label })
            .await?;
        metrics::counter!(crate::observability::BOOKINGS_CREATED_TOTAL).increment(1);
        Ok(())
    }

    /// Atomically book multiple slots. All-or-nothing: if any booking conflicts,
    /// none are committed. Bookings may span different resources.
    pub async fn batch_confirm_bookings(
        &self,
        bookings: Vec<(Ulid, Ulid, Span, Option<String>)>,
    ) -> Result<(), EngineError> {
        if bookings.is_empty() {
            return Ok(());
        }
        for (.., label) in &bookings {
            validate_label(label.as_ref())?;
        }
        let members: Vec<(Ulid, Ulid, Span)> = bookings.iter().map(|(id, rid, span, _)| (*id, *rid, *span)).collect();
        let locked = self.admit_batch(&members).await?;

        // A single append is the all-or-nothing durability boundary (AVAIL-06): the previous
        // per-booking loop did N awaited appends, so a mid-batch WAL error left earlier bookings
        // durable while later ones failed, and each append was a serialized fsync held under every
        // batch resource's write lock.
        let events: Vec<Event> = bookings
            .into_iter()
            .map(|(id, resource_id, span, label)| Event::BookingConfirmed { id, resource_id, span, label })
            .collect();
        let count = events.len() as u64;
        let announce = self.announce_each(&locked, &events);
        self.persist_early(locked, events, announce).await?;
        metrics::counter!(crate::observability::BOOKINGS_CREATED_TOTAL).increment(count);
        Ok(())
    }

    /// Place several holds at once, all or nothing, possibly across resources (MCP-K1), so a kit is
    /// held together or not at all. Admission is exactly a batch booking's.
    ///
    /// The holds are separate WAL records under one fsync, so a torn write can keep a prefix of
    /// them. That is safe without a combined record: the caller was never told they were placed,
    /// and every hold expires on its own, so the expiry is the rollback.
    pub async fn batch_place_holds(&self, holds: Vec<(Ulid, Ulid, Span, Ms)>) -> Result<(), EngineError> {
        let holds = holds
            .into_iter()
            .map(|(id, rid, span, expires_at)| Ok((id, rid, span, self.hold_expiry(expires_at)?)))
            .collect::<Result<Vec<_>, EngineError>>()?;
        let Some(earliest) = holds.iter().map(|(.., expires_at)| *expires_at).min() else {
            return Ok(());
        };
        let members: Vec<(Ulid, Ulid, Span)> = holds.iter().map(|(id, rid, span, _)| (*id, *rid, *span)).collect();
        let locked = self.admit_batch(&members).await?;

        self.watch_hold_expiry(earliest);
        let events: Vec<Event> = holds
            .into_iter()
            .map(|(id, resource_id, span, expires_at)| Event::HoldPlaced { id, resource_id, span, expires_at })
            .collect();
        let count = events.len() as u64;
        let announce = self.announce_each(&locked, &events);
        self.persist_early(locked, events, announce).await?;
        metrics::counter!(crate::observability::HOLDS_PLACED_TOTAL).increment(count);
        Ok(())
    }

    /// Write-lock each resource once, in ascending id order (a `BTreeSet`). Every multi-resource
    /// write takes its locks here, so two batches over overlapping sets cannot deadlock each other.
    async fn lock_resources(&self, resource_ids: impl IntoIterator<Item = Ulid>) -> Result<Locked, EngineError> {
        let mut locked = Locked::new();
        for rid in resource_ids.into_iter().collect::<BTreeSet<_>>() {
            locked.insert(rid, self.lock_resource(rid).await?);
        }
        Ok(locked)
    }

    /// Persist and apply writes that only ever take time away (holds, bookings, commits) without
    /// making readers wait out the fsync (#25).
    ///
    /// The record is queued and the change applied while every lock is held; then the locks are
    /// released and only this caller waits for the flush. A reader may see the change a moment
    /// before it is durable, which can only show less availability than the truth, never more
    /// (src/engine/CLAUDE.md, failure direction). Queuing before applying keeps compaction honest:
    /// a snapshot that sees the change was taken after its record was queued, so the record is
    /// flushed or refused before that snapshot is written. A failed flush stops the tenant, so the
    /// not-yet-durable change is never built on. Subscribers hear of it once durable, from the
    /// writer, in log order. One record joins the shared group commit; several flush together.
    async fn persist_early(
        &self,
        mut locked: Locked,
        records: Vec<Event>,
        announce: Vec<Announcement>,
    ) -> Result<(), EngineError> {
        let changes: Vec<Event> = records.iter().flat_map(Event::per_resource).collect();
        self.claim_new_ids(&changes)?;
        let outcome = self
            .queue(|response| WalCommand::append(records, announce, response))
            .await?;
        for (resource_id, guard) in locked.iter_mut() {
            for change in changes.iter().filter(|c| super::event_resource_id(c) == Some(*resource_id)) {
                self.store.apply_event(guard, change);
            }
        }
        drop(locked);
        Self::durable(outcome).await
    }

    /// `persist_early` for one event on one resource, announced as it is.
    async fn persist_early_one(
        &self,
        resource_id: Ulid,
        guard: tokio::sync::OwnedRwLockWriteGuard<ResourceState>,
        event: Event,
    ) -> Result<(), EngineError> {
        let announce = vec![self.announcement(resource_id, guard.parent_id, Notice::of(&event))];
        self.persist_early(Locked::from([(resource_id, guard)]), vec![event], announce).await
    }

    /// Each single-resource event announced as it is, to its resource and that resource's
    /// ancestors.
    fn announce_each(&self, locked: &Locked, events: &[Event]) -> Vec<Announcement> {
        events
            .iter()
            .filter_map(|event| {
                let resource_id = super::event_resource_id(event)?;
                let parent_id = locked.get(&resource_id)?.parent_id;
                Some(self.announcement(resource_id, parent_id, Notice::of(event)))
            })
            .collect()
    }

    /// Lock and admit a batch of new allocations `(id, resource_id, span)`, all or nothing. Every
    /// member must pass the schedule, conflict and capacity checks, against current state and
    /// against the rest of the batch, before the caller writes anything. Batch bookings and batch
    /// holds share this, differing only in the event they persist.
    async fn admit_batch(&self, members: &[(Ulid, Ulid, Span)]) -> Result<Locked, EngineError> {
        if members.len() > MAX_BATCH_SIZE {
            return Err(EngineError::LimitExceeded("batch too large"));
        }
        for (_, _, span) in members {
            validate_span(span)?;
        }
        reject_repeats(members.iter().map(|(id, ..)| *id))?;

        let mut by_resource: BTreeMap<Ulid, Vec<(Ulid, Span)>> = BTreeMap::new();
        for (id, rid, span) in members {
            by_resource.entry(*rid).or_default().push((*id, *span));
        }

        // T-03 schedule context per resource, collected BEFORE any write guard (C1). The hull
        // of a resource's member spans bounds its window: every member lies inside it, so the
        // clamped inherited spans cover each member's admission check.
        let mut rule_ctx: HashMap<Ulid, (Vec<Span>, Vec<Span>, bool)> = HashMap::new();
        for (rid, batch) in &by_resource {
            let lo = batch.iter().map(|(_, s)| s.start).min();
            let hi = batch.iter().map(|(_, s)| s.end).max();
            let (Some(lo), Some(hi)) = (lo, hi) else {
                continue;
            };
            let parent_id = self.store.get_parent(rid);
            rule_ctx.insert(*rid, self.collect_inherited_rules(*rid, parent_id, &Span::new(lo, hi)).await?);
        }

        let locked = self.lock_resources(by_resource.keys().copied()).await?;

        // Under the guards so concurrent retries serialise, and before anything is applied so the
        // batch stays all-or-nothing. First of all, so that a retry on a nearly full resource hears
        // that it already went through.
        for (id, ..) in members {
            self.reject_reused_id(*id)?;
        }
        if locked.iter().any(|(rid, guard)| guard.intervals.len() + by_resource[rid].len() > MAX_INTERVALS_PER_RESOURCE) {
            return Err(EngineError::LimitExceeded("too many intervals on resource"));
        }

        // Validate all members against current state + intra-batch.
        let now = self.now_ms();
        for (rid, batch) in &by_resource {
            let guard = &locked[rid];
            let (inherited_nb, inherited_blocking, ancestor_has_schedule) = &rule_ctx[rid];

            for (_, span) in batch {
                check_rules_admit(guard, span, inherited_nb, inherited_blocking, *ancestor_has_schedule)?;
                check_no_conflict(guard, span, now)?;
            }

            if batch.len() > 1 {
                if guard.capacity <= 1 {
                    // Capacity-1: any two overlapping members (with buffer) conflict.
                    let buffer = guard.buffer_after.unwrap_or(0);
                    for i in 0..batch.len() {
                        for j in (i + 1)..batch.len() {
                            let effective_i = Span::new(batch[i].1.start, batch[i].1.end.saturating_add(buffer));
                            if effective_i.overlaps(&batch[j].1) {
                                return Err(EngineError::Conflict(batch[i].0));
                            }
                            let effective_j = Span::new(batch[j].1.start, batch[j].1.end.saturating_add(buffer));
                            if effective_j.overlaps(&batch[i].1) {
                                return Err(EngineError::Conflict(batch[j].0));
                            }
                        }
                    }
                } else {
                    // Capacity-N: overlapping members are allowed up to capacity. Fold them in
                    // with committed load and reject only if concurrency would exceed capacity.
                    let spans: Vec<Span> = batch.iter().map(|(_, s)| *s).collect();
                    check_batch_capacity(guard, &spans, now)?;
                }
            }
        }

        Ok(locked)
    }

    pub async fn cancel_booking(&self, id: Ulid) -> Result<Ulid, EngineError> {
        let (resource_id, mut guard) = self.resolve_entity_write(&id).await?;
        let span = find_interval_of_kind(&guard, &id, is_booking)?.span;
        let event = Event::BookingCancelled { id, resource_id };
        let ended = Ended { span, reason: None, booking_id: None };
        self.persist_and_apply_ended(resource_id, &mut guard, &event, Some(ended)).await?;
        metrics::counter!(crate::observability::BOOKINGS_DELETED_TOTAL).increment(1);
        Ok(resource_id)
    }

    /// Partial update: each argument is `None` when the caller left that column out (unchanged). The
    /// inner Option on the nullable fields is the value to set, so `name = Some(None)` clears the
    /// name while `name = None` leaves it as is. Only mentioned fields are validated and written.
    pub async fn update_resource(
        &self,
        id: Ulid,
        name: Option<Option<String>>,
        capacity: Option<u32>,
        buffer_after: Option<Option<Ms>>,
    ) -> Result<(), EngineError> {
        if let Some(cap) = capacity {
            validate_capacity(cap)?;
        }
        if let Some(buffer) = buffer_after {
            validate_buffer(buffer)?;
        }
        if let Some(Some(ref n)) = name
            && n.len() > MAX_NAME_LEN {
                return Err(EngineError::LimitExceeded("resource name too long"));
            }
        let mut guard = self.lock_resource(id).await?;

        let event = Event::ResourceUpdated { id, name, capacity, buffer_after };
        self.persist_and_apply(id, &mut guard, &event).await
    }

    pub async fn update_rule(
        &self,
        id: Ulid,
        span: Span,
        blocking: bool,
    ) -> Result<Ulid, EngineError> {
        validate_span(&span)?;
        let resource_id = self
            .get_resource_for_entity(&id)
            .ok_or(EngineError::NotFound(id))?;
        // Same parent-coverage invariant add_rule enforces (else an update could open time the
        // parent has closed), checked BEFORE the child guard to stay ABBA-safe (C1).
        if !blocking
            && let Some(parent_id) = self.store.get_parent(&resource_id) {
                self.check_parent_coverage(parent_id, span).await?;
            }
        let mut guard = self.lock_resource(resource_id).await?;
        // The id must resolve to a rule; the entity index matches any kind, so without this
        // update_rule(booking_id) would morph a booking into a rule.
        find_interval_of_kind(&guard, &id, is_rule)?;
        let event = Event::RuleUpdated { id, resource_id, span, blocking };
        self.persist_and_apply(resource_id, &mut guard, &event).await?;
        Ok(resource_id)
    }

    pub fn collect_expired_holds(&self, now: Ms) -> Vec<(Ulid, Ulid)> {
        use std::sync::atomic::Ordering::Relaxed;
        // Skip the whole-tenant scan when no hold can be due yet. The watermark is a lower bound on
        // the earliest live hold's expiry, so `now < watermark` proves nothing is expired.
        if now < self.earliest_hold_expiry.load(Relaxed) {
            return Vec::new();
        }

        // Snapshot the placement generation before scanning. A place_hold that runs during the scan
        // lowers the watermark via fetch_min and bumps this; if we see a bump we must NOT overwrite
        // that lower watermark with our (higher) recomputed bound, or the just-placed hold would sit
        // above the watermark and never be scanned. A plain value compare is insufficient: fetch_min
        // at an equal value proves nothing about intervening placements.
        let gen_before = self.hold_generation.load(Relaxed);

        let mut expired = Vec::new();
        // Recompute the exact next earliest expiry from the live (non-expired) holds we see. If any
        // resource is locked we can't see its holds, so we cannot raise the bound past it. Fall
        // back to i64::MIN to force a scan next cycle rather than risk skipping a due hold.
        let mut next_earliest = i64::MAX;
        let mut had_locked = false;
        for rid in self.store.resource_ids() {
            let Some(rs) = self.store.get_resource(&rid) else {
                continue;
            };
            match rs.try_read() {
                Ok(guard) => {
                    for interval in &guard.intervals {
                        if let IntervalKind::Hold { expires_at } = interval.kind {
                            if expires_at <= now {
                                expired.push((interval.id, guard.id));
                            } else {
                                next_earliest = next_earliest.min(expires_at);
                            }
                        }
                    }
                }
                Err(_) => had_locked = true,
            }
        }
        // Only publish the recomputed bound if no placement raced our scan. If one did, its
        // fetch_min already lowered the watermark to cover its hold; leave that lower value.
        if self.hold_generation.load(Relaxed) == gen_before {
            self.earliest_hold_expiry
                .store(if had_locked { i64::MIN } else { next_earliest }, Relaxed);
        }
        expired
    }

    /// Remove past bookings and expired holds older than `retention_ms`, and return how many.
    /// Rules are never collected. Listeners are not told: nothing they can still book changes.
    ///
    /// Each removal is written to the log, because it frees an id. Without the record, a restart would
    /// bring the old booking back beside whatever has used its id since, and a compaction under way
    /// would keep the old one and drop the new. The records are queued before memory changes and
    /// waited for once, at the end; a write that uses a freed id is queued behind them.
    pub async fn gc_past_intervals(&self, now: Ms, retention_ms: Ms) -> Result<usize, EngineError> {
        // retention_ms is operator-configured and unbounded, so subtract saturating: a huge
        // value floors the cutoff at i64::MIN (nothing is older) instead of underflowing.
        let cutoff = now.saturating_sub(retention_ms);
        let mut collected = 0usize;
        let mut last_record = None;

        for rid in self.store.resource_ids() {
            // Refused only if the resource was deleted since the list was made.
            let Ok(mut guard) = self.lock_resource(rid).await else { continue };

            // An allocation blocks [start, end + buffer_after) on both the read and the write
            // path, so dominance is decided on the buffered end: collecting on the raw end
            // while the turnaround tail still reaches past `now` would silently open time that
            // admission was rejecting (INV-02). Applied to holds too so the dominance rule
            // stays uniform; an expired hold's tail blocks nothing, the cost is only retention.
            let buffer = guard.buffer_after.unwrap_or(0);
            let removal = |interval: &Interval| {
                let id = interval.id;
                let dominated = interval.span.end.saturating_add(buffer) < cutoff;
                match &interval.kind {
                    IntervalKind::Booking { .. } if dominated => Some(Event::BookingCancelled { id, resource_id: rid }),
                    IntervalKind::Hold { expires_at } if dominated && *expires_at <= now => {
                        Some(Event::HoldReleased { id, resource_id: rid })
                    }
                    _ => None,
                }
            };
            for event in guard.intervals.iter().filter_map(removal) {
                let record = self
                    .queue(|response| WalCommand::Append { event, announce: Vec::new(), response })
                    .await?;
                last_record = Some(record);
            }
            // In one pass: applying the events one by one would move the rest of the list each time.
            guard.intervals.retain(|interval| {
                let removed = removal(interval).is_some();
                if removed {
                    self.store.unmap_entity(&interval.id);
                    collected += 1;
                }
                !removed
            });
        }

        metrics::counter!(crate::observability::GC_INTERVALS_COLLECTED_TOTAL)
            .increment(collected as u64);
        // The log is written in order and a failed flush stops it, so the last record stands for all.
        if let Some(record) = last_record {
            Self::durable(record).await?;
        }
        Ok(collected)
    }

    /// Compact the WAL by rewriting it with only the events needed to recreate the current state.
    pub async fn compact_wal(&self) -> Result<(), EngineError> {
        let _serialize = self.compact_lock.lock().await;

        // Open the recording window BEFORE snapshotting: a mutation acked while the snapshot loop
        // runs lands in the old file the swap replaces, so the writer must capture it and carry it
        // into the compacted file, or the acknowledged write is erased (see WalCommand::CompactBegin).
        //
        // Opened under topology_lock, which create and delete hold from their append until memory
        // has the change. One caught in between would be on disk before the window and in neither
        // the recording nor the snapshot, so the swap would lose a create or undo a delete. Held
        // only for this step: creates during the snapshot are recorded and must not wait for it.
        let topology = self.topology_lock.lock().await;
        let (begin_tx, begin_rx) = oneshot::channel();
        self.wal_tx
            .send(WalCommand::CompactBegin { response: begin_tx })
            .await
            .map_err(|_| EngineError::WalError("WAL writer shut down".into()))?;
        begin_rx
            .await
            .map_err(|_| EngineError::WalError("WAL writer dropped response".into()))?;
        drop(topology);

        // Snapshot each resource under an awaited read lock. A resource mid-mutation holds its
        // write lock across an awaited WAL append, so try_read would fail; unwrapping it panics
        // the compactor and skipping it would drop the resource from the rewritten WAL. Await
        // the lock, copy the state, release, then build the event list outside any lock.
        let mut snapshots: Vec<ResourceSnapshot> = Vec::new();
        for id in self.store.resource_ids() {
            let Some(rs) = self.store.get_resource(&id) else {
                continue;
            };
            let guard = rs.read().await;
            snapshots.push(ResourceSnapshot {
                id: guard.id,
                parent_id: guard.parent_id,
                name: guard.name.clone(),
                capacity: guard.capacity,
                buffer_after: guard.buffer_after,
                intervals: guard.intervals.clone(),
            });
        }

        // Emit ancestors before descendants by tree depth, matching the order the live create path
        // enforces and the original WAL preserved. Replay applies events directly so it tolerates
        // any order, but keeping this order leaves the compacted WAL self-consistent.
        let parent_of: HashMap<Ulid, Option<Ulid>> =
            snapshots.iter().map(|s| (s.id, s.parent_id)).collect();
        snapshots.sort_by_key(|s| resource_depth(s.id, &parent_of));

        let mut events = Vec::new();
        for snap in &snapshots {
            events.push(Event::ResourceCreated {
                id: snap.id,
                parent_id: snap.parent_id,
                name: snap.name.clone(),
                capacity: snap.capacity,
                buffer_after: snap.buffer_after,
            });
            for interval in &snap.intervals {
                events.push(interval_to_event(snap.id, interval));
            }
        }

        let (tx, rx) = oneshot::channel();
        self.wal_tx
            .send(WalCommand::Compact { events, response: tx })
            .await
            .map_err(|_| EngineError::WalError("WAL writer shut down".into()))?;
        rx.await
            .map_err(|_| EngineError::WalError("WAL writer dropped response".into()))?
            .map_err(|e| EngineError::WalError(e.to_string()))
    }

    pub async fn wal_appends_since_compact(&self) -> u64 {
        let (tx, rx) = oneshot::channel();
        if self
            .wal_tx
            .send(WalCommand::AppendsSinceCompact { response: tx })
            .await
            .is_err()
        {
            return 0;
        }
        rx.await.unwrap_or(0)
    }
}

/// The id a single-resource event gives to something new, and the resource it is on.
fn introduced_id(event: &Event) -> Option<(Ulid, Ulid)> {
    match event {
        Event::RuleAdded { id, resource_id, .. }
        | Event::HoldPlaced { id, resource_id, .. }
        | Event::BookingConfirmed { id, resource_id, .. } => Some((*id, *resource_id)),
        _ => None,
    }
}

fn is_rule(k: &IntervalKind) -> bool {
    matches!(k, IntervalKind::NonBlocking | IntervalKind::Blocking)
}

fn is_hold(k: &IntervalKind) -> bool {
    matches!(k, IntervalKind::Hold { .. })
}

fn is_booking(k: &IntervalKind) -> bool {
    matches!(k, IntervalKind::Booking { .. })
}

/// Find the interval `id` on `guard` and confirm its kind matches the operation. `resolve_entity_write`
/// maps an id to a resource without checking kind, so a booking id passed to `release_hold` (etc.)
/// would otherwise delete the wrong entity. Returns `NotFound` when the id is absent or mismatched.
fn find_interval_of_kind<'a>(
    guard: &'a ResourceState,
    id: &Ulid,
    is_kind: fn(&IntervalKind) -> bool,
) -> Result<&'a Interval, EngineError> {
    match guard.intervals.iter().find(|i| i.id == *id) {
        Some(i) if is_kind(&i.kind) => Ok(i),
        _ => Err(EngineError::NotFound(*id)),
    }
}

/// A point-in-time copy of a resource's compactable state, taken under a read lock so the
/// rewritten WAL is built without holding any lock.
struct ResourceSnapshot {
    id: Ulid,
    parent_id: Option<Ulid>,
    name: Option<String>,
    capacity: u32,
    buffer_after: Option<Ms>,
    intervals: Vec<Interval>,
}

/// Depth of a resource in the tree (root = 0), used to order ancestors before descendants.
/// Bounded by MAX_HIERARCHY_DEPTH; the tree is acyclic by construction (INV-10).
fn resource_depth(id: Ulid, parent_of: &HashMap<Ulid, Option<Ulid>>) -> usize {
    let mut depth = 0usize;
    let mut current = id;
    while let Some(Some(pid)) = parent_of.get(&current) {
        depth += 1;
        if depth > MAX_HIERARCHY_DEPTH {
            break;
        }
        current = *pid;
    }
    depth
}

/// The single WAL event that recreates one live interval.
fn interval_to_event(resource_id: Ulid, interval: &Interval) -> Event {
    match &interval.kind {
        IntervalKind::NonBlocking => Event::RuleAdded {
            id: interval.id,
            resource_id,
            span: interval.span,
            blocking: false,
        },
        IntervalKind::Blocking => Event::RuleAdded {
            id: interval.id,
            resource_id,
            span: interval.span,
            blocking: true,
        },
        IntervalKind::Hold { expires_at } => Event::HoldPlaced {
            id: interval.id,
            resource_id,
            span: interval.span,
            expires_at: *expires_at,
        },
        IntervalKind::Booking { label } => Event::BookingConfirmed {
            id: interval.id,
            resource_id,
            span: interval.span,
            label: label.clone(),
        },
    }
}
