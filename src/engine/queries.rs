//! The read path: availability, rule inheritance, and listing bookings, holds, and rules.
//!
//! Reads walk a resource's ancestors to gather inherited rules, then hand the assembled
//! timeline to the availability algorithm. Nothing here mutates state.

use std::collections::HashSet;

use ulid::Ulid;

use crate::command::{span_filters_match, SpanFilter};
use crate::limits::*;
use crate::model::*;

use super::availability::{availability, merge_overlapping};
use super::{Engine, EngineError};

fn booking_info(resource_id: Ulid, interval: &Interval) -> Option<BookingInfo> {
    let IntervalKind::Booking { label } = &interval.kind else {
        return None;
    };
    Some(BookingInfo {
        id: interval.id,
        resource_id,
        start: interval.span.start,
        end: interval.span.end,
        label: label.clone(),
    })
}

fn hold_info(resource_id: Ulid, interval: &Interval) -> Option<HoldInfo> {
    let IntervalKind::Hold { expires_at } = interval.kind else {
        return None;
    };
    Some(HoldInfo {
        id: interval.id,
        resource_id,
        start: interval.span.start,
        end: interval.span.end,
        expires_at,
    })
}

impl Engine {
    /// Walk up from a resource collecting inherited rules from ancestors.
    ///
    /// Non-blocking: OVERRIDE. The first ancestor with ANY non-blocking rule (anywhere on its
    /// timeline, not just inside the query window) wins; ancestors above it contribute no
    /// non-blocking spans, even when the winner's rules all fall outside the window. Deciding
    /// per window let the same instant flip open/closed with the query bounds.
    /// Blocking: ACCUMULATE. All ancestors' blocking rules are collected.
    ///
    /// Returns `(inherited_non_blocking, inherited_blocking, ancestor_has_schedule)`: the rule
    /// spans clamped to query, plus whether ANY ancestor defines a non-blocking rule anywhere
    /// (the same state fact the override uses; the T-03 admission check needs it to tell "the
    /// schedule has no window here" from "no schedule exists").
    ///
    /// The ancestor id chain is snapshotted lock-free from the parent index FIRST, then each
    /// ancestor is read under its own lock one at a time. The caller must NOT hold the queried
    /// resource's guard across this call: holding a descendant guard while awaiting an ancestor
    /// guard is the ABBA half of a deadlock with `batch_confirm_bookings` (which locks in sorted,
    /// roughly top-down order).
    pub(super) async fn collect_inherited_rules(
        &self,
        resource_id: Ulid,
        parent_id: Option<Ulid>,
        query: &Span,
    ) -> Result<(Vec<Span>, Vec<Span>, bool), EngineError> {
        // Phase 1: snapshot the ancestor id chain without touching any resource lock.
        let mut chain: Vec<Ulid> = Vec::new();
        let mut visited = HashSet::new();
        visited.insert(resource_id);
        let mut current_parent_id = parent_id;
        let mut depth = 0usize;
        while let Some(pid) = current_parent_id {
            depth += 1;
            if depth > MAX_HIERARCHY_DEPTH {
                return Err(EngineError::LimitExceeded("hierarchy too deep"));
            }
            if !visited.insert(pid) {
                return Err(EngineError::CycleDetected(pid));
            }
            chain.push(pid);
            current_parent_id = self.store.get_parent(&pid);
        }

        // Phase 2: read each ancestor's rules, locking one at a time (never two at once, never with
        // a descendant guard held).
        let mut inherited_non_blocking: Vec<Span> = Vec::new();
        let mut inherited_blocking: Vec<Span> = Vec::new();
        let mut found_non_blocking = false;
        for pid in chain {
            let parent_rs = self
                .get_resource(&pid)
                .ok_or(EngineError::NotFound(pid))?;
            let parent_guard = parent_rs.read().await;

            for interval in parent_guard.overlapping(query) {
                match &interval.kind {
                    IntervalKind::Blocking => {
                        inherited_blocking.push(Span::new(
                            interval.span.start.max(query.start),
                            interval.span.end.min(query.end),
                        ));
                    }
                    IntervalKind::NonBlocking if !found_non_blocking => {
                        inherited_non_blocking.push(Span::new(
                            interval.span.start.max(query.start),
                            interval.span.end.min(query.end),
                        ));
                    }
                    _ => {}
                }
            }

            // The override is a state fact: an ancestor that defines a schedule wins even when
            // none of its rules overlap this window (its contribution is then empty = closed).
            if !found_non_blocking && parent_guard.has_non_blocking_rule() {
                found_non_blocking = true;
            }
        }

        inherited_non_blocking.sort_by_key(|s| s.start);
        inherited_blocking.sort_by_key(|s| s.start);

        Ok((inherited_non_blocking, inherited_blocking, found_non_blocking))
    }

    pub async fn compute_availability(
        &self,
        resource_id: Ulid,
        query_start: Ms,
        query_end: Ms,
        min_duration_ms: Option<Ms>,
    ) -> Result<Vec<Span>, EngineError> {
        // Untrusted query bounds. Clamp both into the valid timestamp range first: a negative
        // query_end would otherwise survive the inverted-window guard (e.g. [-100, -50)) and then
        // panic inside availability() at `Span::new(start.saturating_sub(buffer).max(0), end)` with
        // a clamped start of 0 and a negative end. After clamping, reject inverted/empty windows
        // before Span::new (which asserts start < end), and take the width with saturating_sub so an
        // enormous start..end span cannot overflow i64 and panic the task (rejected as too wide).
        let query_start = query_start.clamp(MIN_VALID_TIMESTAMP_MS, MAX_VALID_TIMESTAMP_MS);
        let query_end = query_end.clamp(MIN_VALID_TIMESTAMP_MS, MAX_VALID_TIMESTAMP_MS);
        if query_end <= query_start {
            return Ok(vec![]);
        }
        if query_end.saturating_sub(query_start) > MAX_QUERY_WINDOW_MS {
            return Err(EngineError::LimitExceeded("query window too wide"));
        }
        let rs = match self.get_resource(&resource_id) {
            Some(rs) => rs,
            None => return Ok(vec![]),
        };

        let query = Span::new(query_start, query_end);
        // Snapshot the parent lock-free and collect inherited rules BEFORE taking the child guard.
        // Holding the child guard while awaiting ancestor guards is the ABBA half of a deadlock with
        // batch_confirm_bookings; the parent index makes the walk lock-free (C1).
        let parent_id = self.store.get_parent(&resource_id);
        let (inherited_non_blocking, inherited_blocking, _) =
            self.collect_inherited_rules(resource_id, parent_id, &query).await?;

        let guard = rs.read().await;
        let now = self.now_ms();
        let mut free = availability(
            &guard,
            &query,
            &inherited_non_blocking,
            &inherited_blocking,
            now,
        );

        if let Some(min_dur) = min_duration_ms {
            free.retain(|span| span.duration_ms() >= min_dur);
        }

        Ok(free)
    }

    /// Compute combined availability across multiple independent resources.
    pub async fn compute_multi_availability(
        &self,
        resource_ids: &[Ulid],
        query_start: Ms,
        query_end: Ms,
        min_available: usize,
        min_duration_ms: Option<Ms>,
    ) -> Result<Vec<Span>, EngineError> {
        // Same untrusted-bounds guards as compute_availability: inverted window is empty,
        // saturating width cannot overflow.
        if query_end <= query_start {
            return Ok(Vec::new());
        }
        if query_end.saturating_sub(query_start) > MAX_QUERY_WINDOW_MS {
            return Err(EngineError::LimitExceeded("query window too wide"));
        }
        if resource_ids.len() > MAX_IN_CLAUSE_IDS {
            return Err(EngineError::LimitExceeded("too many resource IDs"));
        }
        // Each listed id contributes at most +1 to the concurrent count (a duplicate id counts
        // twice, by design, see multi_avail_duplicate_resource_id), so a threshold above the
        // number of listed ids can never be met. This also rejects a value that wrapped from a
        // negative SQL literal into a huge usize.
        if resource_ids.is_empty() || min_available == 0 || min_available > resource_ids.len() {
            return Ok(Vec::new());
        }

        let mut all_events: Vec<(Ms, i32)> = Vec::new();
        for &rid in resource_ids {
            let spans = self
                .compute_availability(rid, query_start, query_end, None)
                .await?;
            for s in spans {
                all_events.push((s.start, 1));
                all_events.push((s.end, -1));
            }
        }

        all_events.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));

        let mut segments = Vec::new();
        let mut count: i32 = 0;
        let mut seg_start: Option<Ms> = None;
        let threshold = min_available as i32;

        for (time, delta) in &all_events {
            let prev = count;
            count += delta;

            if prev < threshold && count >= threshold {
                seg_start = Some(*time);
            } else if prev >= threshold && count < threshold
                && let Some(start) = seg_start.take()
                // Events are sorted (time, then delta with -1 before +1), so at any shared instant
                // every close is processed before any open. A segment therefore always closes at a
                // strictly later time than it opened, and `*time > start` holds. The guard keeps
                // Span::new (which requires start < end) total even if that ordering ever changed.
                && *time > start {
                    segments.push(Span::new(start, *time));
                }
        }

        // When one resource covers [a,T) and another covers [T,b), coverage of the
        // single continuous window [a,b) is handed off at the shared half-open
        // boundary T: the sweep closes a segment at T (count dips) and reopens it,
        // emitting two adjacent segments. Merge adjacent segments BEFORE the
        // min_duration filter, otherwise a continuous window long enough to
        // qualify is split into sub-threshold fragments and every fragment is
        // dropped, hiding a real slot (GAP-13). The single-resource path already
        // merges (availability.rs); this mirrors it. Segments are emitted in
        // ascending time order, so they are already sorted for merge_overlapping.
        let mut merged = merge_overlapping(&segments);
        if let Some(d) = min_duration_ms {
            merged.retain(|s| s.duration_ms() >= d);
        }

        Ok(merged)
    }

    /// Await each resource's read lock like the sibling readers: writers hold their guard across
    /// the WAL fsync, so a try_read here silently dropped rows under ordinary write load, and a
    /// caller cannot tell a dropped row from a deleted resource. Locks are taken one at a time
    /// (never nested), so this cannot deadlock with sorted batch acquisition.
    pub async fn list_resources(&self) -> Vec<ResourceInfo> {
        self.resource_infos(self.store.resource_ids()).await
    }

    pub async fn list_children(&self, parent_id: &Ulid) -> Vec<ResourceInfo> {
        self.resource_infos(self.store.get_children(parent_id)).await
    }

    async fn resource_infos(&self, ids: Vec<Ulid>) -> Vec<ResourceInfo> {
        let mut result = Vec::with_capacity(ids.len());
        for rid in ids {
            if let Some(info) = self.resource_info(&rid).await {
                result.push(info);
            }
        }
        result
    }

    /// One resource, or None when the id is unknown. A direct lookup under that resource's read
    /// lock alone, for existence checks that should not wait on every resource in the tenant.
    pub async fn resource_info(&self, id: &Ulid) -> Option<ResourceInfo> {
        let rs = self.store.get_resource(id)?;
        let guard = rs.read().await;
        Some(ResourceInfo {
            id: guard.id,
            parent_id: guard.parent_id,
            name: guard.name.clone(),
            capacity: guard.capacity,
            buffer_after: guard.buffer_after,
        })
    }

    pub async fn get_rules(&self, resource_id: Ulid) -> Result<Vec<RuleInfo>, EngineError> {
        let rs = match self.get_resource(&resource_id) {
            Some(rs) => rs,
            None => return Ok(vec![]),
        };
        let guard = rs.read().await;
        Ok(guard
            .intervals
            .iter()
            .filter_map(|i| match &i.kind {
                IntervalKind::NonBlocking => Some(RuleInfo {
                    id: i.id,
                    resource_id,
                    start: i.span.start,
                    end: i.span.end,
                    blocking: false,
                }),
                IntervalKind::Blocking => Some(RuleInfo {
                    id: i.id,
                    resource_id,
                    start: i.span.start,
                    end: i.span.end,
                    blocking: true,
                }),
                _ => None,
            })
            .collect())
    }

    pub async fn get_bookings(
        &self,
        resource_id: Ulid,
        filters: &[SpanFilter],
    ) -> Result<Vec<BookingInfo>, EngineError> {
        let rs = match self.get_resource(&resource_id) {
            Some(rs) => rs,
            None => return Ok(vec![]),
        };
        let guard = rs.read().await;
        Ok(guard
            .intervals
            .iter()
            .filter(|i| span_filters_match(filters, i.span.start, i.span.end))
            .filter_map(|i| booking_info(resource_id, i))
            .collect())
    }

    /// The booking with this id, on whichever resource it sits. `None` for an id that is unknown or
    /// belongs to a hold or a rule.
    pub async fn get_booking(&self, id: Ulid) -> Option<BookingInfo> {
        self.find_interval(id, booking_info).await
    }

    /// `get_booking` for a hold. Like every read of holds it includes one that has run out and is
    /// not swept yet; `expires_at` tells.
    pub async fn get_hold(&self, id: Ulid) -> Option<HoldInfo> {
        self.find_interval(id, hold_info).await
    }

    async fn find_interval<T>(&self, id: Ulid, read: impl Fn(Ulid, &Interval) -> Option<T>) -> Option<T> {
        let resource_id = self.get_resource_for_entity(&id)?;
        let rs = self.get_resource(&resource_id)?;
        let guard = rs.read().await;
        guard.intervals.iter().find(|i| i.id == id).and_then(|i| read(resource_id, i))
    }

    pub async fn get_holds(
        &self,
        resource_id: Ulid,
        filters: &[SpanFilter],
    ) -> Result<Vec<HoldInfo>, EngineError> {
        let rs = match self.get_resource(&resource_id) {
            Some(rs) => rs,
            None => return Ok(vec![]),
        };
        let guard = rs.read().await;
        Ok(guard
            .intervals
            .iter()
            .filter(|i| span_filters_match(filters, i.span.start, i.span.end))
            .filter_map(|i| hold_info(resource_id, i))
            .collect())
    }

    /// Bookings across several resources in one request. Each resource is read independently and
    /// its rows keep their own resource_id, so the caller can regroup. Ids are deduped because,
    /// unlike availability (which merges its output), bookings are returned verbatim and a repeated
    /// id would re-emit the same resource's rows. The id count is bounded for transports that build
    /// the Command without going through the SQL parser.
    pub async fn get_bookings_multi(
        &self,
        resource_ids: &[Ulid],
        filters: &[SpanFilter],
    ) -> Result<Vec<BookingInfo>, EngineError> {
        if resource_ids.len() > MAX_IN_CLAUSE_IDS {
            return Err(EngineError::LimitExceeded("too many resource IDs"));
        }
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for &rid in resource_ids {
            if seen.insert(rid) {
                out.extend(self.get_bookings(rid, filters).await?);
            }
        }
        Ok(out)
    }

    pub async fn get_holds_multi(
        &self,
        resource_ids: &[Ulid],
        filters: &[SpanFilter],
    ) -> Result<Vec<HoldInfo>, EngineError> {
        if resource_ids.len() > MAX_IN_CLAUSE_IDS {
            return Err(EngineError::LimitExceeded("too many resource IDs"));
        }
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for &rid in resource_ids {
            if seen.insert(rid) {
                out.extend(self.get_holds(rid, filters).await?);
            }
        }
        Ok(out)
    }

    /// Availability for several resources in one request, each free span tagged with its
    /// resource_id so the caller can regroup. Unlike `compute_multi_availability` (which merges
    /// the set into one combined timeline), this computes each resource independently, the read
    /// equivalent of `get_bookings_multi`. Ids are deduped; the count is bounded for transports
    /// that build the Command without the SQL parser.
    pub async fn get_availability_multi(
        &self,
        resource_ids: &[Ulid],
        query_start: Ms,
        query_end: Ms,
        min_duration_ms: Option<Ms>,
    ) -> Result<Vec<(Ulid, Span)>, EngineError> {
        if resource_ids.len() > MAX_IN_CLAUSE_IDS {
            return Err(EngineError::LimitExceeded("too many resource IDs"));
        }
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for &rid in resource_ids {
            if seen.insert(rid) {
                for span in self
                    .compute_availability(rid, query_start, query_end, min_duration_ms)
                    .await?
                {
                    out.push((rid, span));
                }
            }
        }
        Ok(out)
    }
}
