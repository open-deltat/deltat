//! Span validation and conflict detection shared by the mutation paths.
//!
//! Bounds a span and its buffer so later arithmetic cannot overflow, and decides whether a new
//! allocation would push any instant past capacity.

use ulid::Ulid;

use crate::model::*;

use super::availability::{
    assemble_open_windows, compute_saturated_spans, own_rule_spans, subtract_intervals,
};
use super::EngineError;

pub(crate) fn validate_span(span: &Span) -> Result<(), EngineError> {
    use crate::limits::*;
    if span.start < MIN_VALID_TIMESTAMP_MS || span.end > MAX_VALID_TIMESTAMP_MS {
        return Err(EngineError::LimitExceeded("timestamp out of range"));
    }
    if span.duration_ms() > MAX_SPAN_DURATION_MS {
        return Err(EngineError::LimitExceeded("span too wide"));
    }
    Ok(())
}

/// A turnaround buffer is a non-negative duration. Bound it so `span.end + buffer` can never
/// approach i64::MAX (which would overflow the effective-span arithmetic and panic the task).
pub(crate) fn validate_buffer(buffer_after: Option<Ms>) -> Result<(), EngineError> {
    use crate::limits::*;
    if let Some(b) = buffer_after
        && !(0..=MAX_SPAN_DURATION_MS).contains(&b)
    {
        return Err(EngineError::LimitExceeded("buffer_after out of range"));
    }
    Ok(())
}

/// Capacity 0 reads as "not bookable" but every `<= 1` branch would treat it as a bookable
/// single slot; reject it at the boundary rather than define that surprise. Pre-existing WAL
/// events are applied verbatim on replay, so this bounds new writes only.
pub(crate) fn validate_capacity(capacity: u32) -> Result<(), EngineError> {
    if capacity == 0 {
        return Err(EngineError::LimitExceeded("capacity must be at least 1"));
    }
    Ok(())
}

/// A standalone timestamp (e.g. a hold's expires_at) must sit inside the valid window.
pub(crate) fn validate_timestamp(ts: Ms) -> Result<(), EngineError> {
    use crate::limits::*;
    if !(MIN_VALID_TIMESTAMP_MS..=MAX_VALID_TIMESTAMP_MS).contains(&ts) {
        return Err(EngineError::LimitExceeded("timestamp out of range"));
    }
    Ok(())
}

pub(crate) fn validate_label(label: Option<&String>) -> Result<(), EngineError> {
    if label.is_some_and(|l| l.len() > crate::limits::MAX_LABEL_LEN) {
        return Err(EngineError::LimitExceeded("label too long"));
    }
    Ok(())
}

/// Two members of one batch sharing an id. No state check can catch it, because neither exists
/// yet, and both landing would strand an interval (see `reject_reused_id`).
pub(crate) fn reject_repeats(ids: impl IntoIterator<Item = Ulid>) -> Result<(), EngineError> {
    let mut seen = std::collections::HashSet::new();
    match ids.into_iter().find(|id| !seen.insert(*id)) {
        Some(id) => Err(EngineError::AlreadyExists(id)),
        None => Ok(()),
    }
}

pub(crate) fn check_no_conflict(rs: &ResourceState, span: &Span, now: Ms) -> Result<(), EngineError> {
    check_no_conflict_excluding(rs, span, now, None)
}

/// T-03: admission agrees with the read path on rules. The candidate's RAW span must lie inside
/// the effective open windows: the base schedule (own non-blocking rules when the resource
/// defines any anywhere, else the nearest scheduling ancestor's) minus every blocking window,
/// assembled by the same helpers `availability()` uses. Two deliberate asymmetries with the
/// read view, both documented in REQUIREMENTS.md (T-03):
///  - a chain with no non-blocking rule anywhere defines no schedule: open hours cannot
///    constrain (collision-detector mode; the read path reports zero availability for such a
///    resource because it has no windows to enumerate), but blocking rules still reject;
///  - the turnaround buffer is exempt: cleanup may run outside open hours, so only the raw
///    span is checked here while the buffered footprint stays the allocation check's concern.
pub(crate) fn check_rules_admit(
    rs: &ResourceState,
    span: &Span,
    inherited_non_blocking: &[Span],
    inherited_blocking: &[Span],
    ancestor_has_schedule: bool,
) -> Result<(), EngineError> {
    let (own_non_blocking, own_blocking) = own_rule_spans(rs, span);
    let base = if rs.has_non_blocking_rule() {
        own_non_blocking
    } else if ancestor_has_schedule {
        inherited_non_blocking.to_vec()
    } else {
        vec![*span]
    };
    let open = assemble_open_windows(base, own_blocking, inherited_blocking);
    let closed = subtract_intervals(&[*span], &open);
    if !closed.is_empty() {
        return Err(EngineError::ClosedBySchedule { span: *span, closed });
    }
    Ok(())
}

/// AVAIL-11 at commit: the same `expires_at <= now` line the conflict and availability sweeps draw.
pub(crate) fn check_hold_live(hold: &Interval, now: Ms) -> Result<(), EngineError> {
    match hold.kind {
        IntervalKind::Hold { expires_at } if expires_at <= now => Err(EngineError::HoldExpired(hold.id)),
        _ => Ok(()),
    }
}

/// Conflict check that ignores one allocation by id. Used by `commit_hold`: a hold being converted
/// into a booking on the same span must not conflict with *itself* (it is the caller's own
/// reservation), while still rejecting any other allocation on the span.
pub(crate) fn check_no_conflict_excluding(
    rs: &ResourceState,
    span: &Span,
    now: Ms,
    exclude: Option<Ulid>,
) -> Result<(), EngineError> {
    let buffer = rs.buffer_after.unwrap_or(0);
    // Buffer semantics are SYMMETRIC (INV-02 / AVAIL-02): every allocation, existing OR candidate,
    // occupies `[start, end + buffer)`, its span plus its turnaround. Two allocations conflict iff
    // those footprints overlap, so the candidate's own buffer tail is weighed against existing
    // allocations, not just theirs against it. This makes admission order-independent (booking A
    // then B and B then A reach the same decision) and matches the batch capacity check; an
    // asymmetric check (candidate raw vs existing buffered) let an out-of-order pair overbook.
    let candidate = Span::new(span.start, span.end.saturating_add(buffer));
    // Expand the search window to catch existing allocations whose buffered footprint reaches into
    // the candidate's, from either side.
    let search_start = span.start.saturating_sub(buffer).max(0);
    let search_end = span.end.saturating_add(buffer);
    let search_span = Span::new(search_start, search_end);

    if rs.capacity <= 1 {
        // Fast path: any overlapping active allocation (with buffer) is a conflict
        for interval in rs.overlapping(&search_span) {
            if Some(interval.id) == exclude {
                continue;
            }
            match &interval.kind {
                IntervalKind::Hold { expires_at } if *expires_at <= now => continue,
                IntervalKind::Hold { .. } | IntervalKind::Booking { .. } => {
                    let effective_end = interval.span.end.saturating_add(buffer);
                    let effective = Span::new(interval.span.start, effective_end);
                    if effective.overlaps(&candidate) {
                        return Err(EngineError::Conflict(interval.id));
                    }
                }
                _ => {}
            }
        }
    } else {
        // Capacity > 1: count overlapping active allocations using sweep line
        let allocs = collect_active_allocs_with_buffer(rs, &search_span, now, buffer, exclude);
        let saturated = compute_saturated_spans(&allocs, rs.capacity);
        for sat in &saturated {
            if sat.overlaps(&candidate) {
                return Err(EngineError::CapacityExceeded(rs.capacity));
            }
        }
    }
    Ok(())
}

/// Validate that committing `spans` all at once on a capacity-N resource never pushes the
/// concurrent allocation count past capacity. Per-span `check_no_conflict` only weighs each new
/// span against *committed* state; this also weighs the batch members against each other, which
/// is what makes true atomic multi-unit booking on a capacity pool correct (e.g. N GA tickets
/// bought together). Caller uses this for `capacity > 1`; the capacity-1 path keeps its simpler
/// pairwise overlap check.
pub(crate) fn check_batch_capacity(
    rs: &ResourceState,
    spans: &[Span],
    now: Ms,
) -> Result<(), EngineError> {
    let buffer = rs.buffer_after.unwrap_or(0);
    let members: Vec<Span> = spans.iter().map(|s| Span::new(s.start, s.end.saturating_add(buffer))).collect();
    // Empty batches have nothing to check; deriving the window also avoids an unreachable
    // arithmetic default for the bounds.
    let (Some(lo), Some(hi)) = (members.iter().map(|m| m.start).min(), members.iter().map(|m| m.end).max()) else {
        return Ok(());
    };
    let window = Span::new(lo.saturating_sub(buffer).max(0), hi);

    // Combine already-committed active allocations (buffer-extended) with all batch members,
    // then look for any region where the concurrent count EXCEEDS capacity (>= capacity + 1).
    let mut allocs = collect_active_allocs_with_buffer(rs, &window, now, buffer, None);
    allocs.extend_from_slice(&members);
    allocs.sort_by_key(|s| s.start);

    // Saturating: capacity is untrusted, and u32::MAX + 1 would panic under overflow-checks.
    // At the saturated value the threshold is unreachable (alloc counts are batch-bounded), so
    // a u32::MAX-capacity resource correctly never rejects on concurrency.
    //
    // Only where a member lies: time between two members can already be past a capacity that was
    // lowered since, and the batch adds nothing to it.
    let overfull = compute_saturated_spans(&allocs, rs.capacity.saturating_add(1));
    if overfull.iter().any(|span| members.iter().any(|m| m.overlaps(span))) {
        return Err(EngineError::CapacityExceeded(rs.capacity));
    }
    Ok(())
}

/// Collect active allocation spans extended by buffer_after.
fn collect_active_allocs_with_buffer(
    rs: &ResourceState,
    query: &Span,
    now: Ms,
    buffer: Ms,
    exclude: Option<Ulid>,
) -> Vec<Span> {
    let mut allocs = Vec::new();
    for interval in rs.overlapping(query) {
        if Some(interval.id) == exclude {
            continue;
        }
        match &interval.kind {
            IntervalKind::Hold { expires_at } if *expires_at <= now => continue,
            IntervalKind::Hold { .. } | IntervalKind::Booking { .. } => {
                let effective_end = interval.span.end.saturating_add(buffer);
                allocs.push(Span::new(interval.span.start, effective_end));
            }
            _ => {}
        }
    }
    allocs.sort_by_key(|s| s.start);
    allocs
}
