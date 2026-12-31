# src/engine: the kernel

Read `../../CLAUDE.md` first. This file adds the rules that apply only inside the kernel.

## PROTO-AUTH-00, the one invariant of this directory

**The kernel takes `(Command, idempotency Ulid, integer now)` and nothing else.**

No secret, token, identity, price, ACL principal, or PII crosses into `src/engine`. Auth is a gate
*above* `Command` dispatch. Payment is a side-channel keyed by the kernel idempotency `Ulid`.

This is why the entire auth, capability, payment and federation story needs **zero** change in here,
and it is the reason the kernel can later be carved into its own crate. If a change to this directory
needs to know *who* is asking or *what it costs*, the change belongs at the edge instead. Say so and
move it rather than threading a parameter through.

Related anti-requirements: **NOT-01** keeps timezones out of the kernel (they enter at the MCP layer
and nowhere else). **NOT-02** keeps the kernel pure to time.

## Time

Never call `SystemTime::now()`. Every wall-clock read goes through the injected `Clock`
(`../clock.rs`), reached as `self.now_ms()` or `engine.now_ms()`. This is enforced two ways
(`scripts/check-no-ambient-time.sh` and a `clippy.toml` `disallowed-methods` rule) and it is what
makes a run reproducible from a seed.

Expiry and elapsed-time comparisons are a separate, still-open problem: today they compare against
`CLOCK_REALTIME`, which can step backward. Before changing anything in that area read FED-AUTH-09 in
`../../docs/AUTH-AND-PAYMENTS.md`, which has the worked design. Do not invent a monotonic-delta
scheme; `CLOCK_MONOTONIC` does not survive a restart and this is a replay system.

## The WAL is append-only and versioned

The `FORMAT_VERSION` doc comment in `../wal.rs` classifies every change:

- **Safe**: adding a new `Event` *variant* at the end. bincode indexes variants in declaration order.
- **Breaking**: adding, removing or reordering a field inside an existing variant, or changing what a
  field's value means. Records before and after are indistinguishable by length and CRC, so nothing
  but `FORMAT_VERSION` catches the difference.

A breaking change without a version bump is data-destroying, not merely wrong: mid-log the node will
not start, and at the tail `Wal::open` truncates and fsyncs, destroying an acknowledged booking. The
`format_fingerprint` tests at the bottom of `../wal.rs` fail on either class without a bump, and their
failure message says what to do.

## Locks

Lock ordering already exists and is ABBA-safe (`lock_resources` locks in ascending id order). Never
hold a resource write guard while awaiting another resource's lock; collect what you need from
ancestors *before* taking the guard, which is what `collect_inherited_rules` is for.

A write takes a resource's lock through `lock_resource` (or `lock_resources`, which uses it), never
from an `Arc` it fetched itself. The resource can be deleted while the write waits, and a write to a
deleted one is acknowledged and then nowhere. `tests/deletion.rs` pins this per kind of write.

## Two write paths (#25)

- **`persist_early`** for writes that only take time away: holds, bookings, commits and their
  batches. Queue the record and apply it under the lock, release the lock, then wait for the flush,
  so reads never wait out an fsync and writers on one resource share one. Queue *before* applying:
  that is what keeps a compaction snapshot from ever holding a change whose record was not queued.
- **`persist_and_apply`** for everything that can free time or reshape a resource: releases,
  cancellations, rules, resources. On disk first, visible after, lock held throughout.

A write moves from the second to the first only if a reader seeing it early can show **less**
availability, never more. `tests/read_path.rs` pins both sides.

A list may for a few milliseconds show a booking that a crash still takes back. A refusal because an
id is gone or taken, and a lookup of one hold or booking by id, may not: `wire::execute_command`, which
every answer passes, waits with `Engine::settled` before it sends one (INV-12). Whoever answers from
the engine by another way must do the same, with no lock held.

Memory never changes without a record in the log, garbage collection included. An id freed only in
memory can be used again, and a restart then brings the old entry back beside the new one. Collection
is the one write that frees time on the early path: what it frees is long past.

The first path is safe only because a failed flush **stops the tenant** (the WAL `Writer`): every
later write and compaction is refused, so memory that ran ahead of the disk is never built on or
written out, and the tenant manager rebuilds the tenant from its log on next use. Do not weaken
the stop into "recover and carry on", which is what made the old path safe and this one not.

## Failure direction

When a change has a failure mode, choose the direction that shows **less** availability. A reader
briefly seeing an allocation that a later crash loses is safe. A reader seeing a held slot as free is
INV-01 violated, and INV-01 is the product.
