# Changelog

All notable changes to deltat are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/), and the project aims to follow
[Semantic Versioning](https://semver.org/) once the wire/storage format is frozen for 1.0.

## [Unreleased]

### Changed
- **People booking several seats at once no longer queue for the disk one after the other.** Multi-row
  statements now share a flush with whatever else is waiting, as single rows always did. With 16 callers
  holding three seats each, one took 98 ms and now takes 12 ms (medians, M3 Pro).
- **On a server with one core, reads no longer wait for the disk.** Each write held the only worker thread
  until its flush was done. With four callers writing, a read took 32 ms and now takes 0.18 ms (medians,
  M3 Pro, one worker thread), and a disk that hangs no longer stops reads.
- **Large tenants no longer stop for a log rewrite every few seconds.** All writes wait while the log is
  compacted. That happened after every 1,000 changes, however large the log, and now once the log has
  doubled. `DELTAT_COMPACT_THRESHOLD` is still the least number of changes. The log can take up to about
  twice the space it needs in between. With 500,000 bookings the longest wait was 7.5 s and is now 0.08 s.
- **Past bookings are collected every hour**, not every minute, because each time the log is rewritten.
- **Holds that run out at the same moment are free at the same moment.** They were released one after
  the other, each with its own wait for the disk: 0.7 s for 300, now 4 ms.
- **`SELECT * FROM resources WHERE parent_id = '…'` reads only the children.** It went through every
  resource of the tenant: 0.45 ms among 5,000, now 0.06 ms and the same for any number.
- **Watching a calendar no longer costs memory after the last watcher has left.** About 60 KB stayed until
  the resource was deleted. After 10,000 calendars had been watched once, the server held 642 MB, now
  165 MB.

### Fixed
- **A damaged record length no longer cuts off the bookings behind it.** If the length of a record in the
  last megabyte of the log was damaged, opening the log took everything from there on for a torn last
  write and removed it for good. The log is now refused and left as it was, as for any other damage in
  the middle.
- **A write refused because the disk failed no longer comes back.** Its record could be whole in the log
  although its caller had been told it failed, and the rebuilt tenant then showed that booking.
- **A full disk stays as full as the data makes it.** A compaction that ran out of space left its
  half-written copy behind, which took the last free space. It is now removed, also after a crash.
- **Zeros at the end of the log after a power loss no longer keep a tenant from opening.**
- **A second server on the same data directory refuses to start.** Both accepted the same times, and a
  compaction by one threw away what the other had written: 300 of 800 bookings in a test. **A rolling
  update, which starts the new version before it stops the old one, now fails instead of losing
  bookings**; stop the old one first. 0.6.0 and older do not take part in this, so the first update to
  this version needs that care too.
- **A server that cannot write its own log keeps running.** With that log on a full disk, or its
  collector gone, the whole server ended.
- **Stopping the server no longer takes ten seconds while an app is connected.** It waited for idle
  connections to close by themselves. Now only running statements are waited for.
- **A data directory that cannot be written to is reported at the start**, not with the first booking.

## [0.6.0] - 2026-12-30

The WAL format is unchanged (still 2): 0.5.0 can read what this release writes, so rolling back needs
no restore. It brings the bugs below back.

What a caller is most likely to notice: committing an expired hold is always refused, with 42704 where it
was 40001 if somebody else had taken the time; an INSERT of several resources or rules is all or
nothing; and INSERT replies say `INSERT 0 <rows>`.

### Added
- **Look up one hold or booking by its id**: `SELECT * FROM holds WHERE id = '…'` and the same for
  `bookings` return one row or none. A client whose commit was refused the second time it sent it can
  now tell "the first one booked it" from "the hold ran out" without knowing the resource. The id must
  be the only condition; combined with another it is still refused.
- **The DETAIL of a refused hold or booking now says what is in the way**: `"blocked_by": "hold"` or
  `"booking"`. A hold runs out, so waiting can help; a booking does not. It names no id, owner or
  expiry. When a hold is in the way, DETAIL is sent even if there is no other time to offer. The
  payload is still version 1, and the field is absent when the calendar is closed for that time. As
  before there is no DETAIL at all when a booking is in the way and nothing else is free, for
  multi-row writes, and for a commit on a resource that has a parent or no opening hours of its own,
  so a missing DETAIL does not tell which one it was.
- **A test that compares a whole tenant with a simple model** through random sequences of every write,
  clock steps, compactions and restarts, with writes that overlap. It found three of the bugs fixed
  below, and a normal run takes about two seconds.

### Changed
- **Loading many resources or rules in one statement waits for the disk once**, instead of once per
  row. 1,000 rows took 3.0 s and now take about 10 ms (measured on an M3 Pro's SSD).
- **Such a statement is now all or nothing.** A refused row used to leave the rows before it in place.
  One exception for rules: opening time on a resource after changing the rules of one of its ancestors
  in the same statement first writes every rule listed before it, and those stay if a later one is
  refused. A crash during the write can still keep the first rows; the caller then never got an answer.
- **Listeners get such a statement's changes all at once**, as they do for a batch of bookings. One
  that falls more than 256 changes behind gets the usual `Lagged` notification and should read again.

### Fixed
- **A refusal or a lookup by id no longer rests on a write that a crash can still undo.** While a
  commit was on its way to disk, repeating it was refused as already done. If the server died or the
  disk was full at that moment, the booking was gone. Refusals with 42704 or 23505, and reading one
  hold or booking by its id, now wait for the writes under way in that tenant, and fail with 58030 if
  those fail. Lists and availability answer at once, as before: a list may for a few milliseconds show
  a booking that a crash still takes back.
- **A write that waits while its resource is deleted is now refused.** A booking, hold, rule or update
  sent at the same moment as the delete could be answered OK and then be nowhere, and its id could not
  be used again. It now gets the usual not-found error.
- **The ids on a deleted resource stay free after a restart.** The running server freed them; a restart
  took them back for good, so using one again was refused as already existing.
- **One id can no longer end up on two resources.** Two writes with the same id for a rule, hold or
  booking, sent at the same moment to different resources, could both be answered OK. Cancelling or
  removing by that id then reached only one of the two. The second is now refused as already existing.
- **A batch of bookings or holds counts in full against a resource's limit.** Only a resource that was
  already full refused a batch, so one batch could go up to 999 entries past the limit. A repeated
  batch on a full resource now hears that it already went through, not that the resource is full.
- **A batch is no longer refused because of a full time it does not touch.** After a resource's capacity
  was lowered, a time could hold more than the new capacity. Several bookings or holds sent together
  were refused if such a time lay between two of them, although each was accepted on its own.
- **An id used again after garbage collection no longer brings the old booking back.** Collecting a
  long-past booking frees its id, but the log did not know. A restart before the next compaction
  showed both the old and the new booking under one id. If a compaction was running at that moment,
  the restart kept the old one and lost the new, and the new one's slot could be sold twice.
- **A log compaction can no longer lose a new resource or bring back a deleted one.** A resource
  created or deleted in the instant between its disk write and its change in memory was missed when a
  compaction started right then. The running server still answered correctly; after the next restart
  the new resource was gone, with every rule, hold and booking on it, or the deleted one was back. The
  window was microseconds wide.
- **An id used again during a log compaction is no longer lost.** Cancelling a booking and booking
  again with the same id, or deleting a resource and creating it again, while a compaction was running
  lost the second write at the next restart, and with a lost booking its slot could be sold twice.
- **A compaction that fails halfway no longer leads to lost writes.** If the new log file could not be
  opened after it had replaced the old one, the server went on writing to the replaced file, which no
  restart reads. It now opens the new file first, and refuses writes if the replacement may not survive
  a power loss.
- **An expired hold can no longer be booked.** For the few seconds between a hold running out and the
  reaper sweeping it, a commit still went through if nobody had taken the span, so the same call
  succeeded or failed depending on the sweep. It is now refused with SQLSTATE 42704 and the message
  `hold expired: <id>`. This never double-booked. When someone had taken the span the refusal used to
  be 40001; it is 42704 now too. On a resource with its own opening hours and no parent, a single
  hold's refusal still carries alternatives in DETAIL, the same span among them if it is free:
  place a new hold on it.
- **`retry_same_span` in DETAIL is false whenever the calendar is closed for the refused span.** It
  used to be read from the kind of refusal, so a commit refused after the owner had closed the time
  said that asking again could work.
- **Prepared queries return results in the format the client asked for.** Every column was sent as
  text whatever Bind requested. A client that reads results in binary, such as `tokio-postgres`,
  failed on `start`, `end` and other numbers, and read `blocking = false` on a rule as true without
  an error. Clients that ask for text, and the simple protocol, get the same results as before. A
  Bind that lists fewer result formats than the query has columns is now refused with `08P01`.
- **INSERT replies carry the command tag Postgres sends**, `INSERT 0 <rows>`. They said
  `INSERT <rows>`, so `psql` printed `could not interpret result from server` after every INSERT
  and psycopg reported a `rowcount` of -1, although the row was written. UPDATE and DELETE replies
  are unchanged.

### Security
- **Dependencies updated past known advisories** (`cargo update`, no `Cargo.toml` change). The
  ones on deltat's serving path: rustls 0.23.36 to 0.23.49 (TLS 1.3 messages accepted across
  encryption levels, ServerHello key-exchange downgrade, Brotli certificate decompression memory,
  session secrets in `Debug`), rustls-webpki 0.103.9 to 0.103.17 (name constraints, CRL matching
  and a CRL parsing panic, distrusted intermediates), aws-lc-sys 0.37.0 to 0.48.0 (X.509 name
  constraints, PKCS7 verification, AES-CCM timing), tokio 1.49.0 to 1.54.2, serde_json 1.0.149
  to 1.0.157 (stack overflow on deep untrusted input, `RawValue` validation), postgres-protocol
  0.6.10 to 0.6.13 (via pgwire; SCRAM iteration count, `hstore` decode panic), h2 0.4.13 to
  0.4.21 and crossbeam-epoch, rand and rustix. tokio-postgres 0.7.16 to 0.7.19 is a
  dev-dependency used by the test suite only. rkyv dropped out of the tree.
  Still flagged, as unmaintained only: bincode (the WAL encoding), chrono and rustls-pemfile.
- TLS setup names the aws-lc-rs provider explicitly, because rustls 0.23.49 deprecates the
  process-default `ServerConfig::builder()`. It is the same provider and the same protocol
  versions (TLS 1.3 and 1.2) as before.

## [0.5.0] - 2026-10-04

The WAL format is unchanged (still 2), so 0.4.0 can read what this release writes and rolling
back needs no restore.

### Changed
- **Reads no longer wait for writes to reach disk** (#25). A hold, booking or commit is applied
  before its fsync and the resource lock is released while the fsync runs, so reads on that
  resource stop queuing behind it, and concurrent writers on one resource share a flush. Measured
  on the stress bench (phase 3, one resource, ten readers): with one writer, read p50 2.94 ms to
  0.15 ms and reads/sec 3,754 to 62,239; with eight writers, read p50 24 ms to 0.13 ms, reads/sec
  438 to 71,803 and writes/sec 346 to 1,532. Releases, cancellations, rules and resources keep the
  old order, because seeing them early could show time as free that a crash would take back.
  Notifications are still sent only once an event is on disk, now in log order.
- **A failed WAL flush stops the tenant until it is rebuilt.** It used to carry on after
  truncating the torn tail; since changes now reach memory before disk, it refuses every further
  write and compaction instead, and the next query rebuilds the tenant from its log, keeping open
  LISTEN subscriptions. Acknowledged data is unaffected; the writes that failed fail.

### Security
- **Notifications no longer carry booking labels** (AUTHZ-07, first half). A label is whatever
  the booker typed, often their name, and notifications are what gets passed on: an app that
  forwards changes to browsers watching a public page, an agent reading a change stream
  unprompted. Every one of them received it. Inside deltat, any connection that may LISTEN may
  still read labels with SELECT; this closes the push path only. `BookingConfirmed` payloads now send
  `"label": null` with the key where it always was, so parsers keep working, but a client that
  displayed the label from the notification now has to read it with the booking
  (`SELECT * FROM bookings`). Hold ids and resource names are still sent; that half of AUTHZ-07
  is open.

## [0.4.0] - 2026-10-04

### Added
- **Hold several resources at once, and book them all or none.** A camera body, its lens and the
  crew; an operating room, the surgeon and the anaesthetist; an appointment and the drive to it.
  A multi-row `INSERT INTO holds` now holds every row or none, across resources, where it used to be
  refused. `INSERT INTO bookings (id, hold_id, label)` books every listed hold or none, each booking
  taking its hold's resource and span, and is one WAL record, so neither a competing writer nor a
  crash can leave some of the kit booked and the rest free. The existing
  `UPDATE holds SET booking_id = ...` commit is unchanged on the wire, and both statements share one
  commit path: a single hold refused by either is offered alternatives; a kit is offered none.
- **An ending says when it was and why.** `HoldReleased` and `BookingCancelled` notifications now
  carry the `span` that ended, and a released hold says `"reason"`: `"released"` (a DELETE),
  `"expired"` (the reaper) or `"committed"` (turned into a booking, with that `"booking_id"`; its
  `BookingConfirmed` follows). Before, both arrived as a bare id whose interval was already gone, so
  a subscriber could not say which time had become free, and a commit read as "free" an instant
  before it read as "booked". The fields are added inside the existing variant object, so a client
  that does not know them reads exactly the payload it always did. They are notification-only: the
  WAL record format is unchanged.
- **A lagging listener is told.** When a subscriber falls behind, it now receives
  `{"Lagged": {"missed": N}}` in place of the dropped notifications, instead of only a metric
  increment. A client that keeps a running picture of a calendar could not otherwise tell a gap from
  a quiet stream. This covers a client that stops reading, too: each connection's queue of pending
  notifications is now bounded (`NOTIFY_QUEUE_PER_CONNECTION`, 1024), so a slow reader makes its
  forwarders fall behind the ring and is told, where before the server queued for it without limit.
- **`SELECT * FROM resources WHERE id = '...'`.** An existence check for one resource, answered by a
  direct lookup under that resource's lock alone. Reads of an unknown resource's availability, holds
  or bookings come back empty rather than as an error, so a client that wants to tell "wrong id" from
  "empty calendar" previously had to fetch every resource in the tenant. Any other resources filter
  is still refused rather than ignored.

- **A refusal now says when, not just no.** When a hold or booking is refused because the span is
  taken, the resource is at capacity, or the time is outside open hours, the same error carries up
  to three spans of the same duration that were free at that instant, in the standard PostgreSQL
  `DETAIL` field as JSON, with a sentence in `HINT`. `psql` prints it as an ordinary `DETAIL:` line
  and every driver already surfaces the field, so this is not a protocol extension. An agent that
  loses a race can counter-offer in the same turn instead of spending a round trip asking what it
  should have asked for, which on a live phone call is the difference between a pause and silence.

  **Nothing is reserved.** An offered span is free for anyone else too, and the payload says
  `"reserved": false` rather than leaving a reader to infer it. Taking one means placing a hold like
  any other caller. Handing out a commitment nobody asked for would be worse than the refusal it
  replaces.

  Offers are computed under the write guard that produced the refusal, at the same instant, so an
  offer can never be the span that was just refused, and every offered span is one the write path
  accepts (asserted by feeding each one straight back in). A run is offered only if it fits the
  request plus the resource's `buffer_after`, because a booking's effective footprint includes its
  turnaround tail. `DELTAT_COUNTER_OFFER=0` disables the feature; a refusal with nothing to say
  emits no `DETAIL` at all, so its absence is a legal state rather than a signal.

  Not covered: batch inserts carry no offers, because N alternatives on a capacity-1 resource all
  collapse onto the same free run and substituting two of them is a guaranteed fresh conflict. The
  honest shape there is a re-plan, which is a different feature.

### Security
- **A conflict no longer names the allocation that won.** `conflict with allocation: <ulid>` became
  `span is already allocated`. The previous message handed a losing caller the identifier of an
  allocation it has no other way to see, so cheap failing `INSERT`s enumerated every allocation on a
  resource the caller cannot read, and `cancel_booking` takes an id and nothing else, so what could
  be enumerated could be cancelled. Audit 2026-08-26, ship-blocker 2, and half of the chain in
  ship-blocker 4. Scoping cancellation to a principal is the other half and is not in this release.
- `ClosedBySchedule` and `NotCoveredByParent` stop rendering `{:?}` over a `Vec<Span>` into the
  error message, which leaked internal struct formatting to any client. They report counts; the
  spans themselves belong in `DETAIL` where a client can parse them.

### Fixed
- **A LISTEN over the per-connection limit is refused instead of silently ignored.** It used to
  answer success and then never deliver anything, because the limit
  (`MAX_SUBSCRIPTIONS_PER_CONNECTION`, 100) was only checked later, when the forwarder was set up.
  It now fails with SQLSTATE `54000`; listening again to a resource already listened to still
  succeeds.
- **`WHERE` clauses on `bookings` and `holds` reads are honoured instead of silently dropped.**
  `SELECT * FROM bookings WHERE resource_id = 'X' AND start >= 1000 AND "end" <= 2000` used to
  return *every* booking on the resource, with a success code and no warning: the parser collected
  the `resource_id` and ignored the rest of the clause. Span predicates (`start` and `"end"` with
  `<`, `<=`, `>`, `>=`, `=`) now filter as written, with the literal meaning SQL gives them, so
  `start >= A AND "end" <= B` is containment rather than a re-interpreted overlap window.
  Anyone connecting a plain Postgres client, which the README invites, was affected; the
  TypeScript SDK was not, because it windowed client-side precisely to work around this.
- **On `bookings`, `holds` and `rules`, a predicate the parser cannot honour is now an error rather
  than a no-op.** Filtering on a column the engine does not index (`label`, `expires_at`) or with
  an operator it cannot apply returns `unsupported` instead of quietly answering a different
  question. Wrong rows under a success code is the worst failure mode a database has, and the
  silent catch-alls on those three reads are gone. `rules` had the same bug as `bookings`:
  `WHERE resource_id = 'X' AND start >= 99999` returned every rule on the resource.

  **Now covered too** (#37, below): `availability`, and the clauses no read honoured.

- **`availability` refuses a filter it cannot honour, and repeated bounds intersect.** Three
  separate paths used to discard part of the clause and answer anyway. The sharpest was
  `min_duration > 500`: a recognised column with an operator the walk skipped, so the caller was
  handed slots too short to book. `label = 'x'`, `BETWEEN`, `NOT (...)`, `IN` on anything but
  `resource_id`, and `IS NULL` were all dropped the same way, and a parenthesised clause such as
  `WHERE (resource_id = 'X' AND start >= 1000)` vanished entirely, because `Expr::Nested` had no arm.

  Repeated bounds were resolved last-write-wins rather than intersected, so
  `start >= 1500 AND start >= 1000` yielded `start = 1000`. That is **wider** than asked for, which
  on an availability read means offering time the caller explicitly excluded. `AND` means both
  bounds hold; they now intersect regardless of the order they appear in.

  `min_available` and `min_duration` are query parameters wearing a predicate's clothes rather than
  filters on returned columns, so the accepted set is written out explicitly instead of inferred.

- **A read refuses `ORDER BY`, `LIMIT`, `OFFSET`, a column list, `DISTINCT`, `GROUP BY`, `HAVING`,
  `JOIN`, CTEs and row locks** instead of parsing and discarding them. `LIMIT 200` returned every
  row, `ORDER BY start DESC` returned rows in store order, and `SELECT start` returned all columns.

  Refusing is the reversible direction: a caller who needs `LIMIT` can be given it later without
  breaking anyone, while a caller that has silently been receiving unlimited rows cannot be
  un-broken once it depends on them. Nothing in this repo or the SDK sends any of these, and GUI
  data browsers cannot connect regardless, since there is no `pg_catalog` to introspect.

- **The availability shape classifier and the filter extractor now share one traversal.** They were
  three hand-written walks that had to agree, each carrying a comment promising it mirrored the
  others exactly. The `Expr::Nested` fix above taught one of them to descend parentheses and left
  the other two behind, so `resource_id IN (a,b) AND (min_available = 2)` discarded the threshold
  and answered per-resource, and `(resource_id IN (a,b)) AND min_available = 2` reported
  `missing filter: resource_id` with the filter plainly present. One flattening step now defines
  what a conjunct is; the classifier and the extractor only differ in how they read each leaf.

- **`availability` refuses a resource or threshold it cannot answer.** `min_available` with a single
  `resource_id =` was parsed and dropped, because the single-resource read has nowhere to put it, so
  "when are two of these free" answered "when is it free". Two resource selectors
  (`resource_id = 'a' AND resource_id = 'b'`, or `=` alongside `IN`) left one silently winning.
  `min_available = 0`, and any value above the number of resources listed, were accepted and then
  returned nothing forever, which on a booking read is indistinguishable from "nothing is free".

- **`INSERT` refuses a column the table does not have.** `INSERT INTO resources (id, capacty)
  VALUES ('X', 5)` created a **capacity-1** resource and reported success, so a room meant to take
  five concurrent bookings took one and nothing said so until the sixth caller was refused.
  `bookings` already had this guard; `resources`, `rules` and `holds` did not. There is now one
  implementation taking the known column set as an argument, rather than four places expected to
  remember.

- **Writes refuse `RETURNING`, `ON CONFLICT`, and the clauses they silently discarded**
  (`UPDATE ... FROM`, `DELETE ... USING / ORDER BY / LIMIT`, multi-table `DELETE`). `RETURNING id`
  asked for the row just written and received a bare command tag. `ON CONFLICT` is worse than
  ignored: a reused entity id has been an outright error since `8cf7bccb`, so the one statement
  written specifically to tolerate duplicates is the one that fails on them.

- **A schema qualifier that is not `public` is refused.** `otherschema.bookings` was answered from
  `public`. deltat has one namespace per tenant and the tenant is the connection's database name,
  so collapsing schemas silently means a caller reads something other than what it named.

### Security
- **`UPDATE` refuses a column the table does not have, instead of reporting a write that never
  happened.** `UPDATE resources SET capcity = 5 WHERE id = 'X'` (a typo) replied `UPDATE 1`, changed
  no field, and still appended a no-op `ResourceUpdated` record to the WAL. The same held for
  `rules` and `holds`. A write that reports success and does nothing is worse than a wrong read,
  because the caller has no reason to look again. Refusals name the assignable columns, since the
  overwhelmingly likely cause is a misspelling.

- **Reusing an entity id no longer strands an interval.** `INSERT INTO holds`, `INSERT INTO
  bookings` and `INSERT INTO rules` now reject an id that is already in use, anywhere in the
  tenant, with SQLSTATE `23505`. Previously nothing caught a reuse: the conflict check skips
  expired holds and never runs at all when the new span does not overlap, and the interval store
  did not deduplicate. A client retrying with the same id, which is ordinary behaviour after a
  timeout, could therefore create a second interval carrying that id. Removing one copy unmapped
  the id, leaving the other unreachable by release, commit, cancel or the reaper: it kept
  occupying a slot against the per-resource interval cap and came back on every replay. If you
  were relying on a re-`INSERT` silently succeeding, mint a fresh id instead.
- **The same rejection now covers `commit_hold` and multi-row `INSERT INTO bookings`,** which the
  first pass missed. The guard was wired into three of the five write paths, so the identical
  stranding was still reachable through `UPDATE holds SET booking_id = $1 WHERE id = $2` (the SDK's
  own commit path, and the one an agent uses most) and through a batch insert. A batch is also
  checked against itself: two rows sharing one id are rejected, which no amount of inspecting
  existing state can catch because neither row exists yet. Rejection happens before the WAL append,
  so a refused commit leaves the hold live and a retry with a fresh booking id still has something
  to commit.

### Changed
- **WAL format 2.** Committing a hold now writes one `HoldsCommitted` record instead of a release and
  a booking, so a crash can no longer keep the release and lose the booking. Data written by 0.3.0
  is kept as it is: on first open the log's header is restamped to 2 and every record replays
  unchanged. **An older deltat refuses to open the log after that**, so to roll back past this
  release, restore the data directory from before the upgrade.
- Notification payloads are serialized at most once per change, on first use, and shared by every
  subscriber, instead of once per subscriber; a change nobody listens to is never serialized. Their
  bytes are unchanged for every event except the endings described under Added, which append their
  new fields after `id` and `resource_id`.
- **Breaking, in the honest direction:** a read whose `WHERE` clause previously "worked" by having
  part of itself discarded now fails with `unsupported`. Any caller relying on that silence was
  already receiving rows that did not match what it asked for.
- The WAL format version is read back and an older log is migrated in full on open, rather than
  the version being parsed and discarded (#33). A mixed-version log, which an older binary would
  have truncated at the tail and thereby dropped an acknowledged booking, can no longer exist.

## [0.3.0] - 2026-08-26

The observability release, plus the two things that make a published container safe to upgrade
into: a versioned storage format and an automated image pipeline.

### Added
- The WAL carries a format version. Records are bincode and carry no schema of their own, so a
  future format change would previously have been read as garbage; a binary now refuses to open a
  log written by a newer deltat and says so. Logs written before this release have no header, are
  still read exactly as they are, and gain one the first time they are compacted.
- Official container images at `ghcr.io/open-deltat/deltat`, built for `linux/amd64` and
  `linux/arm64` and published automatically when a `v*` tag is pushed. `docker-compose.yml` now
  runs the published image against a named volume, so upgrading is `docker compose pull` and your
  data stays put; `docker-compose.build.yml` is the overlay for building from a checkout instead.
- `RELEASING.md` documents the release runbook, including what to do when the storage format
  changes.
- The `/metrics` endpoint (`DELTAT_METRICS_PORT`) now reports what the server is actually doing:
  per-command query rates and latencies labelled by tenant with error kinds split out, connection
  churn and close reasons, WAL flush and compaction timing, a per-tenant poisoned-WAL gauge, the
  hold funnel (placed, committed, released, expired), booking and GC counters, rejected statements,
  and dropped LISTEN notifications. Documented metric by metric in `docs/OBSERVABILITY.md`, with an
  importable Grafana dashboard in `grafana/deltat.json`.
- Machine-readable logs: `DELTAT_LOG_FORMAT=json` switches output to newline-delimited JSON for log
  collectors, `RUST_LOG` filtering is honored and documented, and a panic in a connection task is
  routed through the log stream instead of dying on stderr outside it.
- A slow-query log: statements at or over `DELTAT_SLOW_QUERY_MS` are logged at `warn` with the
  command and tenant, never the statement text, and counted, so a latency regression names its
  culprit. This is the `log_min_duration_statement` equivalent Postgres operators expect.

### Changed
- Errors cross the wire with real SQLSTATEs instead of a catch-all `P0001`. Retryable contention (a
  lost race for a span, or capacity filling first) reports `40001`, the code PostgreSQL drivers
  already treat as "retry"; client mistakes and server faults report their own codes, so a caller
  can branch on the class of failure instead of parsing message text.

All of it stays off by default and is switchable independently: no `DELTAT_METRICS_PORT` means no
endpoint and no per-query recording at all, and logs stay human-readable unless asked otherwise.

## [0.2.0] - 2026-08-26

The security and durability release. A full-repo audit produced 24 confirmed findings across
deltat and its SDK; all 17 deltat findings are closed here, each with a regression test written
red first.

### Added
- `commit_hold` is reachable over the wire as `UPDATE holds SET booking_id = $1 [, label = $2]
  WHERE id = $3`, replying `UPDATE 1`. Converting a hold into a booking is now one atomic
  statement, closing the race where a competing booker could steal the span between a release
  and an insert. Documented in `docs/FORMAT.md`.
- `DELTAT_MAX_HOLD_TTL_MS` (default 1 hour) caps hold lifetime; `place_hold` clamps a requested
  `expires_at` to the server clock plus this ceiling, so a skewed or hostile client clock can no
  longer park a hold the reaper never releases.
- `DELTAT_TENANT_PASSWORDS` takes comma-separated `tenant:password` pairs. A tenant with an entry
  accepts only its own password; `DELTAT_PASSWORD` covers the rest. Malformed or duplicate entries
  fail startup rather than silently weakening auth.
- Integration coverage at the protocol seams: the extended query path (Parse/Bind/Describe/Execute,
  the surface Bun SQL and postgres.js use), wrong-password rejection, and database-name to tenant
  isolation, each driven through a real client socket.
- Property and fuzz tests for the availability read path and the SQL parameter boundary, a stateful
  capacity property, multi-resource sweep and corrupt-store tests, and end-to-end pgwire tests for
  the hardened paths. CI also runs the release profile.

### Security
- An unset `DELTAT_PASSWORD` now generates a random 160-bit password printed once at startup
  instead of defaulting to the known string `deltat` on `0.0.0.0` without TLS. `docker-compose`
  refuses to start without an explicit password. `SECURITY.md` documents the trust model.
- Password comparison is constant time. The previous handler short-circuited on byte equality,
  leaking length and prefix-match timing for the credential that is the whole security boundary.
- `$N` parameter indices are capped at 65535 (the Bind-message ceiling). An 18-byte statement such
  as `SELECT $9999999999` previously sized an allocation from the raw index and aborted the whole
  multi-tenant process.
- The availability read path no longer overflows `i64` on untrusted query bounds, `$N`
  substitution no longer overflows `usize` on a long digit run, WAL replay rejects an implausible
  length prefix before allocating, negative `min_available` is rejected at the SQL boundary, and
  the shared password is redacted from `DeltaTAuthSource`'s `Debug`.

### Fixed
- A torn or corrupt record at the WAL tail no longer poisons the log: `Wal::open` truncates back
  to the last good record boundary, so writes acknowledged after a crash survive later replays
  instead of vanishing behind the tear. Corruption in the middle of the log is now a hard error
  rather than a silent stop.
- Events acknowledged during the compaction window are carried into the compacted file. The writer
  opens a recording window on `CompactBegin` and appends recorded events to the snapshot before the
  rename, so the swap stays atomic and an acknowledged write is no longer erased by a stale
  snapshot.
- The parent directory is fsynced after the compaction rename. Without it a power loss could
  resurrect the pre-compaction inode and lose every record acknowledged since the swap.
- The write path honors rules (T-03, recorded as AVAIL-16). Admission previously weighed
  allocations only, so a booking at an instant the read path reports closed or blocked was accepted
  and durably committed. `place_hold`, `confirm_booking`, and every batch member now check the
  effective open windows, rejecting with the new `ClosedBySchedule` error.
- The non-blocking OVERRIDE is window-independent. The own-versus-inherited base decision keyed on
  whether a rule overlapped the query window, so the same instant read open in a narrow query and
  closed in a wide one.
- Hierarchy DDL is serialized under a tenant topology mutex. A concurrent create and delete of the
  parent could durably commit a child whose every availability query errors `NotFound`. Replay
  sweeps pre-existing WALs for orphans and detaches them to roots.
- `list_resources` awaits read locks instead of skipping rows on `try_read` failure, which under
  ordinary write load returned an incomplete list with a success status.
- GC retains a booking until its `buffer_after` tail passes the cutoff, so a slot rejected at 15:00
  is no longer accepted at 15:01 after a reaper cycle.
- `check_batch_capacity` no longer panics at capacity `u32::MAX`, and capacity `0` is rejected at
  create and update instead of silently behaving as `1` (documented under MODEL-03).
- `INSERT INTO bookings` resolves every field by the declared column list. Reordering `id` and
  `resource_id` previously swapped them silently, landing a booking on the wrong resource with
  success reported.
- Multi-row `INSERT INTO holds` is rejected rather than truncated to the first row and reported as
  success.
- `delete_resource` no longer panics on a TOCTOU unwrap and reclaims its notify channel; WAL
  compaction awaits a read lock rather than `try_read().expect()`; the GC cutoff subtracts
  saturating and a negative `DELTAT_GC_RETENTION_MS` is clamped at parse time.

### Changed
- `schema_for_sql` derives the Describe schema from the parsed SQL AST instead of scanning text.
- The 6466-line `src/engine/tests.rs` is split into banner-aligned submodules under
  `src/engine/tests/` with a shared helpers module. Pure mechanical move: 433 lib tests before and
  after, identical leaf inventories.
- Test helpers namespace their temp directories per process, so parallel `cargo test` runs no
  longer delete and replay each other's WAL files.
- Removed the orphaned duplicate TypeScript client and the unused `VERSION` file; added crate
  metadata and corrected the README architecture, env, and demo tables.
