# Live histogram service

A local TCP service for integer telemetry. Each newline-delimited JSON request produces one response on the same connection. `sample` ingests a value, `snapshot` returns edge positions and exact counts, and `replace` takes new `edges` with the current `expected_version`. A value equal to an edge goes into the bucket on its right.

The service retains a bounded number of exact values and aggregates older samples. Replacement can merge populated historical intervals but rejects any edge that would divide one. Updates and snapshots are atomic across client connections. The process keeps its state in memory.

Python 3.11, standard library only. The demo uses synthetic integers and starts its own loopback server on an ephemeral port.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B histogram.py --port 7700 --retain 1024 --edges 10 20
```

The demo starts with counts `[1, 2, 1]`, rejects a split at 5, installs `[20, 22]`, and reports `[3, 1, 1]` after one further sample over the same connection.

## Archive-backed repair

When the sampler has archived every raw value that left the exact retention window,
an operator can rebucket it with a layout that used to split a retired bucket. The
service stores only a fixed-size digest of those values, not the values themselves:

* `repair_begin` takes the intended `edges` and `expected_version`; it returns a
  process-unique positive `repair` id and `cutoff`, the number of the last sample
  that has left the exact window (0 if none). Only one repair may be active
  (`repair_busy` otherwise). The old layout keeps serving until the repair succeeds.
* `repair_feed` takes `repair`, `start` and 1–64 `values`, submitting the archive
  in ascending sample-number order. It returns the next expected `next` number;
  gaps or out-of-range submissions report `offset` without advancing progress.
* `repair_finish` reports `incomplete` until positions 1..`cutoff` are all supplied.
  A completed replay whose values or order differ from what the service received
  reports `history_mismatch`, ends the repair and leaves the layout unchanged — even
  when the old bucket counts would have matched. Malformed replay fields report
  `invalid_replay`.
* `repair_cancel` returns `{"cancelled": true}`. After a cancellation, failed finish,
  a successful `replace`, or a budget overrun, the id reports `stale_repair`.

A successful finish increments the layout version once and returns the same object
as `snapshot`, covering every sample received up to that point; `retain` still keeps
the newest samples exact. A repair accepts its first 4096 new samples; the 4097th is
still ingested normally but invalidates it.

## Producer-aware sampling

A sampler can bind a sample to the layout it measured with by sending `sample` with
`producer` (1–32), `seq` (a positive integer that increments per producer) and
`expected_version` (a positive integer). Only the most recent successful request per
producer is remembered:

* Re-sending that request with identical parameters returns the original
  `{"version": …}` without adding a sample or consuming repair budget, even after
  the layout has changed.
* The same `seq` with a different value or version reports `sample_conflict`; a
  skipped or older `seq` reports `sample_order`.
* The next number is accepted only when the version still matches, otherwise it
  reports the usual `stale layout version` and does not consume the number.

Missing or malformed fields report `invalid_sample`. Errors continue to use the
`error` field, and the 4096-byte newline-delimited JSON framing is unchanged.

`acceptance.py` exercises the full scenario (retain 2, edges `[10, 20, 23]`,
131072 archived values); `memory_check.py` runs the same workload against a
separate client process and asserts the service's heap grows by at most 512 KiB.

## Persistent mode (`--state-dir`)

Passing `--state-dir DIR` turns on durable delivery. The first open of an
empty directory creates the state files there; every later open ignores the
startup `--edges`/`--retain` arguments and uses the committed layout, version
and `retain` instead. An exclusive file lock guarantees that only one service
process serves a given directory at a time. Persistent mode accepts signed
128-bit integer samples and edges, and caps `retain` at 1024. Without
`--state-dir` the service stays purely in memory with no disk footprint.

Each successful first-time `sample` (plain or numbered) is appended and
fsynced before its receipt is sent, and gets an `id` starting at 1. The plain
`sample` receipt still contains only the layout `version`, as before; resends,
sequence conflicts and stale layout versions keep their original precedence,
ahead of the capacity check.

Two fixed consumers, `archive` and `audit`, independently receive every
first-time sample in id order:

* `claim` takes `consumer` and `limit` (1–64). It returns `items`
  (`{"id", "value"}` pairs in ascending id order) starting just past that
  consumer's confirmed position, plus the last included id as `end`. With
  nothing new, `items` is empty and `end` is the confirmed position (0 at
  first use). A non-empty batch stays fixed until acknowledged: reconnecting,
  changing `limit` or restarting the service returns the same items.
* `ack` takes `consumer` and `end`. Only the `end` of the consumer's current
  non-empty batch, or the `end` of its latest successful acknowledgement, is
  accepted; the answer is `{"ack": end}`. Re-sending an old acknowledgement
  never changes the current batch. Any other legal integer reports
  `bad_ack`; unknown consumers and missing or malformed parameters report
  `invalid_delivery`. Errors never move progress.

At most 128 first-time samples may be unconfirmed by both consumers at once.
Once the window is full, further first samples fail with `delivery_full`
without touching the histogram, the id counter or a producer's sequence;
replays still succeed. The common prefix confirmed by both consumers is
reclaimed, freeing capacity immediately. Reclaimed values remain part of
every `snapshot` and can still be replayed by the archive into
`repair_feed` for exact rebucketing.

After `SIGKILL`, reopening the same directory preserves every acknowledged
sample, layout change, claim and acknowledgement; an operation whose receipt
never went out may be present or absent, but never half-applied. In-flight
repairs are abandoned on restart, while already published repairs remain in
force. The sum of the lengths of all regular files in the state directory
(logs and temporary files included) stays below 256 KiB at all times,
including across acknowledgements, `delivery_full` refusals and restarts; the
write-ahead log is compacted into snapshots under that budget.

`acceptance_persistent.py` drives the full durable scenario over real TCP
connections with SIGKILL restarts, including the 128-slot backpressure flow,
stable batches, archive-based exact rebucketing and a 24576-sample churn loop
with per-batch value, id, bucket-count and directory-size cross-checks.

## Group commit and durable-only reads (`--group-commit`)

Persistent mode accepts an optional `--group-commit` switch. Without it the
service behaves exactly as before: each acknowledged mutation waits on its own
fsync. With the switch on, a background sync thread coalesces the records of a
concurrent burst into a single write-and-fsync cycle. Each instrument still
uses its own independent TCP line JSON connection and never has to negotiate a
batch or wait for another instrument; a single instrument keeps ingesting
normally too. The switch is purely opt-in and opens an existing state
directory unchanged, so a directory can be reopened either way.

Every successful receipt still means that exact request is on disk: a request
thread hands its record to the sync thread and blocks until the flush covering
it completes, so durability guarantees, the global ordering of writes and the
per-connection request order are all preserved. Concurrent identical resends
of one `producer`/`seq` still count once, and the conflict, skip, stale-layout
and 128-slot capacity judgements keep their original precedence; the loser of
a race for the last slot consumes neither an id nor a producer sequence.

Two copies of the business state are maintained: the live state, which
advances as soon as a request is accepted, and an immutable *durable view*
that only advances after a flush reaches disk. `snapshot` and `case_read` are
answered from the durable view without taking the writer lock, so while a
sync call is stalled they return the last fully persisted facts within the
read deadline instead of waiting for the disk, and they never expose a sample,
layout change or review whose receipt has not gone out. A read issued after a
successful receipt always reflects that operation. A flush failure poisons
further writes while reads keep serving the last durable view; reopening the
directory replays a complete legal operation prefix, so acknowledged
operations and replayable receipts are never lost or double counted. The
256 KiB regular-file budget, including across group compaction and reopen, is
unchanged, and layout operations, two-consumer delivery and acknowledgement,
repair, investigations and online disk swap keep their existing contracts.

Three environment variables support the acceptance scenario and otherwise
have no effect: `HISTOGRAM_SYNC_DELAY_MS` adds a fixed delay to every durable
sync, `HISTOGRAM_SYNC_GATE` names a file whose presence pauses every sync call,
and `HISTOGRAM_SYNC_COUNT_FILE` records the number of sync calls performed.

`acceptance_group_commit.py` drives the scenario over real TCP connections:
a 32-instrument burst whose 32 receipts share at most 12 sync calls under an
artificial 25 ms sync delay, the last-slot race, reads that stay prompt and
durable-only while a sync is paused, and a SIGKILL/reopen/resend cycle that
adds exactly one sample while preserving the review and investigation results.

## Online disk swap (`--state-anchor`)

Persistent mode accepts an optional `--state-anchor FILE`. The first start
still opens `--state-dir`, which may be an existing state directory, and the
anchor file is not created until the first successful handover. Every later
start with the same `FILE` selects the state directory named inside it, even
when the original `--state-dir` no longer exists. The anchor lives outside
both state disks. Without `--state-anchor` the original entry point and
behaviour are unchanged.

Two operations move the live state from one disk to the other without
dropping a connection:

* `disk_stage` takes `target`, the absolute path of an existing **empty**
  directory on the other disk. It writes a standalone state directory under
  `<target>/preview` (a `lock` plus a self-contained `wal.log`) and returns
  `{move, preview, end}`: a positive `move` id that is never reused across
  restarts, the absolute `preview` path (which can be copied into any empty
  directory and opened directly with `--state-dir`), and `end`, the last
  sample number at one consistent point covering the layout, the producer
  receipts and both consumers' delivery progress. The prepared content stays
  fixed until the handover succeeds or that preparation is invalidated. Only
  one preparation may exist at a time (`move_busy`); an invalid directory
  reports `move_bad_target`. While the new-disk write is in progress the old
  disk keeps accepting every sample, claim and acknowledgement it normally
  could, on the established connections, without waiting for the new disk.
* `disk_commit` takes `move`. Its precondition is that the prepared preview
  is complete and byte-identical to the preparation receipt; otherwise it
  reports `move_damaged`, ends the preparation and continues on the old disk.
  Success returns `{move, end}` with the sample number at the handover. The
  new disk inherits every confirmed operation up to that point, including
  bucket merges, claims and acknowledgements that do not consume a sample
  number; later successful writes land only on the new disk. A successful
  handover invalidates any in-flight `repair`. Re-sending the most recently
  completed `disk_commit` returns its original receipt; any other unknown or
  invalidated id reports `move_stale`.

A preparation that has returned successfully can still be committed after a
restart before it has been handed over. If the process is killed during the
handover, a reopen either continues on the old disk or finishes the switch
to the complete new disk; every business receipt that was already returned
remains valid. The anchor rewrite is the single switch: before it lands a
reopen chooses the old directory, afterwards every reopen chooses the new
one, and the anchor, the on-disk selection and the commit receipt always
agree. Each disk independently keeps the 256 KiB regular-file total, and the
preview and its temporary files count toward that budget.

`acceptance_disk_swap.py` drives the whole lifecycle over real TCP
connections: a paused preview while the original connections keep serving,
an independent reopen of a frozen preview copy, a rejected corrupted
preparation, SIGKILLs on both sides of a handover, and retiring the old disk
before confirming the surviving connections and a fresh anchor-based reopen.

## Audit review and diagnostic investigations

The auditor can mark individual samples of its current batch as instrument
defects while confirming it: `ack` with `consumer: "audit"` accepts an
optional `exclude` list of sample ids from the batch being acknowledged
(absent means empty). Excluded samples still count as delivered — the
archive, `snapshot` and layout operations keep handling their original
values — they are only hidden from diagnosis. A malformed list, duplicates
or ids outside the batch (or, when resending, outside the most recent
receipt's batch) report `invalid_review` and never advance the
confirmation. Re-sending the latest successful acknowledgement with the
same exclusion set replays its receipt, with a changed set reports
`review_conflict`, and neither disturbs later batches; acknowledgements
with no matching batch or receipt still report `bad_ack`. Samples
confirmed before this feature existed count as passed.

A diagnostician pins a segment of raw values by sample id while sampling
continues:

* `case_open` takes `case` (a caller-provided positive 63-bit integer that
  must exceed every previously opened case id), `start` and `end` — an
  inclusive sample-id interval of at most 512 entries that must still lie
  inside the exact retention window (`case_outside` otherwise; values
  pinned by other investigations do not count). At most two investigations
  stay open (`case_full`). Re-sending an open id with the same interval
  replays `{"case": …}`, a different interval reports `case_conflict`,
  and closed or outdated ids report `case_stale`.
* `case_read` takes `case`, `after` (from `start - 1` to `end`) and
  `limit` (1–64). Until the auditor has confirmed every sample of the
  interval the whole read reports `case_unreviewed`. Afterwards it returns
  `{"items": …, "end": …}` paging the interval in id order: passed samples
  as `{"id", "value"}`, excluded ones as `{"id", "excluded": true}`; an
  exhausted page is empty with `end` equal to the interval end.
* `case_close` takes `case`, returns `{"closed": true}` and frees the
  slot. Reading or closing an unknown or closed investigation reports
  `case_stale`; other malformed investigation parameters report
  `invalid_case`.

Opened investigations, closes and review decisions are fsynced before
their receipts and survive SIGKILL. An open investigation keeps its
interval's values readable while the exact window scrolls, both consumers
confirm and the log is compacted, and it never consumes any of the 128
delivery slots. The 256 KiB regular-file budget of the state directory is
unchanged.

`acceptance_cases.py` drives the full scenario over real TCP connections:
two overlapping investigations, an exclusion decided before they open,
staged audit confirmations, pagination after a SIGKILL with the original
intervals expired and the log compacted, and the delivery-capacity and
archive/histogram invariants.

## One-off historical retirement

When an instrument incident produces a contiguous run of samples that both
`archive` and `audit` have confirmed and which has already left the exact
retention window, an operator can cancel that history once per state
directory.  Retirement keeps the layout version and every sample receipt
number; only the cancelled segment leaves the snapshots and the retained
history digest.

* `retire_begin` takes a caller-provided positive 63-bit `job`, plus the
  inclusive original receipt interval `start`/`end` (at most 32768 entries).
  The segment must be double-confirmed and fully out of the exact window,
  with expired history still present on both sides, otherwise it reports
  `retire_outside`.  It returns `{"job", "cutoff"}`, where `cutoff` is the
  last number that has left the window.  Re-sending the same `job` with the
  same interval replays the admission; the same `job` with another interval
  reports `retire_conflict`; another `job` reports `retire_busy`, as does an
  existing in-flight repair.  While a retirement is open `replace` and
  `repair_begin` report `retire_busy`; sampling, reads and both consumers'
  claim/ack flow keep working.  Malformed fields report `invalid_retire`.
* `retire_feed` takes `job`, `start` and 1–64 `values`, submitting the
  original archive for every number from 1 to the `cutoff`, the segment
  included, in order.  It returns `{"next"}`; a gap, a replayed position or
  an overrun reports `retire_offset` without advancing.
* `retire_finish` reports `retire_incomplete` until every position is
  supplied (the job stays resumable).  An archive whose values or order
  differ from the service's own history reports `history_mismatch` and ends
  the retirement, even when the cancelled segment's bucket totals match;
  failures and `retire_cancel` never change a snapshot.  A successful finish
  returns `{"job", "start", "end"}` and is persisted together with its
  receipt: re-sending `retire_finish` replays that receipt, re-sending
  `retire_begin` for the same `job` is still judged against the original
  interval, and any other `job` reports `retire_done`.  An unfinished
  retirement is abandoned on restart and can be re-applied for.

After a successful retirement the archivist can delete the segment's
original values; the remaining history still supports exact rebucketing and
still reveals misrecorded originals.  A later `repair_begin` returns the same
receipt plus `skip: [start, end]`, and its `cutoff` stays the original
receipt numbering.  `repair_feed` still submits originals up to that cutoff,
but each batch covers only continuous un-retired numbers; `next` jumps over
the cancelled interval.  Missing positions report `incomplete`, while
crossing other numbers or submitting a cancelled id reports `offset`.

`acceptance_retire.py` drives the whole lifecycle over real TCP connections
in both durable modes: a same-bucket misrecording that fails the retirement,
a 4608-sample burst over 32 sampling and two consumer connections while the
final archive batch is held back (completed and double-confirmed within 25
seconds under `--group-commit`), a SIGKILL/reopen receipt check, then
repairing from the pruned archive while same-bucket misrecordings on both
sides of the cancelled interval are both rejected.

