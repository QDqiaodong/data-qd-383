"""Bounded-memory histogram exposed as a newline-delimited JSON service.

With ``--state-dir`` the service runs in persistent mode: every acknowledged
mutation is appended to an fsynced write-ahead log before the receipt is sent,
so a SIGKILL followed by a reopen of the same directory loses nothing that was
ever acknowledged.  Without the flag the process keeps its state in memory,
exactly as before.
"""

import argparse
import bisect
import fcntl
import hashlib
import json
import os
import shutil
import socketserver
import sys
import threading
import time
from collections import deque

MAX_REPAIR_SAMPLES = 4096
MAX_REPLAY_VALUES = 64
MAX_RETAIN = 1024
MAX_PENDING = 128
# A one-off historical retirement covers at most this many original receipts.
MAX_RETIRE_SPAN = 32768
DELIVERY_CONSUMERS = ("archive", "audit")
INT128_MIN = -(1 << 127)
INT128_MAX = (1 << 127) - 1

# Diagnostic investigations: caller-provided case ids are positive 63-bit
# integers, at most two investigations stay open at once and each covers an
# inclusive sample-id interval of at most 512 entries.
INT63_MAX = (1 << 63) - 1
MAX_CASES = 2
MAX_CASE_SPAN = 512
MAX_CASE_READ = 64

# On-disk budget for every regular file inside a state directory.  The active
# WAL is compacted once it reaches WAL_COMPACT_SIZE; during compaction the old
# log and the snapshot temporary file coexist, so compact size plus the worst
# plausible snapshot size must stay below STATE_BUDGET.  The worst snapshot
# holds the full exact window (1024 retained values), the 128-slot delivery
# backlog, two 512-sample investigations and the review exclusions covering
# the window plus both investigations.
STATE_BUDGET = 256 * 1024
WAL_COMPACT_SIZE = 132 * 1024
SNAPSHOT_BUDGET = 124 * 1024

WAL_NAME = "wal.log"
TMP_NAME = "wal.tmp"
LOCK_NAME = "lock"
# A disk swap materialises a standalone copy of the state directory on the
# other disk together with a small manifest describing the preparation.
PREVIEW_NAME = "preview"
MANIFEST_NAME = "move.json"
ANCHOR_NAME = "anchor.json"

# Fault-injection gates for the acceptance scenario: when the named file
# exists, the corresponding phase waits without holding the state lock, so
# the original connection keeps serving while the new disk is "paused".
STAGE_GATE_ENV = "HISTOGRAM_STAGE_GATE"
COMMIT_GATE_ENV = "HISTOGRAM_COMMIT_GATE"

# Group-commit fault injection.  A sync gate blocks every durable sync call
# (data and directory fsync alike) while it exists, a fixed delay is added to
# each sync call, and an optional counter file records how many sync calls
# were made so an acceptance run can bound the coalescing behaviour.
SYNC_GATE_ENV = "HISTOGRAM_SYNC_GATE"
SYNC_DELAY_ENV = "HISTOGRAM_SYNC_DELAY_MS"
SYNC_COUNT_ENV = "HISTOGRAM_SYNC_COUNT_FILE"

# How long the group-commit sync thread keeps collecting records after the
# first one of a burst arrives, so concurrently connected instruments share
# a single flush.  Sized well below one (artificially delayed) sync so a lone
# instrument still gets its receipt promptly, while a contended burst has
# time to gather behind the engine lock.
GROUP_COALESCE_SECONDS = 0.005


def _sync_gate_path():
    return os.environ.get(SYNC_GATE_ENV)


def _sync_delay_seconds():
    raw = os.environ.get(SYNC_DELAY_ENV)
    if not raw:
        return 0.0
    try:
        return max(0.0, float(raw) / 1000.0)
    except ValueError:
        return 0.0


def _count_sync_call():
    path = os.environ.get(SYNC_COUNT_ENV)
    if not path:
        return
    try:
        with open(path, "a+", encoding="ascii") as stream:
            stream.seek(0)
            raw = stream.read().strip()
            value = int(raw) + 1 if raw else 1
            stream.seek(0)
            stream.truncate()
            stream.write(str(value))
            stream.flush()
    except OSError:
        pass


def fault_fsync(descriptor):
    """``os.fsync`` with the acceptance delay/gate instrumentation applied."""
    gate = _sync_gate_path()
    while gate and os.path.exists(gate):
        time.sleep(0.02)
    delay = _sync_delay_seconds()
    if delay:
        time.sleep(delay)
    os.fsync(descriptor)
    _count_sync_call()


def fsync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        fault_fsync(descriptor)
    finally:
        os.close(descriptor)


def validate_edges(edges):
    if not isinstance(edges, list) or len(edges) > 64:
        raise ValueError("edges must be an array of at most 64 integers")
    if any(type(edge) is not int for edge in edges):
        raise ValueError("edges must be integers")
    if any(left >= right for left, right in zip(edges, edges[1:])):
        raise ValueError("edges must be strictly increasing")
    return tuple(edges)


def fold_history(history, value):
    """Fold one raw value into a resumable, order-sensitive history hash."""
    return hashlib.sha256(history + str(value).encode("ascii") + b"\x00").digest()


INITIAL_HISTORY = hashlib.sha256(b"").digest()


class Repair:
    """State for an in-flight, exact rebucketing of retired samples."""

    def __init__(self, identifier, edges, digest, cutoff, post, skip=None):
        self.id = identifier
        self.edges = edges
        self.digest = digest
        self.cutoff = cutoff
        self.post = post
        # After a successful retirement, ``skip`` is the inclusive original
        # id interval removed from the history the archive now replays.
        self.skip = skip
        self.progress = 0
        self.replay = INITIAL_HISTORY
        self.counts = [0] * (len(edges) + 1)
        self.new_samples = 0

    def next_position(self):
        """Original id expected by the next ``repair_feed`` batch."""
        if self.skip is not None and self.progress == self.skip[0] - 1:
            return self.skip[1] + 1
        return self.progress + 1


class Retire:
    """State for an in-flight, one-off cancellation of a historical segment.

    The operator replays the original archive for every id up to the begin
    ``cutoff``, including the segment being retired.  ``replay`` folds every
    fed value and must match the service history captured at begin.  The
    surviving digest is assembled at finish instead: every surviving id up to
    the then-current expiry point, in id order, so later repairs that replay
    the survivors reproduce it exactly even when samples expired while the
    retirement was open.
    """

    def __init__(self, job, start, end, cutoff, begin_digest, bucket_count):
        self.job = job
        self.start = start
        self.end = end
        self.cutoff = cutoff
        self.progress = 0
        self.replay = INITIAL_HISTORY
        # Digest of the fed values outside the retired segment (ids up to the
        # begin cutoff); the mid-retire expiries extend it at finish.
        self.survivor = INITIAL_HISTORY
        # Service-side digest of the full expired history at begin time: the
        # complete archive replay (segment included) must reproduce it.
        self.begin_digest = begin_digest
        # Bucket contribution of the retired segment under the current edges.
        self.segment_counts = [0] * bucket_count
        # Values that were inside the exact window at begin but have expired
        # by the time the replay completes; all are surviving ids.
        self.tail = []

    def in_segment(self, identifier):
        return self.start <= identifier <= self.end


class Histogram:
    def __init__(self, edges, retain):
        if type(retain) is not int or retain < 0:
            raise ValueError("retain must be a nonnegative integer")
        self.edges = validate_edges(edges)
        self.retain = retain
        self.recent = deque()
        self.retired = [0] * (len(self.edges) + 1)
        self.version = 1
        self.lock = threading.Lock()
        # Number and a fixed-size digest of every sample that has left the
        # exact retention window, in first-received order.
        self.expired = 0
        self.history = INITIAL_HISTORY
        # Most recent accepted numbered request per producer.
        self.producers = {}
        self.repair = None
        self.next_repair = 1
        # The single in-flight historical retirement (or None), and the
        # durable receipt of the one successful retirement allowed per state
        # directory: {"job", "start", "end", "cutoff"}.
        self.retire = None
        self.retire_done = None

    def apply(self, request):
        with self.lock:
            operation = request.get("op")
            if operation == "sample":
                return self.sample(request)
            if operation == "replace":
                return self.replace(request.get("expected_version"), request.get("edges"))
            if operation == "snapshot":
                return self.snapshot()
            if operation == "repair_begin":
                return self.repair_begin(request)
            if operation == "repair_feed":
                return self.repair_feed(request)
            if operation == "repair_finish":
                return self.repair_finish(request)
            if operation == "repair_cancel":
                return self.repair_cancel(request)
            raise ValueError("unknown operation")

    # -- sampling -----------------------------------------------------

    def prepare_sample(self, request):
        """Validate a sample request without changing any state.

        Returns ``("resend", version)`` for a replayed numbered request,
        ``("plain", value)`` or ``("numbered", value, producer, seq,
        version)`` for a request that still has to be accepted.
        """
        if any(key in request for key in ("producer", "seq", "expected_version")):
            producer = request.get("producer")
            sequence = request.get("seq")
            version = request.get("expected_version")
            value = request.get("value")
            if (type(producer) is not int or not 1 <= producer <= 32
                    or type(sequence) is not int or sequence < 1
                    or type(version) is not int or version < 1
                    or type(value) is not int):
                raise ValueError("invalid_sample")

            record = self.producers.get(producer)
            if record is not None:
                last_sequence, last_value, last_version = record
                if sequence == last_sequence:
                    if value == last_value and version == last_version:
                        return ("resend", last_version)
                    raise ValueError("sample_conflict")
                next_sequence = last_sequence + 1
            else:
                next_sequence = 1

            if sequence != next_sequence:
                raise ValueError("sample_order")
            if version != self.version:
                raise ValueError("stale layout version")
            return ("numbered", value, producer, sequence, version)

        value = request.get("value")
        if type(value) is not int:
            raise ValueError("value must be an integer")
        return ("plain", value)

    def sample(self, request):
        prepared = self.prepare_sample(request)
        if prepared[0] == "resend":
            return {"version": prepared[1]}
        if prepared[0] == "numbered":
            _, value, producer, sequence, version = prepared
            self.accept(value)
            self.producers[producer] = (sequence, value, version)
            return {"version": version}
        self.accept(prepared[1])
        return {"version": self.version}

    def accept(self, value):
        self.recent.append(value)
        if len(self.recent) > self.retain:
            expired = self.recent.popleft()
            self.retired[bisect.bisect_right(self.edges, expired)] += 1
            self.history = fold_history(self.history, expired)
            self.expired += 1
            if self.retire is not None:
                # Every value leaving the window while a retirement runs has
                # an id past the begin cutoff and therefore survives it.
                self.retire.tail.append(expired)

        repair = self.repair
        if repair is not None:
            repair.post.append(value)
            repair.new_samples += 1
            if repair.new_samples > MAX_REPAIR_SAMPLES:
                self.repair = None

    # -- snapshots and ordinary replacement ---------------------------

    def snapshot(self):
        counts = self.retired.copy()
        for value in self.recent:
            counts[bisect.bisect_right(self.edges, value)] += 1
        return {"edges": self.edges, "counts": counts, "version": self.version}

    def plan_replace(self, version, proposed):
        if self.retire is not None:
            raise ValueError("retire_busy")
        if type(version) is not int or version != self.version:
            raise ValueError("stale layout version")
        edges = validate_edges(proposed)
        retired = [0] * (len(edges) + 1)
        for index, count in enumerate(self.retired):
            if not count:
                continue
            left = bisect.bisect_right(edges, self.edges[index - 1]) if index else 0
            right = bisect.bisect_left(edges, self.edges[index]) if index < len(self.edges) else len(edges)
            if left != right:
                raise ValueError("layout splits a retired bucket")
            retired[left] += count
        return edges, retired, self.version + 1

    def commit_replace(self, edges, retired):
        self.edges, self.retired = edges, retired
        self.version += 1
        self.repair = None

    def replace(self, version, proposed):
        edges, retired, _ = self.plan_replace(version, proposed)
        self.commit_replace(edges, retired)
        return self.snapshot()

    # -- archive-backed repair ----------------------------------------

    def require_repair(self, identifier):
        if type(identifier) is not int or self.repair is None or identifier != self.repair.id:
            raise ValueError("stale_repair")
        return self.repair

    def plan_repair_begin(self, request):
        if self.retire is not None:
            raise ValueError("retire_busy")
        if self.repair is not None:
            raise ValueError("repair_busy")
        version = request.get("expected_version")
        if type(version) is not int or version != self.version:
            raise ValueError("stale layout version")
        edges = validate_edges(request.get("edges"))
        return self.next_repair, edges

    def commit_repair_begin(self, identifier, edges):
        # Pure in-memory mode: the whole expired history is contiguous and
        # nothing has ever been retired from it.
        self.next_repair = identifier + 1
        self.repair = Repair(
            identifier,
            edges,
            self.history,
            self.expired,
            list(self.recent),
        )

    def repair_begin(self, request):
        identifier, edges = self.plan_repair_begin(request)
        self.commit_repair_begin(identifier, edges)
        return {"repair": identifier, "cutoff": self.expired}

    def repair_feed(self, request):
        repair = self.require_repair(request.get("repair"))
        start = request.get("start")
        values = request.get("values")
        if (type(start) is not int
                or not isinstance(values, list)
                or not 1 <= len(values) <= MAX_REPLAY_VALUES
                or any(type(value) is not int for value in values)):
            raise ValueError("invalid_replay")
        expected = repair.next_position()
        if start != expected:
            # Covers gaps, jumping ahead, replaying an already fed position
            # and (after a retirement) touching a cancelled id.
            raise ValueError("offset")
        last = start + len(values) - 1
        if last > repair.cutoff:
            raise ValueError("offset")
        if repair.skip is not None:
            # A single batch must stay within one continuous un-retired run.
            if start <= repair.skip[1] and last >= repair.skip[0]:
                raise ValueError("offset")
        for value in values:
            repair.replay = fold_history(repair.replay, value)
            repair.counts[bisect.bisect_right(repair.edges, value)] += 1
        repair.progress = last
        return {"next": repair.next_position()}

    def plan_repair_finish(self, request):
        repair = self.require_repair(request.get("repair"))
        if repair.progress != repair.cutoff:
            raise ValueError("incomplete")
        if repair.replay != repair.digest:
            self.repair = None
            raise ValueError("history_mismatch")

        counts = repair.counts.copy()
        # The values held after the cutoff (initially the exact window and
        # then every sample received during the repair) are the only ones
        # not covered by the archive.  Those beyond the current window have
        # since expired and must also join the retired buckets.
        expired_tail = len(repair.post) - len(self.recent)
        for value in repair.post[:expired_tail]:
            counts[bisect.bisect_right(repair.edges, value)] += 1
        return repair.edges, counts, self.version + 1

    def commit_repair_finish(self, edges, counts):
        self.edges = edges
        self.retired = counts
        self.version += 1
        self.repair = None

    def repair_finish(self, request):
        edges, counts, _ = self.plan_repair_finish(request)
        self.commit_repair_finish(edges, counts)
        return self.snapshot()

    def repair_cancel(self, request):
        self.require_repair(request.get("repair"))
        self.repair = None
        return {"cancelled": True}

    # -- one-off historical retirement --------------------------------

    @staticmethod
    def _require_retire_fields(request, allowed):
        if set(request) - allowed:
            raise ValueError("invalid_retire")

    def require_retire(self, job):
        if type(job) is not int or self.retire is None or job != self.retire.job:
            raise ValueError("retire_stale")
        return self.retire

    def plan_retire_begin(self, request, confirmed):
        """Validate a retirement against the histogram's own preconditions.

        ``confirmed`` is the highest id acknowledged by both delivery
        consumers; the durable engine is responsible for that part of the
        double-confirmation requirement.
        """
        self._require_retire_fields(request, {"op", "job", "start", "end"})
        job = request.get("job")
        start = request.get("start")
        end = request.get("end")
        # Field validity is judged before every state-dependent precondition.
        if (type(job) is not int or not 1 <= job <= INT63_MAX
                or type(start) is not int or type(end) is not int):
            raise ValueError("invalid_retire")
        if start < 1 or end < start or end - start + 1 > MAX_RETIRE_SPAN:
            raise ValueError("invalid_retire")
        # A still-open retirement is answered before the one-shot completion
        # state: the same job replays or conflicts, any other job is busy.
        if self.retire is not None:
            active = self.retire
            if job == active.job:
                if start == active.start and end == active.end:
                    return None, {"job": job, "cutoff": active.cutoff}
                raise ValueError("retire_conflict")
            raise ValueError("retire_busy")
        # The single successful retirement is permanent for this directory.
        # The same job is still judged against its original interval; only a
        # different job is refused as already done.
        if self.retire_done is not None:
            done = self.retire_done
            if job == done["job"]:
                if start == done["start"] and end == done["end"]:
                    return None, {"job": job, "cutoff": done["cutoff"]}
                raise ValueError("retire_conflict")
            raise ValueError("retire_done")
        if self.repair is not None:
            raise ValueError("retire_busy")
        # The whole segment must have left the exact retention window and be
        # double-confirmed, with at least one expired history id on each side:
        # id start-1 before it and id end+1 after it must both be expired.
        if not (1 < start and end < self.expired and end < confirmed):
            raise ValueError("retire_outside")
        return Retire(job, start, end, self.expired, self.history,
                      len(self.edges) + 1), None

    def commit_retire_begin(self, retire):
        self.retire = retire

    def retire_feed(self, request):
        self._require_retire_fields(request, {"op", "job", "start", "values"})
        retire = self.require_retire(request.get("job"))
        start = request.get("start")
        values = request.get("values")
        if (type(start) is not int
                or not isinstance(values, list)
                or not 1 <= len(values) <= MAX_REPLAY_VALUES
                or any(type(value) is not int for value in values)):
            raise ValueError("invalid_retire")
        if start != retire.progress + 1:
            raise ValueError("retire_offset")
        last = start + len(values) - 1
        if last > retire.cutoff:
            raise ValueError("retire_offset")
        segment_counts = [0] * (len(self.edges) + 1)
        for offset, value in enumerate(values):
            identifier = start + offset
            retire.replay = fold_history(retire.replay, value)
            bucket = bisect.bisect_right(self.edges, value)
            if retire.in_segment(identifier):
                segment_counts[bucket] += 1
            else:
                retire.survivor = fold_history(retire.survivor, value)
        for bucket, count in enumerate(segment_counts):
            retire.segment_counts[bucket] += count
        retire.progress = last
        return {"next": retire.progress + 1}

    def plan_retire_finish(self, request):
        self._require_retire_fields(request, {"op", "job"})
        job = request.get("job")
        # A finished retirement replays its original receipt for the same job.
        if self.retire_done is not None:
            done = self.retire_done
            if type(job) is int and job == done["job"]:
                return None, {
                    "job": done["job"],
                    "start": done["start"],
                    "end": done["end"],
                }
            raise ValueError("retire_stale")
        retire = self.require_retire_live()
        if type(job) is not int or job != retire.job:
            raise ValueError("retire_stale")
        if retire.progress != retire.cutoff:
            raise ValueError("retire_incomplete")
        # The complete archive replay (the retired segment included) must
        # reproduce the history digest captured at begin.  Values that left
        # the exact window while the retirement was open are service-side
        # expiries past the cutoff and simply extend the surviving digest.
        if retire.replay != retire.begin_digest:
            self.retire = None
            raise ValueError("history_mismatch")
        record = {
            "job": retire.job,
            "start": retire.start,
            "end": retire.end,
            "cutoff": retire.cutoff,
        }
        return retire, record

    def final_survivor_digest(self, retire):
        """Digest of every surviving expired id, in original id order.

        The fed survivors reach the begin cutoff; values that left the exact
        window while the retirement was open follow immediately, so the result
        is exactly what a later archive replay of the surviving ids produces.
        """
        digest = retire.survivor
        for value in retire.tail:
            digest = fold_history(digest, value)
        return digest

    def require_retire_live(self):
        if self.retire is None:
            raise ValueError("retire_stale")
        return self.retire

    def retire_cancel(self, request):
        self._require_retire_fields(request, {"op", "job"})
        retire = self.require_retire(request.get("job"))
        self.retire = None
        return {"cancelled": True}

    # -- durable state (de)serialisation ------------------------------

    def capture(self):
        return {
            "edges": list(self.edges),
            "retain": self.retain,
            "retired": list(self.retired),
            "version": self.version,
            "expired": self.expired,
            "history": self.history.hex(),
            "recent": list(self.recent),
            "producers": {
                str(producer): list(record)
                for producer, record in self.producers.items()
            },
            "next_repair": self.next_repair,
            "retire_done": (
                None if self.retire_done is None
                else dict(self.retire_done)
            ),
        }

    @classmethod
    def restore(cls, data):
        self = cls.__new__(cls)
        self.edges = tuple(data["edges"])
        self.retain = data["retain"]
        self.retired = list(data["retired"])
        self.version = data["version"]
        self.expired = data["expired"]
        self.history = bytes.fromhex(data["history"])
        self.recent = deque(data["recent"])
        self.producers = {
            int(producer): tuple(record)
            for producer, record in data["producers"].items()
        }
        self.next_repair = data["next_repair"]
        self.lock = threading.Lock()
        # In-flight repairs and retirements never survive a restart.
        self.repair = None
        self.retire = None
        done = data.get("retire_done")
        self.retire_done = None if done is None else dict(done)
        return self


class StateLockedError(Exception):
    """Raised when another service already holds the state directory."""


# Distinguishes "use the current value" from an explicit None ("clear it") in
# snapshot record construction.
_UNSET = object()


def require_int128(value):
    if not INT128_MIN <= value <= INT128_MAX:
        raise ValueError("value must be a signed 128-bit integer")


def require_edges_int128(edges):
    if any(not INT128_MIN <= edge <= INT128_MAX for edge in edges):
        raise ValueError("edges must be signed 128-bit integers")


def _is_within(outer, inner):
    """True when ``inner`` is the same path as or nested inside ``outer``."""
    outer_real = os.path.realpath(outer)
    inner_real = os.path.realpath(inner)
    return inner_real == outer_real or inner_real.startswith(outer_real + os.sep)


class DurableState:
    """The complete business state covered by durable records.

    The engine keeps one bundle that advances in lock-step with the live
    state in the legacy append path, and a second one that only advances
    after a group-commit flush has landed on disk.  Reads are always served
    from the durable bundle, so they never expose an unflushed write.
    """

    def __init__(self, histogram, next_id, pending, consumers, cases,
                 max_case, excluded, next_move, stage, last_commit):
        self.histogram = histogram
        self.next_id = next_id
        self.pending = pending
        self.consumers = consumers
        self.cases = cases
        self.max_case = max_case
        self.excluded = excluded
        self.next_move = next_move
        self.stage = stage
        self.last_commit = last_commit

    @classmethod
    def from_snapshot_record(cls, record):
        histogram = Histogram.restore(record["hist"])
        next_id = record["next_id"]
        pending = {identifier: value
                   for identifier, value in record["pending"]}
        consumers = {}
        for name in DELIVERY_CONSUMERS:
            state = record["consumers"][name]
            batch = state["batch"]
            last = state["last_ack"]
            if type(last) is int:
                # Receipts written before reviews existed carry no exclusion
                # data; every sample they confirmed counts as passed.
                last = {"end": last, "start": 0, "exclude": []}
            elif last is not None:
                last = {
                    "end": last["end"],
                    "start": last.get("start", 0),
                    "exclude": list(last.get("exclude", [])),
                }
            consumers[name] = {
                "conf": state["conf"],
                "last_ack": last,
                "batch": (batch[0], batch[1]) if batch is not None else None,
            }
        cases = {
            entry["case"]: {
                "start": entry["start"],
                "end": entry["end"],
                "values": list(entry["values"]),
            }
            for entry in record.get("cases", [])
        }
        return cls(
            histogram,
            next_id,
            pending,
            consumers,
            cases,
            record.get("max_case", 0),
            set(record.get("excluded", [])),
            record.get("next_move", 1),
            record.get("stage"),
            record.get("last_commit"),
        )

    def apply(self, record):
        _apply_record(self, record)


class DurableView:
    """Immutable, read-only view of the last fully durable business state.

    Every field is copied when the view is published, so the live state may
    keep advancing while readers walk a stable, never partially updated
    picture.  Reads that must only observe persisted facts (``snapshot`` and
    ``case_read``) are answered from a view; they never take the writer lock
    and therefore never wait on a slow disk.
    """

    def __init__(self, state):
        histogram = state.histogram
        self.edges = tuple(histogram.edges)
        self.counts = histogram.snapshot()["counts"]
        self.version = histogram.version
        self.next_id = state.next_id
        self.audit_conf = state.consumers["audit"]["conf"]
        self.cases = {
            identifier: {
                "start": entry["start"],
                "end": entry["end"],
                "values": list(entry["values"]),
            }
            for identifier, entry in state.cases.items()
        }
        self.excluded = frozenset(state.excluded)

    def snapshot(self):
        # Keep the tuple edges contract of Histogram.snapshot(); counts are
        # fresh lists per call since callers may hold the response while the
        # next flush publishes a new view.
        return {
            "edges": tuple(self.edges),
            "counts": list(self.counts),
            "version": self.version,
        }


def _apply_record(state, record):
    """Replay one durable record onto a :class:`DurableState` bundle."""
    kind = record["t"]
    if kind == "sample":
        state.histogram.accept(record["value"])
        if "producer" in record:
            state.histogram.producers[record["producer"]] = (
                record["seq"], record["value"], record["layout_version"])
        state.pending[record["id"]] = record["value"]
        state.next_id = record["id"] + 1
        _prune_excluded_state(state)
    elif kind == "layout":
        state.histogram.edges = tuple(record["edges"])
        state.histogram.retired = list(record["retired"])
        state.histogram.version = record["version"]
        state.histogram.repair = None
    elif kind == "claim":
        state.consumers[record["consumer"]]["batch"] = (
            record["start"], record["end"])
    elif kind == "ack":
        consumer_state = state.consumers[record["consumer"]]
        consumer_state["conf"] = record["end"]
        consumer_state["last_ack"] = {
            "end": record["end"],
            "start": record.get("start", 0),
            "exclude": sorted(record.get("exclude", [])),
        }
        consumer_state["batch"] = None
        _reclaim_state(state)
        if record.get("exclude"):
            state.excluded.update(record["exclude"])
            _prune_excluded_state(state)
    elif kind == "case_open":
        state.cases[record["case"]] = {
            "start": record["start"],
            "end": record["end"],
            "values": list(record["values"]),
        }
        state.max_case = max(state.max_case, record["case"])
    elif kind == "case_close":
        del state.cases[record["case"]]
        _prune_excluded_state(state)
    elif kind == "repair_id":
        state.histogram.next_repair = max(
            state.histogram.next_repair, record["id"] + 1)
    elif kind == "retire":
        histogram = state.histogram
        # At most one retirement may ever land in a state directory.
        if histogram.retire_done is not None:
            raise ValueError("corrupt state directory")
        for bucket, count in enumerate(record["segment_counts"]):
            histogram.retired[bucket] -= count
        histogram.expired -= (record["end"] - record["start"] + 1)
        histogram.history = bytes.fromhex(record["history"])
        histogram.retire_done = {
            "job": record["job"],
            "start": record["start"],
            "end": record["end"],
            "cutoff": record["cutoff"],
        }
        histogram.retire = None
    elif kind == "move_stage":
        state.next_move = max(state.next_move, record["move"] + 1)
        state.stage = record["stage"]
    elif kind == "move_drop":
        state.next_move = max(state.next_move, record["move"] + 1)
        if state.stage is not None and state.stage["move"] == record["move"]:
            state.stage = None
    else:
        raise ValueError("corrupt state directory")


def _reclaim_state(state):
    watermark = min(each["conf"] for each in state.consumers.values())
    while state.pending and next(iter(state.pending)) <= watermark:
        state.pending.pop(next(iter(state.pending)))


def _prune_excluded_state(state):
    """Drop review decisions that no investigation can ever observe.

    An exclusion matters only while its sample is still inside the exact
    retention window (a future case may cover it) or pinned by an open
    investigation.  Everything else is forgotten, keeping the durable state
    bounded.
    """
    if not state.excluded:
        return
    base = state.next_id - len(state.histogram.recent)
    pinned = set()
    for entry in state.cases.values():
        pinned.update(range(entry["start"], entry["end"] + 1))
    state.excluded = {
        identifier for identifier in state.excluded
        if identifier >= base or identifier in pinned
    }


class _GroupEntry:
    """One request waiting for its group-commit flush to become durable."""

    __slots__ = ("record", "event", "error")

    def __init__(self, record):
        self.record = record
        self.event = threading.Event()
        self.error = None


class _Pending:
    """A group-mode result whose durability is awaited outside the engine lock.

    Handlers return this instead of blocking; ``apply`` waits on the entry
    after releasing the lock and then hands ``receipt`` back to the client.
    """

    __slots__ = ("entry", "receipt", "inflight_key")

    def __init__(self, entry, receipt, inflight_key=None):
        self.entry = entry
        self.receipt = receipt
        self.inflight_key = inflight_key


class _ResendWait:
    """A replay whose first attempt may still be flushing.

    ``entry`` is the in-flight entry of the identical first request, or None
    when it has already settled.  ``apply`` waits outside the engine lock so
    the sync thread can finish the flush.
    """

    __slots__ = ("entry", "receipt")

    def __init__(self, entry, receipt):
        self.entry = entry
        self.receipt = receipt


class _LiveBundle:
    """Adapter exposing the engine's live attributes as a state bundle.

    Container fields are shared references, so record replay mutates the
    engine's own dictionaries; scalar fields proxy through properties so an
    assignment inside the shared replay code lands on the engine itself.
    """

    def __init__(self, engine):
        self._engine = engine

    @property
    def histogram(self):
        return self._engine.histogram

    @property
    def next_id(self):
        return self._engine.next_id

    @next_id.setter
    def next_id(self, value):
        self._engine.next_id = value

    @property
    def pending(self):
        return self._engine.pending

    @property
    def consumers(self):
        return self._engine.consumers

    @property
    def cases(self):
        return self._engine.cases

    @property
    def max_case(self):
        return self._engine.max_case

    @max_case.setter
    def max_case(self, value):
        self._engine.max_case = value

    @property
    def excluded(self):
        return self._engine.excluded

    @excluded.setter
    def excluded(self, value):
        self._engine.excluded = value

    @property
    def next_move(self):
        return self._engine.next_move

    @next_move.setter
    def next_move(self, value):
        self._engine.next_move = value

    @property
    def stage(self):
        return self._engine.stage

    @stage.setter
    def stage(self, value):
        self._engine.stage = value

    @property
    def last_commit(self):
        return self._engine.last_commit

    @last_commit.setter
    def last_commit(self, value):
        self._engine.last_commit = value


class PersistentEngine:
    """Durable histogram plus the archive/audit delivery machinery.

    Every mutation that can be acknowledged is written and fsynced before its
    receipt is sent, so an acknowledged operation is never lost and an
    operation interrupted by SIGKILL either replays completely or not at all.

    In the default mode each mutation flushes the write-ahead log on its own.
    With ``group_commit`` a background sync thread coalesces the records of a
    burst into one flush; a request thread still blocks until its own record
    is durable, so every successful receipt keeps meaning "this request is on
    disk".  Reads are answered from a separate durable view and never wait on
    the log, which keeps them responsive while a flush is stalled.
    """

    def __init__(self, directory, edges, retain, anchor_path=None,
                 group_commit=False):
        if type(retain) is not int or not 0 <= retain <= MAX_RETAIN:
            raise ValueError("retain must be an integer between 0 and 1024")
        bootstrap_edges = validate_edges(edges)
        require_edges_int128(bootstrap_edges)

        self.group_commit = bool(group_commit)
        self.anchor_path = os.path.abspath(anchor_path) if anchor_path else None
        # An anchor already committed wins over the startup --state-dir, even
        # when the original directory no longer exists.
        selected = self._select_directory(directory)
        self.directory = os.path.abspath(selected)
        os.makedirs(self.directory, exist_ok=True)
        self.lock_path = os.path.join(self.directory, LOCK_NAME)
        self.wal_path = os.path.join(self.directory, WAL_NAME)
        self.tmp_path = os.path.join(self.directory, TMP_NAME)
        self.lock_fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(self.lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            os.close(self.lock_fd)
            raise StateLockedError(self.directory) from error

        self.lock = threading.Lock()
        # Serialises whole disk_commit calls, including the unlocked pause, so
        # two handovers can never interleave; sample traffic never takes it.
        self.commit_lock = threading.Lock()
        self.wal_size = 0
        # Disk-swap bookkeeping: ``stage`` is the live preparation (or None),
        # ``stage_targets`` reserves targets of preparations whose files are
        # still being written without the engine lock, ``next_move`` allocates
        # restart-proof positive ids, ``last_commit`` remembers the latest
        # finished handover for idempotent resends.
        self.stage = None
        self.stage_targets = set()
        self.next_move = 1
        self.last_commit = None
        try:
            names = set(os.listdir(self.directory))
            names.discard(LOCK_NAME)
            # A leftover temporary file means a compaction (or the process) died
            # before the rename; wal.log, when present, is the last good log.
            if TMP_NAME in names:
                names.discard(TMP_NAME)
                os.unlink(self.tmp_path)
            if not names:
                self.histogram = Histogram(list(bootstrap_edges), retain)
                self.next_id = 1
                self.pending = {}
                self.consumers = {
                    name: {"conf": 0, "last_ack": None, "batch": None}
                    for name in DELIVERY_CONSUMERS
                }
                # Diagnostic state: open investigations (case id -> interval
                # plus its pinned values), the largest case id ever opened
                # and the audit exclusions still observable by some case.
                self.cases = {}
                self.max_case = 0
                self.excluded = set()
                self._write_bootstrap()
            elif names == {WAL_NAME}:
                self._load()
            else:
                raise ValueError("state directory contains unknown files")
            # The durable bundle mirrors the live state at startup; in group
            # mode it only advances after each flush has reached disk.
            self.durable = self._build_durable_bundle()
            self.view = DurableView(self.durable)
            self._init_group_commit()
        except BaseException:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)
            raise

    def _build_durable_bundle(self):
        """An independent deep copy of the current live business state."""
        # Histogram.restore gives a fresh object without the live lock, and
        # capture() already deep-copies every field it contains.
        return DurableState(
            Histogram.restore(self.histogram.capture()),
            self.next_id,
            dict(self.pending),
            {
                name: {
                    "conf": state["conf"],
                    "last_ack": (
                        dict(state["last_ack"])
                        if state["last_ack"] is not None else None),
                    "batch": (
                        (state["batch"][0], state["batch"][1])
                        if state["batch"] is not None else None),
                }
                for name, state in self.consumers.items()
            },
            {
                identifier: {
                    "start": entry["start"],
                    "end": entry["end"],
                    "values": list(entry["values"]),
                }
                for identifier, entry in self.cases.items()
            },
            self.max_case,
            set(self.excluded),
            self.next_move,
            None if self.stage is None else dict(self.stage),
            None if self.last_commit is None else dict(self.last_commit),
        )

    def _init_group_commit(self):
        # Group-commit machinery: a single writer owns the log while request
        # threads only enqueue and wait.  ``switching`` pauses that writer
        # across a disk handover so no record can be flushed to the old log
        # once the new directory has been selected.  ``poison`` marks an
        # unrecoverable disk failure: further mutations fail fast while reads
        # keep serving the last fully durable view.
        self.group_queue = deque()
        self.group_cond = threading.Condition()
        self.group_inflight = {}
        self.group_pending = 0
        self.switching = False
        self.poison = None
        self.wal_file = None
        self.sync_thread = None
        self.sync_stopping = False
        if self.group_commit:
            self.wal_file = open(self.wal_path, "ab")
            self.sync_thread = threading.Thread(
                target=self._sync_loop, name="histogram-sync", daemon=True)
            self.sync_thread.start()

    # -- anchor (off-disk pointer selecting the active directory) -----

    def _select_directory(self, startup_directory):
        if self.anchor_path is None:
            return startup_directory
        if not os.path.exists(self.anchor_path):
            # The anchor lives outside both state disks, so its own parent
            # must exist before the first preparation can ever be committed.
            if not os.path.isdir(os.path.dirname(self.anchor_path) or "."):
                raise ValueError("state anchor parent directory does not exist")
            return startup_directory
        with open(self.anchor_path, "rb") as stream:
            data = json.loads(stream.read().decode("utf-8"))
        if (not isinstance(data, dict) or type(data.get("format")) is not int
                or type(data.get("state_dir")) is not str):
            raise ValueError("state anchor is corrupt")
        target = os.path.abspath(data["state_dir"])
        if not os.path.isdir(target):
            raise ValueError("state anchor points at a missing state directory")
        return target

    def _write_anchor(self, directory=None):
        data = self._encode({
            "format": 1,
            "state_dir": self.directory if directory is None else directory,
        })
        temporary = self.anchor_path + ".tmp"
        with open(temporary, "wb") as stream:
            stream.write(data)
            stream.flush()
            fault_fsync(stream.fileno())
        os.replace(temporary, self.anchor_path)
        fsync_directory(os.path.dirname(self.anchor_path) or ".")

    def close(self):
        if self.group_commit:
            # Flush every acknowledged record before releasing the lock so a
            # clean stop loses nothing that was ever accepted.
            with self.group_cond:
                self.sync_stopping = True
                self.group_cond.notify_all()
            self.sync_thread.join(timeout=10)
            with self.lock:
                if self.wal_file is not None:
                    self.wal_file.close()
                    self.wal_file = None
        with self.lock:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)

    def _wait_gate(self, env_name):
        gate = os.environ.get(env_name)
        if gate and os.path.exists(gate):
            # The engine lock is never held while waiting: the old disk keeps
            # accepting samples, claims and acknowledgements.
            while os.path.exists(gate):
                time.sleep(0.02)

    # -- startup and durable log --------------------------------------

    def _write_bootstrap(self):
        data = self._encode(self._snapshot_record())
        self._budget_check(len(data), 0)
        with open(self.wal_path, "wb") as stream:
            stream.write(data)
            stream.flush()
            fault_fsync(stream.fileno())
        fsync_directory(self.directory)
        self.wal_size = len(data)

    def _load(self):
        with open(self.wal_path, "rb") as stream:
            raw = stream.read()
        # A SIGKILL can leave the final record half written.  Such a receipt
        # was never delivered, so the torn tail is discarded; every earlier
        # line is complete because records are appended atomically per write.
        clean = b"".join(
            line for line in raw.splitlines(keepends=True) if line.endswith(b"\n"))
        if clean != raw:
            with open(self.wal_path, "wb") as stream:
                stream.write(clean)
                stream.flush()
                fault_fsync(stream.fileno())
            raw = clean
        loaded = False
        for line in raw.splitlines():
            record = json.loads(line)
            if record["t"] == "snap":
                self._restore_snapshot(record)
                loaded = True
            else:
                if not loaded:
                    raise ValueError("corrupt state directory")
                self._commit(record)
        if not loaded:
            raise ValueError("corrupt state directory")
        self.wal_size = len(raw)

    # -- durable mutations: legacy append and group commit ------------

    def _persist(self, record, inflight_key=None):
        """Make ``record`` durable and publish it to every state bundle.

        Legacy mode flushes inline.  Group mode eagerly commits to the live
        state and enqueues under the engine lock (which the caller holds),
        then returns the pending entry; durability is awaited by ``apply``
        once the lock is released, so concurrent writers can join the flush
        and the sync thread can publish without a deadlock.
        """
        if not self.group_commit:
            self._append(record)
            self._commit(record)
            self.durable.apply(record)
            self.view = DurableView(self.durable)
            return None
        if self.poison is not None:
            raise self.poison
        line = self._encode(record)
        self._budget_check(len(line), self.wal_size)
        # Eagerly advance the live state under the engine lock.  The durable
        # view used by readers only advances once the sync thread has flushed
        # the record, so unflushed writes stay invisible.
        self._commit(record)
        entry = _GroupEntry(record)
        with self.group_cond:
            if inflight_key is not None:
                self.group_inflight[inflight_key] = entry
            self.group_queue.append(entry)
            self.group_pending += 1
            self.group_cond.notify_all()
        return entry

    def _await_entry(self, entry, inflight_key=None):
        """Wait for an enqueued record to reach disk, without the engine lock."""
        entry.event.wait()
        if inflight_key is not None:
            with self.group_cond:
                if self.group_inflight.get(inflight_key) is entry:
                    del self.group_inflight[inflight_key]
        if entry.error is not None:
            raise entry.error

    def _persist_receipt(self, record, receipt):
        """Persist inline in legacy mode; return an awaitable in group mode."""
        if not self.group_commit:
            self._persist(record)
            return receipt
        return _Pending(self._persist(record), receipt)

    def _persist_and_wait(self, record):
        """Durably record ``record`` while the caller holds the engine lock.

        Used by the disk-swap path, which serialises handovers itself: in
        group mode it enqueues and blocks on the entry directly, so the
        operation only returns once its own record has reached disk.
        """
        if not self.group_commit:
            self._persist(record)
            return
        entry = self._persist(record)
        self.lock.release()
        try:
            self._await_entry(entry)
        finally:
            self.lock.acquire()

    def _append(self, record):
        line = self._encode(record)
        if self.wal_size + len(line) > WAL_COMPACT_SIZE:
            self._compact()
        self._budget_check(len(line), self.wal_size)
        with open(self.wal_path, "ab") as stream:
            stream.write(line)
            stream.flush()
            fault_fsync(stream.fileno())
        self.wal_size += len(line)

    def _compact(self):
        data = self._encode(self._snapshot_record())
        # Old log and new snapshot coexist until the rename lands.
        if len(data) > SNAPSHOT_BUDGET or self.wal_size + len(data) > STATE_BUDGET:
            raise RuntimeError("state directory budget exceeded")
        try:
            with open(self.tmp_path, "wb") as stream:
                stream.write(data)
                stream.flush()
                fault_fsync(stream.fileno())
            os.replace(self.tmp_path, self.wal_path)
            fsync_directory(self.directory)
        except BaseException:
            if os.path.exists(self.tmp_path):
                os.unlink(self.tmp_path)
            raise
        self.wal_size = len(data)

    def _drain_group_queue(self):
        """Block until every enqueued record has reached disk.

        Used while the engine lock is NOT held; it only touches the group
        condition variables.  Writers may still join the final flush while
        this waits; the condition is rechecked each time.
        """
        with self.group_cond:
            while self.group_queue or self.group_pending:
                self.group_cond.wait(timeout=0.05)

    def _drain_group_queue_locked(self):
        """Drain while the caller holds the engine lock.

        The lock is released during the wait so the sync thread can publish
        flushed batches (which briefly take it), then reacquired.
        """
        self.lock.release()
        try:
            self._drain_group_queue()
        finally:
            self.lock.acquire()

    def _sync_loop(self):
        while True:
            entries = self._take_batch()
            if not entries:
                return
            try:
                self._flush_group(entries)
            except BaseException as error:
                # A bug in the flush itself must never strand waiters: fail
                # every entry in the batch and poison the engine.
                self._poison(error, entries)

    def _take_batch(self):
        with self.group_cond:
            while True:
                if self.poison is not None and not self.group_queue:
                    return []
                if self.sync_stopping and not self.group_queue:
                    return []
                if self.switching:
                    # A disk handover owns the log until the switch lands.
                    self.group_cond.wait(timeout=0.02)
                    continue
                if self.group_queue:
                    # An entry is available.  Hold the burst open for the short
                    # coalesce window, rechecking the predicate on every wake so
                    # a notify can never be lost: the loop exits either when the
                    # window elapses or immediately if the queue stays steady.
                    deadline = time.monotonic() + GROUP_COALESCE_SECONDS
                    while time.monotonic() < deadline:
                        self.group_cond.wait(timeout=max(
                            0.0, deadline - time.monotonic()))
                    entries = list(self.group_queue)
                    self.group_queue.clear()
                    return entries
                # Nothing queued: wait for a notification, bounded by a timeout
                # so a missed wakeup can never strand the sync thread.
                self.group_cond.wait(timeout=0.02)

    def _flush_group(self, entries):
        payload = b"".join(self._encode(entry.record) for entry in entries)
        incoming = len(payload)
        compacted = False
        try:
            # The log is compacted by this same thread, so no other writer can
            # cross the threshold between this check and the write.  When a
            # compaction lands, the batch's records are already part of the
            # compacted snapshot and must not be appended again.
            if self.wal_size + incoming > WAL_COMPACT_SIZE:
                data = self._compact_group()
                compacted = True
            else:
                self._budget_check(incoming, self.wal_size)
                self.wal_file.write(payload)
                self.wal_file.flush()
                fault_fsync(self.wal_file.fileno())
        except BaseException as error:
            self._poison(error, entries)
            return
        if not compacted:
            self.wal_size += incoming
        with self.lock:
            if compacted:
                # The snapshot was built from live state that already includes
                # every record of this batch, so rebuild the whole durable
                # bundle from it instead of re-applying the records.
                record = json.loads(data.decode("utf-8").strip())
                self.durable = DurableState.from_snapshot_record(record)
            else:
                for entry in entries:
                    self.durable.apply(entry.record)
            self.view = DurableView(self.durable)
        self._signal_entries(entries)

    def _signal_entries(self, entries, error=None):
        for entry in entries:
            entry.error = error
            entry.event.set()
        with self.group_cond:
            self.group_pending -= len(entries)
            self.group_cond.notify_all()

    def _poison(self, error, entries):
        """A disk failure is fatal: fail this batch and everything queued.

        The live state may sit ahead of the last durable view, but the view
        keeps serving reads of the last complete prefix.  Reopening the
        directory replays the on-disk prefix exactly.
        """
        with self.lock:
            if self.poison is None:
                self.poison = error
            poison = self.poison
        with self.group_cond:
            rest = list(self.group_queue)
            self.group_queue.clear()
        self._signal_entries(entries, poison)
        if rest:
            self._signal_entries(rest, poison)

    def _compact_group(self):
        """Rewrite the log as one snapshot, driven by the sync thread.

        Only the sync thread ever writes the WAL.  The engine lock is taken
        just long enough to build the snapshot (capturing every record
        enqueued so far) and then released across the slow file work, so
        enqueueing writers never block behind an fsync.  While the rewrite is
        in flight ``compacting`` parks the sync loop after each batch, hence
        no record can be appended to the log being replaced; records that
        arrive during the rewrite stay queued and are flushed afterwards.
        """
        with self.lock:
            data = self._encode(self._snapshot_record())
            # Old log and new snapshot coexist until the rename lands.
            if len(data) > SNAPSHOT_BUDGET or self.wal_size + len(data) > STATE_BUDGET:
                raise RuntimeError("state directory budget exceeded")
        try:
            with open(self.tmp_path, "wb") as stream:
                stream.write(data)
                stream.flush()
                fault_fsync(stream.fileno())
            os.replace(self.tmp_path, self.wal_path)
            fsync_directory(self.directory)
        except BaseException:
            if os.path.exists(self.tmp_path):
                os.unlink(self.tmp_path)
            raise
        with self.lock:
            self.wal_file.close()
            self.wal_file = open(self.wal_path, "ab")
            self.wal_size = len(data)
        return data

    def _reopen_wal_on_switch(self, new_wal_path):
        """Point the group writer at the handover directory's log."""
        self.wal_file.close()
        self.wal_path = new_wal_path
        self.wal_file = open(new_wal_path, "ab")

    def _budget_check(self, incoming, current):
        if incoming > SNAPSHOT_BUDGET or current + incoming > STATE_BUDGET:
            raise RuntimeError("state directory budget exceeded")

    @staticmethod
    def _encode(record):
        return (json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")

    def directory_bytes(self):
        total = 0
        with os.scandir(self.directory) as entries:
            for entry in entries:
                if entry.is_file(follow_symlinks=False):
                    total += entry.stat(follow_symlinks=False).st_size
        return total

    # -- snapshots and record replay ----------------------------------

    def _snapshot_record(self, stage=_UNSET, last_commit=_UNSET):
        # An explicit None clears the field (e.g. a handover snapshot must not
        # carry the finished preparation); the sentinel keeps the live value.
        stage_record = self.stage if stage is _UNSET else stage
        commit_record = self.last_commit if last_commit is _UNSET else last_commit
        return {
            "t": "snap",
            "format": 1,
            "hist": self.histogram.capture(),
            "next_id": self.next_id,
            "pending": [[identifier, value] for identifier, value in self.pending.items()],
            "consumers": {
                name: {
                    "conf": state["conf"],
                    "last_ack": (
                        dict(state["last_ack"])
                        if state["last_ack"] is not None else None),
                    "batch": list(state["batch"]) if state["batch"] is not None else None,
                }
                for name, state in self.consumers.items()
            },
            "cases": [
                {
                    "case": identifier,
                    "start": entry["start"],
                    "end": entry["end"],
                    "values": list(entry["values"]),
                }
                for identifier, entry in self.cases.items()
            ],
            "max_case": self.max_case,
            "excluded": sorted(self.excluded),
            "next_move": self.next_move,
            "stage": stage_record,
            "last_commit": commit_record,
        }

    def _restore_snapshot(self, record):
        if record.get("format") != 1:
            raise ValueError("unsupported state directory format")
        durable = DurableState.from_snapshot_record(record)
        self.histogram = durable.histogram
        self.next_id = durable.next_id
        self.pending = durable.pending
        self.consumers = durable.consumers
        self.cases = durable.cases
        self.max_case = durable.max_case
        self.excluded = durable.excluded
        self.next_move = durable.next_move
        self.stage = durable.stage
        self.last_commit = durable.last_commit

    def _commit(self, record):
        # The live bundle and the durable bundle share the same record shape.
        _apply_record(_LiveBundle(self), record)

    def _reclaim(self):
        _reclaim_state(_LiveBundle(self))

    def _prune_excluded(self):
        _prune_excluded_state(_LiveBundle(self))

    # -- request handling ---------------------------------------------

    # Read-only requests that keep working while a flush failure has poisoned
    # the engine: they only ever expose the last fully durable view.
    _READ_OPS = frozenset(("snapshot", "case_read"))

    def apply(self, request):
        operation = request.get("op")
        # Disk swaps manage their own locking because their pause points must
        # not stop the ordinary traffic on the original connection.
        if operation == "disk_stage":
            return self._disk_stage(request)
        if operation == "disk_commit":
            return self._disk_commit(request)
        # Group-mode reads are served from the immutable durable view without
        # taking the engine lock, so they answer within the read deadline even
        # when a flush is parked on a slow disk and every writer is blocked.
        if self.group_commit and operation in self._READ_OPS:
            if operation == "snapshot":
                return self.view.snapshot()
            return self._case_read(request)
        with self.lock:
            if self.group_commit and self.poison is not None \
                    and operation not in self._READ_OPS:
                raise self.poison
            if operation == "sample":
                result = self._sample(request)
            elif operation == "claim":
                result = self._claim(request)
            elif operation == "ack":
                result = self._ack(request)
            elif operation == "case_open":
                result = self._case_open(request)
            elif operation == "case_read":
                return self._case_read(request)
            elif operation == "case_close":
                result = self._case_close(request)
            elif operation == "snapshot":
                # Legacy mode: the in-memory state is always the durable one.
                return self.view.snapshot()
            elif operation == "replace":
                result = self._replace(request)
            elif operation == "repair_begin":
                result = self._repair_begin(request)
            elif operation == "repair_feed":
                return self.histogram.repair_feed(request)
            elif operation == "repair_finish":
                result = self._repair_finish(request)
            elif operation == "repair_cancel":
                return self.histogram.repair_cancel(request)
            elif operation == "retire_begin":
                return self._retire_begin(request)
            elif operation == "retire_feed":
                return self.histogram.retire_feed(request)
            elif operation == "retire_finish":
                result = self._retire_finish(request)
            elif operation == "retire_cancel":
                return self.histogram.retire_cancel(request)
            else:
                raise ValueError("unknown operation")
        # Group mode: the handler enqueued a record while holding the lock.
        # Await its durability outside it so other writers can join the same
        # flush and the sync thread can publish the durable view.
        if self.group_commit and isinstance(result, _ResendWait):
            if result.entry is not None:
                result.entry.event.wait()
                if result.entry.error is not None:
                    raise result.entry.error
            elif self.poison is not None:
                raise self.poison
            return result.receipt
        if self.group_commit and isinstance(result, _Pending):
            self._await_entry(result.entry, result.inflight_key)
            return result.receipt
        return result

    def _sample(self, request):
        prepared = self.histogram.prepare_sample(request)
        if prepared[0] == "resend":
            # Replays, conflicts, order and stale-version checks all happen
            # before the capacity gate, and none of them consume an id.
            if self.group_commit:
                # The original identical request may still be queued for a
                # flush.  Hand its entry back so apply waits OUTSIDE the
                # engine lock: blocking here would deadlock the sync thread,
                # which needs that lock to publish the durable view.
                key = ("sample", request["producer"], request["seq"])
                with self.group_cond:
                    entry = self.group_inflight.get(key)
                return _ResendWait(entry, {"version": prepared[1]})
            return {"version": prepared[1]}
        if prepared[0] == "numbered":
            _, value, producer, sequence, version = prepared
            require_int128(value)
            if len(self.pending) >= MAX_PENDING:
                raise ValueError("delivery_full")
            record = {
                "t": "sample", "id": self.next_id, "value": value,
                "producer": producer, "seq": sequence, "layout_version": version,
            }
            if not self.group_commit:
                self._persist(record)
                return {"version": version}
            entry = self._persist(
                record, inflight_key=("sample", producer, sequence))
            return _Pending(entry, {"version": version},
                            ("sample", producer, sequence))

        value = prepared[1]
        require_int128(value)
        if len(self.pending) >= MAX_PENDING:
            raise ValueError("delivery_full")
        record = {"t": "sample", "id": self.next_id, "value": value}
        return self._persist_receipt(record, {"version": self.histogram.version})

    def _claim(self, request):
        consumer = request.get("consumer")
        limit = request.get("limit")
        if consumer not in self.consumers or type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError("invalid_delivery")
        state = self.consumers[consumer]
        if state["batch"] is not None:
            start, end = state["batch"]
        else:
            start = state["conf"]
            identifiers = []
            for identifier in range(start + 1, start + 1 + limit):
                if identifier not in self.pending:
                    break
                identifiers.append(identifier)
            if not identifiers:
                return {"items": [], "end": start}
            end = identifiers[-1]
            record = {"t": "claim", "consumer": consumer, "start": start, "end": end}
            receipt = {
                "items": [
                    {"id": identifier, "value": self.pending[identifier]}
                    for identifier in range(start + 1, end + 1)
                ],
                "end": end,
            }
            return self._persist_receipt(record, receipt)
        return {
            "items": [
                {"id": identifier, "value": self.pending[identifier]}
                for identifier in range(start + 1, end + 1)
            ],
            "end": end,
        }

    @staticmethod
    def _review_list(raw):
        """Normalise an ``exclude`` list from an audit acknowledgement.

        Absent means empty; a non-list, non-integer entries or duplicates
        are an invalid review.
        """
        if raw is None:
            return []
        if not isinstance(raw, list) or any(type(item) is not int for item in raw):
            raise ValueError("invalid_review")
        if len(set(raw)) != len(raw):
            raise ValueError("invalid_review")
        return list(raw)

    @staticmethod
    def _review_range(exclude, start, end):
        """Exclusions must name samples of the batch being confirmed."""
        if any(identifier <= start or identifier > end for identifier in exclude):
            raise ValueError("invalid_review")

    def _ack(self, request):
        consumer = request.get("consumer")
        end = request.get("end")
        if consumer not in self.consumers or type(end) is not int:
            raise ValueError("invalid_delivery")
        exclude = self._review_list(request.get("exclude"))
        if exclude and consumer != "audit":
            # Only the auditor reviews samples for diagnosis.
            raise ValueError("invalid_review")
        state = self.consumers[consumer]
        batch = state["batch"]
        if batch is not None and end == batch[1]:
            self._review_range(exclude, batch[0], end)
            record = {"t": "ack", "consumer": consumer, "start": batch[0], "end": end}
            if exclude:
                record["exclude"] = sorted(exclude)
            return self._persist_receipt(record, {"ack": end})
        last = state["last_ack"]
        if last is not None and end == last["end"]:
            # Re-sending the most recent acknowledgement: the same
            # exclusion set replays the original receipt, a changed set
            # conflicts; neither disturbs any batch claimed afterwards.
            self._review_range(exclude, last["start"], end)
            if set(exclude) == set(last["exclude"]):
                return {"ack": end}
            raise ValueError("review_conflict")
        raise ValueError("bad_ack")

    # -- diagnostic investigations --------------------------------------

    def _case_open(self, request):
        case = request.get("case")
        start = request.get("start")
        end = request.get("end")
        if (type(case) is not int or not 1 <= case <= INT63_MAX
                or type(start) is not int or start < 1
                or type(end) is not int or end < start
                or end - start >= MAX_CASE_SPAN):
            raise ValueError("invalid_case")
        existing = self.cases.get(case)
        if existing is not None:
            if existing["start"] == start and existing["end"] == end:
                return {"case": case}
            raise ValueError("case_conflict")
        if case <= self.max_case:
            raise ValueError("case_stale")
        # The whole interval must still be inside the exact retention
        # window; values pinned by other investigations do not count.
        base = self.next_id - len(self.histogram.recent)
        if start < base or end >= self.next_id:
            raise ValueError("case_outside")
        if len(self.cases) >= MAX_CASES:
            raise ValueError("case_full")
        values = list(self.histogram.recent)[start - base:end - base + 1]
        record = {"t": "case_open", "case": case, "start": start, "end": end,
                  "values": values}
        return self._persist_receipt(record, {"case": case})

    def _case_read(self, request):
        case = request.get("case")
        after = request.get("after")
        limit = request.get("limit")
        if (type(case) is not int or not 1 <= case <= INT63_MAX
                or type(after) is not int
                or type(limit) is not int or not 1 <= limit <= MAX_CASE_READ):
            raise ValueError("invalid_case")
        # Only the last fully durable state may answer an investigation, so a
        # review whose sync is still pending cannot make a case readable.
        entry = self.view.cases.get(case)
        if entry is None:
            raise ValueError("case_stale")
        if not entry["start"] - 1 <= after <= entry["end"]:
            raise ValueError("invalid_case")
        if self.view.audit_conf < entry["end"]:
            raise ValueError("case_unreviewed")
        stop = min(after + limit, entry["end"])
        items = []
        for identifier in range(after + 1, stop + 1):
            if identifier in self.view.excluded:
                items.append({"id": identifier, "excluded": True})
            else:
                items.append({
                    "id": identifier,
                    "value": entry["values"][identifier - entry["start"]],
                })
        return {"items": items, "end": stop if items else entry["end"]}

    def _case_close(self, request):
        case = request.get("case")
        if type(case) is not int or not 1 <= case <= INT63_MAX:
            raise ValueError("invalid_case")
        if case not in self.cases:
            raise ValueError("case_stale")
        record = {"t": "case_close", "case": case}
        return self._persist_receipt(record, {"closed": True})

    def _replace(self, request):
        edges, retired, version = self.histogram.plan_replace(
            request.get("expected_version"), request.get("edges"))
        require_edges_int128(edges)
        record = {
            "t": "layout", "edges": list(edges), "retired": retired, "version": version,
        }
        if not self.group_commit:
            self._persist(record)
            return self.histogram.snapshot()
        # The eager commit already advanced the live layout; the receipt is
        # the snapshot of the live (not yet durable) state, matching legacy
        # behaviour where the receipt follows the same in-memory commit.
        entry = self._persist(record)
        return _Pending(entry, self.histogram.snapshot())

    def _repair_begin(self, request):
        identifier, edges = self.histogram.plan_repair_begin(request)
        require_edges_int128(edges)
        record = {"t": "repair_id", "id": identifier}
        # The in-memory Repair is created first so the receipt can read its
        # cutoff; applying the durable record only bumps next_repair and can
        # never clear a Repair that did not exist when this one began.
        self._commit_repair_begin(identifier, edges)
        receipt = self._repair_receipt(identifier)
        if not self.group_commit:
            self._persist(record)
            return receipt
        entry = self._persist(record)
        return _Pending(entry, receipt)

    def _commit_repair_begin(self, identifier, edges):
        histogram = self.histogram
        done = histogram.retire_done
        skip = None if done is None else (done["start"], done["end"])
        histogram.next_repair = identifier + 1
        # The cutoff stays the original id of the last sample that has left
        # the exact window; after a retirement the expired counter counts only
        # the surviving values, so the skipped span is added back.
        cutoff = histogram.expired
        if skip is not None:
            cutoff += skip[1] - skip[0] + 1
        histogram.repair = Repair(
            identifier, edges, histogram.history, cutoff,
            list(histogram.recent), skip=skip)

    def _repair_receipt(self, identifier):
        repair = self.histogram.repair
        receipt = {"repair": identifier, "cutoff": repair.cutoff}
        if repair.skip is not None:
            receipt["skip"] = [repair.skip[0], repair.skip[1]]
        return receipt

    def _repair_finish(self, request):
        edges, counts, version = self.histogram.plan_repair_finish(request)
        record = {
            "t": "layout", "edges": list(edges), "retired": counts, "version": version,
        }
        if not self.group_commit:
            self._persist(record)
            return self.histogram.snapshot()
        entry = self._persist(record)
        return _Pending(entry, self.histogram.snapshot())

    # -- one-off historical retirement ---------------------------------

    def _retire_begin(self, request):
        # Begin is an in-memory admission only: an unfinished retirement is
        # void on restart and can be re-applied for afterwards.
        confirmed = min(each["conf"] for each in self.consumers.values())
        retire, replay = self.histogram.plan_retire_begin(request, confirmed)
        if replay is not None:
            return replay
        self.histogram.commit_retire_begin(retire)
        return {"job": retire.job, "cutoff": retire.cutoff}

    def _retire_finish(self, request):
        retire, receipt_data = self.histogram.plan_retire_finish(request)
        if retire is None:
            # Idempotent replay of the already persisted retirement receipt.
            return receipt_data
        survivor = self.histogram.final_survivor_digest(retire)
        record = {
            "t": "retire",
            "job": receipt_data["job"],
            "start": receipt_data["start"],
            "end": receipt_data["end"],
            "cutoff": receipt_data["cutoff"],
            "segment_counts": list(retire.segment_counts),
            "history": survivor.hex(),
        }
        receipt = {
            "job": receipt_data["job"],
            "start": receipt_data["start"],
            "end": receipt_data["end"],
        }
        if not self.group_commit:
            self._persist(record)
            return receipt
        # The eager commit inside _persist applies the same record to the live
        # histogram; the receipt only reaches the client once it has flushed.
        entry = self._persist(record)
        return _Pending(entry, receipt)

    # -- online disk swap ---------------------------------------------

    @staticmethod
    def _regular_file_bytes(path):
        total = 0
        for root, _dirs, names in os.walk(path):
            for name in names:
                full = os.path.join(root, name)
                if os.path.isfile(full) and not os.path.islink(full):
                    total += os.stat(full).st_size
        return total

    def _validate_target(self, target):
        if type(target) is not str or not target:
            raise ValueError("move_bad_target")
        if os.path.islink(target) or not os.path.isabs(target):
            raise ValueError("move_bad_target")
        if os.path.realpath(target) == os.path.realpath(self.directory):
            raise ValueError("move_bad_target")
        if not os.path.isdir(target):
            raise ValueError("move_bad_target")
        with os.scandir(target) as entries:
            if any(entries):
                raise ValueError("move_bad_target")
        if _is_within(target, self.directory):
            raise ValueError("move_bad_target")

    def _disk_stage(self, request):
        target = request.get("target")
        with self.lock:
            # In group mode the preparation must describe a point that is
            # fully on disk, so every queued record is flushed before the
            # snapshot is taken.  The engine lock is released while waiting;
            # other writers may still join the final flush, but the snapshot
            # is rebuilt under the lock once the queue has fully drained.
            if self.group_commit:
                self._drain_group_queue_locked()
            if self.stage is not None:
                raise ValueError("move_busy")
            self._validate_target(target)
            reserved = os.path.abspath(target)
            if reserved in self.stage_targets:
                raise ValueError("move_busy")
            self.stage_targets.add(reserved)
            move = self.next_move
            self.next_move += 1
            preview_dir = os.path.join(target, PREVIEW_NAME)
            manifest_path = os.path.join(target, MANIFEST_NAME)
            # A consistent point in the old WAL: layout, producer receipts and
            # both consumers' delivery progress as of this single snapshot.
            end = self.next_id - 1
            snapshot_data = self._encode(self._snapshot_record(stage=None))
            manifest = {
                "format": 1,
                "move": move,
                "end": end,
                "source": self.directory,
                "preview": PREVIEW_NAME,
                "wal_bytes": len(snapshot_data),
                "wal_sha256": hashlib.sha256(snapshot_data).hexdigest(),
            }
        try:
            # The preview is a standalone state directory: bootstrap lock plus
            # a self-contained wal.log that any --state-dir open can replay.
            os.mkdir(preview_dir)
            lock_file = os.path.join(preview_dir, LOCK_NAME)
            fd = os.open(lock_file, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            self._budget_check(len(snapshot_data), 0)
            preview_wal = os.path.join(preview_dir, WAL_NAME)
            with open(preview_wal, "wb") as stream:
                stream.write(snapshot_data)
                stream.flush()
                fault_fsync(stream.fileno())
            fsync_directory(preview_dir)
            # Pause point for the operator scenario: old-disk traffic is not
            # blocked because the engine lock was released above.
            self._wait_gate(STAGE_GATE_ENV)
            if self._regular_file_bytes(target) > STATE_BUDGET:
                raise RuntimeError("target disk budget exceeded")
            manifest_data = self._encode(manifest)
            with open(manifest_path, "wb") as stream:
                stream.write(manifest_data)
                stream.flush()
                fault_fsync(stream.fileno())
            fsync_directory(target)
        except BaseException:
            shutil.rmtree(preview_dir, ignore_errors=True)
            if os.path.exists(manifest_path):
                os.unlink(manifest_path)
            with self.lock:
                self.stage_targets.discard(reserved)
            raise

        with self.lock:
            # Another preparation could not have started: only one target
            # reservation exists at a time, but re-check after the file work.
            if self.stage is not None:
                shutil.rmtree(preview_dir, ignore_errors=True)
                if os.path.exists(manifest_path):
                    os.unlink(manifest_path)
                self.stage_targets.discard(reserved)
                raise ValueError("move_busy")
            stage = {
                "move": move,
                "target": reserved,
                "preview": preview_dir,
                "manifest": manifest_path,
                "end": end,
                "wal_sha256": manifest["wal_sha256"],
                "wal_bytes": manifest["wal_bytes"],
            }
            record = {"t": "move_stage", "move": move, "stage": stage}
            self.stage_targets.discard(reserved)
        # No engine lock is held here; the disk-swap path serialises itself
        # with commit_lock, so take the engine lock just for the durable write.
        with self.lock:
            self._persist_and_wait(record)
        return {"move": move, "preview": preview_dir, "end": end}

    def _load_manifest(self, stage):
        try:
            with open(stage["manifest"], "rb") as stream:
                manifest = json.loads(stream.read().decode("utf-8"))
        except (OSError, ValueError):
            raise ValueError("move_damaged")
        if (not isinstance(manifest, dict) or manifest.get("move") != stage["move"]
                or manifest.get("preview") != PREVIEW_NAME
                or manifest.get("end") != stage["end"]
                or manifest.get("wal_sha256") != stage["wal_sha256"]
                or manifest.get("wal_bytes") != stage["wal_bytes"]):
            raise ValueError("move_damaged")
        return manifest

    def _verify_preview(self, stage):
        """Confirm the prepared copy still matches the preparation receipt."""
        preview_wal = os.path.join(stage["preview"], WAL_NAME)
        preview_lock = os.path.join(stage["preview"], LOCK_NAME)
        entries = set(os.listdir(stage["preview"])) if os.path.isdir(
            stage["preview"]) else set()
        if entries != {WAL_NAME, LOCK_NAME} or not os.path.isfile(preview_lock):
            raise ValueError("move_damaged")
        self._load_manifest(stage)
        try:
            with open(preview_wal, "rb") as stream:
                data = stream.read()
        except OSError:
            raise ValueError("move_damaged")
        if (len(data) != stage["wal_bytes"]
                or hashlib.sha256(data).hexdigest() != stage["wal_sha256"]):
            raise ValueError("move_damaged")
        # The frozen snapshot itself must still parse as a valid state dir.
        record = json.loads(data.decode("utf-8").strip())
        if record.get("t") != "snap" or record.get("format") != 1:
            raise ValueError("move_damaged")

    def _drop_stage(self, stage):
        record = {"t": "move_drop", "move": stage["move"]}
        # Called while the engine lock is held inside disk_commit.
        self._persist_and_wait(record)
        shutil.rmtree(stage["preview"], ignore_errors=True)
        if os.path.exists(stage["manifest"]):
            os.unlink(stage["manifest"])

    def _handoff_record_on_disk(self, stage):
        """Return a complete handoff snapshot left by an interrupted commit.

        A SIGKILL after the new wal.log was replaced but before the anchor was
        rewritten leaves a fully usable new disk; a retry must finish that
        switch instead of condemning it as damaged.
        """
        preview_wal = os.path.join(stage["preview"], WAL_NAME)
        if not os.path.isfile(preview_wal):
            return None
        try:
            with open(preview_wal, "rb") as stream:
                data = stream.read()
            record = json.loads(data.decode("utf-8").strip())
        except (OSError, ValueError):
            return None
        commit = record.get("last_commit") if isinstance(record, dict) else None
        if (record.get("t") == "snap" and record.get("format") == 1
                and isinstance(commit, dict) and commit.get("move") == stage["move"]
                and type(commit.get("end")) is int):
            return record, data, commit
        return None

    def _finish_switch(self, stage, handoff_data, commit, new_lock_fd):
        # The anchor rename is the single switch.  Before it lands a reopen
        # chooses the old directory; after it, every reopen chooses the new
        # one, whose wal.log already contains every acknowledged operation.
        # It is written before any in-memory path changes, so a failure leaves
        # the engine serving the old disk and the commit cleanly retryable.
        old_lock_fd = self.lock_fd
        if self.anchor_path is not None:
            try:
                self._write_anchor(stage["preview"])
            except BaseException:
                # The switch never happened: release the new lock and leave
                # the engine fully on the old disk so the commit can be retried.
                fcntl.flock(new_lock_fd, fcntl.LOCK_UN)
                os.close(new_lock_fd)
                raise
        self.directory = stage["preview"]
        self.lock_path = os.path.join(stage["preview"], LOCK_NAME)
        self.wal_path = os.path.join(stage["preview"], WAL_NAME)
        self.tmp_path = os.path.join(stage["preview"], TMP_NAME)
        self.lock_fd = new_lock_fd
        self.wal_size = len(handoff_data)
        fcntl.flock(old_lock_fd, fcntl.LOCK_UN)
        os.close(old_lock_fd)

        self.stage = None
        self.last_commit = {"move": commit["move"], "end": commit["end"]}
        # A successful handover invalidates in-flight repairs and retirements;
        # published layout changes are already part of the handoff snapshot.
        self.histogram.repair = None
        self.histogram.retire = None
        try:
            if os.path.exists(stage["manifest"]):
                os.unlink(stage["manifest"])
        except OSError:
            pass
        return {"move": commit["move"], "end": commit["end"]}

    def _disk_commit(self, request):
        move = request.get("move")
        if type(move) is not int:
            raise ValueError("move_stale")
        # Holds across the unlocked pause so handovers cannot interleave, but
        # never blocks ordinary sample/claim/ack traffic (which take self.lock
        # only).
        with self.commit_lock:
            with self.lock:
                if self.last_commit is not None and move == self.last_commit["move"]:
                    # Idempotent resend of the most recent finished handover.
                    return {"move": move, "end": self.last_commit["end"]}
                if self.stage is None or move != self.stage["move"]:
                    raise ValueError("move_stale")
                stage = self.stage

                # A previous attempt may already have written the complete
                # handoff snapshot before being killed; only the anchor switch
                # remains, so the pause no longer applies.
                resumed = self._handoff_record_on_disk(stage)
                if resumed is not None:
                    _record, handoff, commit = resumed
                    new_lock_fd = self._acquire_new_lock(stage)
                    if new_lock_fd is None:
                        raise ValueError("move_damaged")
                    if self.group_commit:
                        # No queued record may exist without a live process:
                        # this path is an in-process retry of an interrupted
                        # handover, so simply point the writer at the new log.
                        self._point_group_writer_at_switch(stage, handoff)
                    result = self._finish_switch(
                        stage, handoff, commit, new_lock_fd)
                    if self.group_commit:
                        self._release_group_switch()
                    return result

                try:
                    self._verify_preview(stage)
                except ValueError:
                    # A damaged preparation ends it; the old disk keeps serving.
                    self._drop_stage(stage)
                    raise

            # Pre-handoff pause, deliberately outside the engine lock: the old
            # disk keeps accepting every normal request while the new disk is
            # stalled. Nothing on the new disk has changed yet.
            self._wait_gate(COMMIT_GATE_ENV)

            # Group mode: every record acknowledged up to the handover point
            # must be on disk before the snapshot is taken, and the sync
            # thread must not write the old log while the directories swap.
            if self.group_commit:
                self._drain_group_queue()

            try:
                with self.lock:
                    if self.group_commit:
                        # Set under the engine lock so the state used for the
                        # handoff snapshot is exactly the flushed prefix and
                        # the sync thread cannot append to the old log again.
                        with self.group_cond:
                            self.switching = True
                            self.group_cond.notify_all()
                    # State may have advanced during the pause; the handoff
                    # snapshot is taken at the latest consistent point, so
                    # nothing acknowledged in the meantime is lost.
                    if self.stage is None or move != self.stage["move"]:
                        raise ValueError("move_stale")
                    end = self.next_id - 1
                    handoff = self._encode(
                        self._snapshot_record(
                            stage=None, last_commit={"move": move, "end": end}))
                    if len(handoff) > SNAPSHOT_BUDGET:
                        raise RuntimeError("target disk budget exceeded")
                    new_tmp = os.path.join(stage["preview"], TMP_NAME)
                    new_wal = os.path.join(stage["preview"], WAL_NAME)
                    try:
                        with open(new_tmp, "wb") as stream:
                            stream.write(handoff)
                            stream.flush()
                            fault_fsync(stream.fileno())
                        os.replace(new_tmp, new_wal)
                        fsync_directory(stage["preview"])
                        if self._regular_file_bytes(stage["target"]) > STATE_BUDGET:
                            raise RuntimeError("target disk budget exceeded")
                    except BaseException:
                        if os.path.exists(new_tmp):
                            os.unlink(new_tmp)
                        raise
                    new_lock_fd = self._acquire_new_lock(stage)
                    if new_lock_fd is None:
                        raise ValueError("move_damaged")
                    if self.group_commit:
                        # Swap the persistent handle under the engine lock so
                        # the sync thread's next group lands on the new log.
                        self._point_group_writer_at_switch(stage, handoff)
                    result = self._finish_switch(
                        stage, handoff, {"move": move, "end": end}, new_lock_fd)
            finally:
                if self.group_commit:
                    self._release_group_switch()
            return result

    def _point_group_writer_at_switch(self, stage, handoff_data):
        """Repoint the group writer at the new directory's compacted log."""
        new_wal = os.path.join(stage["preview"], WAL_NAME)
        self._reopen_wal_on_switch(new_wal)
        # The handover snapshot carries the complete durable prefix; rebuild
        # the read view from it so reads cannot observe records missing from
        # the new log.
        record = json.loads(handoff_data.decode("utf-8").strip())
        self.durable = DurableState.from_snapshot_record(record)
        self.view = DurableView(self.durable)

    def _release_group_switch(self):
        with self.group_cond:
            self.switching = False
            self.group_cond.notify_all()

    def _acquire_new_lock(self, stage):
        try:
            descriptor = os.open(
                os.path.join(stage["preview"], LOCK_NAME),
                os.O_RDWR | os.O_CREAT, 0o600)
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return None
        return descriptor


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        target = self.server.engine or self.server.histogram
        while line := self.rfile.readline(4097):
            if len(line) > 4096 or not line.endswith(b"\n"):
                self.reply({"error": "invalid frame length"})
                return
            try:
                request = json.loads(line)
                if not isinstance(request, dict):
                    raise ValueError("request must be an object")
                response = target.apply(request)
            except (ValueError, RecursionError, OSError, RuntimeError) as error:
                # Disk or budget failures never reached the in-memory commit,
                # so answering with an error keeps the connection usable.
                response = {"error": str(error)}
            self.reply(response)

    def reply(self, response):
        self.wfile.write(json.dumps(response).encode() + b"\n")


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, histogram, engine=None):
        self.histogram = histogram
        self.engine = engine
        super().__init__(address, Connection)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=7700)
    parser.add_argument("--retain", type=int, default=1024)
    parser.add_argument("--edges", type=int, nargs="*", default=[10, 20])
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--state-anchor", default=None,
                        help="off-disk pointer selecting the active state directory")
    parser.add_argument("--group-commit", action="store_true",
                        help="coalesce durable syncs across concurrent writers "
                             "while keeping every receipt durable")
    arguments = parser.parse_args()

    engine = None
    if arguments.state_dir:
        try:
            engine = PersistentEngine(
                arguments.state_dir, arguments.edges, arguments.retain,
                anchor_path=arguments.state_anchor,
                group_commit=arguments.group_commit)
        except StateLockedError:
            print("histogram: state directory is already in use", file=sys.stderr)
            raise SystemExit(1)
        except (OSError, ValueError) as error:
            print(f"histogram: {error}", file=sys.stderr)
            raise SystemExit(1)
        histogram = engine.histogram
    else:
        if arguments.state_anchor:
            parser.error("--state-anchor requires --state-dir")
        if arguments.group_commit:
            parser.error("--group-commit requires --state-dir")
        histogram = Histogram(arguments.edges, arguments.retain)

    with Server(("127.0.0.1", arguments.port), histogram, engine) as server:
        try:
            server.serve_forever()
        finally:
            if engine is not None:
                engine.close()


if __name__ == "__main__":
    main()
