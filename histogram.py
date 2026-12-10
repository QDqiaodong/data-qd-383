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

    def __init__(self, identifier, edges, digest, cutoff, post):
        self.id = identifier
        self.edges = edges
        self.digest = digest
        self.cutoff = cutoff
        self.post = post
        self.progress = 0
        self.replay = INITIAL_HISTORY
        self.counts = [0] * (len(edges) + 1)
        self.new_samples = 0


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
        if self.repair is not None:
            raise ValueError("repair_busy")
        version = request.get("expected_version")
        if type(version) is not int or version != self.version:
            raise ValueError("stale layout version")
        edges = validate_edges(request.get("edges"))
        return self.next_repair, edges

    def commit_repair_begin(self, identifier, edges):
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
        if start != repair.progress + 1:
            raise ValueError("offset")
        if start + len(values) - 1 > repair.cutoff:
            raise ValueError("offset")
        for value in values:
            repair.replay = fold_history(repair.replay, value)
            repair.counts[bisect.bisect_right(repair.edges, value)] += 1
        repair.progress += len(values)
        return {"next": repair.progress + 1}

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
        # In-flight repairs never survive a restart.
        self.repair = None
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


def fsync_directory(path):
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _is_within(outer, inner):
    """True when ``inner`` is the same path as or nested inside ``outer``."""
    outer_real = os.path.realpath(outer)
    inner_real = os.path.realpath(inner)
    return inner_real == outer_real or inner_real.startswith(outer_real + os.sep)


class PersistentEngine:
    """Durable histogram plus the archive/audit delivery machinery.

    Every mutation that can be acknowledged is written and fsynced before the
    in-memory state is changed, so an acknowledged operation is never lost and
    an operation interrupted by SIGKILL either replays completely or not at
    all.
    """

    def __init__(self, directory, edges, retain, anchor_path=None):
        if type(retain) is not int or not 0 <= retain <= MAX_RETAIN:
            raise ValueError("retain must be an integer between 0 and 1024")
        bootstrap_edges = validate_edges(edges)
        require_edges_int128(bootstrap_edges)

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

        self.lock = threading.RLock()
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
        except BaseException:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)
            raise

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
            os.fsync(stream.fileno())
        os.replace(temporary, self.anchor_path)
        fsync_directory(os.path.dirname(self.anchor_path) or ".")

    def close(self):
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
            os.fsync(stream.fileno())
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
                os.fsync(stream.fileno())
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

    def _append(self, record):
        line = self._encode(record)
        if self.wal_size + len(line) > WAL_COMPACT_SIZE:
            self._compact()
        self._budget_check(len(line), self.wal_size)
        with open(self.wal_path, "ab") as stream:
            stream.write(line)
            stream.flush()
            os.fsync(stream.fileno())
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
                os.fsync(stream.fileno())
            os.replace(self.tmp_path, self.wal_path)
            fsync_directory(self.directory)
        except BaseException:
            if os.path.exists(self.tmp_path):
                os.unlink(self.tmp_path)
            raise
        self.wal_size = len(data)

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
        self.histogram = Histogram.restore(record["hist"])
        self.next_id = record["next_id"]
        self.pending = {identifier: value for identifier, value in record["pending"]}
        self.consumers = {}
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
            self.consumers[name] = {
                "conf": state["conf"],
                "last_ack": last,
                "batch": (batch[0], batch[1]) if batch is not None else None,
            }
        # Directories written before investigations existed have no cases,
        # no case id watermark and no review decisions.
        self.cases = {
            entry["case"]: {
                "start": entry["start"],
                "end": entry["end"],
                "values": list(entry["values"]),
            }
            for entry in record.get("cases", [])
        }
        self.max_case = record.get("max_case", 0)
        self.excluded = set(record.get("excluded", []))
        # Directories written before disk swap existed simply have no moves.
        self.next_move = record.get("next_move", 1)
        self.stage = record.get("stage")
        self.last_commit = record.get("last_commit")

    def _commit(self, record):
        kind = record["t"]
        if kind == "sample":
            self.histogram.accept(record["value"])
            if "producer" in record:
                self.histogram.producers[record["producer"]] = (
                    record["seq"], record["value"], record["layout_version"])
            self.pending[record["id"]] = record["value"]
            self.next_id = record["id"] + 1
            self._prune_excluded()
        elif kind == "layout":
            self.histogram.edges = tuple(record["edges"])
            self.histogram.retired = list(record["retired"])
            self.histogram.version = record["version"]
            self.histogram.repair = None
        elif kind == "claim":
            self.consumers[record["consumer"]]["batch"] = (record["start"], record["end"])
        elif kind == "ack":
            state = self.consumers[record["consumer"]]
            state["conf"] = record["end"]
            state["last_ack"] = {
                "end": record["end"],
                "start": record.get("start", 0),
                "exclude": sorted(record.get("exclude", [])),
            }
            state["batch"] = None
            self._reclaim()
            if record.get("exclude"):
                self.excluded.update(record["exclude"])
                self._prune_excluded()
        elif kind == "case_open":
            self.cases[record["case"]] = {
                "start": record["start"],
                "end": record["end"],
                "values": list(record["values"]),
            }
            self.max_case = max(self.max_case, record["case"])
        elif kind == "case_close":
            del self.cases[record["case"]]
            self._prune_excluded()
        elif kind == "repair_id":
            self.histogram.next_repair = max(
                self.histogram.next_repair, record["id"] + 1)
        elif kind == "move_stage":
            self.next_move = max(self.next_move, record["move"] + 1)
            self.stage = record["stage"]
        elif kind == "move_drop":
            self.next_move = max(self.next_move, record["move"] + 1)
            if self.stage is not None and self.stage["move"] == record["move"]:
                self.stage = None
        else:
            raise ValueError("corrupt state directory")

    def _reclaim(self):
        watermark = min(state["conf"] for state in self.consumers.values())
        while self.pending and next(iter(self.pending)) <= watermark:
            self.pending.pop(next(iter(self.pending)))

    def _prune_excluded(self):
        """Drop review decisions that no investigation can ever observe.

        An exclusion matters only while its sample is still inside the
        exact retention window (a future case may cover it) or pinned by
        an open investigation.  Everything else is forgotten, keeping the
        durable state bounded.
        """
        if not self.excluded:
            return
        base = self.next_id - len(self.histogram.recent)
        pinned = set()
        for entry in self.cases.values():
            pinned.update(range(entry["start"], entry["end"] + 1))
        self.excluded = {
            identifier for identifier in self.excluded
            if identifier >= base or identifier in pinned
        }

    # -- request handling ---------------------------------------------

    def apply(self, request):
        operation = request.get("op")
        # Disk swaps manage their own locking because their pause points must
        # not stop the ordinary traffic on the original connection.
        if operation == "disk_stage":
            return self._disk_stage(request)
        if operation == "disk_commit":
            return self._disk_commit(request)
        with self.lock:
            if operation == "sample":
                return self._sample(request)
            if operation == "claim":
                return self._claim(request)
            if operation == "ack":
                return self._ack(request)
            if operation == "case_open":
                return self._case_open(request)
            if operation == "case_read":
                return self._case_read(request)
            if operation == "case_close":
                return self._case_close(request)
            if operation == "snapshot":
                return self.histogram.snapshot()
            if operation == "replace":
                return self._replace(request)
            if operation == "repair_begin":
                return self._repair_begin(request)
            if operation == "repair_feed":
                return self.histogram.repair_feed(request)
            if operation == "repair_finish":
                return self._repair_finish(request)
            if operation == "repair_cancel":
                return self.histogram.repair_cancel(request)
            raise ValueError("unknown operation")

    def _sample(self, request):
        prepared = self.histogram.prepare_sample(request)
        if prepared[0] == "resend":
            # Replays, conflicts, order and stale-version checks all happen
            # before the capacity gate, and none of them consume an id.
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
            self._append(record)
            self._commit(record)
            return {"version": version}

        value = prepared[1]
        require_int128(value)
        if len(self.pending) >= MAX_PENDING:
            raise ValueError("delivery_full")
        record = {"t": "sample", "id": self.next_id, "value": value}
        self._append(record)
        self._commit(record)
        return {"version": self.histogram.version}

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
            self._append(record)
            self._commit(record)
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
            self._append(record)
            self._commit(record)
            return {"ack": end}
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
        self._append(record)
        self._commit(record)
        return {"case": case}

    def _case_read(self, request):
        case = request.get("case")
        after = request.get("after")
        limit = request.get("limit")
        if (type(case) is not int or not 1 <= case <= INT63_MAX
                or type(after) is not int
                or type(limit) is not int or not 1 <= limit <= MAX_CASE_READ):
            raise ValueError("invalid_case")
        entry = self.cases.get(case)
        if entry is None:
            raise ValueError("case_stale")
        if not entry["start"] - 1 <= after <= entry["end"]:
            raise ValueError("invalid_case")
        if self.consumers["audit"]["conf"] < entry["end"]:
            raise ValueError("case_unreviewed")
        stop = min(after + limit, entry["end"])
        items = []
        for identifier in range(after + 1, stop + 1):
            if identifier in self.excluded:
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
        self._append(record)
        self._commit(record)
        return {"closed": True}

    def _replace(self, request):
        edges, retired, version = self.histogram.plan_replace(
            request.get("expected_version"), request.get("edges"))
        require_edges_int128(edges)
        record = {
            "t": "layout", "edges": list(edges), "retired": retired, "version": version,
        }
        self._append(record)
        self._commit(record)
        return self.histogram.snapshot()

    def _repair_begin(self, request):
        identifier, edges = self.histogram.plan_repair_begin(request)
        require_edges_int128(edges)
        record = {"t": "repair_id", "id": identifier}
        self._append(record)
        self._commit(record)
        self.histogram.commit_repair_begin(identifier, edges)
        return {"repair": identifier, "cutoff": self.histogram.expired}

    def _repair_finish(self, request):
        edges, counts, version = self.histogram.plan_repair_finish(request)
        record = {
            "t": "layout", "edges": list(edges), "retired": counts, "version": version,
        }
        self._append(record)
        self._commit(record)
        return self.histogram.snapshot()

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
                os.fsync(stream.fileno())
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
                os.fsync(stream.fileno())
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
            self._append(record)
            self._commit(record)
            self.stage_targets.discard(reserved)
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
        self._append(record)
        self._commit(record)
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
        # A successful handover invalidates in-flight repairs; published
        # layout changes are already part of the handoff snapshot.
        self.histogram.repair = None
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
                    return self._finish_switch(stage, handoff, commit, new_lock_fd)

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

            with self.lock:
                # State may have advanced during the pause; the handoff
                # snapshot is taken at the latest consistent point, so nothing
                # acknowledged in the meantime is lost.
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
                        os.fsync(stream.fileno())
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
                return self._finish_switch(
                    stage, handoff, {"move": move, "end": end}, new_lock_fd)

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
    arguments = parser.parse_args()

    engine = None
    if arguments.state_dir:
        try:
            engine = PersistentEngine(
                arguments.state_dir, arguments.edges, arguments.retain,
                anchor_path=arguments.state_anchor)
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
        histogram = Histogram(arguments.edges, arguments.retain)

    with Server(("127.0.0.1", arguments.port), histogram, engine) as server:
        try:
            server.serve_forever()
        finally:
            if engine is not None:
                engine.close()


if __name__ == "__main__":
    main()
