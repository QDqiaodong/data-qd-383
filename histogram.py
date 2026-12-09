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
import socketserver
import sys
import threading
from collections import deque

MAX_REPAIR_SAMPLES = 4096
MAX_REPLAY_VALUES = 64
MAX_RETAIN = 1024
MAX_PENDING = 128
DELIVERY_CONSUMERS = ("archive", "audit")
INT128_MIN = -(1 << 127)
INT128_MAX = (1 << 127) - 1

# On-disk budget for every regular file inside a state directory.  The active
# WAL is compacted once it reaches WAL_COMPACT_SIZE; during compaction the old
# log and the snapshot temporary file coexist, so compact size plus the worst
# plausible snapshot size must stay below STATE_BUDGET.
STATE_BUDGET = 256 * 1024
WAL_COMPACT_SIZE = 160 * 1024
SNAPSHOT_BUDGET = 96 * 1024

WAL_NAME = "wal.log"
TMP_NAME = "wal.tmp"
LOCK_NAME = "lock"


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


class PersistentEngine:
    """Durable histogram plus the archive/audit delivery machinery.

    Every mutation that can be acknowledged is written and fsynced before the
    in-memory state is changed, so an acknowledged operation is never lost and
    an operation interrupted by SIGKILL either replays completely or not at
    all.
    """

    def __init__(self, directory, edges, retain):
        if type(retain) is not int or not 0 <= retain <= MAX_RETAIN:
            raise ValueError("retain must be an integer between 0 and 1024")
        bootstrap_edges = validate_edges(edges)
        require_edges_int128(bootstrap_edges)

        self.directory = os.path.abspath(directory)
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
        self.wal_size = 0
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
                self._write_bootstrap()
            elif names == {WAL_NAME}:
                self._load()
            else:
                raise ValueError("state directory contains unknown files")
        except BaseException:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)
            raise

    def close(self):
        with self.lock:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)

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

    def _snapshot_record(self):
        return {
            "t": "snap",
            "format": 1,
            "hist": self.histogram.capture(),
            "next_id": self.next_id,
            "pending": [[identifier, value] for identifier, value in self.pending.items()],
            "consumers": {
                name: {
                    "conf": state["conf"],
                    "last_ack": state["last_ack"],
                    "batch": list(state["batch"]) if state["batch"] is not None else None,
                }
                for name, state in self.consumers.items()
            },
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
            self.consumers[name] = {
                "conf": state["conf"],
                "last_ack": state["last_ack"],
                "batch": (batch[0], batch[1]) if batch is not None else None,
            }

    def _commit(self, record):
        kind = record["t"]
        if kind == "sample":
            self.histogram.accept(record["value"])
            if "producer" in record:
                self.histogram.producers[record["producer"]] = (
                    record["seq"], record["value"], record["layout_version"])
            self.pending[record["id"]] = record["value"]
            self.next_id = record["id"] + 1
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
            state["last_ack"] = record["end"]
            state["batch"] = None
            self._reclaim()
        elif kind == "repair_id":
            self.histogram.next_repair = max(
                self.histogram.next_repair, record["id"] + 1)
        else:
            raise ValueError("corrupt state directory")

    def _reclaim(self):
        watermark = min(state["conf"] for state in self.consumers.values())
        while self.pending and next(iter(self.pending)) <= watermark:
            self.pending.pop(next(iter(self.pending)))

    # -- request handling ---------------------------------------------

    def apply(self, request):
        with self.lock:
            operation = request.get("op")
            if operation == "sample":
                return self._sample(request)
            if operation == "claim":
                return self._claim(request)
            if operation == "ack":
                return self._ack(request)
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

    def _ack(self, request):
        consumer = request.get("consumer")
        end = request.get("end")
        if consumer not in self.consumers or type(end) is not int:
            raise ValueError("invalid_delivery")
        state = self.consumers[consumer]
        if state["batch"] is not None and end == state["batch"][1]:
            record = {"t": "ack", "consumer": consumer, "end": end}
            self._append(record)
            self._commit(record)
            return {"ack": end}
        if state["last_ack"] is not None and end == state["last_ack"]:
            # Re-sending an old acknowledgement never disturbs the batch.
            return {"ack": end}
        raise ValueError("bad_ack")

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
    arguments = parser.parse_args()

    engine = None
    if arguments.state_dir:
        try:
            engine = PersistentEngine(
                arguments.state_dir, arguments.edges, arguments.retain)
        except StateLockedError:
            print("histogram: state directory is already in use", file=sys.stderr)
            raise SystemExit(1)
        except (OSError, ValueError) as error:
            print(f"histogram: {error}", file=sys.stderr)
            raise SystemExit(1)
        histogram = engine.histogram
    else:
        histogram = Histogram(arguments.edges, arguments.retain)

    with Server(("127.0.0.1", arguments.port), histogram, engine) as server:
        try:
            server.serve_forever()
        finally:
            if engine is not None:
                engine.close()


if __name__ == "__main__":
    main()
