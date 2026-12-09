"""Bounded-memory histogram exposed as a newline-delimited JSON service."""

import argparse
import bisect
import hashlib
import json
import socketserver
import threading
from collections import deque

MAX_REPAIR_SAMPLES = 4096
MAX_REPLAY_VALUES = 64


def validate_edges(edges):
    if not isinstance(edges, list) or len(edges) > 64:
        raise ValueError("edges must be an array of at most 64 integers")
    if any(type(edge) is not int for edge in edges):
        raise ValueError("edges must be integers")
    if any(left >= right for left, right in zip(edges, edges[1:])):
        raise ValueError("edges must be strictly increasing")
    return tuple(edges)


def digest_value(digest, value):
    """Fold one raw sample into an order-sensitive history digest."""
    digest.update(str(value).encode("ascii") + b"\x00")


class Repair:
    """State for an in-flight, exact rebucketing of retired samples."""

    def __init__(self, identifier, edges, digest, cutoff, post):
        self.id = identifier
        self.edges = edges
        self.digest = digest
        self.cutoff = cutoff
        self.post = post
        self.progress = 0
        self.replay = hashlib.sha256()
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
        self.history = hashlib.sha256()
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

    def sample(self, request):
        if any(key in request for key in ("producer", "seq", "expected_version")):
            return self.sample_numbered(request)
        value = request.get("value")
        if type(value) is not int:
            raise ValueError("value must be an integer")
        self.accept(value)
        return {"version": self.version}

    def sample_numbered(self, request):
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
                    return {"version": last_version}
                raise ValueError("sample_conflict")
            next_sequence = last_sequence + 1
        else:
            next_sequence = 1

        if sequence != next_sequence:
            raise ValueError("sample_order")
        if version != self.version:
            raise ValueError("stale layout version")

        self.accept(value)
        self.producers[producer] = (sequence, value, version)
        return {"version": version}

    def accept(self, value):
        self.recent.append(value)
        if len(self.recent) > self.retain:
            expired = self.recent.popleft()
            self.retired[bisect.bisect_right(self.edges, expired)] += 1
            digest_value(self.history, expired)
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

    def replace(self, version, proposed):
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
        self.edges, self.retired = edges, retired
        self.version += 1
        self.repair = None
        return self.snapshot()

    # -- archive-backed repair ----------------------------------------

    def require_repair(self, identifier):
        if type(identifier) is not int or self.repair is None or identifier != self.repair.id:
            raise ValueError("stale_repair")
        return self.repair

    def repair_begin(self, request):
        if self.repair is not None:
            raise ValueError("repair_busy")
        version = request.get("expected_version")
        if type(version) is not int or version != self.version:
            raise ValueError("stale layout version")
        edges = validate_edges(request.get("edges"))
        identifier = self.next_repair
        self.next_repair += 1
        self.repair = Repair(
            identifier,
            edges,
            self.history.copy().digest(),
            self.expired,
            list(self.recent),
        )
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
            digest_value(repair.replay, value)
            repair.counts[bisect.bisect_right(repair.edges, value)] += 1
        repair.progress += len(values)
        return {"next": repair.progress + 1}

    def repair_finish(self, request):
        repair = self.require_repair(request.get("repair"))
        if repair.progress != repair.cutoff:
            raise ValueError("incomplete")
        if repair.replay.digest() != repair.digest:
            self.repair = None
            raise ValueError("history_mismatch")

        counts = repair.counts
        # The values held after the cutoff (initially the exact window and
        # then every sample received during the repair) are the only ones
        # not covered by the archive.  Those beyond the current window have
        # since expired and must also join the retired buckets.
        expired_tail = len(repair.post) - len(self.recent)
        for value in repair.post[:expired_tail]:
            counts[bisect.bisect_right(repair.edges, value)] += 1

        self.edges = repair.edges
        self.retired = counts
        self.version += 1
        self.repair = None
        return self.snapshot()

    def repair_cancel(self, request):
        self.require_repair(request.get("repair"))
        self.repair = None
        return {"cancelled": True}


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(4097):
            if len(line) > 4096 or not line.endswith(b"\n"):
                self.reply({"error": "invalid frame length"})
                return
            try:
                request = json.loads(line)
                if not isinstance(request, dict):
                    raise ValueError("request must be an object")
                response = self.server.histogram.apply(request)
            except (ValueError, RecursionError) as error:
                response = {"error": str(error)}
            self.reply(response)

    def reply(self, response):
        self.wfile.write(json.dumps(response).encode() + b"\n")


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True

    def __init__(self, address, histogram):
        self.histogram = histogram
        super().__init__(address, Connection)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=7700)
    parser.add_argument("--retain", type=int, default=1024)
    parser.add_argument("--edges", type=int, nargs="*", default=[10, 20])
    arguments = parser.parse_args()
    with Server(("127.0.0.1", arguments.port), Histogram(arguments.edges, arguments.retain)) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
