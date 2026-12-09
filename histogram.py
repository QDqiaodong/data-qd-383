"""Bounded-memory histogram exposed as a newline-delimited JSON service."""

import argparse
import bisect
import json
import socketserver
import threading
from collections import deque


def validate_edges(edges):
    if not isinstance(edges, list) or len(edges) > 64:
        raise ValueError("edges must be an array of at most 64 integers")
    if any(type(edge) is not int for edge in edges):
        raise ValueError("edges must be integers")
    if any(left >= right for left, right in zip(edges, edges[1:])):
        raise ValueError("edges must be strictly increasing")
    return tuple(edges)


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

    def apply(self, request):
        with self.lock:
            operation = request.get("op")
            if operation == "sample":
                value = request.get("value")
                if type(value) is not int:
                    raise ValueError("value must be an integer")
                self.recent.append(value)
                if len(self.recent) > self.retain:
                    expired = self.recent.popleft()
                    self.retired[bisect.bisect_right(self.edges, expired)] += 1
                return {"version": self.version}
            if operation == "replace":
                return self.replace(request.get("expected_version"), request.get("edges"))
            if operation != "snapshot":
                raise ValueError("unknown operation")
            return self.snapshot()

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
        return self.snapshot()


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
