"""Send synthetic telemetry through a persistent TCP connection."""

import json
import socket
from contextlib import contextmanager
from threading import Thread

from histogram import Histogram, Server


@contextmanager
def running(retain=2, edges=(10, 20)):
    with Server(("127.0.0.1", 0), Histogram(list(edges), retain)) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield server.server_address
        finally:
            server.shutdown()
            thread.join()


@contextmanager
def client(address):
    with socket.create_connection(address, timeout=3) as connection, connection.makefile("rwb") as stream:
        def send(op, **fields):
            stream.write(json.dumps({"op": op, **fields}).encode() + b"\n")
            stream.flush()
            return json.loads(stream.readline())
        yield send


def main():
    with running() as address, client(address) as send:
        for value in (3, 10, 12, 21):
            send("sample", value=value)
        before = send("snapshot")
        invalid = send("replace", expected_version=1, edges=[5, 20])
        assert invalid == {"error": "layout splits a retired bucket"}
        assert send("snapshot") == before
        after = send("replace", expected_version=1, edges=[20, 22])
        assert after == {"edges": [20, 22], "counts": [3, 1, 0], "version": 2}
        send("sample", value=22)
        final = send("snapshot")
        assert final["counts"] == [3, 1, 1]
        print("before", before, "rejected", invalid, "after", final)


if __name__ == "__main__":
    main()
