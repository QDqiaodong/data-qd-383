"""Measure the service's Python heap growth for the 131072-sample scenario.

The client runs in a separate process so that only allocations made by the
service process are traced, from before the histogram is constructed through
the successful rebucketing and the verified replay receipts.
"""

import json
import subprocess
import sys
import threading
import tracemalloc

from histogram import Histogram, Server

TOTAL = 131072

CLIENT = r"""
import json, socket, sys

port, total = int(sys.argv[1]), int(sys.argv[2])


def send(stream, **request):
    stream.write(json.dumps(request).encode() + b"\n")
    stream.flush()
    return json.loads(stream.readline())


with socket.create_connection(("127.0.0.1", port), timeout=10) as connection, \
        connection.makefile("rwb") as stream:
    for index in range(total):
        assert "error" not in send(stream, op="sample", value=index % 5)
    for value in (10, 15):
        assert "error" not in send(stream, op="sample", value=value)
    old = send(stream, op="snapshot")
    assert old["counts"] == [total, 2, 0, 0], old
    assert send(stream, op="replace", expected_version=1, edges=[5, 20, 23]) == {
        "error": "layout splits a retired bucket"}
    begun = send(stream, op="repair_begin", expected_version=1, edges=[5, 20, 23])
    repair = begun["repair"]
    assert begun["cutoff"] == total, begun
    start = 1
    while start <= total:
        stop = min(start + 63, total)
        answer = send(stream, op="repair_feed", repair=repair, start=start,
                      values=[(index - 1) % 5 for index in range(start, stop + 1)])
        assert answer["next"] == stop + 1, answer
        start = stop + 1
    done = send(stream, op="repair_finish", repair=repair)
    assert done["version"] == 2 and done["counts"] == [total, 2, 0, 0], done
    print("client ok", done["version"])
"""


def main():
    tracemalloc.start()
    base = tracemalloc.get_traced_memory()[0]
    server = Server(("127.0.0.1", 0), Histogram([10, 20, 23], 2))
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        result = subprocess.run(
            [sys.executable, "-B", "-c", CLIENT,
             str(server.server_address[1]), str(TOTAL)],
            capture_output=True, text=True, timeout=120,
        )
        print(result.stdout.strip(), result.stderr.strip())
        assert result.returncode == 0, result.stderr
        snapshot = server.histogram.snapshot()
        assert snapshot["edges"] == (5, 20, 23) and snapshot["version"] == 2, snapshot
        assert snapshot["counts"] == [TOTAL, 2, 0, 0], snapshot
        peak = tracemalloc.get_traced_memory()[1]
        print("service heap delta:", peak - base, "bytes")
        assert peak - base <= 512 * 1024, peak - base
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


if __name__ == "__main__":
    main()
