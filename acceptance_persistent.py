"""End-to-end acceptance for the persistent histogram service.

This script spawns the real TCP server with ``--state-dir`` and drives the
scenario from the specification over sockets, including two SIGKILL restarts,
the merge-then-repair flow and a 24576-sample churn loop.  Every check runs
against a separate process, exactly as an operator would use the service.
"""

import bisect
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time

from histogram import MAX_PENDING, STATE_BUDGET

STATE = {}


# -- helpers --------------------------------------------------------------

def wait_for_port(port, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not open its port")


def start_service(state_dir, port, retain, edges, log_path):
    log = open(log_path, "ab")
    process = subprocess.Popen(
        [sys.executable, "-B", os.path.join(os.path.dirname(__file__), "histogram.py"),
         "--port", str(port), "--retain", str(retain),
         "--edges", *[str(edge) for edge in edges],
         "--state-dir", state_dir],
        stdout=log, stderr=subprocess.STDOUT,
    )
    process._log = log
    wait_for_port(port)
    return process


def kill(process):
    process.send_signal(signal.SIGKILL)
    process.wait(timeout=10)
    process._log.close()
    return process.returncode


def client(port):
    connection = socket.create_connection(("127.0.0.1", port), timeout=30)
    stream = connection.makefile("rwb")

    def send(op, **fields):
        stream.write(json.dumps({"op": op, **fields}).encode() + b"\n")
        stream.flush()
        return json.loads(stream.readline())

    def close():
        stream.close()
        connection.close()

    send.close = close
    return send


def directory_bytes(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            total += os.stat(os.path.join(root, name)).st_size
    return total


def assert_budget(state_dir):
    used = directory_bytes(state_dir)
    assert used <= STATE_BUDGET, (used, STATE_BUDGET)
    assert not os.path.exists(os.path.join(state_dir, "wal.tmp"))
    return used


def sample(send, value, **fields):
    answer = send("sample", value=value, **fields)
    assert "error" not in answer, answer
    return answer


def drain_consumer(send, consumer, limit=64):
    """Claim and acknowledge every currently deliverable batch."""
    while True:
        batch = send("claim", consumer=consumer, limit=limit)
        assert "error" not in batch, batch
        if not batch["items"]:
            return batch["end"]
        assert send("ack", consumer=consumer, end=batch["end"]) == {"ack": batch["end"]}


def snapshot(send):
    answer = send("snapshot")
    # The wire format is JSON (lists); normalise for cross-restart compares.
    answer["edges"] = list(answer["edges"])
    return answer


def reference_counts(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[bisect.bisect_right(edges, value)] += 1
    return counts


# -- scenario -------------------------------------------------------------

def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 7791
    root = tempfile.mkdtemp(prefix="hist-accept-")
    state_dir = os.path.join(root, "state")
    retain = 2
    initial_edges = [10, 20, 23]
    archived = {}          # id -> value, the sampler's own raw archive.
    next_identifier = 1

    def new_value():
        nonlocal next_identifier
        value = (next_identifier * 7 + 3) % 41 - 20
        archived[next_identifier] = value
        next_identifier += 1
        return value

    # 1) Fill the 128-slot delivery window; the histogram only keeps 2 exact.
    process = start_service(state_dir, port, retain, initial_edges,
                           os.path.join(root, "server.log"))
    try:
        send = client(port)
        for _ in range(MAX_PENDING):
            assert sample(send, new_value()) == {"version": 1}
        assert send("sample", value=0) == {"error": "delivery_full"}

        archive = send("claim", consumer="archive", limit=64)
        assert len(archive["items"]) == 64 and archive["end"] == 64
        assert send("ack", consumer="archive", end=64) == {"ack": 64}
        archive_more = send("claim", consumer="archive", limit=64)
        assert len(archive_more["items"]) == 64 and archive_more["end"] == 128
        assert send("ack", consumer="archive", end=128) == {"ack": 128}

        audit_first = send("claim", consumer="audit", limit=4)
        assert audit_first == {
            "items": [{"id": i, "value": archived[i]} for i in range(1, 5)],
            "end": 4,
        }
        # Audit still holds the prefix, so nothing has been reclaimed yet.
        assert send("sample", value=0) == {"error": "delivery_full"}

        # One successful merge (bucket merge is allowed; splits are not).
        merged = send("replace", expected_version=1, edges=[20, 23])
        assert merged["version"] == 2 and merged["edges"] == [20, 23], merged
        assert_budget(state_dir)

        snapshot_before = snapshot(send)
        returncode = kill(process)
        send.close()
    finally:
        if process.poll() is None:
            process.wait()
    assert returncode == -signal.SIGKILL, returncode

    # 2) Reopen: layout, claims and acknowledgements all survived the kill.
    process = start_service(state_dir, port, retain, [999],
                           os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert snapshot(send) == snapshot_before
        assert send("snapshot")["edges"] == [20, 23]
        # Larger limit does not change the four-item batch already held.
        assert send("claim", consumer="audit", limit=64) == audit_first
        # Skipping the batch to ack 128 is rejected and changes nothing.
        assert send("ack", consumer="audit", end=128) == {"error": "bad_ack"}
        assert send("claim", consumer="audit", limit=8) == audit_first
        # Still rate limited until audit confirms its held prefix.
        assert send("sample", value=0) == {"error": "delivery_full"}

        assert send("ack", consumer="audit", end=4) == {"ack": 4}
        # The common prefix frees four slots; four new samples fit exactly.
        new_values = [new_value() for _ in range(4)]
        for value in new_values:
            assert sample(send, value) == {"version": 2}
        assert send("sample", value=0) == {"error": "delivery_full"}

        tail = send("claim", consumer="audit", limit=6)
        assert [item["id"] for item in tail["items"]] == list(range(5, 11))
        assert tail["items"][0] == {"id": 5, "value": archived[5]}
        assert tail["items"][-1] == {"id": 10, "value": archived[10]}
        assert tail["end"] == 10
        assert_budget(state_dir)

        snapshot_mid = snapshot(send)
        returncode = kill(process)
        send.close()
    finally:
        if process.poll() is None:
            process.wait()
    assert returncode == -signal.SIGKILL

    # 3) Second reopen: replay semantics and the held tail stay intact.
    process = start_service(state_dir, port, retain, initial_edges,
                           os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert snapshot(send) == snapshot_mid
        # The held batch is still the same; its ack can be confirmed now.
        assert send("claim", consumer="audit", limit=3) == tail
        assert send("ack", consumer="audit", end=10) == {"ack": 10}
        # Replaying the old ack never disturbs progress; an older one is bad.
        assert send("ack", consumer="audit", end=10) == {"ack": 10}
        assert send("ack", consumer="audit", end=4) == {"error": "bad_ack"}
        # Drain everything else on both sides to free the delivery window.
        drain_consumer(send, "audit")
        drain_consumer(send, "archive")
        assert send("claim", consumer="audit", limit=64) == {"items": [], "end": 132}
        assert send("claim", consumer="archive", limit=64) == {"items": [], "end": 132}

        # Now slots exist: numbered sample, then an identical resend that
        # must not be double counted.
        marked = new_value()
        answer = sample(send, marked, producer=5, seq=1, expected_version=2)
        assert answer == {"version": 2}
        assert sample(send, marked, producer=5, seq=1, expected_version=2) == {"version": 2}
        claimed = send("claim", consumer="archive", limit=64)
        assert claimed == {"items": [{"id": 133, "value": marked}], "end": 133}
        assert send("ack", consumer="archive", end=133) == {"ack": 133}
        assert send("ack", consumer="audit", end=133) == {"error": "bad_ack"}
        drain_consumer(send, "audit")

        # 4) Repair from the archive, including the reclaimed first four ids.
        target = [5, 20, 23]
        # An ordinary replace that splits a populated retired bucket is refused.
        assert "error" in send("replace", expected_version=2, edges=target)
        begun = send("repair_begin", expected_version=2, edges=target)
        cutoff = begun["cutoff"]
        assert cutoff == len(archived) - 2  # exact window holds newest two
        position = 1
        while position <= cutoff:
            stop = min(position + 63, cutoff)
            values = [archived[i] for i in range(position, stop + 1)]
            answer = send("repair_feed", repair=begun["repair"],
                          start=position, values=values)
            assert answer["next"] == stop + 1, answer
            position = stop + 1
        repaired = send("repair_finish", repair=begun["repair"])
        assert repaired["version"] == 3 and repaired["edges"] == target, repaired
        edges = target

        # Independent exact bucket tally over every sample seen so far.
        all_values = [archived[i] for i in sorted(archived)]
        assert repaired["counts"] == reference_counts(all_values, edges)
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    # Reopen once more: the published repair persists, the in-flight one is gone.
    process = start_service(state_dir, port, retain, initial_edges,
                           os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert send("snapshot")["version"] == 3
        assert send("snapshot")["edges"] == target
        assert send("repair_feed", repair=begun["repair"], start=1,
                    values=[archived[1]]) == {"error": "stale_repair"}
        # Frame limit and error envelope are unchanged.
        raw = socket.create_connection(("127.0.0.1", port), timeout=10)
        raw.sendall(b"x" * 4097)
        assert json.loads(raw.makefile("rwb").readline()) == {
            "error": "invalid frame length"}
        raw.close()

        # 5) 24576 more samples, fully consumed by both consumers in batches.
        remaining = 24576
        rounds = 0
        while remaining:
            batch_size = min(MAX_PENDING, remaining)
            for _ in range(batch_size):
                sample(send, new_value())
            # Over-limit samples are rejected mid-run without disturbing state.
            if remaining >= MAX_PENDING:
                assert send("sample", value=0) == {"error": "delivery_full"}
            for consumer in ("archive", "audit"):
                first = send("claim", consumer=consumer, limit=8)
                if first["items"]:
                    # Re-claiming with another limit must return the same batch.
                    again = send("claim", consumer=consumer, limit=64)
                    assert again == first
                    assert send("ack", consumer=consumer,
                                end=first["end"]) == {"ack": first["end"]}
                    drain_consumer(send, consumer)
                    assert send("claim", consumer=consumer, limit=64) == {
                        "items": [], "end": next_identifier - 1}
            remaining -= batch_size
            rounds += 1
            assert_budget(state_dir)
            if rounds % 32 == 0:
                check = snapshot(send)
                assert check["counts"] == reference_counts(
                    [archived[i] for i in sorted(archived)], edges)

        # Final cross-checks: raw values, ids and exact bucket counts agree.
        final_snapshot = snapshot(send)
        expected = reference_counts([archived[i] for i in sorted(archived)], edges)
        assert final_snapshot["counts"] == expected, (final_snapshot, expected)
        assert sum(expected) == len(archived)
        assert next_identifier - 1 == 133 + 24576
        used = assert_budget(state_dir)
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    # Reopen after a clean stop and verify the final snapshot one last time.
    process = start_service(state_dir, port, retain, initial_edges,
                           os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert snapshot(send) == final_snapshot
        assert send("claim", consumer="archive", limit=64)["end"] == next_identifier - 1
        assert_budget(state_dir)
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    print(f"acceptance ok: {len(archived)} samples, state dir peak {used} bytes")


if __name__ == "__main__":
    main()
