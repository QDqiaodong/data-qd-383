"""End-to-end acceptance for diagnostic investigations (cases).

This script spawns the real TCP server with ``--state-dir`` and drives the
scenario from the specification over sockets:

* two partially overlapping investigations are opened after the auditor has
  already excluded one overlapping sample;
* both intervals still have unreviewed tails, so reads refuse until the
  auditor confirms first up to the shorter interval's end and then the
  remaining batches;
* the same value at different sample ids is delivered according to each
  id's own review decision;
* both investigations stay open while sampling and two-party confirmation
  continue until the original intervals leave the exact retention window
  and the write-ahead log is compacted;
* after a SIGKILL and a reopen, the investigations still paginate with
  their pinned values and exclusions, and old acknowledgements resend with
  review semantics;
* an expired interval can no longer be opened, the 128-slot delivery
  capacity is unaffected, and the archive plus the histogram still carry
  the excluded samples' original values.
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
    answer["edges"] = list(answer["edges"])
    return answer


def reference_counts(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[bisect.bisect_right(edges, value)] += 1
    return counts


def expected_page(archived, excluded, start, end, after, limit):
    """Client-side model of one ``case_read`` page."""
    items = []
    for identifier in range(after + 1, min(after + limit, end) + 1):
        if identifier in excluded:
            items.append({"id": identifier, "excluded": True})
        else:
            items.append({"id": identifier, "value": archived[identifier]})
    return {"items": items, "end": min(after + limit, end) if items else end}


def read_all(send, case, start, end, limit=3):
    """Read a whole investigation in small pages and reassemble it."""
    items = []
    after = start - 1
    while True:
        page = send("case_read", case=case, after=after, limit=limit)
        assert "error" not in page, page
        if not page["items"]:
            assert page["end"] == end, page
            return items
        items.extend(page["items"])
        assert page["end"] == items[-1]["id"], page
        after = page["end"]


# -- scenario -------------------------------------------------------------

def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 7793
    root = tempfile.mkdtemp(prefix="hist-cases-")
    state_dir = os.path.join(root, "state")
    retain = 8
    edges = [10, 20, 23]
    archived = {}          # id -> value, the sampler's own raw archive.
    # Ids 1..20 are crafted so the overlapping sample 16 and the reviewed
    # sample 19 carry the same value.
    first_values = [3, 1, 4, 1, 5, 9, 2, 6, 5, 3,
                    5, 8, 9, 7, 9, 5, 0, 2, 5, 4]
    assert first_values[15] == first_values[18] == 5

    def value_of(identifier):
        if identifier <= len(first_values):
            return first_values[identifier - 1]
        return (identifier * 13 + 7) % 53 - 26

    next_identifier = 1

    def emit(send):
        nonlocal next_identifier
        value = value_of(next_identifier)
        archived[next_identifier] = value
        assert sample(send, value) == {"version": 1}
        next_identifier += 1

    process = start_service(state_dir, port, retain, edges,
                            os.path.join(root, "server.log"))
    try:
        send = client(port)
        for _ in range(20):
            emit(send)

        # The auditor reviews ids 1..16 and excludes the overlapping
        # sample 16 from diagnosis; the archive still receives its value.
        batch = send("claim", consumer="audit", limit=16)
        assert batch["end"] == 16 and len(batch["items"]) == 16
        assert send("ack", consumer="audit", end=16, exclude=[16]) == {"ack": 16}
        claimed = send("claim", consumer="archive", limit=16)
        assert claimed["items"][15] == {"id": 16, "value": 5}
        assert send("ack", consumer="archive", end=16) == {"ack": 16}

        # Two partially overlapping investigations over ids still inside
        # the exact window (13..20 with retain 8).
        assert send("case_open", case=1001, start=13, end=17) == {"case": 1001}
        assert send("case_open", case=1002, start=15, end=20) == {"case": 1002}
        # Resends and conflicts on the in-use ids.
        assert send("case_open", case=1001, start=13, end=17) == {"case": 1001}
        assert send("case_open", case=1001, start=13, end=16) == {
            "error": "case_conflict"}
        assert send("case_open", case=999, start=13, end=17) == {
            "error": "case_stale"}
        # Both slots are taken; a third valid interval meets the limit.
        assert send("case_open", case=1003, start=14, end=18) == {
            "error": "case_full"}

        # Both investigations still contain unreviewed tails.
        assert send("case_read", case=1001, after=12, limit=64) == {
            "error": "case_unreviewed"}
        assert send("case_read", case=1002, after=14, limit=64) == {
            "error": "case_unreviewed"}

        # Confirm up to the shorter interval's end first.
        batch = send("claim", consumer="audit", limit=1)
        assert batch["items"] == [{"id": 17, "value": 0}]
        assert send("ack", consumer="audit", end=17) == {"ack": 17}
        # Now the shorter investigation is readable; the longer still refuses.
        assert send("case_read", case=1001, after=12, limit=64) == {
            "items": [{"id": 13, "value": 9}, {"id": 14, "value": 7},
                      {"id": 15, "value": 9}, {"id": 16, "excluded": True},
                      {"id": 17, "value": 0}],
            "end": 17}
        assert send("case_read", case=1002, after=14, limit=64) == {
            "error": "case_unreviewed"}

        # Confirm the remaining batches; both investigations are complete.
        batch = send("claim", consumer="audit", limit=3)
        assert [item["id"] for item in batch["items"]] == [18, 19, 20]
        assert send("ack", consumer="audit", end=20) == {"ack": 20}
        # The same value 5 sits at id 16 (excluded) and id 19 (passed):
        # each id is delivered according to its own review decision.
        assert send("case_read", case=1002, after=14, limit=64) == {
            "items": [{"id": 15, "value": 9}, {"id": 16, "excluded": True},
                      {"id": 17, "value": 0}, {"id": 18, "value": 2},
                      {"id": 19, "value": 5}, {"id": 20, "value": 4}],
            "end": 20}

        # Keep both investigations open; churn with two-party confirmation
        # until the original intervals leave the exact window and the log
        # is compacted (well past one compaction window of records).
        while next_identifier <= 20 + 2600:
            emit(send)
            if (next_identifier - 1) % 32 == 0:
                drain_consumer(send, "archive")
                drain_consumer(send, "audit")
        drain_consumer(send, "archive")
        drain_consumer(send, "audit")
        assert_budget(state_dir)

        # A final audit acknowledgement carrying an exclusion, to replay
        # after the restart; the archive deliberately lags on these four.
        for _ in range(4):
            emit(send)
        last = next_identifier - 1
        batch = send("claim", consumer="audit", limit=4)
        assert batch["end"] == last
        assert send("ack", consumer="audit", end=last,
                    exclude=[last]) == {"ack": last}
        snapshot_before = snapshot(send)
        returncode = kill(process)
        send.close()
    finally:
        if process.poll() is None:
            process.wait()
    assert returncode == -signal.SIGKILL, returncode

    # Reopen: investigations, exclusions and the latest receipt survived.
    process = start_service(state_dir, port, retain, [999],
                            os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert snapshot(send) == snapshot_before

        # The original investigations still paginate with pinned values
        # and exclusions even though their intervals left the exact window.
        for case, start, end in ((1001, 13, 17), (1002, 15, 20)):
            assert read_all(send, case, start, end) == \
                expected_page(archived, {16}, start, end, start - 1, 64)["items"]
            assert send("case_read", case=case, after=end, limit=64) == {
                "items": [], "end": end}

        # Old acknowledgement resends: the same exclusion set replays the
        # original receipt, a changed set conflicts, foreign ids are an
        # invalid review, and older receipts stay bad.
        assert send("ack", consumer="audit", end=last, exclude=[last]) == {
            "ack": last}
        assert send("ack", consumer="audit", end=last) == {
            "error": "review_conflict"}
        assert send("ack", consumer="audit", end=last,
                    exclude=[last - 1]) == {"error": "review_conflict"}
        assert send("ack", consumer="audit", end=last,
                    exclude=[last - 64]) == {"error": "invalid_review"}
        assert send("ack", consumer="audit", end=last - 4) == {
            "error": "bad_ack"}

        # The original intervals expired: they cannot be opened again, and
        # the values pinned by the live investigations do not help.
        assert send("case_open", case=1003, start=13, end=17) == {
            "error": "case_outside"}
        assert send("case_open", case=1003, start=15, end=20) == {
            "error": "case_outside"}
        # A fresh in-window interval is only stopped by the two-case limit.
        fresh_end = next_identifier - 1
        assert send("case_open", case=1003,
                    start=fresh_end - 7, end=fresh_end) == {
            "error": "case_full"}

        # The archive catches up on the lagged samples, original values
        # included (the last one was excluded from diagnosis by audit).
        batch = send("claim", consumer="archive", limit=4)
        assert batch["items"] == [
            {"id": i, "value": archived[i]} for i in range(last - 3, last + 1)]
        assert send("ack", consumer="archive", end=last) == {"ack": last}
        assert send("claim", consumer="archive", limit=64) == {
            "items": [], "end": last}

        # The two open investigations do not eat the delivery capacity:
        # exactly 128 fresh samples fit before backpressure kicks in.
        for _ in range(MAX_PENDING):
            emit(send)
        assert send("sample", value=0) == {"error": "delivery_full"}
        assert_budget(state_dir)

        # Archive and histogram still contain every original value,
        # including the excluded samples'.
        drain_consumer(send, "archive")
        drain_consumer(send, "audit")
        final_snapshot = snapshot(send)
        assert final_snapshot["counts"] == reference_counts(
            [archived[i] for i in sorted(archived)], edges)
        used = assert_budget(state_dir)
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    # A clean reopen keeps the investigations and the final snapshot.
    process = start_service(state_dir, port, retain, edges,
                            os.path.join(root, "server.log"))
    try:
        send = client(port)
        assert snapshot(send) == final_snapshot
        for case, start, end in ((1001, 13, 17), (1002, 15, 20)):
            assert read_all(send, case, start, end) == \
                expected_page(archived, {16}, start, end, start - 1, 64)["items"]
        assert_budget(state_dir)
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    print(f"cases acceptance ok: {len(archived)} samples, "
          f"state dir peak {used} bytes")


if __name__ == "__main__":
    main()
