"""End-to-end acceptance for group commit and durable-only reads.

Spawns the real TCP server with ``--state-dir --group-commit`` and drives the
whole specification over sockets:

* 32 already-connected instruments each send one first sample while every
  durable sync is artificially slowed to 25 ms; all 32 receipts succeed, the
  count is exactly 32 and the total number of data + directory sync calls
  from request send to last receipt is at most 12;
* the window is filled to one slot, then two identical resends and another
  instrument's next sequence race it: one first sample wins, the resends stay
  one record, and delivery ids/limits are checked;
* an archive acknowledgement and a paused audit exclusion are cross-checked
  against an open investigation, which must stay ``case_unreviewed`` while the
  review's sync is held, while ``snapshot`` keeps answering in time; once the
  sync resumes the investigation returns the excluded item;
* after freeing a slot, the previously rate-limited sequence is submitted
  during another pause; reads still show the older count, then the process is
  SIGKILLed, reopened and the request resent: both consumers' claims and the
  snapshot gain exactly that one sample, with the review and investigation
  results intact.

Fault injection is purely environmental (delay, gate and counter files); the
service itself contains no test-only shortcuts beyond honouring them.
"""

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
from histogram import MAX_PENDING, STATE_BUDGET  # noqa: E402

RETAIN = 128
SYNC_DELAY_MS = 25
SYNC_BUDGET = 12


# -- helpers --------------------------------------------------------------

def wait_for_port(port, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("server did not open its port")


def start_service(state_dir, port, root, extra_env=None):
    env = dict(os.environ)
    env["HISTOGRAM_SYNC_DELAY_MS"] = str(SYNC_DELAY_MS)
    env["HISTOGRAM_SYNC_COUNT_FILE"] = os.path.join(root, "sync_count")
    env["HISTOGRAM_SYNC_GATE"] = os.path.join(root, "sync_gate")
    if extra_env:
        env.update(extra_env)
    log = open(os.path.join(root, "server.log"), "ab")
    process = subprocess.Popen(
        [sys.executable, "-B", os.path.join(HERE, "histogram.py"),
         "--port", str(port), "--retain", str(RETAIN),
         "--edges", "10", "20",
         "--state-dir", state_dir, "--group-commit"],
        stdout=log, stderr=subprocess.STDOUT, env=env)
    process._log = log
    wait_for_port(port)
    return process


def kill(process):
    process.send_signal(signal.SIGKILL)
    process.wait(timeout=10)
    process._log.close()
    return process.returncode


def client(port):
    # Generous timeout: some requests legitimately park behind the injected
    # sync gate until the scenario releases it.
    connection = socket.create_connection(("127.0.0.1", port), timeout=120)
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


def read_sync_count(root):
    path = os.path.join(root, "sync_count")
    if not os.path.exists(path):
        return 0
    with open(path) as stream:
        raw = stream.read().strip()
    return int(raw) if raw else 0


def directory_bytes(path):
    total = 0
    for base, _dirs, files in os.walk(path):
        for name in files:
            total += os.stat(os.path.join(base, name)).st_size
    return total


def arm_gate(root):
    open(os.path.join(root, "sync_gate"), "w").close()


def release_gate(root):
    path = os.path.join(root, "sync_gate")
    if os.path.exists(path):
        os.unlink(path)


def snapshot_count(send):
    return sum(send("snapshot")["counts"])


def drain_consumer(send, consumer, limit=64):
    end = None
    while True:
        batch = send("claim", consumer=consumer, limit=limit)
        assert "error" not in batch, batch
        if not batch["items"]:
            return batch["end"]
        end = batch["end"]
        answer = send("ack", consumer=consumer, end=end)
        assert answer == {"ack": end}, answer


# -- scenario -------------------------------------------------------------

def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 7797
    root = tempfile.mkdtemp(prefix="hist-group-")
    state_dir = os.path.join(root, "state")
    process = start_service(state_dir, port, root)
    try:
        # 1) 32 connected instruments, one first sample each, one burst.
        connections = [client(port) for _ in range(32)]
        try:
            # Mark the sync count only after every connection is established,
            # so the budget covers only the burst's durable work.
            baseline = read_sync_count(root)
            answers = [None] * 32

            def emit(index):
                answers[index] = connections[index](
                    "sample", value=100 + index,
                    producer=index + 1, seq=1, expected_version=1)

            threads = [threading.Thread(target=emit, args=(i,)) for i in range(32)]
            start = time.monotonic()
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(timeout=30)
            elapsed = time.monotonic() - start
            assert all(answer == {"version": 1} for answer in answers), answers
            assert snapshot_count(connections[0]) == 32
            used = read_sync_count(root) - baseline
            assert used <= SYNC_BUDGET, (used, SYNC_BUDGET)
            print(f"burst: 32 receipts in {elapsed:.3f}s, {used} sync calls "
                  f"(budget {SYNC_BUDGET})")
        finally:
            for connection in connections:
                connection.close()

        send = client(port)

        # 2) Fill until exactly one delivery slot remains.  Producers 1..32
        #    already hold one record each, so plain samples fill the rest.
        existing = 32
        for _ in range(MAX_PENDING - existing - 1):
            assert send("sample", value=1) == {"version": 1}
        assert snapshot_count(send) == MAX_PENDING - 1

        # Two identical resends of producer 1 seq 1, plus producer 33's first
        # sample, all racing for the single remaining slot.
        barrier = threading.Barrier(3)
        outcomes = []

        def race(request):
            # Each racer owns a connection: socket file objects must not be
            # read and written by several threads at once.
            racer = client(port)
            try:
                barrier.wait()
                outcomes.append(racer(**request))
            finally:
                racer.close()

        resend_request = {"op": "sample", "value": 100, "producer": 1,
                          "seq": 1, "expected_version": 1}
        # Another instrument's NEXT sequence (producers are 1..32); this is
        # the single first-time sample allowed to take the last slot.
        fresh_request = {"op": "sample", "value": 200, "producer": 2,
                         "seq": 2, "expected_version": 1}
        racers = [
            threading.Thread(target=race, args=(resend_request,)),
            threading.Thread(target=race, args=(resend_request,)),
            threading.Thread(target=race, args=(fresh_request,)),
        ]
        for thread in racers:
            thread.start()
        for thread in racers:
            thread.join(timeout=30)
        assert [t.is_alive() for t in racers] == [False] * 3
        # Both resends replay the original receipt and the single fresh first
        # sample takes the one remaining slot: three {"version": 1} answers,
        # but only one new sample was ever counted.
        assert outcomes == [{"version": 1}] * 3, outcomes
        assert snapshot_count(send) == MAX_PENDING
        # No slot remains: a further first sample is now refused and consumes
        # neither an id nor a producer sequence.
        assert send("sample", value=300, producer=3, seq=2,
                    expected_version=1) == {"error": "delivery_full"}
        assert snapshot_count(send) == MAX_PENDING
        claimed = send("claim", consumer="archive", limit=64)
        assert claimed["end"] == 64 and len(claimed["items"]) == 64
        assert directory_bytes(state_dir) <= STATE_BUDGET
        print("slot race: two resends replayed, one fresh sample filled the "
              "last slot, further first sample refused, delivery ids contiguous")

        # 3) Archive confirms the original value; an investigation is opened.
        assert send("ack", consumer="archive", end=64) == {"ack": 64}
        case = {"op": "case_open", "case": 1, "start": 1, "end": 4}
        assert send(**case) == {"case": 1}
        # Audit has not claimed yet, so this is a fresh batch covering ids 1..4.
        audit_batch = send("claim", consumer="audit", limit=4)
        assert audit_batch["end"] == 4
        assert [item["id"] for item in audit_batch["items"]] == [1, 2, 3, 4]

        # Pause the disk, then exclude sample 2 while confirming the batch.
        arm_gate(root)
        ack_answer = {}

        def paused_ack():
            ack_client = client(port)
            try:
                ack_answer["r"] = ack_client(
                    "ack", consumer="audit", end=4, exclude=[2])
            finally:
                ack_client.close()

        ack_thread = threading.Thread(target=paused_ack)
        ack_thread.start()
        # Give the request time to reach the parked sync.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and ack_thread.is_alive():
            time.sleep(0.02)
        assert ack_thread.is_alive(), "audit ack should be blocked on the gate"

        # The old investigation must still refuse, and reads stay prompt.
        # Readers use their own connections: a parked writer must never stall
        # a diagnostician attached to a different socket.
        for _ in range(3):
            reader = client(port)
            try:
                started = time.monotonic()
                read = reader("case_read", case=1, after=0, limit=64)
                latency_ms = (time.monotonic() - started) * 1000
                assert read == {"error": "case_unreviewed"}, read
                assert latency_ms < 500, latency_ms
                snap_started = time.monotonic()
                snap = reader("snapshot")
                assert (time.monotonic() - snap_started) < 0.5
                assert sum(snap["counts"]) == MAX_PENDING
            finally:
                reader.close()
        print("paused review: case_read stays case_unreviewed, snapshot <500ms")

        # Release the sync; the ack completes and the case becomes readable,
        # with sample 2 reported as excluded.
        release_gate(root)
        ack_thread.join(timeout=15)
        assert ack_answer["r"] == {"ack": 4}, ack_answer
        page = send("case_read", case=1, after=0, limit=64)
        assert page["items"][1] == {"id": 2, "excluded": True}, page
        assert [item["id"] for item in page["items"]] == [1, 2, 3, 4]
        print("resumed review: investigation returns the exclusion")

        # A fresh connection for the single-threaded section 4 work; the
        # earlier parked writer used its own socket.
        send.close()
        send = client(port)

        # 4) Reclaim the whole backlog with both consumers, then refill the
        #    window so the next first sample is rate limited.  Both consumers
        #    must confirm a shared id for its slot to be reclaimed.
        archive_conf = drain_consumer(send, "archive")
        audit_conf = drain_consumer(send, "audit")
        assert archive_conf == audit_conf == MAX_PENDING
        fill = 0
        while True:
            answer = send("sample", value=3)
            if answer.get("error") == "delivery_full":
                break
            assert answer == {"version": 1}
            fill += 1
        assert fill == MAX_PENDING
        before_pause_count = snapshot_count(send)

        # A next-sequence request is refused in memory while the window is
        # full and consumes nothing (this refusal never touches the disk).
        limited_request = {"op": "sample", "value": 400, "producer": 3,
                           "seq": 2, "expected_version": 1}
        refused = send(**limited_request)
        assert refused == {"error": "delivery_full"}, refused
        assert snapshot_count(send) == before_pause_count

        # Free exactly one slot first, while the disk is healthy: both
        # consumers claim and confirm the same next id, reclaiming one slot.
        next_batch = send("claim", consumer="archive", limit=1)
        assert next_batch["items"], "expected one deliverable sample"
        freed_end = next_batch["end"]
        assert send("claim", consumer="audit", limit=1)["end"] == freed_end
        assert send("ack", consumer="archive", end=freed_end) == {"ack": freed_end}
        assert send("ack", consumer="audit", end=freed_end) == {"ack": freed_end}
        assert len(send("snapshot")["counts"])  # sanity, slot now free

        # Now pause the disk and submit the previously rate-limited sequence:
        # it fits, enqueues, but its flush cannot finish while the gate is set.
        arm_gate(root)
        queued = {}

        def submit_limited():
            submit_client = client(port)
            try:
                queued["r"] = submit_client(**limited_request)
            finally:
                submit_client.close()

        q_thread = threading.Thread(target=submit_limited)
        q_thread.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and q_thread.is_alive():
            time.sleep(0.02)
        assert q_thread.is_alive(), "the new sample should wait on the sync"
        # Reads still show only the previously persisted count.
        read_client = client(port)
        try:
            assert snapshot_count(read_client) == before_pause_count
        finally:
            read_client.close()
        release_gate(root)
        q_thread.join(timeout=15)
        assert queued["r"] == {"version": 1}, queued
        final_before_kill = snapshot_count(send)
        assert final_before_kill == before_pause_count + 1
        print("paused resubmit: reads kept the old count, then one sample landed")

        snap_before = send("snapshot")
        page_before = send("case_read", case=1, after=0, limit=64)
        returncode = kill(process)
        send.close()
    finally:
        if process.poll() is None:
            # A failed assertion jumps here before the planned SIGKILL; make
            # sure the server never leaks instead of blocking forever.
            process.kill()
            process.wait(timeout=10)
    assert returncode == -signal.SIGKILL, returncode

    # 5) Reopen and resend the last request; it must not double count.
    process = start_service(state_dir, port, root)
    try:
        send = client(port)
        assert send("snapshot") == snap_before
        # The producer's request was already durable before the kill, so an
        # identical resend returns the receipt without another sample.
        resent = send(**limited_request)
        assert resent == {"version": 1}, resent
        assert snapshot_count(send) == final_before_kill

        # Both consumers drain and their final delivered item is the single
        # sample accepted just before the kill, at the very last id.
        archive_end = drain_consumer(send, "archive")
        audit_end = drain_consumer(send, "audit")
        assert archive_end == audit_end == final_before_kill
        last_archive = send("claim", consumer="archive", limit=64)
        last_audit = send("claim", consumer="audit", limit=64)
        assert last_archive == {"items": [], "end": final_before_kill}
        assert last_audit == {"items": [], "end": final_before_kill}
        # The review decision and investigation survived intact.
        reopened_page = send("case_read", case=1, after=0, limit=64)
        assert reopened_page == page_before
        assert reopened_page["items"][1] == {"id": 2, "excluded": True}
        assert directory_bytes(state_dir) <= STATE_BUDGET
        assert not os.path.exists(os.path.join(state_dir, "wal.tmp"))
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()

    print("group commit acceptance ok: "
          f"{final_before_kill} samples, budget {STATE_BUDGET} bytes respected")


if __name__ == "__main__":
    main()
