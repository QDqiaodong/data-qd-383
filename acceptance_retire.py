"""End-to-end acceptance for one-off historical retirement.

Spawns the real TCP server with ``--state-dir --group-commit`` and drives the
whole specification over sockets:

* an archive that contains a same-bucket misrecording inside the retired
  segment is rejected by ``retire_finish`` even though that segment's bucket
  totals still match, and the failed retirement leaves every snapshot intact;
* after a fresh start, a retirement is opened with its final archive batch
  held back while, over 32 already-connected sampling connections and two
  already-connected consumer connections, 4608 new samples are ingested and
  double-confirmed within 25 seconds;
* after the successful retirement the process is SIGKILLed and reopened: the
  original receipt is re-fetched, the retired segment is deleted from the
  archive and the remaining ids alone complete an exact rebucket;
* same-bucket misrecorded originals on both sides of the retired interval are
  both rejected, and the new layout's per-bucket counts and the continuation
  id are cross-checked against an independent reference tally.

A second run without ``--group-commit`` exercises the same TCP contract.
"""

import bisect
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
from histogram import STATE_BUDGET  # noqa: E402

# Base history: enough samples for a segment with expired history on both
# sides and room for the two same-bucket misrecordings.
BASE = 6000
RETAIN = 256
SEG_START, SEG_END = 2000, 2100          # 101 retired receipts
BAD_BEFORE, BAD_AFTER, BAD_SEG = 1500, 2500, 2100
BURST = 4608
PRODUCERS = 32
EDGES = [10, 20]
TARGET_EDGES = [5, 20]
JOB = 4242


# -- helpers --------------------------------------------------------------

def wait_for_port(port, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.02)
    raise RuntimeError("server did not open its port")


def start_service(state_dir, port, root, group_commit):
    log = open(os.path.join(root, "server.log"), "ab")
    command = [sys.executable, "-B", os.path.join(HERE, "histogram.py"),
               "--port", str(port), "--retain", str(RETAIN),
               "--edges", *[str(edge) for edge in EDGES],
               "--state-dir", state_dir]
    if group_commit:
        command.append("--group-commit")
    process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
    process._log = log
    wait_for_port(port)
    return process


def kill(process):
    process.send_signal(signal.SIGKILL)
    process.wait(timeout=10)
    process._log.close()
    return process.returncode


def client(port):
    connection = socket.create_connection(("127.0.0.1", port), timeout=60)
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


def reference_counts(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[bisect.bisect_right(edges, value)] += 1
    return counts


def drain_consumer(send, consumer, limit=64):
    while True:
        batch = send("claim", consumer=consumer, limit=limit)
        assert "error" not in batch, batch
        if not batch["items"]:
            return batch["end"]
        assert send("ack", consumer=consumer, end=batch["end"]) == {
            "ack": batch["end"]}


def peek_archive(send, archive, limit=64):
    """Record the currently deliverable archive items without acknowledging.

    Called while the scenario's own consumers are idle, so this reader owns
    the archive's current batch; it simply reads it (leaving the batch fixed)
    and the caller acknowledges the same stable batch afterwards.
    """
    batch = send("claim", consumer="archive", limit=limit)
    assert "error" not in batch, batch
    for item in batch["items"]:
        archive[item["id"]] = item["value"]
    return batch["end"]


def feed_all(send, op, identifier_field, identifier, cutoff, archive,
             skip=None, batch=64):
    """Submit the archive in order, optionally jumping a retired interval."""
    position = 1
    while position <= cutoff:
        if skip is not None and position == skip[0]:
            position = skip[1] + 1
            continue
        stop = min(position + batch - 1, cutoff)
        if skip is not None and position <= skip[0] and stop >= skip[0]:
            stop = skip[0] - 1
        values = [archive[i] for i in range(position, stop + 1)]
        assert values
        answer = send(op, **{identifier_field: identifier},
                      start=position, values=values)
        assert "error" not in answer, (op, answer)
        expected = (skip[1] + 1 if skip is not None and stop == skip[0] - 1
                    else stop + 1)
        assert answer["next"] == expected, answer
        position = stop + 1


def same_bucket_alternative(edges, value):
    """A different integer that lands in the same bucket as ``value``."""
    bucket = bisect.bisect_right(edges, value)
    for candidate in (value + 1, value - 1, value + 2, value - 2):
        if candidate != value and bisect.bisect_right(edges, candidate) == bucket:
            return candidate
    raise AssertionError("no same-bucket alternative found")


def directory_bytes(path):
    total = 0
    for base, _dirs, files in os.walk(path):
        for name in files:
            total += os.stat(os.path.join(base, name)).st_size
    return total


# -- scenario -------------------------------------------------------------

def run(group_commit):
    port = 7811 if group_commit else 7812
    root = tempfile.mkdtemp(prefix="hist-retire-")
    state_dir = os.path.join(root, "state")

    # Honest values the caller intends to send; the authoritative archive is
    # later read back from the service's own delivered items.
    intended = {identifier: identifier % 41 - 20
                for identifier in range(1, BASE + 1)}
    total_ids = BASE + BURST

    process = start_service(state_dir, port, root, group_commit)
    try:
        send = client(port)
        # 1) Build the base history and double-confirm it so the segment and
        #    its neighbours have all left the exact retention window.  The
        #    authoritative archive is captured from the delivered items.
        archive = {}
        reader = client(port)
        for identifier in range(1, BASE + 1):
            answer = send("sample", value=intended[identifier])
            while answer.get("error") == "delivery_full":
                # Record the pending batch, then double-confirm to free slots.
                end = peek_archive(reader, archive)
                reader("ack", consumer="archive", end=end)
                audit = send("claim", consumer="audit", limit=64)
                assert audit["end"] == end, audit
                send("ack", consumer="audit", end=end)
                answer = send("sample", value=intended[identifier])
            assert answer == {"version": 1}
        # Drain whatever remains; the reader records each batch first.
        while True:
            end = peek_archive(reader, archive)
            if end >= BASE:
                break
            reader("ack", consumer="archive", end=end)
            audit = send("claim", consumer="audit", limit=64)
            assert audit["end"] == end, audit
            send("ack", consumer="audit", end=end)
        reader.close()
        for consumer in ("archive", "audit"):
            assert drain_consumer(send, consumer) == BASE
        assert sorted(archive) == list(range(1, BASE + 1))
        assert archive == intended
        assert directory_bytes(state_dir) <= STATE_BUDGET
        snapshot_before = send("snapshot")
        first_cutoff = BASE - RETAIN

        # 2) A same-bucket misrecording inside the segment is rejected even
        #    though the segment's bucket totals still line up.
        begun = send("retire_begin", job=JOB, start=SEG_START, end=SEG_END)
        assert begun == {"job": JOB, "cutoff": first_cutoff}, begun
        tampered = dict(archive)
        tampered[BAD_SEG] = same_bucket_alternative(
            EDGES, archive[BAD_SEG])
        feed_all(send, "retire_feed", "job", JOB, first_cutoff, tampered)
        assert send("retire_finish", job=JOB) == {"error": "history_mismatch"}
        assert send("snapshot") == snapshot_before
        assert send("retire_cancel", job=JOB) == {"error": "retire_stale"}
        print(f"[group={group_commit}] same-bucket segment tamper rejected")

        # 3) Re-open the retirement and hold back the final archive batch.
        begun = send("retire_begin", job=JOB, start=SEG_START, end=SEG_END)
        assert begun["cutoff"] == first_cutoff
        feed_all(send, "retire_feed", "job", JOB, first_cutoff - 1, archive)
        assert send("retire_finish", job=JOB) == {"error": "retire_incomplete"}

        if group_commit:
            # 4608 fresh samples over 32 already-connected sampling lines,
            # with two already-connected consumer lines confirming all the
            # way.  The archive consumer records each batch's authoritative
            # id/value pairs before acknowledging, so the archive never skips
            # an id.  The next retirement archive batch stays unsubmitted.
            lines = [client(port) for _ in range(PRODUCERS)]
            consumers = [client(port), client(port)]
            errors = []
            try:
                def emit(index):
                    line = lines[index]
                    for offset in range(index, BURST, PRODUCERS):
                        identifier = BASE + 1 + offset
                        value = offset % 41 - 20
                        answer = line("sample", value=value)
                        while answer.get("error") == "delivery_full":
                            time.sleep(0.002)
                            answer = line("sample", value=value)
                        if answer != {"version": 1}:
                            errors.append((identifier, answer))

                def confirm(which):
                    line = consumers[which]
                    consumer = ("archive", "audit")[which]
                    while True:
                        batch = line("claim", consumer=consumer, limit=64)
                        if "error" in batch:
                            errors.append((consumer, batch))
                            return
                        if not batch["items"]:
                            if batch["end"] >= total_ids:
                                return
                            time.sleep(0.002)
                            continue
                        if which == 0:
                            # Archive: pin the authoritative values first.
                            for item in batch["items"]:
                                archive[item["id"]] = item["value"]
                        ack = line("ack", consumer=consumer,
                                   end=batch["end"])
                        if ack != {"ack": batch["end"]}:
                            errors.append((consumer, ack))
                            return

                writers = [threading.Thread(target=emit, args=(i,))
                           for i in range(PRODUCERS)]
                ackers = [threading.Thread(target=confirm, args=(i,))
                          for i in range(2)]
                started = time.monotonic()
                for thread in writers + ackers:
                    thread.start()
                for thread in writers:
                    thread.join(timeout=30)
                for thread in ackers:
                    thread.join(timeout=30)
                elapsed = time.monotonic() - started
                assert not errors, errors[:5]
                assert all(not thread.is_alive()
                           for thread in writers + ackers)
                assert elapsed < 25, elapsed
                print(f"[group] {BURST} samples double-confirmed in "
                      f"{elapsed:.2f}s over {PRODUCERS}+2 connections")
            finally:
                for line in lines + consumers:
                    line.close()
        else:
            peek_line = client(port)
            for identifier in range(BASE + 1, total_ids + 1):
                value = (identifier - BASE - 1) % 41 - 20
                answer = send("sample", value=value)
                while answer.get("error") == "delivery_full":
                    end = peek_archive(peek_line, archive)
                    peek_line("ack", consumer="archive", end=end)
                    audit = send("claim", consumer="audit", limit=64)
                    assert audit["end"] == end, audit
                    send("ack", consumer="audit", end=end)
                    answer = send("sample", value=value)
                assert answer == {"version": 1}
            while peek_archive(peek_line, archive) < total_ids:
                end = peek_line("claim", consumer="archive", limit=64)["end"]
                peek_line("ack", consumer="archive", end=end)
                audit = send("claim", consumer="audit", limit=64)
                assert audit["end"] == end, audit
                send("ack", consumer="audit", end=end)
            peek_line.close()
            for consumer in ("archive", "audit"):
                assert drain_consumer(send, consumer) == total_ids

        # The archive now authoritatively records every delivered id/value,
        # including the concurrently acquired burst (service-defined order).
        assert sorted(archive) == list(range(1, total_ids + 1)), \
            (len(archive), total_ids)

        # The held-back archive batch still has not been sent.
        assert send("retire_finish", job=JOB) == {"error": "retire_incomplete"}
        answer = send("retire_feed", job=JOB, start=first_cutoff,
                      values=[archive[first_cutoff]])
        assert answer == {"next": first_cutoff + 1}, answer
        receipt = send("retire_finish", job=JOB)
        assert receipt == {"job": JOB, "start": SEG_START, "end": SEG_END}
        retired_cutoff = first_cutoff

        after_retire = send("snapshot")
        assert after_retire["version"] == snapshot_before["version"]
        surviving = [archive[i] for i in range(1, total_ids + 1)
                     if not SEG_START <= i <= SEG_END]
        expected = reference_counts(surviving, EDGES)
        assert after_retire["counts"] == expected, (
            after_retire["counts"], expected)
        print(f"[group={group_commit}] retirement snapshot verified")

        # Idempotent receipts and the one-shot completion rules.
        assert send("retire_finish", job=JOB) == receipt
        assert send("retire_begin", job=JOB, start=SEG_START,
                    end=SEG_END) == {"job": JOB, "cutoff": retired_cutoff}
        assert send("retire_begin", job=JOB + 1, start=2, end=2) == {
            "error": "retire_done"}
        returncode = kill(process)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
    assert returncode == -signal.SIGKILL, returncode

    # 4) Reopen after SIGKILL: receipt survives; unfinished replays do not.
    process = start_service(state_dir, port, root, group_commit)
    try:
        send = client(port)
        assert send("snapshot") == after_retire
        assert send("retire_finish", job=JOB) == receipt
        assert send("retire_begin", job=JOB, start=SEG_START,
                    end=SEG_END) == {"job": JOB, "cutoff": retired_cutoff}

        # 5) Delete the retired segment from the archive, then rebucket from
        #    the remaining original ids alone.
        pruned = {i: archive[i] for i in archive
                  if not SEG_START <= i <= SEG_END}
        repair = send("repair_begin", expected_version=1,
                      edges=TARGET_EDGES)
        assert repair["skip"] == [SEG_START, SEG_END], repair
        # The cutoff keeps original receipt numbering.
        assert repair["cutoff"] == total_ids - RETAIN, repair
        repair_cutoff = repair["cutoff"]

        # Same-bucket misrecording on the LEFT of the interval: rejected.
        left = dict(pruned)
        left[BAD_BEFORE] = same_bucket_alternative(
            EDGES, pruned[BAD_BEFORE])
        feed_all(send, "repair_feed", "repair", repair["repair"],
                 repair_cutoff, left, skip=(SEG_START, SEG_END))
        assert send("repair_finish",
                    repair=repair["repair"]) == {"error": "history_mismatch"}
        assert send("snapshot") == after_retire

        # Same-bucket misrecording on the RIGHT of the interval: rejected.
        repair = send("repair_begin", expected_version=1,
                      edges=TARGET_EDGES)
        right = dict(pruned)
        right[BAD_AFTER] = same_bucket_alternative(
            EDGES, pruned[BAD_AFTER])
        feed_all(send, "repair_feed", "repair", repair["repair"],
                 repair_cutoff, right, skip=(SEG_START, SEG_END))
        assert send("repair_finish",
                    repair=repair["repair"]) == {"error": "history_mismatch"}
        assert send("snapshot") == after_retire

        # The honest pruned archive completes the exact rebucket.
        repair = send("repair_begin", expected_version=1,
                      edges=TARGET_EDGES)
        feed_all(send, "repair_feed", "repair", repair["repair"],
                 repair_cutoff, pruned, skip=(SEG_START, SEG_END))
        rebuilt = send("repair_finish", repair=repair["repair"])
        assert rebuilt["version"] == 2, rebuilt
        # The finished snapshot covers every surviving sample: the replayed
        # expired ids plus the exact-window values folded in by the snapshot.
        expected_rebuilt = reference_counts(
            [pruned[i] for i in sorted(pruned)], TARGET_EDGES)
        assert rebuilt["counts"] == expected_rebuilt, (
            rebuilt["counts"], expected_rebuilt)
        assert list(rebuilt["edges"]) == TARGET_EDGES

        # 6) Continuation ids keep advancing into the new layout.
        before_total = sum(rebuilt["counts"])
        assert send("sample", value=99) == {"version": 2}
        final = send("snapshot")
        assert sum(final["counts"]) == before_total + 1
        assert final["counts"][-1] == rebuilt["counts"][-1] + 1
        for consumer in ("archive", "audit"):
            assert drain_consumer(send, consumer) == total_ids + 1
        assert directory_bytes(state_dir) <= STATE_BUDGET
        print(f"[group={group_commit}] pruned-archive repair and continuation "
              f"verified, budget {directory_bytes(state_dir)} bytes")
        process.terminate()
        process.wait(timeout=10)
        send.close()
    finally:
        if process.poll() is None:
            process.kill()
    print(f"retirement acceptance ok (group_commit={group_commit})")


def main():
    run(group_commit=True)
    run(group_commit=False)


if __name__ == "__main__":
    main()
