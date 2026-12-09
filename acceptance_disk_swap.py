"""End-to-end acceptance for online disk swap (``disk_stage``/``disk_commit``).

The service runs with ``--state-dir`` on the "old" disk and an
``--state-anchor`` file that lives outside both disks.  The scenario drives
the real TCP server through the whole lifecycle:

* a preview is prepared on the other disk while its write is paused, and the
  original connection keeps accepting samples, acknowledgements and snapshots
  before the new disk recovers;
* the frozen preview is copied and reopened on its own to verify its single
  consistent point in time (layout, producer receipts and both consumers'
  delivery progress);
* business continues with confirms, samples and a bucket merge while a
  write-ahead-log compaction reclaims persistent state;
* one preparation is deliberately corrupted and rejected with
  ``move_damaged`` while the active disk continues to serve;
* an intact preparation is SIGKILLed both before and after the handover, then
  anchor content, sample numbering, exact counts and unacknowledged batches
  are rechecked;
* after each successful handover the previous disk is removed, the original
  TCP connection still accepts samples and claims, and a fresh process
  reopens the new disk through the anchor and replays the stored receipts.

Pauses use environment gates consumed by the service; production code has no
other test-only shortcuts.
"""

import bisect
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

from histogram import STATE_BUDGET

HERE = os.path.dirname(__file__)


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


def start_service(state_dir, port, retain, edges, anchor, log_path,
                  stage_gate=None, commit_gate=None):
    env = dict(os.environ)
    if stage_gate is not None:
        env["HISTOGRAM_STAGE_GATE"] = stage_gate
    if commit_gate is not None:
        env["HISTOGRAM_COMMIT_GATE"] = commit_gate
    log = open(log_path, "ab")
    command = [
        sys.executable, "-B", os.path.join(HERE, "histogram.py"),
        "--port", str(port), "--retain", str(retain),
        "--edges", *[str(edge) for edge in edges],
        "--state-dir", state_dir, "--state-anchor", anchor,
    ]
    process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT,
                               env=env)
    process._log = log
    wait_for_port(port)
    return process


def kill(process):
    process.send_signal(signal.SIGKILL)
    process.wait(timeout=10)
    process._log.close()
    return process.returncode


def stop(process):
    process.terminate()
    process.wait(timeout=10)
    process._log.close()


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


def regular_bytes(path):
    total = 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            total += os.stat(os.path.join(root, name)).st_size
    return total


def assert_budget(*paths):
    for path in paths:
        used = regular_bytes(path)
        assert used <= STATE_BUDGET, (path, used, STATE_BUDGET)


def sample(send, value, **fields):
    answer = send("sample", value=value, **fields)
    assert "error" not in answer, answer
    return answer


def reference_counts(values, edges):
    counts = [0] * (len(edges) + 1)
    for value in values:
        counts[bisect.bisect_right(edges, value)] += 1
    return counts


def snapshot(send):
    answer = send("snapshot")
    answer["edges"] = list(answer["edges"])
    return answer


def drain(send, consumer):
    while True:
        batch = send("claim", consumer=consumer, limit=64)
        assert "error" not in batch, batch
        if not batch["items"]:
            return batch["end"]
        assert send("ack", consumer=consumer, end=batch["end"]) == {
            "ack": batch["end"]}


# -- scenario -------------------------------------------------------------

def main():
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 7792
    root = tempfile.mkdtemp(prefix="hist-swap-")
    disk_a = os.path.join(root, "disk_a")
    disk_b = os.path.join(root, "disk_b")
    disk_c = os.path.join(root, "disk_c")
    for disk in (disk_a, disk_b, disk_c):
        os.makedirs(disk)
    anchor_dir = os.path.join(root, "anchor")
    os.makedirs(anchor_dir)
    anchor = os.path.join(anchor_dir, "anchor.json")
    log_path = os.path.join(root, "server.log")

    retain = 2
    edges = [10, 20, 23]
    values = []
    next_value_id = 1

    def make_value():
        nonlocal next_value_id
        value = (next_value_id * 11 + 5) % 47 - 23
        values.append(value)
        next_value_id += 1
        return value

    active_dir = os.path.join(disk_a, "state")
    process = start_service(active_dir, port, retain, edges, anchor, log_path)
    send = client(port)       # long-lived sampler connection
    ops = client(port)        # separate operator connection for disk moves

    try:
        # --- baseline history -------------------------------------------------
        for _ in range(10):
            sample(send, make_value())
        assert not os.path.exists(anchor), "anchor appears only at first handover"

        # audit claims but never confirms: this unacknowledged batch must cross
        # every restart and every handover unchanged.
        audit_batch = send("claim", consumer="audit", limit=4)
        assert audit_batch == {
            "items": [{"id": i, "value": values[i - 1]} for i in range(1, 5)],
            "end": 4}
        assert drain(send, "archive") == 10

        # Invalid targets are rejected before any preparation exists.
        assert ops("disk_stage", target="relative/path") == {
            "error": "move_bad_target"}
        assert ops("disk_stage", target=os.path.join(root, "absent")) == {
            "error": "move_bad_target"}

        # --- 1) stage with the new-disk write paused --------------------------
        target_a = os.path.join(disk_b, "target_a")
        os.makedirs(target_a)
        stage_gate = os.path.join(root, "stage_gate")
        open(stage_gate, "w").close()
        stop(process)
        send.close()
        process = start_service(active_dir, port, retain, edges, anchor,
                                log_path, stage_gate=stage_gate)
        send = client(port)
        ops = client(port)

        stage_answer = {}

        def do_stage():
            stage_answer["answer"] = ops("disk_stage", target=target_a)

        thread = threading.Thread(target=do_stage)
        thread.start()
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and not os.listdir(target_a):
            time.sleep(0.02)
        time.sleep(0.2)
        assert thread.is_alive(), "preparation must be held at the gate"

        # Old disk keeps serving while the preview write is paused.
        paused_value = make_value()
        assert sample(send, paused_value) == {"version": 1}
        paused_batch = send("claim", consumer="archive", limit=1)
        assert paused_batch["items"] == [
            {"id": 11, "value": paused_value}]
        assert send("ack", consumer="archive", end=11) == {"ack": 11}
        paused_snapshot = snapshot(send)
        assert paused_snapshot["counts"] == reference_counts(values, edges)
        assert thread.is_alive()
        assert_budget(active_dir, target_a)
        os.unlink(stage_gate)
        thread.join(timeout=10)

        staged = stage_answer["answer"]
        assert "error" not in staged, staged
        move_one = staged["move"]
        assert type(move_one) is int and move_one >= 1
        assert os.path.isabs(staged["preview"])
        assert staged["preview"].startswith(target_a + os.sep)
        assert staged["end"] == 10, staged  # point before the paused sample

        # One preparation at a time; every further attempt is move_busy even
        # when its target would otherwise be valid.
        busy_target = os.path.join(disk_c, "busy")
        os.makedirs(busy_target)
        assert ops("disk_stage", target=busy_target) == {"error": "move_busy"}
        assert os.listdir(busy_target) == []

        # --- 2) the frozen preview independently reproduces its point --------
        preview_one = staged["preview"]
        frozen_wal = os.path.join(preview_one, "wal.log")
        frozen_bytes = open(frozen_wal, "rb").read()
        frozen_files = sorted(os.listdir(preview_one))
        copy_dir = os.path.join(disk_c, "preview_copy")
        os.makedirs(copy_dir)
        shutil.copytree(preview_one, copy_dir, dirs_exist_ok=True)
        copy_port = port + 100
        copy_proc = start_service(copy_dir, copy_port, 99, [999],
                                  os.path.join(root, "copy_anchor.json"),
                                  os.path.join(root, "copy.log"))
        try:
            copy_send = client(copy_port)
            copy_snap = snapshot(copy_send)
            assert copy_snap["edges"] == edges and copy_snap["version"] == 1
            assert copy_snap["counts"] == reference_counts(values[:10], edges)
            # Both consumers' delivery progress at the same consistent point.
            assert copy_send("claim", consumer="audit", limit=64) == audit_batch
            assert copy_send("claim", consumer="archive", limit=64) == {
                "items": [], "end": 10}
            copy_send.close()
        finally:
            stop(copy_proc)
        # The prepared preview is untouched by inspection.
        assert sorted(os.listdir(preview_one)) == frozen_files
        assert open(frozen_wal, "rb").read() == frozen_bytes

        # --- 3) business continues: confirms, samples, merge, compaction ------
        assert send("ack", consumer="audit", end=4) == {"ack": 4}
        for _ in range(6):
            sample(send, make_value())
        merged = send("replace", expected_version=1, edges=[20, 23])
        assert merged["version"] == 2 and merged["edges"] == [20, 23]
        edges = [20, 23]

        def churn(samples):
            # Both consumers confirm in bounded batches so the 128-slot
            # delivery window never fills; the repeated WAL records force
            # persistent-state reclamation (log compaction) under budget.
            for _ in range(samples):
                sample(send, make_value())
                if len(values) % 32 == 0:
                    drain(send, "archive")
                    drain(send, "audit")
            drain(send, "archive")
            drain(send, "audit")

        churn(400)
        assert_budget(active_dir, target_a)
        assert snapshot(send)["counts"] == reference_counts(values, edges)
        handoff_end_one = len(values)

        # audit holds a fresh, unacknowledged batch that must cross every
        # handover and SIGKILL restart byte-for-byte.
        for _ in range(5):
            sample(send, make_value())
        held = send("claim", consumer="audit", limit=5)
        assert len(held["items"]) == 5
        held_start, held_end = held["items"][0]["id"], held["end"]
        assert held["items"] == [
            {"id": i, "value": values[i - 1]}
            for i in range(held_start, held_end + 1)]
        handoff_end_one = len(values)

        # --- 4) first successful handover, then remove the old disk ----------
        receipt_one = ops("disk_commit", move=move_one)
        assert receipt_one == {"move": move_one, "end": handoff_end_one}, \
            receipt_one
        assert json.load(open(anchor))["state_dir"] == preview_one
        # Idempotent resend returns the original receipt; unknown ids are stale.
        assert ops("disk_commit", move=move_one) == receipt_one
        assert ops("disk_commit", move=move_one + 40) == {
            "error": "move_stale"}
        # Subsequent successful writes land only on the new disk.
        sample(send, make_value())
        assert snapshot(send)["counts"] == reference_counts(values, edges)
        stop(process)
        send.close()

        shutil.rmtree(disk_a)  # physically retire the old disk
        process = start_service(active_dir, port, retain, [999], anchor,
                                log_path)
        send = client(port)
        ops = client(port)
        assert snapshot(send)["counts"] == reference_counts(values, edges)
        active_dir = preview_one

        # Original connection (new process) can still sample and claim.
        live_value = make_value()
        sample(send, live_value)
        fresh = send("claim", consumer="archive", limit=64)
        # The newest sample is deliverable even though audit still holds a batch.
        assert fresh["items"][-1] == {"id": len(values), "value": live_value}
        assert send("ack", consumer="archive", end=fresh["end"]) == {
            "ack": fresh["end"]}

        # --- 5) a corrupted preparation is refused, active disk keeps serving
        os.rmdir(busy_target)  # free the earlier refused target's directory
        damage_target = os.path.join(disk_c, "damage")
        os.makedirs(damage_target)
        damage_stage = ops("disk_stage", target=damage_target)
        assert "error" not in damage_stage, damage_stage
        damage_move = damage_stage["move"]
        with open(os.path.join(damage_stage["preview"], "wal.log"),
                  "ab") as stream:
            stream.write(b'{"t":"sample","id":999999,"value":0}\n')
        before_damage = snapshot(send)
        assert ops("disk_commit", move=damage_move) == {"error": "move_damaged"}
        assert ops("disk_commit", move=damage_move) == {"error": "move_stale"}
        assert snapshot(send) == before_damage
        assert not os.path.exists(damage_stage["preview"])
        sample(send, make_value())
        assert snapshot(send)["counts"] == reference_counts(values, edges)

        # --- 6) intact preparation, SIGKILL before the handover --------------
        good_target = os.path.join(disk_c, "good")
        os.makedirs(good_target)
        pre_gate = os.path.join(root, "pre_commit_gate")
        open(pre_gate, "w").close()
        stop(process)
        send.close()
        process = start_service(active_dir, port, retain, edges, anchor,
                                log_path, commit_gate=pre_gate)
        send = client(port)
        ops = client(port)
        good_stage = ops("disk_stage", target=good_target)
        assert "error" not in good_stage, good_stage
        good_move = good_stage["move"]
        commit_answer = {}

        def do_commit():
            # The server is SIGKILLed on purpose while this call is in flight,
            # so a broken connection is expected; anything else is recorded.
            try:
                commit_answer["answer"] = ops(
                    "disk_commit", move=good_move)
            except (OSError, ValueError):
                commit_answer["answer"] = None

        commit_thread = threading.Thread(target=do_commit)
        commit_thread.start()
        time.sleep(0.4)
        assert commit_thread.is_alive()
        # The active disk still accepts a sample while the handover is paused.
        sample(send, make_value())
        returncode = kill(process)
        send.close()
        commit_thread.join(timeout=10)
        assert returncode == -signal.SIGKILL
        # Anchor was not switched before the handover.
        assert json.load(open(anchor))["state_dir"] == active_dir

        # Reopen on the same disk; the prepared move survives and still commits.
        process = start_service(active_dir, port, retain, edges, anchor,
                                log_path)
        send = client(port)
        ops = client(port)
        assert snapshot(send)["counts"] == reference_counts(values, edges)
        receipt_two = ops("disk_commit", move=good_move)
        handoff_end_two = len(values)
        assert receipt_two == {"move": good_move, "end": handoff_end_two}, \
            receipt_two
        preview_two = good_stage["preview"]
        assert json.load(open(anchor))["state_dir"] == preview_two
        assert_budget(preview_two, good_target)

        # --- 7) SIGKILL after the handover, then retire the previous disk ----
        sample(send, make_value())
        returncode = kill(process)
        send.close()
        assert returncode == -signal.SIGKILL

        shutil.rmtree(disk_b)  # retire the disk that served preview_one
        process = start_service(active_dir, port, retain, edges, anchor,
                                log_path)
        send = client(port)
        ops = client(port)
        try:
            assert snapshot(send)["counts"] == reference_counts(values, edges)
            # The unacknowledged audit batch survived both handovers and both
            # SIGKILL restarts, identical to when it was first claimed.
            assert send("claim", consumer="audit", limit=64) == held
            # Idempotent replay of the latest completed commit still works.
            assert ops("disk_commit", move=good_move) == receipt_two
            assert ops("disk_commit", move=move_one) == {"error": "move_stale"}

            # Numbering and exact counts stay coherent while the batch is held.
            assert drain(send, "archive") == len(values)
            assert send("ack", consumer="audit", end=held_end) == {
                "ack": held_end}
            assert drain(send, "audit") == len(values)
            empty = send("claim", consumer="audit", limit=3)
            assert empty == {"items": [], "end": len(values)}
            assert snapshot(send)["counts"] == reference_counts(values, edges)
            assert_budget(preview_two)

            # Original connection keeps sampling and claiming after disk removal.
            live = make_value()
            sample(send, live)
            claim = send("claim", consumer="archive", limit=1)
            assert claim["items"] == [{"id": len(values), "value": live}]
            assert send("ack", consumer="archive", end=claim["end"]) == {
                "ack": claim["end"]}
            assert snapshot(send)["counts"] == reference_counts(values, edges)
            assert_budget(preview_two)
            send.close()
        finally:
            stop(process)

        # --- 8) final independent reopen checks the stored receipts ----------
        process = start_service(active_dir, port, retain, edges, anchor,
                                log_path)
        try:
            send = client(port)
            ops = client(port)
            final = snapshot(send)
            assert list(final["edges"]) == edges
            assert final["counts"] == reference_counts(values, edges)
            assert send("claim", consumer="archive", limit=64)["end"] == \
                len(values)
            assert ops("disk_commit", move=good_move) == receipt_two
            assert_budget(preview_two)
            send.close()
        finally:
            stop(process)
    finally:
        if process.poll() is None:
            stop(process)

    print(f"disk swap acceptance ok: {len(values)} samples, "
          f"moves {move_one} and {good_move}, anchor at {anchor}")


if __name__ == "__main__":
    main()
