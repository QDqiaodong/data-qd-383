"""Unit tests for the durable (``--state-dir``) histogram service."""

import os
import tempfile
import unittest

from histogram import (
    INT128_MAX,
    INT128_MIN,
    MAX_PENDING,
    MAX_RETAIN,
    STATE_BUDGET,
    PersistentEngine,
    StateLockedError,
)


def call(engine, op, **fields):
    try:
        return engine.apply({"op": op, **fields})
    except ValueError as error:
        return {"error": str(error)}


def error_of(engine, op, **fields):
    answer = call(engine, op, **fields)
    assert "error" in answer, answer
    return answer["error"]


class PersistentCase(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="hist-state-")
        self.dir = os.path.join(self.root, "state")

    def engine(self, edges=(10, 20), retain=4):
        return PersistentEngine(self.dir, list(edges), retain)

    def reopen(self, edges=(999,), retain=999):
        # Reopen arguments must be ignored once the directory is committed.
        return PersistentEngine(self.dir, list(edges), retain)

    def assert_budget(self, engine):
        self.assertLessEqual(engine.directory_bytes(), STATE_BUDGET)


class BootstrapTests(PersistentCase):
    def test_first_open_uses_arguments_reopen_uses_committed_state(self):
        engine = self.engine(edges=[10, 20], retain=2)
        self.assertEqual(engine.histogram.edges, (10, 20))
        self.assertEqual(engine.histogram.retain, 2)
        call(engine, "sample", value=25)
        call(engine, "replace", expected_version=1, edges=[20])
        engine.close()

        reopened = self.reopen()
        self.assertEqual(reopened.histogram.edges, (20,))
        self.assertEqual(reopened.histogram.retain, 2)
        self.assertEqual(reopened.histogram.version, 2)
        self.assertEqual(call(reopened, "snapshot")["counts"], [0, 1])
        reopened.close()

    def test_retain_is_capped_at_1024(self):
        with self.assertRaises(ValueError):
            PersistentEngine(self.dir, [10, 20], 1025)
        PersistentEngine(self.dir, [10, 20], 1024).close()

    def test_only_one_process_per_directory(self):
        engine = self.engine()
        with self.assertRaises(StateLockedError):
            self.reopen()
        engine.close()
        # Releasing the lock frees the directory again.
        self.reopen().close()


class DeliveryTests(PersistentCase):
    def test_ids_increment_and_plain_receipt_stays_version_only(self):
        engine = self.engine()
        self.assertEqual(call(engine, "sample", value=7), {"version": 1})
        self.assertEqual(
            call(engine, "sample", value=8, producer=3, seq=1, expected_version=1),
            {"version": 1})
        answer = call(engine, "claim", consumer="archive", limit=64)
        self.assertEqual(answer, {"items": [{"id": 1, "value": 7},
                                            {"id": 2, "value": 8}], "end": 2})

    def test_resend_does_not_consume_id_or_capacity(self):
        engine = self.engine(retain=1)
        request = dict(value=5, producer=1, seq=1, expected_version=1)
        self.assertEqual(call(engine, "sample", **request), {"version": 1})
        self.assertEqual(call(engine, "sample", **request), {"version": 1})
        answer = call(engine, "claim", consumer="archive", limit=10)
        self.assertEqual([item["id"] for item in answer["items"]], [1])

    def test_empty_claim_reports_confirmed_position(self):
        engine = self.engine()
        self.assertEqual(call(engine, "claim", consumer="audit", limit=10),
                         {"items": [], "end": 0})
        call(engine, "sample", value=1)
        self.assertEqual(call(engine, "claim", consumer="archive", limit=1),
                         {"items": [{"id": 1, "value": 1}], "end": 1})
        self.assertEqual(call(engine, "ack", consumer="archive", end=1), {"ack": 1})
        self.assertEqual(call(engine, "claim", consumer="archive", limit=10),
                         {"items": [], "end": 1})

    def test_batch_is_stable_across_limit_and_restart(self):
        engine = self.engine()
        for value in range(1, 7):
            call(engine, "sample", value=value)
        first = call(engine, "claim", consumer="audit", limit=4)
        self.assertEqual(first["end"], 4)
        # A different limit on the same pending consumer returns the same batch.
        self.assertEqual(call(engine, "claim", consumer="audit", limit=64), first)
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "claim", consumer="audit", limit=2), first)
        # Skipping that batch and acknowledging a later end must be refused.
        self.assertEqual(error_of(reopened, "ack", consumer="audit", end=6), "bad_ack")
        self.assertEqual(call(reopened, "ack", consumer="audit", end=4), {"ack": 4})
        reopened.close()

    def test_ack_rules_and_old_ack_resend(self):
        engine = self.engine()
        for value in range(10):
            call(engine, "sample", value=value)
        self.assertEqual(error_of(engine, "ack", consumer="audit", end=0), "bad_ack")
        self.assertEqual(error_of(engine, "ack", consumer="audit", end=3), "bad_ack")
        call(engine, "claim", consumer="audit", limit=4)
        self.assertEqual(call(engine, "ack", consumer="audit", end=4), {"ack": 4})
        # The old acknowledgement can be replayed without touching the next one.
        call(engine, "claim", consumer="audit", limit=4)  # ids 5..8
        self.assertEqual(call(engine, "ack", consumer="audit", end=4), {"ack": 4})
        self.assertEqual(
            call(engine, "claim", consumer="audit", limit=64)["end"], 8)
        self.assertEqual(error_of(engine, "ack", consumer="audit", end=5), "bad_ack")

    def test_invalid_delivery_parameters(self):
        engine = self.engine()
        call(engine, "sample", value=1)
        for bad in (dict(), dict(consumer="ghost", limit=4),
                    dict(consumer="archive"), dict(consumer="archive", limit=0),
                    dict(consumer="archive", limit=65),
                    dict(consumer="archive", limit="4"),
                    dict(consumer=7, limit=4)):
            self.assertEqual(error_of(engine, "claim", **bad), "invalid_delivery", bad)
        for bad in (dict(), dict(consumer="ghost", end=1),
                    dict(consumer="archive"), dict(consumer="archive", end="1")):
            self.assertEqual(error_of(engine, "ack", **bad), "invalid_delivery", bad)
        # Errors never advance progress.
        self.assertEqual(call(engine, "claim", consumer="archive", limit=64)["end"], 1)
        self.assert_budget(engine)

    def test_capacity_gate_and_reclaim(self):
        engine = self.engine(retain=2)
        for index in range(MAX_PENDING):
            self.assertNotIn("error", call(engine, "sample", value=index))
        self.assertEqual(len(engine.pending), MAX_PENDING)

        # Full: plain and numbered first samples are refused without side
        # effects on the histogram, id counter or producer sequence.
        before = call(engine, "snapshot")
        self.assertEqual(error_of(engine, "sample", value=-1), "delivery_full")
        numbered = dict(value=-1, producer=9, seq=1, expected_version=1)
        self.assertEqual(error_of(engine, "sample", **numbered), "delivery_full")
        self.assertEqual(call(engine, "snapshot"), before)
        self.assertEqual(engine.next_id, MAX_PENDING + 1)
        self.assertNotIn(9, engine.histogram.producers)

        # Archive drains everything but audit is still holding the prefix.
        call(engine, "claim", consumer="archive", limit=64)
        while engine.consumers["archive"]["batch"] is not None:
            end = engine.consumers["archive"]["batch"][1]
            call(engine, "ack", consumer="archive", end=end)
            call(engine, "claim", consumer="archive", limit=64)
        self.assertEqual(engine.consumers["archive"]["conf"], MAX_PENDING)
        self.assertEqual(len(engine.pending), MAX_PENDING)
        self.assertEqual(error_of(engine, "sample", value=-1), "delivery_full")

        # Audit keeps only the first four; once confirmed the prefix is
        # reclaimed and capacity becomes available immediately.
        held = call(engine, "claim", consumer="audit", limit=4)
        self.assertEqual(held["end"], 4)
        self.assertEqual(call(engine, "ack", consumer="audit", end=4), {"ack": 4})
        self.assertEqual(sorted(engine.pending)[:3], [5, 6, 7])
        self.assertEqual(call(engine, "sample", value=4242), {"version": 1})
        self.assertEqual(engine.next_id, MAX_PENDING + 2)
        self.assertEqual(engine.pending[MAX_PENDING + 1], 4242)
        self.assert_budget(engine)

    def test_capacity_gate_runs_after_order_and_version_checks(self):
        engine = self.engine(retain=0)
        first = dict(value=1, producer=1, seq=1, expected_version=1)
        # One successful numbered request is remembered before the window fills.
        self.assertEqual(call(engine, "sample", **first), {"version": 1})
        for index in range(MAX_PENDING - 1):
            call(engine, "sample", value=index)
        # A replay still succeeds even though the window is full.
        self.assertEqual(call(engine, "sample", **first), {"version": 1})
        self.assertEqual(call(engine, "sample", **first), {"version": 1})
        # Conflict/order/stale errors keep their original precedence.
        self.assertEqual(error_of(engine, "sample", value=2, producer=1,
                                  seq=1, expected_version=1), "sample_conflict")
        self.assertEqual(error_of(engine, "sample", value=1, producer=1,
                                  seq=3, expected_version=1), "sample_order")
        self.assertEqual(error_of(engine, "sample", value=1, producer=1,
                                  seq=2, expected_version=2), "stale layout version")
        self.assertEqual(error_of(engine, "sample", value=1, producer=1,
                                  seq=2, expected_version=1), "delivery_full")

    def test_reclaimed_values_still_count_in_snapshot_and_feed_repair(self):
        engine = self.engine(edges=[10, 20], retain=2)
        values = [3, 4, 5, 12, 13, 25]
        for value in values:
            call(engine, "sample", value=value)
        # Both consumers acknowledge ids 1..4, retiring them from exact state.
        for consumer in ("archive", "audit"):
            call(engine, "claim", consumer=consumer, limit=64)
            call(engine, "ack", consumer=consumer, end=6)
        self.assertEqual(engine.pending, {})
        snapshot = call(engine, "snapshot")
        self.assertEqual(snapshot["counts"], [3, 2, 1])

        begun = call(engine, "repair_begin", expected_version=1, edges=[5, 20])
        self.assertEqual(begun["cutoff"], 4)
        self.assertEqual(
            call(engine, "repair_feed", repair=begun["repair"], start=1,
                 values=[3, 4, 5, 12])["next"], 5)
        finished = call(engine, "repair_finish", repair=begun["repair"])
        self.assertEqual(finished["counts"], [2, 3, 1])
        engine.close()

        reopened = self.reopen()
        # The published repair survived; the in-flight repair object did not.
        self.assertEqual(call(reopened, "snapshot"), finished)
        self.assertIsNone(reopened.histogram.repair)
        self.assertEqual(
            error_of(reopened, "repair_feed", repair=1, start=1, values=[3]),
            "stale_repair")
        # Repair ids keep increasing instead of being reused after restart.
        again = call(reopened, "repair_begin", expected_version=2, edges=[5, 20])
        self.assertEqual(again["repair"], 2)
        reopened.close()

    def test_128bit_value_and_edge_boundaries(self):
        engine = self.engine(edges=[0], retain=2)
        self.assertEqual(
            call(engine, "sample", value=INT128_MIN), {"version": 1})
        self.assertEqual(
            call(engine, "sample", value=INT128_MAX), {"version": 1})
        self.assertEqual(
            error_of(engine, "sample", value=INT128_MAX + 1),
            "value must be a signed 128-bit integer")
        self.assertEqual(
            error_of(engine, "sample", value=INT128_MIN - 1),
            "value must be a signed 128-bit integer")
        okay = call(engine, "replace", expected_version=1,
                    edges=[INT128_MIN, INT128_MAX])
        self.assertNotIn("error", okay)
        self.assertEqual(
            error_of(engine, "replace", expected_version=2,
                     edges=[INT128_MAX + 1]),
            "edges must be signed 128-bit integers")
        begun = call(engine, "repair_begin", expected_version=2,
                     edges=[INT128_MIN, 0, INT128_MAX])
        self.assertNotIn("error", begun)
        self.assertEqual(
            call(engine, "repair_cancel", repair=begun["repair"]),
            {"cancelled": True})
        self.assertEqual(
            error_of(engine, "repair_begin", expected_version=2,
                     edges=[INT128_MIN - 1]),
            "edges must be signed 128-bit integers")


class DurabilityTests(PersistentCase):
    def test_all_state_survives_reopen(self):
        engine = self.engine(edges=[10, 20], retain=3)
        for value in range(6):
            call(engine, "sample", value=value)
        call(engine, "sample", value=99, producer=2, seq=1, expected_version=1)
        call(engine, "claim", consumer="archive", limit=2)
        call(engine, "ack", consumer="archive", end=2)
        call(engine, "claim", consumer="audit", limit=3)
        call(engine, "replace", expected_version=1, edges=[10])
        snapshot = call(engine, "snapshot")
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        # Audit's unacknowledged batch (start 0, end 3) is still pending.
        self.assertEqual(call(reopened, "claim", consumer="audit", limit=64)["end"], 3)
        # Producer replay still returns the old receipt without a new id.
        self.assertEqual(
            call(reopened, "sample", value=99, producer=2, seq=1,
                 expected_version=1), {"version": 1})
        self.assertEqual(reopened.next_id, 8)
        reopened.close()

    def test_log_compaction_keeps_budget_and_state(self):
        engine = self.engine(retain=1)
        # Far more than one log window worth of churn, forcing compactions.
        for index in range(3000):
            call(engine, "sample", value=index % 7)
            for consumer in ("archive", "audit"):
                call(engine, "claim", consumer=consumer, limit=64)
                batch = engine.consumers[consumer]["batch"]
                if batch is not None:
                    call(engine, "ack", consumer=consumer, end=batch[1])
            self.assert_budget(engine)
        self.assertFalse(os.path.exists(engine.tmp_path))
        snapshot = call(engine, "snapshot")
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        self.assert_budget(reopened)
        reopened.close()

    def test_full_window_holds_inside_budget(self):
        engine = self.engine(retain=0)
        for index in range(MAX_PENDING):
            call(engine, "sample", value=INT128_MAX - index)
        for consumer in ("archive", "audit"):
            call(engine, "claim", consumer=consumer, limit=64)
        self.assert_budget(engine)
        engine.close()
        self.reopen().close()

    def test_corrupt_or_foreign_directories_are_rejected(self):
        engine = self.engine()
        call(engine, "sample", value=1)
        engine.close()
        with open(os.path.join(self.dir, "wal.log"), "ab") as stream:
            stream.write(b"{not json}\n")
        with self.assertRaises(ValueError):
            self.reopen()

        foreign = os.path.join(self.root, "foreign")
        os.makedirs(foreign)
        with open(os.path.join(foreign, "stray"), "wb") as stream:
            stream.write(b"x")
        with self.assertRaises(ValueError):
            PersistentEngine(foreign, [10], 1)

    def test_leftover_temporary_file_is_discarded_on_open(self):
        engine = self.engine(retain=0)
        call(engine, "sample", value=11)
        snapshot = call(engine, "snapshot")
        engine.close()
        with open(os.path.join(self.dir, "wal.tmp"), "wb") as stream:
            stream.write(b"partial compaction")
        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        self.assertFalse(os.path.exists(reopened.tmp_path))
        reopened.close()

    def test_torn_tail_record_is_discarded_as_an_unacknowledged_write(self):
        engine = self.engine(retain=0)
        call(engine, "sample", value=11)
        call(engine, "sample", value=22)
        snapshot = call(engine, "snapshot")
        engine.close()
        path = os.path.join(self.dir, "wal.log")
        with open(path, "ab") as stream:
            stream.write(b'{"t":"sample","id":3,"valu')  # no newline: torn
        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        self.assertEqual(reopened.next_id, 3)
        # The next sample reuses the never-committed id 3.
        call(reopened, "sample", value=33)
        claimed = call(reopened, "claim", consumer="archive", limit=64)
        self.assertEqual(claimed["items"][-1], {"id": 3, "value": 33})
        self.assertEqual(reopened.directory_bytes(), os.path.getsize(path))
        reopened.close()

    def test_worst_case_state_fits_budget_and_compacts(self):
        # Largest retain window, full delivery backlog and maximal-width
        # integers: this maximises every component of the snapshot.
        engine = self.engine(edges=[0], retain=MAX_RETAIN)
        for index in range(MAX_RETAIN):
            value = INT128_MAX if index % 2 else INT128_MIN
            answer = call(engine, "sample", value=value)
            assert "error" not in answer, answer
            identifier = index + 1
            if identifier % 64 == 0:
                for consumer in ("archive", "audit"):
                    batch = call(engine, "claim", consumer=consumer, limit=64)
                    assert batch["end"] == identifier
                    call(engine, "ack", consumer=consumer, end=identifier)
        # The exact window is full; now build a 128-sample unconfirmed backlog.
        for index in range(MAX_PENDING):
            value = INT128_MAX if index % 2 else INT128_MIN
            answer = call(engine, "sample", value=value)
            assert "error" not in answer, answer
        self.assertEqual(len(engine.pending), MAX_PENDING)
        self.assertEqual(len(engine.histogram.recent), MAX_RETAIN)
        # Force a compaction so the whole worst-case snapshot is written.
        # Dropping every edge is a pure bucket merge, always legal.
        merged = call(engine, "replace", expected_version=1, edges=[])
        self.assertNotIn("error", merged)
        engine._compact()
        self.assertLessEqual(engine.directory_bytes(), STATE_BUDGET)
        self.assertFalse(os.path.exists(engine.tmp_path))
        snapshot = call(engine, "snapshot")
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        backlog = call(reopened, "claim", consumer="archive", limit=64)
        self.assertEqual(len(backlog["items"]), 64)
        self.assertEqual(backlog["items"][0], {
            "id": MAX_RETAIN + 1, "value": INT128_MIN})
        self.assertLessEqual(reopened.directory_bytes(), STATE_BUDGET)
        reopened.close()

    def test_128bit_values_survive_compaction_and_reopen(self):
        engine = self.engine(edges=[0], retain=1)
        values = [INT128_MIN, INT128_MAX, 0, -1, 1]
        for index, value in enumerate(values, start=1):
            call(engine, "sample", value=value)
            for consumer in ("archive", "audit"):
                call(engine, "claim", consumer=consumer, limit=64)
                call(engine, "ack", consumer=consumer, end=index)
        engine.close()
        reopened = self.reopen()
        claimed = call(reopened, "claim", consumer="archive", limit=64)
        # Everything was confirmed, so nothing remains deliverable...
        self.assertEqual(claimed, {"items": [], "end": len(values)})
        # ...but all values are still counted exactly in the snapshot
        # (a value equal to an edge goes into the bucket on its right).
        self.assertEqual(call(reopened, "snapshot")["counts"], [2, 3])
        reopened.close()


if __name__ == "__main__":
    unittest.main()
