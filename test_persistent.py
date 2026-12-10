"""Unit tests for the durable (``--state-dir``) histogram service."""

import bisect
import json
import os
import shutil
import tempfile
import threading
import time
import unittest

import histogram
from histogram import (
    INT128_MAX,
    INT128_MIN,
    INT63_MAX,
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


class ReviewTests(PersistentCase):
    """Audit ``exclude`` lists and their resend semantics."""

    def engine(self, edges=(10, 20), retain=8):
        return PersistentEngine(self.dir, list(edges), retain)

    def fill(self, engine, count):
        for value in range(count):
            call(engine, "sample", value=value)

    def test_exclude_records_review_and_stays_off_archive(self):
        engine = self.engine()
        self.fill(engine, 6)
        call(engine, "claim", consumer="audit", limit=4)
        self.assertEqual(
            call(engine, "ack", consumer="audit", end=4, exclude=[2, 4]),
            {"ack": 4})
        self.assertEqual(engine.excluded, {2, 4})
        # The archive consumer confirms the same samples without any review.
        call(engine, "claim", consumer="archive", limit=4)
        self.assertEqual(call(engine, "ack", consumer="archive", end=4),
                         {"ack": 4})
        self.assertEqual(
            error_of(engine, "ack", consumer="archive", end=4, exclude=[2]),
            "invalid_review")
        engine.close()

    def test_invalid_review_lists_never_advance_confirmation(self):
        engine = self.engine()
        self.fill(engine, 6)
        call(engine, "claim", consumer="audit", limit=4)
        for bad in ("x", [1.5], [True], ["2"], [2, 2], [0], [5], [1, 7]):
            self.assertEqual(
                error_of(engine, "ack", consumer="audit", end=4, exclude=bad),
                "invalid_review", bad)
        state = engine.consumers["audit"]
        self.assertEqual(state["conf"], 0)
        self.assertEqual(state["batch"], (0, 4))
        self.assertEqual(engine.excluded, set())
        # A legal acknowledgement still lands afterwards.
        self.assertEqual(call(engine, "ack", consumer="audit", end=4),
                         {"ack": 4})
        engine.close()

    def test_resend_same_set_replays_changed_set_conflicts(self):
        engine = self.engine()
        self.fill(engine, 8)
        call(engine, "claim", consumer="audit", limit=4)
        call(engine, "ack", consumer="audit", end=4, exclude=[2])
        # Same set, any order: the original receipt comes back.
        self.assertEqual(
            call(engine, "ack", consumer="audit", end=4, exclude=[2]),
            {"ack": 4})
        self.assertEqual(
            error_of(engine, "ack", consumer="audit", end=4, exclude=[3]),
            "review_conflict")
        self.assertEqual(
            error_of(engine, "ack", consumer="audit", end=4),
            "review_conflict")
        # Out of the acknowledged batch's range even on a resend.
        self.assertEqual(
            error_of(engine, "ack", consumer="audit", end=4, exclude=[6]),
            "invalid_review")
        # The next batch is claimed and is not disturbed by the resends.
        batch = call(engine, "claim", consumer="audit", limit=4)
        self.assertEqual(batch["end"], 8)
        self.assertEqual(
            call(engine, "ack", consumer="audit", end=4, exclude=[2]),
            {"ack": 4})
        self.assertEqual(call(engine, "claim", consumer="audit", limit=4),
                         batch)
        # An acknowledgement with no matching batch or receipt stays bad.
        self.assertEqual(error_of(engine, "ack", consumer="audit", end=6),
                         "bad_ack")
        self.assertEqual(error_of(engine, "ack", consumer="audit", end=2),
                         "bad_ack")
        engine.close()

    def test_review_state_survives_reopen(self):
        engine = self.engine()
        self.fill(engine, 8)
        call(engine, "claim", consumer="audit", limit=6)
        call(engine, "ack", consumer="audit", end=6, exclude=[5, 6])
        engine.close()

        reopened = self.reopen()
        self.assertEqual(reopened.excluded, {5, 6})
        self.assertEqual(
            call(reopened, "ack", consumer="audit", end=6, exclude=[6, 5]),
            {"ack": 6})
        self.assertEqual(
            error_of(reopened, "ack", consumer="audit", end=6, exclude=[5]),
            "review_conflict")
        reopened.close()

    def test_exclusions_are_pruned_once_unobservable(self):
        engine = self.engine(retain=4)
        self.fill(engine, 8)  # window holds ids 5..8
        call(engine, "claim", consumer="audit", limit=8)
        call(engine, "ack", consumer="audit", end=8, exclude=[1, 2, 6, 7])
        # Ids 1 and 2 left the exact window with no case covering them.
        self.assertEqual(engine.excluded, {6, 7})
        self.fill(engine, 4)  # window now holds ids 9..12
        self.assertEqual(engine.excluded, set())
        engine.close()


class CaseTests(PersistentCase):
    def engine(self, edges=(10, 20), retain=8):
        return PersistentEngine(self.dir, list(edges), retain)

    def fill(self, engine, count, start=0):
        for value in range(start, start + count):
            call(engine, "sample", value=value)

    def review_all(self, engine, exclude=()):
        while True:
            batch = call(engine, "claim", consumer="audit", limit=64)
            if not batch["items"]:
                return
            call(engine, "ack", consumer="audit", end=batch["end"],
                 exclude=list(exclude))

    def test_open_validation(self):
        engine = self.engine()
        self.fill(engine, 8)
        for bad in (dict(case=0, start=5, end=8),
                    dict(case=-3, start=5, end=8),
                    dict(case=INT63_MAX + 1, start=5, end=8),
                    dict(case="1", start=5, end=8),
                    dict(case=True, start=5, end=8),
                    dict(case=1, start=0, end=8),
                    dict(case=1, start=-2, end=3),
                    dict(case=1, start=8, end=5),
                    dict(case=1, start=1, end=513),
                    dict(case=1, start="5", end=8),
                    dict(case=1, start=5, end="8"),
                    dict(case=1, start=5, end=None)):
            self.assertEqual(error_of(engine, "case_open", **bad),
                             "invalid_case", bad)
        # The boundary spans are accepted: 512 entries exactly.
        self.assertEqual(error_of(engine, "case_open", case=1, start=1,
                                  end=513 - 1), "case_outside")  # not in window
        engine.close()

    def test_open_window_rules_and_id_monotonicity(self):
        engine = self.engine(retain=4)
        self.fill(engine, 8)  # exact window holds ids 5..8
        # Intervals reaching outside the exact window are refused.
        self.assertEqual(error_of(engine, "case_open", case=1, start=4, end=8),
                         "case_outside")
        self.assertEqual(error_of(engine, "case_open", case=1, start=5, end=9),
                         "case_outside")
        self.assertEqual(error_of(engine, "case_open", case=1, start=9, end=9),
                         "case_outside")
        self.assertEqual(call(engine, "case_open", case=10, start=5, end=8),
                         {"case": 10})
        # Resend with the same interval replays the receipt; changing the
        # interval conflicts; older ids are stale.
        self.assertEqual(call(engine, "case_open", case=10, start=5, end=8),
                         {"case": 10})
        self.assertEqual(error_of(engine, "case_open", case=10, start=6, end=8),
                         "case_conflict")
        self.assertEqual(error_of(engine, "case_open", case=9, start=5, end=8),
                         "case_stale")
        self.assertEqual(error_of(engine, "case_open", case=1, start=5, end=8),
                         "case_stale")
        # New ids must exceed the largest id ever opened, even after closing.
        self.assertEqual(call(engine, "case_close", case=10), {"closed": True})
        self.assertEqual(error_of(engine, "case_open", case=10, start=5, end=8),
                         "case_stale")
        self.assertEqual(call(engine, "case_open", case=11, start=5, end=8),
                         {"case": 11})
        engine.close()

    def test_two_open_cases_at_most(self):
        engine = self.engine()
        self.fill(engine, 8)
        self.assertEqual(call(engine, "case_open", case=1, start=1, end=4),
                         {"case": 1})
        self.assertEqual(call(engine, "case_open", case=2, start=5, end=8),
                         {"case": 2})
        # A third new case over a valid interval meets the capacity limit.
        self.assertEqual(error_of(engine, "case_open", case=3, start=2, end=5),
                         "case_full")
        # An expired interval is reported as such even when full.
        self.fill(engine, 8)  # window now holds ids 9..16
        self.assertEqual(error_of(engine, "case_open", case=3, start=2, end=5),
                         "case_outside")
        # Closing releases a slot.
        self.assertEqual(call(engine, "case_close", case=1), {"closed": True})
        self.assertEqual(call(engine, "case_open", case=3, start=9, end=12),
                         {"case": 3})
        engine.close()

    def test_read_requires_full_review_then_pages(self):
        engine = self.engine()
        values = [3, 1, 4, 1, 5, 9, 2, 6]
        for value in values:
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="audit", limit=4)
        call(engine, "ack", consumer="audit", end=4, exclude=[2])
        self.assertEqual(call(engine, "case_open", case=5, start=1, end=8),
                         {"case": 5})
        # Samples 5..8 are not confirmed yet: every read is refused.
        for after in (0, 4, 8):
            self.assertEqual(
                error_of(engine, "case_read", case=5, after=after, limit=1),
                "case_unreviewed")
        call(engine, "claim", consumer="audit", limit=4)
        call(engine, "ack", consumer="audit", end=8, exclude=[7])
        # Pages walk the interval in id order; exclusions hide the value.
        self.assertEqual(
            call(engine, "case_read", case=5, after=0, limit=3),
            {"items": [{"id": 1, "value": 3}, {"id": 2, "excluded": True},
                       {"id": 3, "value": 4}], "end": 3})
        self.assertEqual(
            call(engine, "case_read", case=5, after=3, limit=64),
            {"items": [{"id": 4, "value": 1}, {"id": 5, "value": 5},
                       {"id": 6, "value": 9}, {"id": 7, "excluded": True},
                       {"id": 8, "value": 6}], "end": 8})
        # The final page is empty and reports the interval end.
        self.assertEqual(call(engine, "case_read", case=5, after=8, limit=64),
                         {"items": [], "end": 8})
        engine.close()

    def test_read_and_close_parameter_errors(self):
        engine = self.engine()
        self.fill(engine, 4)
        call(engine, "case_open", case=2, start=1, end=4)
        for bad in (dict(case=0, after=0, limit=1),
                    dict(case="2", after=0, limit=1),
                    dict(case=2, after=0, limit=0),
                    dict(case=2, after=0, limit=65),
                    dict(case=2, after=0, limit="1"),
                    dict(case=2, after="0", limit=1),
                    dict(case=2, after=-1, limit=1),
                    dict(case=2, after=5, limit=1)):
            self.assertEqual(error_of(engine, "case_read", **bad),
                             "invalid_case", bad)
        self.assertEqual(error_of(engine, "case_read", case=99, after=0,
                                  limit=1), "case_stale")
        self.assertEqual(error_of(engine, "case_close", case=99), "case_stale")
        self.assertEqual(error_of(engine, "case_close", case="2"),
                         "invalid_case")
        self.assertEqual(call(engine, "case_close", case=2), {"closed": True})
        self.assertEqual(error_of(engine, "case_close", case=2), "case_stale")
        self.assertEqual(error_of(engine, "case_read", case=2, after=0,
                                  limit=1), "case_stale")
        engine.close()

    def test_case_pins_values_while_window_and_reclaim_move_on(self):
        engine = self.engine(retain=4)
        values = [5, 15, 25, 35, 45, 55]
        for value in values:
            call(engine, "sample", value=value)
        call(engine, "case_open", case=1, start=3, end=6)
        self.review_all(engine)
        # Both consumers confirm everything; the exact window scrolls past
        # the interval and the delivery backlog is fully reclaimed.
        while True:
            batch = call(engine, "claim", consumer="archive", limit=64)
            if not batch["items"]:
                break
            call(engine, "ack", consumer="archive", end=batch["end"])
        self.fill(engine, 10, start=100)
        self.review_all(engine)
        self.assertNotIn(3, engine.pending)
        # The investigation still returns the original values.
        self.assertEqual(
            call(engine, "case_read", case=1, after=2, limit=64),
            {"items": [{"id": 3, "value": 25}, {"id": 4, "value": 35},
                       {"id": 5, "value": 45}, {"id": 6, "value": 55}],
             "end": 6})
        # The interval can no longer be re-opened under a fresh id.
        self.assertEqual(error_of(engine, "case_open", case=2, start=3, end=6),
                         "case_outside")
        engine.close()

        reopened = self.reopen()
        self.assertEqual(
            call(reopened, "case_read", case=1, after=2, limit=64),
            {"items": [{"id": 3, "value": 25}, {"id": 4, "value": 35},
                       {"id": 5, "value": 45}, {"id": 6, "value": 55}],
             "end": 6})
        reopened.close()

    def test_open_cases_and_decisions_survive_reopen(self):
        engine = self.engine()
        for value in (5, 15, 25, 35):
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="audit", limit=4)
        call(engine, "ack", consumer="audit", end=4, exclude=[2])
        call(engine, "case_open", case=9, start=1, end=4)
        call(engine, "case_open", case=20, start=2, end=3)
        engine.close()

        reopened = self.reopen()
        self.assertEqual(
            call(reopened, "case_read", case=9, after=0, limit=64),
            {"items": [{"id": 1, "value": 5}, {"id": 2, "excluded": True},
                       {"id": 3, "value": 25}, {"id": 4, "value": 35}],
             "end": 4})
        self.assertEqual(
            call(reopened, "case_read", case=20, after=1, limit=64),
            {"items": [{"id": 2, "excluded": True}, {"id": 3, "value": 25}],
             "end": 3})
        # The id watermark survived: old ids stay stale, resends replay.
        self.assertEqual(
            error_of(reopened, "case_open", case=19, start=1, end=2),
            "case_stale")
        self.assertEqual(
            call(reopened, "case_open", case=20, start=2, end=3),
            {"case": 20})
        # Closing one survives yet another reopen.
        call(reopened, "case_close", case=9)
        reopened.close()
        again = self.reopen()
        self.assertEqual(error_of(again, "case_read", case=9, after=0,
                                  limit=1), "case_stale")
        self.assertEqual(
            call(again, "case_read", case=20, after=1, limit=64),
            {"items": [{"id": 2, "excluded": True}, {"id": 3, "value": 25}],
             "end": 3})
        again.close()

    def test_same_value_different_ids_follow_their_own_review(self):
        engine = self.engine()
        for value in (7, 7):
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="audit", limit=2)
        call(engine, "ack", consumer="audit", end=2, exclude=[1])
        call(engine, "case_open", case=1, start=1, end=2)
        self.assertEqual(
            call(engine, "case_read", case=1, after=0, limit=64),
            {"items": [{"id": 1, "excluded": True}, {"id": 2, "value": 7}],
             "end": 2})
        # The archive and the histogram still carry the original facts.
        claimed = call(engine, "claim", consumer="archive", limit=64)
        self.assertEqual(claimed["items"], [{"id": 1, "value": 7},
                                            {"id": 2, "value": 7}])
        self.assertEqual(call(engine, "snapshot")["counts"], [2, 0, 0])
        engine.close()

    def test_cases_do_not_eat_delivery_capacity(self):
        engine = self.engine(retain=4)
        self.fill(engine, 4)
        call(engine, "case_open", case=1, start=1, end=4)
        call(engine, "case_open", case=2, start=1, end=4)
        self.review_all(engine)
        while True:
            batch = call(engine, "claim", consumer="archive", limit=64)
            if not batch["items"]:
                break
            call(engine, "ack", consumer="archive", end=batch["end"])
        self.assertEqual(engine.pending, {})
        # The full 128-slot window is still available for first-time samples.
        for index in range(MAX_PENDING):
            self.assertNotIn("error", call(engine, "sample", value=index))
        self.assertEqual(error_of(engine, "sample", value=0), "delivery_full")
        engine.close()

    def test_cases_exclusions_and_backlog_stay_inside_budget(self):
        # Largest retain window, two 512-sample cases, exclusions across the
        # window plus both cases, and a full 128-sample backlog: the maximal
        # investigation-era snapshot.
        engine = self.engine(edges=[0], retain=MAX_RETAIN)
        for index in range(MAX_RETAIN):
            value = INT128_MAX if index % 2 else INT128_MIN
            self.assertNotIn("error", call(engine, "sample", value=value))
            if (index + 1) % 64 == 0:
                # Both consumers confirm each 64-sample chunk; the auditor
                # excludes every sample it confirms.
                batch = call(engine, "claim", consumer="audit", limit=64)
                exclude = [item["id"] for item in batch["items"]]
                call(engine, "ack", consumer="audit", end=batch["end"],
                     exclude=exclude)
                batch = call(engine, "claim", consumer="archive", limit=64)
                call(engine, "ack", consumer="archive", end=batch["end"])
        self.assertEqual(engine.pending, {})
        self.assertEqual(
            call(engine, "case_open", case=1, start=1, end=512), {"case": 1})
        self.assertEqual(
            call(engine, "case_open", case=2, start=513, end=1024),
            {"case": 2})
        for index in range(MAX_PENDING):
            call(engine, "sample", value=INT128_MIN + index)
        self.assertEqual(error_of(engine, "sample", value=0), "delivery_full")
        # Audit reviews the backlog too (archive stays behind), so the
        # exclusion set covers the window and both cases at once.
        for _ in range(2):
            batch = call(engine, "claim", consumer="audit", limit=64)
            exclude = [item["id"] for item in batch["items"]]
            call(engine, "ack", consumer="audit", end=batch["end"],
                 exclude=exclude)
        self.assertEqual(len(engine.pending), MAX_PENDING)
        self.assertEqual(len(engine.excluded), MAX_RETAIN + MAX_PENDING)
        engine._compact()
        self.assert_budget(engine)
        self.assertFalse(os.path.exists(engine.tmp_path))
        engine.close()

        reopened = self.reopen()
        self.assert_budget(reopened)
        page = call(reopened, "case_read", case=2, after=513, limit=2)
        self.assertEqual(page, {"items": [{"id": 514, "excluded": True},
                                          {"id": 515, "excluded": True}],
                                "end": 515})
        reopened.close()

    def test_legacy_snapshot_without_case_fields_still_loads(self):
        engine = self.engine()
        for value in (5, 15):
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="audit", limit=2)
        call(engine, "ack", consumer="audit", end=2)
        engine._compact()  # a single self-contained snapshot line
        engine.close()
        # Rewrite the WAL's snapshot to the pre-investigation shape.
        wal = os.path.join(self.dir, "wal.log")
        with open(wal) as stream:
            record = json.loads(stream.readline())
        del record["cases"]
        del record["max_case"]
        del record["excluded"]
        record["consumers"]["audit"]["last_ack"] = 2
        with open(wal, "w") as stream:
            stream.write(json.dumps(record) + "\n")

        reopened = self.reopen()
        self.assertEqual(reopened.cases, {})
        self.assertEqual(reopened.max_case, 0)
        self.assertEqual(reopened.excluded, set())
        # The old receipt replays as an all-passed acknowledgement.
        self.assertEqual(call(reopened, "ack", consumer="audit", end=2),
                         {"ack": 2})
        self.assertEqual(
            error_of(reopened, "ack", consumer="audit", end=2, exclude=[1]),
            "review_conflict")
        # Samples confirmed before the upgrade count as passed.
        self.assertEqual(call(reopened, "case_open", case=1, start=1, end=2),
                         {"case": 1})
        self.assertEqual(
            call(reopened, "case_read", case=1, after=0, limit=64),
            {"items": [{"id": 1, "value": 5}, {"id": 2, "value": 15}],
             "end": 2})
        reopened.close()


class DiskSwapTests(PersistentCase):
    def setUp(self):
        super().setUp()
        # Two "disks" plus an anchor file living outside both of them.
        self.target = os.path.join(self.root, "target")
        os.makedirs(self.target)
        self.anchor = os.path.join(self.root, "anchor.json")

    def engine(self, edges=(10, 20), retain=4, anchor=True):
        return PersistentEngine(
            self.dir, list(edges), retain,
            anchor_path=self.anchor if anchor else None)

    def reopen(self, edges=(999,), retain=999, anchor=True):
        return PersistentEngine(
            self.dir, list(edges), retain,
            anchor_path=self.anchor if anchor else None)

    def stage(self, engine, target=None):
        answer = call(engine, "disk_stage",
                      target=self.target if target is None else target)
        self.assertNotIn("error", answer)
        return answer

    def test_anchor_ignored_until_first_commit_and_points_at_active_disk(self):
        engine = self.engine()
        self.assertFalse(os.path.exists(self.anchor))
        call(engine, "sample", value=5)
        staged = self.stage(engine)
        # Staging alone never moves the anchor.
        self.assertFalse(os.path.exists(self.anchor))
        committed = call(engine, "disk_commit", move=staged["move"])
        self.assertEqual(committed, {"move": staged["move"], "end": 1})
        with open(self.anchor) as stream:
            self.assertEqual(json.load(stream)["state_dir"],
                             staged["preview"])
        engine.close()

        # The startup directory no longer exists; the anchor redirects.
        shutil.rmtree(self.dir)
        reopened = self.reopen()
        self.assertEqual(reopened.directory, staged["preview"])
        self.assertEqual(call(reopened, "snapshot")["counts"], [1, 0, 0])
        reopened.close()

    def test_no_anchor_keeps_legacy_entry_and_swap_still_works(self):
        engine = self.engine(anchor=False)
        for value in (5, 25):
            call(engine, "sample", value=value)
        staged = self.stage(engine)
        committed = call(engine, "disk_commit", move=staged["move"])
        self.assertEqual(committed["end"], 2)
        self.assertFalse(os.path.exists(self.anchor))
        # Without an anchor the engine simply runs on the new directory.
        self.assertEqual(engine.directory, staged["preview"])
        engine.close()
        reopened = PersistentEngine(staged["preview"], [1], 1)
        self.assertEqual(sum(call(reopened, "snapshot")["counts"]), 2)
        reopened.close()

    def test_preview_is_a_standalone_immutable_point_in_time(self):
        engine = self.engine()
        for value in (5, 15, 25):
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="archive", limit=2)
        call(engine, "ack", consumer="archive", end=2)
        snapshot_at_stage = call(engine, "snapshot")
        staged = self.stage(engine)
        self.assertEqual(staged["end"], 3)

        # The preview opens independently and reproduces the exact point.
        preview = PersistentEngine(staged["preview"], [1], 1)
        self.assertEqual(call(preview, "snapshot"), snapshot_at_stage)
        held = call(preview, "claim", consumer="audit", limit=64)
        self.assertEqual([item["id"] for item in held["items"]], [1, 2, 3])
        preview.close()

        # The copy can be moved to an arbitrary empty directory and opened
        # with plain --state-dir semantics.
        copy = os.path.join(self.root, "copy")
        os.makedirs(copy)
        shutil.copytree(staged["preview"], copy, dirs_exist_ok=True)
        copied = PersistentEngine(copy, [1], 1)
        self.assertEqual(call(copied, "snapshot"), snapshot_at_stage)
        copied.close()

        # Traffic after staging is not part of the frozen preview.
        call(engine, "sample", value=35)
        preview = PersistentEngine(staged["preview"], [1], 1)
        self.assertEqual(call(preview, "snapshot"), snapshot_at_stage)
        preview.close()

    def test_only_one_preparation_at_a_time_and_bad_targets(self):
        engine = self.engine()
        call(engine, "sample", value=1)

        # Invalid targets are rejected outright before any preparation exists.
        missing = os.path.join(self.root, "missing")
        nonempty = os.path.join(self.root, "nonempty")
        os.makedirs(nonempty)
        open(os.path.join(nonempty, "stray"), "w").close()
        for bad in (missing, nonempty, "relative/path", self.dir):
            self.assertEqual(
                error_of(engine, "disk_stage", target=bad), "move_bad_target", bad)

        staged = self.stage(engine)
        other = os.path.join(self.root, "other")
        os.makedirs(other)
        # While one preparation is live every further attempt is move_busy,
        # even when its target would otherwise be valid.
        self.assertEqual(error_of(engine, "disk_stage", target=other), "move_busy")
        self.assertEqual(os.listdir(other), [])

        call(engine, "disk_commit", move=staged["move"])
        # After the handover a fresh preparation may use another empty target.
        second_target = os.path.join(self.root, "second")
        os.makedirs(second_target)
        second = self.stage(engine, target=second_target)
        self.assertEqual(second["move"], staged["move"] + 1)

    def test_damaged_preparation_is_refused_and_old_disk_keeps_serving(self):
        engine = self.engine()
        for value in range(5):
            call(engine, "sample", value=value)
        snapshot_before = call(engine, "snapshot")
        staged = self.stage(engine)

        with open(os.path.join(staged["preview"], "wal.log"), "ab") as stream:
            stream.write(b'{"t":"sample","id":99}\n')
        self.assertEqual(
            error_of(engine, "disk_commit", move=staged["move"]), "move_damaged")
        # The preparation is over and its files were removed.
        self.assertIsNone(engine.stage)
        self.assertFalse(os.path.exists(staged["preview"]))
        self.assertEqual(
            error_of(engine, "disk_commit", move=staged["move"]), "move_stale")
        # The old disk is untouched and fully usable.
        self.assertEqual(call(engine, "snapshot"), snapshot_before)
        self.assertEqual(call(engine, "sample", value=50), {"version": 1})

        engine.close()
        reopened = self.reopen()
        self.assertIsNone(reopened.stage)
        self.assertEqual(sum(call(reopened, "snapshot")["counts"]), 6)
        # A later preparation gets a fresh, non-reused move id.
        again = self.stage(reopened)
        self.assertEqual(again["move"], staged["move"] + 1)

    def test_commit_is_idempotent_and_unknown_ids_are_stale(self):
        engine = self.engine()
        for value in range(4):
            call(engine, "sample", value=value)
        staged = self.stage(engine)
        self.assertEqual(
            error_of(engine, "disk_commit", move=staged["move"] + 9), "move_stale")
        committed = call(engine, "disk_commit", move=staged["move"])
        self.assertEqual(committed, {"move": staged["move"], "end": 4})
        # Resending the finished handover returns the original receipt.
        self.assertEqual(
            call(engine, "disk_commit", move=staged["move"]), committed)
        self.assertEqual(
            error_of(engine, "disk_commit", move=staged["move"] - 1),
            "move_stale")
        for bad in (None, "1", 1.5, {}):
            self.assertEqual(
                error_of(engine, "disk_commit", move=bad), "move_stale")

    def test_preparation_survives_restart_and_can_commit_afterwards(self):
        engine = self.engine()
        for value in (5, 15, 25):
            call(engine, "sample", value=value)
        call(engine, "claim", consumer="audit", limit=2)
        staged = self.stage(engine)
        engine.close()

        reopened = self.reopen()
        self.assertEqual(reopened.stage["move"], staged["move"])
        self.assertTrue(os.path.isdir(staged["preview"]))
        committed = call(reopened, "disk_commit", move=staged["move"])
        self.assertEqual(committed["end"], 3)
        # The unacknowledged audit batch crossed the handover intact.
        self.assertEqual(
            call(reopened, "claim", consumer="audit", limit=64)["end"], 2)
        reopened.close()

    def test_finished_preparation_is_cleared_across_a_reopen(self):
        engine = self.engine()
        for value in range(4):
            call(engine, "sample", value=value)
        first_target = os.path.join(self.root, "first")
        os.makedirs(first_target)
        staged = self.stage(engine, target=first_target)
        call(engine, "disk_commit", move=staged["move"])
        self.assertIsNone(engine.stage)
        self.assertEqual(engine.last_commit,
                         {"move": staged["move"], "end": 4})
        engine.close()

        # The handover snapshot must not resurrect the finished preparation.
        reopened = self.reopen()
        self.assertIsNone(reopened.stage)
        self.assertEqual(reopened.last_commit,
                         {"move": staged["move"], "end": 4})
        self.assertEqual(
            call(reopened, "disk_commit", move=staged["move"]),
            {"move": staged["move"], "end": 4})
        second_target = os.path.join(self.root, "second_target")
        os.makedirs(second_target)
        again = self.stage(reopened, target=second_target)
        self.assertEqual(again["move"], staged["move"] + 1)

    def test_handoff_carries_non_id_advancing_operations(self):
        engine = self.engine()
        for value in (5, 15, 25):
            call(engine, "sample", value=value)
        # A merge, claims and acknowledgements all happen without new ids.
        call(engine, "replace", expected_version=1, edges=[20])
        call(engine, "claim", consumer="archive", limit=64)
        call(engine, "ack", consumer="archive", end=3)
        call(engine, "claim", consumer="audit", limit=1)
        staged = self.stage(engine)
        self.assertEqual(staged["end"], 3)
        call(engine, "disk_commit", move=staged["move"])
        engine.close()

        reopened = self.reopen()
        snap = call(reopened, "snapshot")
        self.assertEqual(snap["version"], 2)
        self.assertEqual(list(snap["edges"]), [20])
        self.assertEqual(snap["counts"], [2, 1])
        # Delivery progress and the held batch both made it across.
        self.assertEqual(
            call(reopened, "claim", consumer="archive", limit=64),
            {"items": [], "end": 3})
        self.assertEqual(
            call(reopened, "claim", consumer="audit", limit=64)["end"], 1)
        reopened.close()

    def test_successful_handover_invalidates_in_flight_repair(self):
        engine = self.engine(edges=[10, 20], retain=1)
        for value in (3, 4, 12):
            call(engine, "sample", value=value)
        begun = call(engine, "repair_begin", expected_version=1, edges=[5, 20])
        self.assertNotIn("error", begun)
        staged = self.stage(engine)
        call(engine, "disk_commit", move=staged["move"])
        self.assertIsNone(engine.histogram.repair)
        self.assertEqual(
            error_of(engine, "repair_feed", repair=begun["repair"],
                     start=1, values=[3]),
            "stale_repair")
        # Published layout state is still intact after the handover.
        self.assertEqual(call(engine, "snapshot")["version"], 1)

    def test_both_disks_stay_inside_file_budget(self):
        engine = self.engine(retain=0)
        for index in range(MAX_PENDING):
            call(engine, "sample", value=INT128_MIN + index)
        staged = self.stage(engine)
        self.assertLessEqual(engine.directory_bytes(), STATE_BUDGET)
        self.assertLessEqual(
            sum(os.stat(os.path.join(root, name)).st_size
                for root, _dirs, names in os.walk(self.target)
                for name in names),
            STATE_BUDGET)
        call(engine, "disk_commit", move=staged["move"])
        self.assertLessEqual(engine.directory_bytes(), STATE_BUDGET)

    def test_legacy_snapshot_without_move_fields_still_loads(self):
        engine = self.engine()
        call(engine, "sample", value=1)
        engine.close()
        # Rewrite the WAL's bootstrap snapshot to the pre-feature shape.
        wal = os.path.join(self.dir, "wal.log")
        with open(wal) as stream:
            record = json.loads(stream.readline())
        del record["next_move"]
        del record["stage"]
        del record["last_commit"]
        with open(wal, "w") as stream:
            stream.write(json.dumps(record) + "\n")
        reopened = self.reopen()
        self.assertEqual(reopened.next_move, 1)
        self.assertIsNone(reopened.stage)
        self.assertIsNone(reopened.last_commit)
        self.assertEqual(call(reopened, "sample", value=2)["version"], 1)
        reopened.close()


class GroupCommitTests(PersistentCase):
    """Group-commit coalescing and the durable-only read view."""

    def setUp(self):
        super().setUp()
        self._real_fsync = histogram.fault_fsync
        self.gate = threading.Event()
        self.gate.set()
        self.calls = {"data": 0, "dir": 0}
        self._lock = threading.Lock()

        def fake_fsync(descriptor):
            # Data fsyncs all go through fault_fsync; directory fsyncs go
            # through the separately patched fsync_directory.  A small delay
            # emulates a slow disk so a realistically scheduled burst lands
            # inside a single flush instead of outrunning thread scheduling.
            self.gate.wait()
            time.sleep(0.01)
            with self._lock:
                self.calls["data"] += 1

        histogram.fault_fsync = fake_fsync
        self._real_dir_fsync = histogram.fsync_directory

        def fake_dir_fsync(path):
            self.gate.wait()
            time.sleep(0.01)
            with self._lock:
                self.calls["dir"] += 1

        histogram.fsync_directory = fake_dir_fsync

    def tearDown(self):
        self.gate.set()
        histogram.fault_fsync = self._real_fsync
        histogram.fsync_directory = self._real_dir_fsync
        super().tearDown()

    def engine(self, edges=(10, 20), retain=8):
        return PersistentEngine(self.dir, list(edges), retain, group_commit=True)

    def reopen(self, edges=(999,), retain=999):
        return PersistentEngine(self.dir, list(edges), retain, group_commit=True)

    def _drain(self, engine, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with engine.group_cond:
                if not engine.group_queue and not engine.group_pending:
                    return
            time.sleep(0.005)
        raise AssertionError("group queue did not drain")

    def test_burst_shares_one_data_sync_and_view_advances_after_flush(self):
        engine = self.engine()
        answers = []

        def emit(index):
            answers.append(call(engine, "sample", value=index + 1,
                                producer=index + 1, seq=1, expected_version=1))

        threads = [threading.Thread(target=emit, args=(i,)) for i in range(16)]
        baseline = self.calls["data"]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self._drain(engine)
        self.assertEqual(answers, [{"version": 1}] * 16)
        # The whole burst is coalesced into at most one data fsync.
        self.assertLessEqual(self.calls["data"] - baseline, 1)
        self.assertEqual(sum(call(engine, "snapshot")["counts"]), 16)
        engine.close()

    def test_reads_show_old_state_while_a_flush_is_paused(self):
        engine = self.engine()
        self.assertEqual(call(engine, "sample", value=5), {"version": 1})
        before = call(engine, "snapshot")
        # Pause the disk, then accept a write whose flush cannot complete.
        self.gate.clear()
        holder = threading.Thread(
            target=lambda: call(engine, "sample", value=6))
        holder.start()
        # Wait until the record is queued but not yet durable.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with engine.group_cond:
                if engine.group_pending:
                    break
            time.sleep(0.005)
        # Reads never wait on the disk and never see the unflushed write.
        self.assertEqual(call(engine, "snapshot"), before)
        self.assertEqual(sum(call(engine, "snapshot")["counts"]), 1)
        self.gate.set()
        holder.join(timeout=5)
        self._drain(engine)
        self.assertEqual(sum(call(engine, "snapshot")["counts"]), 2)
        engine.close()

    def test_case_read_waits_for_the_review_flush(self):
        engine = self.engine(retain=8)
        for value in range(1, 5):
            call(engine, "sample", value=value)
        call(engine, "case_open", case=1, start=1, end=4)
        call(engine, "claim", consumer="audit", limit=4)
        # The interval is unreviewed, and stays so while the ack is unflushed.
        self.assertEqual(
            error_of(engine, "case_read", case=1, after=0, limit=64),
            "case_unreviewed")
        self.gate.clear()
        holder = threading.Thread(
            target=lambda: call(engine, "ack", consumer="audit", end=4))
        holder.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with engine.group_cond:
                if engine.group_pending:
                    break
            time.sleep(0.005)
        # The ack receipt has not gone out and its effect is not durable yet.
        self.assertEqual(
            error_of(engine, "case_read", case=1, after=0, limit=64),
            "case_unreviewed")
        self.gate.set()
        holder.join(timeout=5)
        self._drain(engine)
        page = call(engine, "case_read", case=1, after=0, limit=64)
        self.assertEqual([item["id"] for item in page["items"]], [1, 2, 3, 4])
        engine.close()

    def test_concurrent_identical_resend_counts_once(self):
        engine = self.engine()
        request = dict(value=9, producer=7, seq=1, expected_version=1)
        answers = []

        def emit():
            answers.append(call(engine, "sample", **request))

        threads = [threading.Thread(target=emit) for _ in range(4)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self._drain(engine)
        self.assertEqual(answers, [{"version": 1}] * 4)
        self.assertEqual(sum(call(engine, "snapshot")["counts"]), 1)
        claimed = call(engine, "claim", consumer="archive", limit=10)
        self.assertEqual([item["id"] for item in claimed["items"]], [1])
        engine.close()

    def test_race_for_last_slot_admits_one(self):
        engine = self.engine(retain=0)
        for index in range(MAX_PENDING - 1):
            self.assertNotIn("error", call(engine, "sample", value=index))
        # Two fresh producers contend for the single remaining slot; only one
        # may win, and the loser consumes neither an id nor a sequence.
        outcomes = []

        def grab(producer):
            outcomes.append((producer, call(
                engine, "sample", value=producer, producer=producer,
                seq=1, expected_version=1)))

        threads = [threading.Thread(target=grab, args=(p,)) for p in (1, 2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self._drain(engine)
        self.assertEqual(len(engine.pending), MAX_PENDING)
        errors = [answer.get("error") for _p, answer in outcomes]
        self.assertEqual(sorted(error for error in errors if error),
                         ["delivery_full"])
        self.assertEqual([error for error in errors if error is None], [None])
        self.assertEqual(engine.next_id, MAX_PENDING + 1)
        # The refused producer can use its sequence once a slot frees.
        call(engine, "claim", consumer="archive", limit=1)
        call(engine, "ack", consumer="archive", end=1)
        call(engine, "claim", consumer="audit", limit=1)
        call(engine, "ack", consumer="audit", end=1)
        refused = next(
            producer for producer, answer in outcomes if "error" in answer)
        self.assertEqual(
            call(engine, "sample", value=refused, producer=refused,
                 seq=1, expected_version=1),
            {"version": 1})
        self.assert_budget(engine)
        engine.close()

    def test_single_connection_keeps_ingesting(self):
        engine = self.engine()
        for index in range(20):
            self.assertEqual(
                call(engine, "sample", value=index, producer=3,
                     seq=index + 1, expected_version=1),
                {"version": 1})
        self._drain(engine)
        self.assertEqual(sum(call(engine, "snapshot")["counts"]), 20)
        engine.close()

    def test_log_compaction_stays_in_budget_and_preserves_state(self):
        engine = self.engine(retain=1)
        total = 400
        for index in range(total):
            self.assertNotIn("error", call(engine, "sample", value=index % 7))
            for consumer in ("archive", "audit"):
                call(engine, "claim", consumer=consumer, limit=64)
                batch = engine.consumers[consumer]["batch"]
                if batch is not None:
                    self.assertNotIn(
                        "error",
                        call(engine, "ack", consumer=consumer, end=batch[1]))
            self._drain(engine)
        self._drain(engine)
        self.assertFalse(os.path.exists(engine.tmp_path))
        self.assert_budget(engine)
        snapshot = call(engine, "snapshot")
        self.assertEqual(sum(snapshot["counts"]), total)
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        self.assert_budget(reopened)
        reopened.close()

    def test_state_survives_reopen_without_losing_or_repeating(self):
        engine = self.engine(retain=4)
        for index in range(6):
            call(engine, "sample", value=index + 1)
        call(engine, "claim", consumer="archive", limit=3)
        call(engine, "ack", consumer="archive", end=3)
        snapshot = call(engine, "snapshot")
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), snapshot)
        self.assertEqual(
            call(reopened, "claim", consumer="archive", limit=10)["end"], 6)
        reopened.close()

    def test_disk_failure_poisons_writes_but_reads_keep_working(self):
        engine = self.engine()
        call(engine, "sample", value=1)
        before = call(engine, "snapshot")

        def boom(descriptor):
            raise OSError("simulated disk failure")

        histogram.fault_fsync = boom
        try:
            engine.apply({"op": "sample", "value": 2})
            raised = None
        except OSError as error:
            raised = str(error)
        self.assertIn("simulated disk failure", raised)
        self._drain(engine)
        # Reads keep serving the last fully durable view.
        self.assertEqual(call(engine, "snapshot"), before)
        # Further writes fail fast with the same disk error.
        with self.assertRaises(OSError):
            engine.apply({"op": "sample", "value": 3})
        engine.close()


class RetireTests(PersistentCase):
    """One-off cancellation of a double-confirmed historical segment."""

    def engine(self, edges=(10, 20), retain=4):
        return PersistentEngine(self.dir, list(edges), retain)

    def reopen(self, edges=(999,), retain=999):
        return PersistentEngine(self.dir, list(edges), retain)

    def fill(self, engine, count):
        """Sample ``count`` values and double-confirm ids 1..count-1."""
        for identifier in range(1, count + 1):
            self.assertEqual(
                call(engine, "sample", value=identifier), {"version": 1})
        confirmed = count - engine.histogram.retain
        for consumer in ("archive", "audit"):
            self.assertEqual(
                call(engine, "claim", consumer=consumer, limit=confirmed)["end"],
                confirmed)
            self.assertEqual(
                call(engine, "ack", consumer=consumer, end=confirmed),
                {"ack": confirmed})
        return confirmed

    def feed_retire(self, engine, job, cutoff, archive, batch=64):
        position = 1
        while position <= cutoff:
            stop = min(position + batch - 1, cutoff)
            answer = call(engine, "retire_feed", job=job, start=position,
                          values=[archive[i] for i in range(position, stop + 1)])
            self.assertEqual(answer, {"next": stop + 1}, answer)
            position = stop + 1

    def feed_repair(self, engine, repair, cutoff, archive, skip=None, batch=64):
        position = 1
        while position <= cutoff:
            if skip is not None and position == skip[0]:
                position = skip[1] + 1
                continue
            stop = min(position + batch - 1, cutoff)
            if skip is not None and position <= skip[0] and stop >= skip[0]:
                stop = skip[0] - 1
            values = [archive[i] for i in range(position, stop + 1)]
            self.assertTrue(values)
            answer = call(engine, "repair_feed", repair=repair,
                          start=position, values=values)
            expected_next = (skip[1] + 1 if skip is not None and stop == skip[0] - 1
                             else stop + 1)
            self.assertEqual(answer, {"next": expected_next}, answer)
            position = stop + 1

    def test_retire_outside_preconditions(self):
        engine = self.engine()
        self.fill(engine, 12)  # ids 1..8 expired and double-confirmed
        # History must exist on both sides of the segment.
        self.assertEqual(
            error_of(engine, "retire_begin", job=1, start=1, end=3),
            "retire_outside")
        # The end must have left the exact window.
        self.assertEqual(
            error_of(engine, "retire_begin", job=1, start=7, end=10),
            "retire_outside")
        # Not yet double-confirmed (audit and archive both stop at 8).
        self.assertEqual(
            error_of(engine, "retire_begin", job=1, start=8, end=8),
            "retire_outside")

    def test_segment_ending_at_last_expired_id_is_outside(self):
        # Even when the confirmation watermark runs ahead of the expiry point,
        # an expired id must still exist after the segment's end.
        engine = self.engine()
        self.fill(engine, 12)  # 8 expired, both consumers confirm through 8
        for identifier in (13, 14):
            call(engine, "sample", value=identifier)
        for consumer in ("archive", "audit"):
            call(engine, "claim", consumer=consumer, limit=6)
            call(engine, "ack", consumer=consumer, end=14)
        self.assertEqual(engine.histogram.expired, 10)
        confirmed = min(each["conf"] for each in engine.consumers.values())
        self.assertGreaterEqual(confirmed, 14)
        # id 10 is the last expired id, so nothing expired follows it.
        self.assertEqual(
            error_of(engine, "retire_begin", job=1, start=9, end=10),
            "retire_outside")
        # Ending one earlier leaves id 10 as the required trailing history.
        self.assertEqual(
            call(engine, "retire_begin", job=1, start=2, end=9)["cutoff"],
            10)

    def test_invalid_retire_fields(self):
        engine = self.engine()
        self.fill(engine, 12)
        for bad in (dict(), dict(job=0, start=3, end=5),
                    dict(job="1", start=3, end=5),
                    dict(job=1, start=0, end=5),
                    dict(job=1, start=6, end=5),
                    dict(job=1, start=3, end=5, stray=1),
                    dict(job=2 ** 63, start=3, end=5)):
            self.assertEqual(
                error_of(engine, "retire_begin", **bad), "invalid_retire", bad)
        # The 32768-entry span cap is a field rule judged on its own.
        fresh = PersistentEngine(os.path.join(self.root, "fresh"),
                                 [10, 20], 4)
        # A span of 32769 entries is malformed even with no history at all.
        self.assertEqual(
            error_of(fresh, "retire_begin", job=1, start=100, end=32868),
            "invalid_retire")
        # A span of exactly 32768 is well-formed and then fails the window.
        self.assertEqual(
            error_of(fresh, "retire_begin", job=1, start=100, end=32867),
            "retire_outside")
        fresh.close()

    def test_inflight_resend_conflict_busy_and_gates(self):
        engine = self.engine()
        self.fill(engine, 12)
        begun = call(engine, "retire_begin", job=7, start=3, end=5)
        self.assertEqual(begun, {"job": 7, "cutoff": 8})
        # Same job and interval replays the original admission.
        self.assertEqual(call(engine, "retire_begin", job=7, start=3, end=5),
                         begun)
        # Same job, different interval conflicts.
        self.assertEqual(
            error_of(engine, "retire_begin", job=7, start=3, end=6),
            "retire_conflict")
        # Any other job is busy.
        self.assertEqual(
            error_of(engine, "retire_begin", job=8, start=3, end=5),
            "retire_busy")
        # Layout work is refused while the retirement runs.
        self.assertEqual(
            error_of(engine, "replace", expected_version=1, edges=[10]),
            "retire_busy")
        self.assertEqual(
            error_of(engine, "repair_begin", expected_version=1, edges=[10]),
            "retire_busy")
        # Sampling, reads and both delivery consumers keep working.
        before = call(engine, "snapshot")
        self.assertEqual(call(engine, "sample", value=13), {"version": 1})
        self.assertEqual(
            call(engine, "claim", consumer="archive", limit=4)["end"], 12)
        self.assertEqual(
            call(engine, "claim", consumer="audit", limit=4)["end"], 12)
        self.assertNotEqual(call(engine, "snapshot"), before)

    def test_feed_offsets_and_invalid_fields_do_not_advance(self):
        engine = self.engine()
        self.fill(engine, 12)
        call(engine, "retire_begin", job=7, start=3, end=5)
        self.assertEqual(
            error_of(engine, "retire_feed", job=8, start=1, values=[1]),
            "retire_stale")
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=2, values=[2]),
            "retire_offset")
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=1, values=[]),
            "invalid_retire")
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=1,
                     values=[1] * 65),
            "invalid_retire")
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=1, values=[True]),
            "invalid_retire")
        # A batch crossing the cutoff is refused.
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=8, values=[8, 9]),
            "retire_offset")
        self.assertEqual(
            call(engine, "retire_feed", job=7, start=1, values=[1, 2]),
            {"next": 3})
        # Replaying the covered positions fails without advancing.
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=1, values=[1]),
            "retire_offset")
        self.assertEqual(
            call(engine, "retire_feed", job=7, start=3, values=[3, 4, 5, 6, 7, 8]),
            {"next": 9})

    def test_cancel_ends_job_and_leaves_snapshot_untouched(self):
        engine = self.engine()
        self.fill(engine, 12)
        before = call(engine, "snapshot")
        call(engine, "retire_begin", job=7, start=3, end=5)
        call(engine, "retire_feed", job=7, start=1, values=[1, 2])
        self.assertEqual(call(engine, "retire_cancel", job=7),
                         {"cancelled": True})
        self.assertEqual(call(engine, "snapshot"), before)
        self.assertEqual(
            error_of(engine, "retire_cancel", job=7), "retire_stale")
        self.assertEqual(
            error_of(engine, "retire_finish", job=7), "retire_stale")
        # A cancelled retirement frees the one-shot slot.
        self.assertEqual(
            call(engine, "retire_begin", job=8, start=3, end=5)["cutoff"], 8)

    def test_incomplete_is_resumable_and_mismatch_ends_the_job(self):
        engine = self.engine()
        self.fill(engine, 12)
        call(engine, "retire_begin", job=7, start=3, end=5)
        call(engine, "retire_feed", job=7, start=1, values=list(range(1, 5)))
        self.assertEqual(
            error_of(engine, "retire_finish", job=7), "retire_incomplete")
        # The job stays open and the remaining values can still be supplied.
        call(engine, "retire_feed", job=7, start=5,
             values=[5, 6, 7, 8])
        before = call(engine, "snapshot")
        self.assertEqual(
            call(engine, "retire_finish", job=7),
            {"job": 7, "start": 3, "end": 5})
        self.assertNotEqual(call(engine, "snapshot"), before)

        # A wrong value anywhere in the archive ends the job even when the
        # retired segment's own bucket totals would still line up.
        other_dir = os.path.join(self.root, "state-other")
        other = PersistentEngine(other_dir, [10, 20], 4)
        for identifier in range(1, 13):
            call(other, "sample", value=identifier)
        for consumer in ("archive", "audit"):
            call(other, "claim", consumer=consumer, limit=8)
            call(other, "ack", consumer=consumer, end=8)
        other_before = call(other, "snapshot")
        call(other, "retire_begin", job=9, start=3, end=5)
        wrong = [1, 2, 999, 4, 5, 6, 7, 8]
        call(other, "retire_feed", job=9, start=1, values=wrong)
        self.assertEqual(
            error_of(other, "retire_finish", job=9), "history_mismatch")
        self.assertEqual(call(other, "snapshot"), other_before)
        self.assertEqual(
            error_of(other, "retire_cancel", job=9), "retire_stale")
        # The failed job does not consume the single successful retirement.
        self.assertNotIn(
            "error", call(other, "retire_begin", job=10, start=3, end=5))
        other.close()
        engine.close()

    def test_successful_retire_persists_and_repays_receipts(self):
        engine = self.engine()
        archive = {i: i for i in range(1, 13)}
        self.fill(engine, 12)
        before = call(engine, "snapshot")
        call(engine, "retire_begin", job=7, start=3, end=5)
        self.feed_retire(engine, 7, 8, archive)
        receipt = call(engine, "retire_finish", job=7)
        self.assertEqual(receipt, {"job": 7, "start": 3, "end": 5})
        # The segment (ids 3,4,5 -> all bucket 0) is gone; version unchanged.
        after = call(engine, "snapshot")
        self.assertEqual(after["version"], before["version"])
        self.assertEqual(after["edges"], before["edges"])
        self.assertEqual(after["counts"],
                         [before["counts"][0] - 3] + before["counts"][1:])
        # Idempotent receipts and the one-shot completion rules.
        self.assertEqual(call(engine, "retire_finish", job=7), receipt)
        self.assertEqual(
            call(engine, "retire_begin", job=7, start=3, end=5),
            {"job": 7, "cutoff": 8})
        self.assertEqual(
            error_of(engine, "retire_begin", job=7, start=3, end=6),
            "retire_conflict")
        self.assertEqual(
            error_of(engine, "retire_begin", job=8, start=2, end=2),
            "retire_done")
        # Feed and cancel against the completed job are stale.
        self.assertEqual(
            error_of(engine, "retire_feed", job=7, start=1, values=[1]),
            "retire_stale")
        self.assertEqual(
            error_of(engine, "retire_cancel", job=7), "retire_stale")
        # A finish for an unknown job after completion is stale too.
        self.assertEqual(
            error_of(engine, "retire_finish", job=8), "retire_stale")
        self.assert_budget(engine)
        engine.close()

        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), after)
        self.assertEqual(reopened.histogram.retire_done,
                         {"job": 7, "start": 3, "end": 5, "cutoff": 8})
        self.assertEqual(
            call(reopened, "retire_begin", job=7, start=3, end=5),
            {"job": 7, "cutoff": 8})
        self.assertEqual(
            error_of(reopened, "retire_begin", job=8, start=2, end=2),
            "retire_done")
        reopened.close()

    def test_segment_spanning_several_buckets_is_deducted_per_bucket(self):
        engine = self.engine(edges=[10, 20], retain=2)
        # Values chosen so the expired ids 2..5 land in different buckets.
        sequence = [1, 5, 15, 25, 30, 6, 7, 8]   # ids 1..8
        for value in sequence:
            call(engine, "sample", value=value)
        for consumer in ("archive", "audit"):
            call(engine, "claim", consumer=consumer, limit=6)
            call(engine, "ack", consumer=consumer, end=6)
        self.assertEqual(engine.histogram.expired, 6)
        before = call(engine, "snapshot")
        # Retire ids 2..5, covering one value per old bucket.
        call(engine, "retire_begin", job=3, start=2, end=5)
        call(engine, "retire_feed", job=3, start=1, values=sequence[:6])
        receipt = call(engine, "retire_finish", job=3)
        self.assertEqual(receipt, {"job": 3, "start": 2, "end": 5})
        after = call(engine, "snapshot")
        segment = [5, 15, 25, 30]               # ids 2,3,4,5
        removed = [0, 0, 0]
        for value in segment:
            removed[bisect.bisect_right([10, 20], value)] += 1
        self.assertEqual(after["counts"],
                         [c - r for c, r in zip(before["counts"], removed)])
        # The surviving ids 1 and 6 (values 1 and 6) remain counted.
        self.assertEqual(sum(after["counts"]),
                         sum(before["counts"]) - 4)
        engine.close()

    def test_inflight_repair_blocks_retire_begin(self):
        engine = self.engine()
        self.fill(engine, 12)
        begun = call(engine, "repair_begin", expected_version=1, edges=[5, 20])
        self.assertNotIn("error", begun)
        try:
            self.assertEqual(
                error_of(engine, "retire_begin", job=1, start=3, end=5),
                "retire_busy")
            # Feed and finish on an unknown job are also stale.
            self.assertEqual(
                error_of(engine, "retire_feed", job=9, start=1, values=[1]),
                "retire_stale")
            self.assertEqual(
                error_of(engine, "retire_cancel", job=9), "retire_stale")
        finally:
            self.assertEqual(
                call(engine, "repair_cancel", repair=begun["repair"]),
                {"cancelled": True})
        # Once the repair is gone the retirement is admissible.
        self.assertEqual(
            call(engine, "retire_begin", job=1, start=3, end=5)["cutoff"], 8)

    def test_inflight_retirement_is_abandoned_by_a_restart(self):
        engine = self.engine()
        self.fill(engine, 12)
        call(engine, "retire_begin", job=7, start=3, end=5)
        call(engine, "retire_feed", job=7, start=1, values=[1, 2])
        engine.close()

        reopened = self.reopen()
        self.assertIsNone(reopened.histogram.retire)
        self.assertIsNone(reopened.histogram.retire_done)
        self.assertEqual(
            error_of(reopened, "retire_feed", job=7, start=1, values=[1]),
            "retire_stale")
        # The unfinished replay is void and the job can be re-applied for.
        self.assertEqual(
            call(reopened, "retire_begin", job=7, start=3, end=5),
            {"job": 7, "cutoff": 8})

    def test_repair_after_retire_skips_the_cancelled_interval(self):
        engine = self.engine()
        archive = {i: i for i in range(1, 13)}
        self.fill(engine, 12)
        call(engine, "retire_begin", job=7, start=3, end=5)
        self.feed_retire(engine, 7, 8, archive)
        call(engine, "retire_finish", job=7)

        begun = call(engine, "repair_begin", expected_version=1,
                     edges=[5, 20])
        self.assertEqual(begun["skip"], [3, 5])
        # The cutoff is still the original last expired receipt number.
        self.assertEqual(begun["cutoff"], 8)
        repair = begun["repair"]
        # Touching a cancelled id or straddling the gap is an offset.
        self.assertEqual(
            error_of(engine, "repair_feed", repair=repair, start=3,
                     values=[3]),
            "offset")
        self.assertEqual(
            error_of(engine, "repair_feed", repair=repair, start=1,
                     values=[1, 2, 6]),
            "offset")
        self.feed_repair(engine, repair, 8, archive, skip=(3, 5))
        snapshot = call(engine, "repair_finish", repair=repair)
        survivors = [1, 2] + list(range(6, 13))
        counts = [0, 0, 0]
        for value in survivors:
            counts[0 if value <= 5 else (1 if value <= 20 else 2)] += 1
        self.assertEqual(snapshot["version"], 2)
        self.assertEqual(snapshot["counts"], counts)
        # New samples after the repair are counted normally.
        self.assertEqual(call(engine, "sample", value=99), {"version": 2})
        self.assertEqual(call(engine, "snapshot")["counts"][2], 1)

    def test_repair_history_mismatch_after_retire(self):
        engine = self.engine()
        archive = {i: i for i in range(1, 13)}
        self.fill(engine, 12)
        call(engine, "retire_begin", job=7, start=3, end=5)
        self.feed_retire(engine, 7, 8, archive)
        call(engine, "retire_finish", job=7)
        begun = call(engine, "repair_begin", expected_version=1,
                     edges=[5, 20])
        repair = begun["repair"]
        call(engine, "repair_feed", repair=repair, start=1, values=[1, 2])
        # id 8 is a surviving value; feed it wrongly.
        call(engine, "repair_feed", repair=repair, start=6,
             values=[6, 7, 99])
        self.assertEqual(
            error_of(engine, "repair_finish", repair=repair),
            "history_mismatch")
        self.assertIsNone(engine.histogram.repair)

    def test_retirement_mid_run_absorbs_later_expiries(self):
        # Values leave the exact window while the retirement is open: they
        # extend the surviving digest and must still validate.
        engine = self.engine(retain=2)
        archive = {}
        for identifier in range(1, 9):
            archive[identifier] = identifier
            call(engine, "sample", value=identifier)
        for consumer in ("archive", "audit"):
            call(engine, "claim", consumer=consumer, limit=6)
            call(engine, "ack", consumer=consumer, end=6)
        self.assertEqual(engine.histogram.expired, 6)
        call(engine, "retire_begin", job=3, start=2, end=3)
        # Two more samples push ids 7 and 8 out of the two-slot window.
        call(engine, "sample", value=9)
        call(engine, "sample", value=10)
        self.assertEqual(engine.histogram.retire.tail, [7, 8])
        call(engine, "retire_feed", job=3, start=1,
             values=[1, 2, 3, 4, 5, 6])
        receipt = call(engine, "retire_finish", job=3)
        self.assertEqual(receipt, {"job": 3, "start": 2, "end": 3})
        self.assertEqual(engine.histogram.expired, 6)  # 8 expired minus 2
        # The surviving digest still supports an exact repair.
        begun = call(engine, "repair_begin", expected_version=1, edges=[5])
        self.assertEqual(begun["skip"], [2, 3])
        self.assertEqual(begun["cutoff"], 8)
        call(engine, "repair_feed", repair=begun["repair"], start=1,
             values=[1])
        call(engine, "repair_feed", repair=begun["repair"], start=4,
             values=[4, 5, 6, 7, 8])
        self.assertEqual(
            call(engine, "repair_finish", repair=begun["repair"])["version"],
            2)


class GroupCommitRetireTests(RetireTests):
    """The same retirement contract exercised under group commit."""

    def engine(self, edges=(10, 20), retain=4):
        return PersistentEngine(self.dir, list(edges), retain,
                                group_commit=True)

    def reopen(self, edges=(999,), retain=999):
        return PersistentEngine(self.dir, list(edges), retain,
                                group_commit=True)

    def test_group_flush_publishes_retirement_to_the_durable_view(self):
        engine = self.engine()
        archive = {i: i for i in range(1, 13)}
        self.fill(engine, 12)
        before = call(engine, "snapshot")
        call(engine, "retire_begin", job=7, start=3, end=5)
        self.feed_retire(engine, 7, 8, archive)
        receipt = call(engine, "retire_finish", job=7)
        self.assertEqual(receipt, {"job": 7, "start": 3, "end": 5})
        # Reads come straight from the durable view and already reflect it.
        after = call(engine, "snapshot")
        self.assertEqual(after["counts"],
                         [before["counts"][0] - 3] + before["counts"][1:])
        engine.close()
        reopened = self.reopen()
        self.assertEqual(call(reopened, "snapshot"), after)
        self.assertEqual(reopened.histogram.retire_done["job"], 7)
        reopened.close()


if __name__ == "__main__":
    unittest.main()
