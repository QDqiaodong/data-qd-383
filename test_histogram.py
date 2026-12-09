import bisect
import unittest
from concurrent.futures import ThreadPoolExecutor

from demo import client, running
from histogram import Histogram


def call(instance, op, **fields):
    try:
        return instance.apply({"op": op, **fields})
    except ValueError as error:
        return {"error": str(error)}


def histogram(edges, retain, values):
    instance = Histogram(list(edges), retain)
    for value in values:
        assert "error" not in call(instance, "sample", value=value)
    return instance


def begin(instance, edges):
    answer = call(instance, "repair_begin", expected_version=instance.version, edges=list(edges))
    assert "error" not in answer, answer
    return answer


def replay(instance, repair, values):
    position = 0
    while position < len(values):
        chunk = values[position:position + 64]
        answer = call(instance, "repair_feed", repair=repair,
                      start=position + 1, values=chunk)
        assert answer["next"] == position + len(chunk) + 1, answer
        position += len(chunk)


class HistogramTests(unittest.TestCase):
    def test_invalid_and_valid_replacement_keep_connection(self):
        with running() as address, client(address) as send:
            for value in (3, 10, 12, 21):
                send("sample", value=value)
            before = send("snapshot")
            self.assertEqual(before["counts"], [1, 2, 1])
            self.assertIn("error", send("replace", expected_version=1, edges=[5, 20]))
            self.assertEqual(send("snapshot"), before)
            after = send("replace", expected_version=1, edges=[20, 22])
            self.assertEqual(after, {"counts": [3, 1, 0], "edges": [20, 22], "version": 2})
            self.assertIn("error", send("replace", expected_version=1, edges=[]))
            self.assertEqual(send("snapshot"), after)

    def test_parallel_samples_and_replacement_preserve_total(self):
        with running() as address, client(address) as send, ThreadPoolExecutor() as pool:
            def submit(value):
                with client(address) as add:
                    for _ in range(20):
                        add("sample", value=value)
            writers = [pool.submit(submit, value) for value in (2, 10, 20, 25)]
            self.assertEqual(send("replace", expected_version=1, edges=[20])["version"], 2)
            for writer in writers:
                writer.result(timeout=5)
            self.assertEqual(send("snapshot")["counts"], [40, 40])

    def test_empty_retired_bucket_can_be_split(self):
        with running(retain=0) as address, client(address) as send:
            send("sample", value=3)
            self.assertEqual(send("replace", expected_version=1, edges=[10, 15, 20])["counts"], [1, 0, 0, 0])

    def test_bad_request_keeps_service_available(self):
        with running() as address, client(address) as send:
            self.assertIn("error", send("sample", value=True))
            self.assertEqual(send("snapshot")["counts"], [0, 0, 0])

    def test_repair_over_connection_splits_retired_bucket(self):
        with running(retain=0, edges=[10, 20, 23]) as address, client(address) as send:
            for value in (1, 2, 3, 22):
                send("sample", value=value)
            before = send("snapshot")
            self.assertEqual(send("replace", expected_version=1, edges=[5, 20, 23]),
                             {"error": "layout splits a retired bucket"})
            begun = send("repair_begin", expected_version=before["version"], edges=[5, 20, 23])
            self.assertEqual(begun, {"repair": 1, "cutoff": 4})
            self.assertEqual(send("repair_feed", repair=1, start=1, values=[1, 2])["next"], 3)
            self.assertEqual(send("repair_feed", repair=1, start=3, values=[3])["next"], 4)
            self.assertEqual(send("snapshot"), before)
            self.assertEqual(send("repair_finish", repair=1)["error"], "incomplete")
            self.assertEqual(send("repair_feed", repair=1, start=4, values=[22])["next"], 5)
            after = send("repair_finish", repair=1)
            self.assertEqual(after, {"edges": [5, 20, 23], "counts": [3, 0, 1, 0], "version": 2})

    # -- archive-backed repair ------------------------------------------

    def test_repair_splits_retired_bucket_exactly(self):
        history = list(range(300))
        instance = histogram([10, 20, 23], 2, history + [10, 15])
        self.assertEqual(
            call(instance, "replace", expected_version=1, edges=[5, 20, 23])["error"],
            "layout splits a retired bucket")
        started = begin(instance, [5, 20, 23])
        self.assertEqual(started, {"repair": 1, "cutoff": 300})
        replay(instance, started["repair"], history)
        done = call(instance, "repair_finish", repair=1)
        self.assertEqual(done, {"edges": (5, 20, 23), "counts": [5, 17, 3, 277], "version": 2})
        self.assertEqual(instance.next_repair, 2)

    def test_feed_offsets_and_invalid_replay(self):
        instance = histogram([10, 20], 0, list(range(1, 200)))
        started = begin(instance, [10, 20])
        repair = started["repair"]
        self.assertEqual(started["cutoff"], 199)
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=2, values=[1])["error"], "offset")
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=1, values=[1] * 65)["error"], "invalid_replay")
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=1, values=[True])["error"], "invalid_replay")
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=1, values=list(range(1, 65)))["next"], 65)
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=65, values=[2])["next"], 66)
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=67, values=[3])["error"], "offset")
        self.assertEqual(call(instance, "repair_feed", repair=repair,
                              start=200, values=[3])["error"], "offset")
        self.assertEqual(call(instance, "repair_finish", repair=repair)["error"], "incomplete")

    def test_history_mismatch_keeps_old_layout_but_ends_repair(self):
        instance = histogram([10, 20], 0, [3])
        before = call(instance, "snapshot")
        started = begin(instance, [10, 20])
        replay(instance, started["repair"], [7])
        answer = call(instance, "repair_finish", repair=started["repair"])
        self.assertEqual(answer, {"error": "history_mismatch"})
        self.assertEqual(call(instance, "snapshot"), before)
        self.assertEqual(call(instance, "repair_cancel", repair=started["repair"]),
                         {"error": "stale_repair"})

    def test_repair_busy_cancel_and_stale_ids(self):
        instance = histogram([10, 20], 0, [])
        first = begin(instance, [10, 20])
        self.assertEqual(call(instance, "repair_begin", expected_version=1,
                              edges=[10])["error"], "repair_busy")
        self.assertEqual(call(instance, "repair_cancel", repair=first["repair"]),
                         {"cancelled": True})
        self.assertEqual(call(instance, "repair_cancel", repair=first["repair"])["error"],
                         "stale_repair")
        second = begin(instance, [10, 20])
        self.assertEqual(second["repair"], 2)
        self.assertEqual(call(instance, "repair_feed", repair=1, start=1,
                              values=[0])["error"], "stale_repair")
        self.assertEqual(call(instance, "repair_finish", repair=True)["error"], "stale_repair")

    def test_budget_expiry_and_ordinary_replace_invalidate_repair(self):
        instance = histogram([10, 20], 1, list(range(5)))
        repair = begin(instance, [10, 20])["repair"]
        for value in range(4096):
            assert "error" not in call(instance, "sample", value=value)
        self.assertEqual(call(instance, "repair_finish", repair=repair)["error"], "incomplete")
        self.assertEqual(call(instance, "repair_cancel", repair=repair), {"cancelled": True})

        repair = begin(instance, [10, 20])["repair"]
        for value in range(4097):
            assert "error" not in call(instance, "sample", value=value)
        self.assertEqual(call(instance, "repair_cancel", repair=repair)["error"], "stale_repair")

        repair = begin(instance, [10, 20])["repair"]
        self.assertEqual(call(instance, "replace", expected_version=1, edges=[10, 20])["version"], 2)
        self.assertEqual(call(instance, "repair_cancel", repair=repair)["error"], "stale_repair")

    def test_repair_returns_every_sample_including_late_ones(self):
        history = list(range(200))
        instance = histogram([10, 20], 3, history + [10, 11, 12])
        started = begin(instance, [5, 20])
        late = list(range(5))
        for value in late:
            call(instance, "sample", value=value)
        replay(instance, started["repair"], history)
        done = call(instance, "repair_finish", repair=started["repair"])
        expected = history + late + [10, 11, 12]
        counts = [0, 0, 0]
        for value in expected:
            counts[bisect.bisect_right([5, 20], value)] += 1
        self.assertEqual(done["counts"], counts)

    def test_numbered_sampling_and_replay(self):
        instance = histogram([10, 20], 2, [])
        sample = lambda value, producer, seq, version: call(
            instance, "sample", value=value, producer=producer,
            seq=seq, expected_version=version)
        self.assertEqual(sample(7, 1, 1, 1), {"version": 1})
        self.assertEqual(sample(7, 1, 1, 1), {"version": 1})
        self.assertEqual(call(instance, "snapshot")["counts"], [1, 0, 0])
        self.assertEqual(sample(8, 1, 1, 1)["error"], "sample_conflict")
        self.assertEqual(sample(7, 1, 3, 1)["error"], "sample_order")
        self.assertEqual(sample(7, 2, 2, 1)["error"], "sample_order")
        self.assertEqual(sample(7, 1, 2, 2)["error"], "stale layout version")
        self.assertEqual(call(instance, "snapshot")["counts"], [1, 0, 0])
        self.assertEqual(sample(7, 1, 2, 1), {"version": 1})
        self.assertEqual(sample(7, 1, 2, 1), {"version": 1})
        for bad in ({"producer": 0}, {"producer": 33}, {"seq": 0},
                    {"expected_version": 0}, {"seq": "1"}):
            request = {"value": 7, "producer": 1, "seq": 3, "expected_version": 1, **bad}
            self.assertEqual(call(instance, "sample", **request)["error"],
                             "invalid_sample", bad)

    def test_numbered_sample_does_not_consume_repair_budget(self):
        instance = histogram([10, 20], 1, [])
        repair = begin(instance, [10, 20])["repair"]
        for _ in range(5000):
            self.assertEqual(
                call(instance, "sample", value=0, producer=1, seq=1, expected_version=1),
                {"version": 1})
        self.assertEqual(call(instance, "repair_cancel", repair=repair), {"cancelled": True})
