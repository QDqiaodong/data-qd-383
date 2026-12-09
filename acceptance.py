"""Acceptance scenario: exact archive-backed rebucketing of retired samples.

The service keeps only a digest of samples that left the exact retention
window.  The archive emitted by the sampler lets an operator replay those
originals and re-bucket them exactly, including across an edge that used to
split a retired bucket.
"""

import bisect
import time
import tracemalloc

from demo import client, running

HISTORY = 131072
BEFORE = [10, 15]          # Two recent values, both in the second old bucket.
FILLERS = 4094             # Includes the sample sent while replay was paused.
DURING_MARKED = 22
DURING_PLAIN = 20


def counts(values, edges):
    result = [0] * (len(edges) + 1)
    for value in values:
        result[bisect.bisect_right(edges, value)] += 1
    return result


def feed(send, repair, first, last):
    """Replay archive positions ``first``..``last`` (1-based) in 64-value frames."""
    start = first
    while start <= last:
        stop = min(start + 63, last)
        answer = send("repair_feed", repair=repair, start=start,
                      values=[index % 5 for index in range(start, stop + 1)])
        assert "error" not in answer, answer
        assert answer["next"] == stop + 1, answer
        start = stop + 1


def main():
    tracemalloc.start()
    base = tracemalloc.get_traced_memory()[0]
    with running(retain=2, edges=[10, 20, 23]) as address, \
            client(address) as writer, client(address) as reader:
        started = time.perf_counter()
        for index in range(1, HISTORY + 1):
            assert writer("sample", value=index % 5) == {"version": 1}
        for value in BEFORE:
            assert "error" not in writer("sample", value=value)
        print("history ingest", round(time.perf_counter() - started, 2), "s")

        old = reader("snapshot")
        print("old", old)
        # All 131072 oldest values are below 5; the window holds 10 and 15.
        assert old["counts"] == [HISTORY, 2, 0, 0], old
        assert reader("replace", expected_version=old["version"], edges=[5, 20, 23]) == {
            "error": "layout splits a retired bucket"}

        begun = reader("repair_begin", expected_version=old["version"], edges=[5, 20, 23])
        print("begin", begun)
        assert begun["cutoff"] == HISTORY, begun
        repair = begun["repair"]
        assert type(repair) is int and repair > 0
        assert reader("repair_begin", expected_version=old["version"], edges=[5, 20, 23]) == {
            "error": "repair_busy"}

        # Established connections still answer while the replay has not started.
        assert reader("snapshot") == old
        assert writer("sample", value=0) == {"version": 1}

        # 4096 samples during the repair; its last two are numbered 22 and plain 20.
        for _ in range(FILLERS - 1):
            assert writer("sample", value=0) == {"version": 1}
        assert writer("sample", value=DURING_MARKED, producer=1, seq=1,
                      expected_version=old["version"]) == {"version": 1}
        assert writer("sample", value=DURING_PLAIN) == {"version": 1}

        # An unfinished replay keeps the old layout and can be continued.
        assert reader("repair_finish", repair=repair) == {"error": "incomplete"}
        assert reader("repair_feed", repair=repair, start=2, values=[0]) == {
            "error": "offset"}
        assert reader("repair_feed", repair=repair, start=HISTORY + 1, values=[0]) == {
            "error": "offset"}
        assert reader("repair_feed", repair=repair, start=HISTORY + 1, values=[]) == {
            "error": "invalid_replay"}
        check = reader("snapshot")
        assert check["edges"] == old["edges"] and check["version"] == old["version"], check
        # Only the two newest values stay exact; the rest has retired.
        assert check["counts"] == [HISTORY + FILLERS, 2, 2, 0], check

        feed(reader, repair, 1, HISTORY)
        assert reader("repair_feed", repair=repair, start=HISTORY + 1, values=[0]) == {
            "error": "offset"}
        completed = reader("repair_finish", repair=repair)
        print("finish", completed)
        assert completed["version"] == 2, completed
        assert completed["edges"] == [5, 20, 23], completed
        assert completed["counts"] == [HISTORY + FILLERS, 2, 2, 0], completed
        new = completed

        # The original sampling connection's last receipt is replayed without
        # new work, even though the layout has since changed.
        assert writer("sample", value=DURING_MARKED, producer=1, seq=1,
                      expected_version=old["version"]) == {"version": 1}
        assert reader("snapshot") == new

        # The next number against the old version is refused and not consumed.
        assert writer("sample", value=DURING_MARKED, producer=1, seq=2,
                      expected_version=old["version"]) == {"error": "stale layout version"}
        assert writer("sample", value=DURING_MARKED, producer=1, seq=1,
                      expected_version=new["version"]) == {"error": "sample_conflict"}

        # Before the next number is accepted, an ordinary replace may split
        # the two recent values with a new edge at 22.
        split = reader("replace", expected_version=new["version"], edges=[5, 20, 22])
        assert split["counts"] == [HISTORY + FILLERS, 2, 1, 1], split
        assert writer("sample", value=DURING_MARKED, producer=1, seq=2,
                      expected_version=split["version"]) == {"version": 3}
        final = reader("snapshot")
        assert final["counts"] == [HISTORY + FILLERS, 2, 1, 2], final
        print("split", split, "final", final)

    peak = tracemalloc.get_traced_memory()[1]
    print("service heap delta", peak - base, "bytes")
    assert peak - base <= 512 * 1024, peak - base

    # Tamper check: one <5 original becomes 7.  Under the initial layout both
    # sit in the same bucket, so the old bucket counts are unchanged; only the
    # recorded values reveal the forgery.
    with running(retain=0, edges=[10, 20]) as address, client(address) as send:
        assert send("sample", value=3) == {"version": 1}
        before = send("snapshot")
        started = send("repair_begin", expected_version=1, edges=[10, 20])
        assert "error" not in started, started
        assert send("repair_feed", repair=started["repair"], start=1, values=[7]) == {
            "next": 2}
        assert send("repair_finish", repair=started["repair"]) == {
            "error": "history_mismatch"}
        assert send("snapshot") == before
        assert send("repair_cancel", repair=started["repair"]) == {"error": "stale_repair"}
        print("tamper rejected, old snapshot unchanged")


if __name__ == "__main__":
    main()
