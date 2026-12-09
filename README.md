# Live histogram service

A local TCP service for integer telemetry. Each newline-delimited JSON request produces one response on the same connection. `sample` ingests a value, `snapshot` returns edge positions and exact counts, and `replace` takes new `edges` with the current `expected_version`. A value equal to an edge goes into the bucket on its right.

The service retains a bounded number of exact values and aggregates older samples. Replacement can merge populated historical intervals but rejects any edge that would divide one. Updates and snapshots are atomic across client connections. The process keeps its state in memory.

Python 3.11, standard library only. The demo uses synthetic integers and starts its own loopback server on an ephemeral port.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B histogram.py --port 7700 --retain 1024 --edges 10 20
```

The demo starts with counts `[1, 2, 1]`, rejects a split at 5, installs `[20, 22]`, and reports `[3, 1, 1]` after one further sample over the same connection.
