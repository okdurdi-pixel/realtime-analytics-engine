# Pulseboard

A columnar OLAP mini-engine: dictionary encoding, vectorised aggregation,
pre-aggregation rollups, and streaming ingestion with late events.

![Python](https://img.shields.io/badge/python-3.11%2B-3776AB)
![Tests](https://img.shields.io/badge/tests-19%20unittest-2ea44f)
![Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-lightgrey)
![License](https://img.shields.io/badge/license-MIT-blue)

## Why this exists

Product analytics questions — "revenue by country for pro users this
hour" — are trivial to ask and expensive to answer from a row store,
because every query drags every column of every row through memory.
Columnar engines (ClickHouse, Druid, DuckDB) answer them fast by storing
each column separately, encoding repeated dimension values as small
integer codes, pruning whole chunks with zone maps, and pre-aggregating
the queries dashboards ask repeatedly into rollups.

Pulseboard implements that core in dependency-free Python so the
mechanisms are readable and measurable. It is not a database: there is
no persistence, no SQL parser, and no distribution. What is real is the
storage layout, the scan, the planner, the rollup maintenance, and the
late-event policy — and a row-store baseline in the same repo so the
advantage is measured on identical queries, not asserted.

## Features

| Capability | What it does | Where |
|---|---|---|
| Dictionary encoding | Distinct dimension values stored once; dense int codes per row in packed arrays | `encoding.py` |
| Columnar segments | Dimensions `array('i')`, measures `array('d')`, timestamps `array('q')`; sealed at a size threshold | `engine.py` |
| Zone-map pruning | Segments whose time range cannot match are skipped without touching columns | `engine.py` |
| Vectorised-style scan | Bytearray mask built one referenced column at a time; dimension filters compare int codes | `engine.py` |
| Group-by aggregation | count / sum / avg / min / max, multi-dimension, optional time buckets | `engine.py` |
| Pre-aggregation rollups | `(bucket × dimensions)` cells maintained incrementally on ingest | `engine.py` |
| Query planner | Routes to a rollup only when the answer is provably identical; reports the path taken | `engine.py` |
| Streaming ingestion | Watermark + grace window; late events accepted in grace, dropped-and-counted beyond it | `engine.py` |
| Scan statistics | Segments scanned/pruned, rows matched, columns touched, bytes touched per query | `engine.py` |
| Row-store baseline | Same query surface over list-of-dicts for measured comparison | `engine.py` |

## Architecture

```mermaid
flowchart LR
    EV[Events] --> ING[Ingest: validate + lateness policy]
    ING --> ENC[Dictionary encode dimensions]
    ENC --> SEG[Open segment<br/>packed column arrays]
    SEG -->|seal at size| SEALED[Sealed segments<br/>+ zone maps]
    ING --> ROLL[Rollup cells<br/>bucket x dimensions]
    Q[Query] --> PLAN{Planner}
    PLAN -->|covered exactly| ROLL
    PLAN -->|otherwise| SCAN[Mask scan over<br/>referenced columns]
    SEALED --> SCAN
    SEG --> SCAN
    SCAN --> OUT[Grouped rows + ScanStats]
    ROLL --> OUT
```

### Query flow

```mermaid
sequenceDiagram
    participant C as Caller
    participant P as Planner
    participant R as Rollup
    participant S as Segments
    C->>P: query(group_by, aggregates, filters, bucket)
    alt rollup covers query exactly
        P->>R: aggregate pre-built cells
        R-->>C: rows, stats.path = "rollup"
    else
        P->>S: prune by zone map, mask-scan referenced columns
        S-->>C: rows, stats.path = "raw", bytes_touched
    end
    Note over C,S: late event in grace updates segment + rollup cell;<br/>beyond grace it is dropped and counted
```

## Quickstart

No installs, no API keys. Python 3.11+ standard library only.

```bash
make test    # 19 unittest cases, incl. brute-force oracle property tests
make demo    # ingest 60k synthetic events, query, compare, late events
make bench   # columnar vs row store vs rollup at 50k / 200k rows
```

Or open `web/index.html` for the query console: same logic in
JavaScript, with scan statistics for both stores side by side.

## Using the engine

```python
from pulseboard import ColumnarEngine, Filter, Rollup

engine = ColumnarEngine(
    dimensions=["country", "plan", "event_type"],
    measures=["revenue", "latency_ms"],
    segment_size=8192,
    allowed_lateness_seconds=600,
    rollups=[Rollup(3600, ["country", "plan"], ["revenue", "latency_ms"])],
)

engine.ingest({"ts": 1_700_000_000, "country": "IN", "plan": "pro",
               "event_type": "purchase", "revenue": 49.0, "latency_ms": 82.0})

result = engine.query(
    group_by=["country"],
    aggregates=[("revenue", "sum"), ("revenue", "avg"), ("count", "count")],
    filters=[Filter("plan", "==", "pro")],
)
print(result.rows)          # [{'country': 'IN', 'revenue_sum': 49.0, ...}]
print(result.stats.as_dict())  # path, segments pruned, bytes touched, ...
```

## Demo output (real run, synthetic data)

`python3 demo.py` on this machine, 60,000 seeded synthetic events:

```text
== storage ==
  rows: 60000
  segments: 8
  column_bytes: 2400000
  dictionary_bytes: 195
  cardinalities: {'country': 5, 'plan': 4, 'event_type': 4, 'device': 3}
  rollup_cells: [680]

== query: revenue by country (plan=pro) ==
  IN: sum=177228.63 avg=59.94 n=2957
  JP: sum=182024.12 avg=59.70 n=3049
  US: sum=181812.78 avg=60.10 n=3025
  BR: sum=177189.64 avg=59.30 n=2988
  DE: sum=184226.10 avg=60.46 n=3047
  columnar: 41.65 ms, 960,000 bytes touched, cols=['country', 'plan', 'revenue']
  row store: 140.27 ms, 2,479,731 bytes touched, cols=[all 7 columns]

== rollup path: hourly revenue by plan ==
  path=rollup cells_scanned=680 elapsed=3.03 ms

== late events ==
  in-grace late event accepted: True
  beyond-grace late event accepted: False
  late_accepted=1 late_dropped=1
```

## Benchmarks (local, labelled)

`python3 benchmarks/bench.py`, median of 5 runs, this machine, synthetic
seeded events. Python-loop scan — the transferable number is bytes
touched and columns skipped, not the absolute milliseconds.

| Rows | Ingest | Columnar raw | Row store | Rollup (hourly) |
|---|---|---|---|---|
| 50,000 | ~149k events/s | 30.0 ms, 800,000 B touched | 117.0 ms, 2,066,947 B | 2.2 ms, 560 cells |
| 200,000 | ~143k events/s | 122.8 ms, 3,200,000 B touched | 463.0 ms, 8,266,494 B | 8.9 ms, 2,240 cells |

Reading 3 of 7 columns touches ~2.6x fewer bytes than the row payload;
the rollup answers from hundreds of cells instead of scanning rows.
Rerun the benchmark before quoting any of these numbers elsewhere.

## Design tradeoffs

- **Packed arrays over lists.** `array('i')` codes cost 4 bytes vs ~28
  for a Python int object, which makes storage accounting honest. The
  cost is slower element access in CPython; the benchmarks include it.
- **Dictionary encoding only for declared dimensions.** Measures are
  high-cardinality and need arithmetic, so they stay doubles. A
  mis-declared high-cardinality "dimension" would grow its dictionary
  unbounded — `storage_stats()["cardinalities"]` makes that visible.
- **Rollups maintained on ingest.** Write amplification per rollup, in
  exchange for explicit late-event handling: in-grace late events update
  historical cells in place instead of needing a restatement job.
- **Planner refuses inexact rollup answers.** Measure filters,
  non-equality dimension filters, unaligned time bounds and
  non-multiple buckets fall back to raw scan. Approximately-right
  analytics is how dashboards lose trust.
- **Counted drops.** Beyond-grace events are dropped *and counted*.
  Silently accepting them corrupts rollups; silently dropping them
  makes debugging impossible.

See `docs/DECISIONS.md` for the full reasoning and
`docs/ARCHITECTURE.md` for invariants.

## Honest production mapping

| Here | Production equivalent |
|---|---|
| Packed column arrays in memory | ClickHouse MergeTree parts / Druid segments on disk with compression (LZ4/ZSTD, delta, Gorilla) |
| Dictionary encoding | ClickHouse `LowCardinality`, Druid dictionary-encoded dimensions |
| Zone-map pruning | Min/max indexes, sparse primary index, partition pruning |
| Mask scan in Python loops | SIMD vectorised execution over batches (the bytes-touched logic is the same) |
| Incremental rollups | Materialised views / Druid rollup at ingestion, with compaction |
| Watermark + grace + counted drops | Kafka Streams / Flink watermarking, late-data side outputs |
| Single process, no persistence | Sharding, replication, tiered storage, query federation |

What this repo does **not** do: persistence, SQL, joins, compression
codecs, approximate aggregates (HyperLogLog / t-digest), or distribution.
Those are layers on top of this core, and claiming otherwise would be
dishonest.

## Security notes

- Events are validated against the schema at ingest; malformed events
  raise instead of partially landing.
- Filter operators and aggregate functions are allow-listed; there is no
  string-interpolated query language to inject into.
- Cardinality is the main resource risk: a hostile or buggy producer
  sending unique dimension values grows dictionaries without bound.
  Production systems cap cardinality or sample; here it is surfaced in
  storage stats, and the schema author owns the choice.
- No network surface, no credentials, no dependencies to audit beyond
  the Python standard library.

## Testing

```bash
make test
```

19 tests, including:

- Aggregation vs an independent brute-force oracle (plain dict loops, no
  shared code) across group-by, filters, time buckets and ranges.
- A 30-trial property test with randomised group-bys, aggregates and
  filters, each checked against the oracle.
- Rollup answers asserted equal to oracle answers; planner fallbacks for
  measure filters; late events updating rollup cells.
- Segment pruning, referenced-columns-only accounting, and
  columnar-vs-row bytes-touched comparison.
- Encoding edge cases and malformed-event rejection.

## Roadmap

- Compression codecs: delta encoding for timestamps, RLE for sorted
  dimension codes, bit-packing for low-cardinality codes.
- Segment persistence (memory-mapped files) and merge/compaction of
  sealed segments.
- Approximate aggregates: HyperLogLog distinct count, t-digest
  percentiles, labelled as approximate in results.
- A small SQL-ish query front end compiling to the existing planner.
- Parallel segment scans with a worker pool.

## Interview Q&A

**Why does columnar storage help analytics but hurt point lookups?**
Analytics reads few columns over many rows, so storing columns together
means reading only what the query references and compressing repeated
values well. A point lookup needs one whole row; in a column store that
means touching every column file and reassembling, which is why OLTP
systems stay row-oriented.

**When does dictionary encoding stop paying off?**
When cardinality approaches row count. The dictionary itself becomes as
large as the data, codes widen, and you pay encoding cost for no
compression or comparison win. That is why it is applied to declared
low-cardinality dimensions here, and why real systems fall back to plain
encoding past a cardinality threshold.

**How do you keep rollups correct with late data?**
Define a watermark and a grace window. Inside grace, late events update
both raw segments and the historical rollup cell, so the two never
diverge. Beyond grace, drop and count — and make the count visible,
because a rising drop rate is a producer bug, not an engine detail.

**Why refuse to serve some queries from a rollup?**
A rollup has already thrown information away. A measure filter
(`revenue > 90`) or an unaligned time bound cannot be answered exactly
from hourly cells. Serving an approximation silently is worse than a
slower exact answer, so the planner only routes queries it can prove
equivalent, and reports which path it took.

**What would break first at 100x the data?**
Memory: everything is in-process packed arrays. Next, single-threaded
scan throughput, then dictionary growth if a dimension's cardinality was
underestimated. The production answers are disk-backed segments with
compression, parallel scans, and cardinality caps — in that order.

## Repository layout

```text
src/pulseboard/   encoding.py, engine.py (segments, planner, rollups, row store)
tests/            oracle + property + edge-case tests
web/index.html    query console with scan-stat comparison (vanilla JS)
demo.py           end-to-end demo on synthetic events
benchmarks/       columnar vs row vs rollup, labelled local numbers
docs/             ARCHITECTURE.md, DECISIONS.md
```

## License

MIT — see `LICENSE`. Copyright (c) 2026 Om Durdi.
