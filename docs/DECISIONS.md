# Design decisions

## 1. Packed `array` columns instead of lists of Python objects

A list of Python ints costs ~28 bytes per code plus pointer overhead;
`array('i')` costs 4. Measures in `array('d')` and timestamps in
`array('q')` keep the storage story honest: `storage_stats()` reports
real packed bytes, and the columnar-vs-row bytes-touched comparison is
grounded in the actual layout. The tradeoff is slower element access
than a list in CPython, which the benchmark numbers include.

## 2. Dictionary encoding only for dimensions

Dimensions are low-cardinality by schema declaration, so encoding wins
twice: storage, and int comparisons in filters/group-by. Measures stay
as doubles because they are high-cardinality and arithmetic needs the
values. If a "dimension" turned out high-cardinality (user IDs), the
dictionary would grow unbounded — production systems cap cardinality or
fall back to plain encoding; here the schema author owns that choice and
`cardinalities` in storage stats makes it visible.

## 3. Mask-then-aggregate instead of row-at-a-time predicates

Filters run one column at a time into a bytearray mask, then aggregation
touches only matched rows and only referenced measure columns. This
mirrors vectorised execution in real OLAP engines (batch-at-a-time,
late materialisation) at Python scale. It is not SIMD and does not
pretend to be; the win measured here is bytes touched and columns
skipped, which is the part that transfers.

## 4. Rollups maintained on ingest, not built by a batch job

Incremental rollup updates make late-event handling explicit: an
in-grace late event updates its historical cell in place. A batch-built
rollup would need a restatement policy anyway. The cost is write
amplification per rollup, which is why rollups are opt-in and few.

## 5. Planner refuses rollups it cannot answer exactly

Measure filters, non-equality dimension filters, unaligned time bounds
and non-multiple buckets all fall back to raw scan. Serving an
approximately-right answer from a rollup is how analytics products lose
trust; the planner only routes when the rollup answer is provably the
raw answer, and tests assert that equivalence against an oracle.

## 6. Watermark + grace, with counted drops

`watermark = max_ts_seen - allowed_lateness`. Events behind the
watermark but inside a second grace window are accepted as late;
beyond that they are dropped and counted. Silently accepting arbitrarily
late data makes rollups and sealed segments lie; silently dropping makes
debugging impossible. Counting both is the minimum honest policy.

## 7. A row-store baseline in the same repo

Claims about columnar storage should be measured. `RowStore` implements
the same query surface over list-of-dicts and counts full-row bytes
touched, so the demo/benchmark comparison uses identical queries and
data. Its byte accounting is payload-based and labelled as an estimate.
