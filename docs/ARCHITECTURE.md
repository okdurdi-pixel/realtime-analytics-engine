# Pulseboard architecture

## Components

| Component | File | Responsibility |
|---|---|---|
| Dictionary encoder | `src/pulseboard/encoding.py` | Distinct dimension values stored once; dense int codes per row |
| Segment | `src/pulseboard/engine.py` | Packed column arrays (`array('i'/'d'/'q')`) plus zone maps (min/max ts and measures) |
| Columnar engine | `src/pulseboard/engine.py` | Ingestion, watermark/lateness policy, query planning, vectorised-style scan, materialisation |
| Rollup | `src/pulseboard/engine.py` | Incremental `(bucket × dimensions)` pre-aggregation: sum/count/min/max per measure |
| Row store | `src/pulseboard/engine.py` | Baseline list-of-dicts store with the same query surface, for measured comparison |

## Ingestion path

1. Validate the event against the schema (timestamp, dimensions, measures).
2. Apply the lateness policy against the watermark
   (`max_ts_seen - allowed_lateness`): on-time and in-grace late events are
   accepted, beyond-grace events are dropped and counted.
3. Dictionary-encode dimension values, append codes/measures/timestamp to
   the open segment; seal and rotate at `segment_size` rows.
4. Update every rollup cell the event belongs to, including for in-grace
   late events, so rollups never silently diverge from raw data inside
   the grace window.

## Query path

1. Validate group-by/aggregate/filter columns against the schema.
2. Planner: if a rollup covers the group-by dimensions, the requested
   bucket is a multiple of the rollup bucket, filters are equality/`in`
   on rollup dimensions, and any time bounds align to rollup buckets,
   answer from rollup cells. Otherwise scan raw segments. The chosen path
   is reported in `ScanStats.path` — never hidden.
3. Raw scan: prune segments whose zone map cannot intersect the time
   range, build a bytearray mask one referenced column at a time
   (dimension filters compare int codes, not decoded strings), then
   aggregate only matched rows into per-group accumulators.
4. Materialise: decode group keys, finalise sum/avg/min/max/count, sort
   deterministically.

`ScanStats` reports segments scanned/pruned, rows scanned/matched,
columns touched and an estimate of bytes touched, which is what makes the
columnar-vs-row comparison in the demo and benchmark measurable instead
of rhetorical.

## Invariants

- Codes are dense and stable for the life of an engine; dictionaries only
  grow.
- A sealed segment never changes; late data goes to the open segment and
  into rollups.
- Rollup answers equal raw answers for every query the planner routes to
  a rollup (asserted against a brute-force oracle in tests).
- Dropped late events are counted (`late_dropped`), never merged quietly.

## What is deliberately not here

Persistence, compression codecs (delta/RLE/bit-packing), distributed
sharding/replication, SQL parsing, joins, and approximate aggregates
(HyperLogLog, t-digest). Each is a production concern layered on top of
this core; the README maps them to ClickHouse/Druid equivalents.
