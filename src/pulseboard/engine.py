"""Columnar OLAP mini-engine: segments, vectorised aggregation, rollups,
streaming ingestion with watermarks, and a row-store baseline.

Storage layout
--------------
Events land in an open segment. Dimension columns are dictionary-encoded
(int codes in packed ``array('i')``), measures are ``array('d')`` and
timestamps ``array('q')``. When a segment reaches ``segment_size`` rows it
is sealed; sealed segments carry zone maps (min/max timestamp, min/max per
measure) so queries prune whole segments without touching their columns.

Queries touch only the columns they reference. That is the whole point of
columnar storage, and ``ScanStats.bytes_touched`` makes it measurable
against the row store, which must materialise every column of every row.

Rollups
-------
A rollup pre-aggregates (time bucket x dimensions) -> sum/count/min/max
per measure, maintained incrementally on ingest. A query whose group-by is
a subset of the rollup dimensions and whose time bucket is a multiple of
the rollup bucket is answered from the rollup; the planner reports which
path it took. Late events inside the grace window update rollups in
place; events beyond it are dropped and counted, never silently merged.
"""
from __future__ import annotations

import time
from array import array
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from .encoding import DictionaryEncoder, codes_array

AGG_FUNCS = ("count", "sum", "avg", "min", "max")
FILTER_OPS = ("==", "!=", "<", "<=", ">", ">=", "in")


@dataclass
class ScanStats:
    path: str = "raw"  # "raw" | "rollup"
    segments_total: int = 0
    segments_scanned: int = 0
    segments_pruned: int = 0
    rows_scanned: int = 0
    rows_matched: int = 0
    columns_touched: list[str] = field(default_factory=list)
    bytes_touched: int = 0
    elapsed_ms: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "segments_total": self.segments_total,
            "segments_scanned": self.segments_scanned,
            "segments_pruned": self.segments_pruned,
            "rows_scanned": self.rows_scanned,
            "rows_matched": self.rows_matched,
            "columns_touched": list(self.columns_touched),
            "bytes_touched": self.bytes_touched,
            "elapsed_ms": round(self.elapsed_ms, 3),
        }


@dataclass
class QueryResult:
    rows: list[dict[str, Any]]
    stats: ScanStats


@dataclass
class Filter:
    column: str
    op: str
    value: Any

    def __post_init__(self) -> None:
        if self.op not in FILTER_OPS:
            raise ValueError(f"unsupported filter op {self.op!r}; use one of {FILTER_OPS}")


class Segment:
    """One chunk of columnar data plus its zone map."""

    __slots__ = ("dims", "measures", "timestamps", "rows", "sealed",
                 "ts_min", "ts_max", "measure_min", "measure_max")

    def __init__(self, dimensions: list[str], measures: list[str]) -> None:
        self.dims: dict[str, array] = {d: codes_array() for d in dimensions}
        self.measures: dict[str, array] = {m: array("d") for m in measures}
        self.timestamps = array("q")
        self.rows = 0
        self.sealed = False
        self.ts_min: int | None = None
        self.ts_max: int | None = None
        self.measure_min: dict[str, float] = {}
        self.measure_max: dict[str, float] = {}

    def append(self, ts: int, codes: dict[str, int], values: dict[str, float]) -> None:
        self.timestamps.append(ts)
        for d, col in self.dims.items():
            col.append(codes[d])
        for m, col in self.measures.items():
            col.append(values[m])
        self.rows += 1
        self.ts_min = ts if self.ts_min is None else min(self.ts_min, ts)
        self.ts_max = ts if self.ts_max is None else max(self.ts_max, ts)
        for m, v in values.items():
            if m not in self.measure_min or v < self.measure_min[m]:
                self.measure_min[m] = v
            if m not in self.measure_max or v > self.measure_max[m]:
                self.measure_max[m] = v

    def column_bytes(self, column: str) -> int:
        if column in self.dims:
            return len(self.dims[column]) * self.dims[column].itemsize
        if column in self.measures:
            return len(self.measures[column]) * self.measures[column].itemsize
        if column == "ts":
            return len(self.timestamps) * self.timestamps.itemsize
        return 0

    def total_bytes(self) -> int:
        cols = list(self.dims) + list(self.measures) + ["ts"]
        return sum(self.column_bytes(c) for c in cols)


class Rollup:
    """Pre-aggregation: (bucket, *dim values) -> per-measure accumulators."""

    def __init__(self, bucket_seconds: int, dimensions: list[str], measures: list[str]) -> None:
        if bucket_seconds <= 0:
            raise ValueError("bucket_seconds must be positive")
        self.bucket_seconds = bucket_seconds
        self.dimensions = list(dimensions)
        self.measures = list(measures)
        # key -> {measure: [sum, count, min, max]}
        self.cells: dict[tuple, dict[str, list[float]]] = {}

    def bucket_of(self, ts: int) -> int:
        return (ts // self.bucket_seconds) * self.bucket_seconds

    def add(self, ts: int, dim_values: dict[str, str], values: dict[str, float]) -> None:
        key = (self.bucket_of(ts),) + tuple(dim_values[d] for d in self.dimensions)
        cell = self.cells.get(key)
        if cell is None:
            cell = {m: [0.0, 0, float("inf"), float("-inf")] for m in self.measures}
            self.cells[key] = cell
        for m in self.measures:
            acc = cell[m]
            v = values[m]
            acc[0] += v
            acc[1] += 1
            if v < acc[2]:
                acc[2] = v
            if v > acc[3]:
                acc[3] = v

    def can_serve(self, group_by: list[str], bucket_seconds: int | None,
                  filters: list[Filter]) -> bool:
        if bucket_seconds is not None and bucket_seconds % self.bucket_seconds != 0:
            return False
        if not set(group_by).issubset(set(self.dimensions)):
            return False
        # Equality filters on rollup dimensions are fine; anything else
        # (measure filters, ranges on dims) needs raw rows.
        for f in filters:
            if f.column not in self.dimensions or f.op not in ("==", "in"):
                return False
        return True


class ColumnarEngine:
    """Streaming-ingest columnar table with group-by aggregation queries."""

    def __init__(
        self,
        dimensions: list[str],
        measures: list[str],
        segment_size: int = 4096,
        allowed_lateness_seconds: int = 300,
        rollups: list[Rollup] | None = None,
    ) -> None:
        if not dimensions and not measures:
            raise ValueError("schema needs at least one dimension or measure")
        if set(dimensions) & set(measures):
            raise ValueError("a column cannot be both dimension and measure")
        self.dimensions = list(dimensions)
        self.measures = list(measures)
        self.segment_size = segment_size
        self.allowed_lateness = allowed_lateness_seconds
        self.encoders = {d: DictionaryEncoder() for d in self.dimensions}
        self.segments: list[Segment] = [Segment(self.dimensions, self.measures)]
        self.rollups = rollups or []
        self.max_ts_seen: int | None = None
        self.ingested = 0
        self.late_accepted = 0
        self.late_dropped = 0

    # -- ingestion ---------------------------------------------------------
    @property
    def watermark(self) -> int | None:
        """Events older than this are late; older than watermark-grace drop."""
        if self.max_ts_seen is None:
            return None
        return self.max_ts_seen - self.allowed_lateness

    @property
    def row_count(self) -> int:
        return sum(s.rows for s in self.segments)

    def ingest(self, event: dict[str, Any]) -> bool:
        """Ingest one event ``{ts, <dims...>, <measures...>}``.

        Returns False when the event is beyond the lateness grace window
        and was dropped (counted in ``late_dropped``).
        """
        try:
            ts = int(event["ts"])
            dim_values = {d: event[d] for d in self.dimensions}
            values = {m: float(event[m]) for m in self.measures}
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"malformed event {event!r}: {exc}") from exc

        wm = self.watermark
        if wm is not None and ts < wm:
            if ts < wm - self.allowed_lateness:
                self.late_dropped += 1
                return False
            self.late_accepted += 1
        if self.max_ts_seen is None or ts > self.max_ts_seen:
            self.max_ts_seen = ts

        codes = {d: self.encoders[d].encode(dim_values[d]) for d in self.dimensions}
        seg = self.segments[-1]
        if seg.rows >= self.segment_size:
            seg.sealed = True
            seg = Segment(self.dimensions, self.measures)
            self.segments.append(seg)
        seg.append(ts, codes, values)
        for rollup in self.rollups:
            rollup.add(ts, dim_values, values)
        self.ingested += 1
        return True

    def ingest_batch(self, events: Iterable[dict[str, Any]]) -> dict[str, int]:
        accepted = dropped = 0
        for event in events:
            if self.ingest(event):
                accepted += 1
            else:
                dropped += 1
        return {"accepted": accepted, "dropped": dropped}

    # -- query -------------------------------------------------------------
    def query(
        self,
        group_by: list[str] | None = None,
        aggregates: list[tuple[str, str]] | None = None,
        filters: list[Filter] | None = None,
        ts_from: int | None = None,
        ts_to: int | None = None,
        bucket_seconds: int | None = None,
        prefer_rollup: bool = True,
    ) -> QueryResult:
        """Group-by aggregation. Aggregates are ``(measure, func)`` pairs;
        func in count/sum/avg/min/max. ``bucket_seconds`` adds a ``bucket``
        time group. Results are sorted by group key for determinism."""
        group_by = list(group_by or [])
        aggregates = list(aggregates or [("count", "count")])
        filters = list(filters or [])
        for g in group_by:
            if g not in self.dimensions:
                raise ValueError(f"group_by column {g!r} is not a dimension")
        for measure, func in aggregates:
            if func not in AGG_FUNCS:
                raise ValueError(f"unsupported aggregate {func!r}")
            if func != "count" and measure not in self.measures:
                raise ValueError(f"aggregate measure {measure!r} is not a measure")

        start = time.perf_counter()
        if prefer_rollup:
            for rollup in self.rollups:
                aligned = all(
                    bound is None or bound % rollup.bucket_seconds == 0
                    for bound in (ts_from, ts_to))
                if aligned and rollup.can_serve(group_by, bucket_seconds, filters):
                    result = self._query_rollup(
                        rollup, group_by, aggregates, filters, ts_from, ts_to, bucket_seconds)
                    result.stats.elapsed_ms = (time.perf_counter() - start) * 1000
                    return result
        result = self._query_raw(group_by, aggregates, filters, ts_from, ts_to, bucket_seconds)
        result.stats.elapsed_ms = (time.perf_counter() - start) * 1000
        return result

    def _query_raw(self, group_by, aggregates, filters, ts_from, ts_to, bucket_seconds):
        stats = ScanStats(path="raw", segments_total=len(self.segments))
        touched = set(group_by) | {f.column for f in filters}
        touched |= {m for m, fn in aggregates if fn != "count"}
        if ts_from is not None or ts_to is not None or bucket_seconds:
            touched.add("ts")
        stats.columns_touched = sorted(touched)

        # Pre-resolve dimension equality filters to code sets: comparing
        # ints in the scan loop instead of decoding strings per row.
        dim_filters: list[tuple[str, str, Any]] = []
        measure_filters: list[Filter] = []
        impossible = False
        for f in filters:
            if f.column in self.dimensions:
                enc = self.encoders[f.column]
                if f.op == "in":
                    codes = {c for v in f.value if (c := enc.code_for(v)) is not None}
                    dim_filters.append((f.column, "in", codes))
                elif f.op in ("==", "!="):
                    code = enc.code_for(f.value)
                    if code is None and f.op == "==":
                        impossible = True
                    dim_filters.append((f.column, f.op, code))
                else:
                    raise ValueError(f"op {f.op!r} not supported on dimension {f.column!r}")
            elif f.column in self.measures:
                measure_filters.append(f)
            else:
                raise ValueError(f"unknown filter column {f.column!r}")

        groups: dict[tuple, dict[str, list[float]]] = {}
        if not impossible:
            for seg in self.segments:
                if seg.rows == 0:
                    continue
                # Zone-map pruning on the time range.
                if ts_to is not None and seg.ts_min is not None and seg.ts_min >= ts_to:
                    stats.segments_pruned += 1
                    continue
                if ts_from is not None and seg.ts_max is not None and seg.ts_max < ts_from:
                    stats.segments_pruned += 1
                    continue
                stats.segments_scanned += 1
                stats.rows_scanned += seg.rows
                for col in touched:
                    stats.bytes_touched += seg.column_bytes(col)
                self._scan_segment(seg, group_by, aggregates, dim_filters,
                                   measure_filters, ts_from, ts_to, bucket_seconds,
                                   groups, stats)
        rows = self._materialise(groups, group_by, aggregates, bucket_seconds, decode=True)
        return QueryResult(rows=rows, stats=stats)

    def _scan_segment(self, seg, group_by, aggregates, dim_filters, measure_filters,
                      ts_from, ts_to, bucket_seconds, groups, stats) -> None:
        n = seg.rows
        # Vectorised-style mask: one pass per filter over its own column,
        # AND-ing into a bytearray. Only referenced columns are read.
        mask = bytearray(b"\x01") * n
        if ts_from is not None or ts_to is not None:
            ts_col = seg.timestamps
            for i in range(n):
                t = ts_col[i]
                if (ts_from is not None and t < ts_from) or (ts_to is not None and t >= ts_to):
                    mask[i] = 0
        for column, op, target in dim_filters:
            col = seg.dims[column]
            if op == "==":
                for i in range(n):
                    if mask[i] and col[i] != target:
                        mask[i] = 0
            elif op == "!=":
                for i in range(n):
                    if mask[i] and col[i] == target:
                        mask[i] = 0
            else:  # in
                for i in range(n):
                    if mask[i] and col[i] not in target:
                        mask[i] = 0
        for f in measure_filters:
            col = seg.measures[f.column]
            v = float(f.value)
            for i in range(n):
                if not mask[i]:
                    continue
                x = col[i]
                ok = {"==": x == v, "!=": x != v, "<": x < v, "<=": x <= v,
                      ">": x > v, ">=": x >= v}[f.op] if f.op != "in" else x in f.value
                if not ok:
                    mask[i] = 0

        group_cols = [seg.dims[g] for g in group_by]
        measure_cols = {m: seg.measures[m] for m, fn in aggregates if fn != "count"}
        ts_col = seg.timestamps
        for i in range(n):
            if not mask[i]:
                continue
            stats.rows_matched += 1
            key_parts: list[Any] = []
            if bucket_seconds:
                key_parts.append((ts_col[i] // bucket_seconds) * bucket_seconds)
            key_parts.extend(col[i] for col in group_cols)
            key = tuple(key_parts)
            accs = groups.get(key)
            if accs is None:
                accs = {f"{m}_{fn}": [0.0, 0, float("inf"), float("-inf")]
                        for m, fn in aggregates}
                groups[key] = accs
            for m, fn in aggregates:
                acc = accs[f"{m}_{fn}"]
                acc[1] += 1
                if fn != "count":
                    x = measure_cols[m][i]
                    acc[0] += x
                    if x < acc[2]:
                        acc[2] = x
                    if x > acc[3]:
                        acc[3] = x

    def _query_rollup(self, rollup, group_by, aggregates, filters, ts_from, ts_to,
                      bucket_seconds):
        stats = ScanStats(path="rollup", segments_total=len(self.segments))
        stats.columns_touched = sorted(set(group_by) | {m for m, _ in aggregates})
        dim_index = {d: 1 + i for i, d in enumerate(rollup.dimensions)}
        groups: dict[tuple, dict[str, list[float]]] = {}
        for key, cell in rollup.cells.items():
            bucket = key[0]
            if ts_from is not None and bucket + rollup.bucket_seconds <= ts_from:
                continue
            if ts_to is not None and bucket >= ts_to:
                continue
            ok = True
            for f in filters:
                cell_val = key[dim_index[f.column]]
                if f.op == "==" and cell_val != f.value:
                    ok = False
                elif f.op == "in" and cell_val not in f.value:
                    ok = False
            if not ok:
                continue
            stats.rows_scanned += 1
            out_bucket = None
            if bucket_seconds:
                out_bucket = (bucket // bucket_seconds) * bucket_seconds
            gkey = ((out_bucket,) if bucket_seconds else ()) + tuple(
                key[dim_index[g]] for g in group_by)
            accs = groups.get(gkey)
            if accs is None:
                accs = {f"{m}_{fn}": [0.0, 0, float("inf"), float("-inf")]
                        for m, fn in aggregates}
                groups[gkey] = accs
            for m, fn in aggregates:
                acc = accs[f"{m}_{fn}"]
                src_measure = m if fn != "count" else rollup.measures[0]
                s, c, mn, mx = cell[src_measure]
                acc[0] += s
                acc[1] += int(c)
                acc[2] = min(acc[2], mn)
                acc[3] = max(acc[3], mx)
                if fn == aggregates[0][1] and m == aggregates[0][0]:
                    stats.rows_matched += int(c)
        stats.bytes_touched = stats.rows_scanned * 64  # cell estimate, labelled in README
        rows = self._materialise(groups, group_by, aggregates, bucket_seconds, decode=False)
        return QueryResult(rows=rows, stats=stats)

    def _materialise(self, groups, group_by, aggregates, bucket_seconds, decode):
        rows = []
        for key in sorted(groups, key=lambda k: tuple(str(x) for x in k)):
            accs = groups[key]
            row: dict[str, Any] = {}
            pos = 0
            if bucket_seconds:
                row["bucket"] = key[0]
                pos = 1
            for j, g in enumerate(group_by):
                raw = key[pos + j]
                row[g] = self.encoders[g].decode(raw) if decode else raw
            for m, fn in aggregates:
                total, count, mn, mx = accs[f"{m}_{fn}"]
                name = "count" if fn == "count" else f"{m}_{fn}"
                if fn == "count":
                    row[name] = int(count)
                elif fn == "sum":
                    row[name] = total
                elif fn == "avg":
                    row[name] = total / count if count else None
                elif fn == "min":
                    row[name] = mn if count else None
                elif fn == "max":
                    row[name] = mx if count else None
            rows.append(row)
        return rows

    # -- introspection -----------------------------------------------------
    def storage_stats(self) -> dict[str, Any]:
        col_bytes = sum(s.total_bytes() for s in self.segments)
        dict_bytes = sum(e.dictionary_bytes() for e in self.encoders.values())
        return {
            "rows": self.row_count,
            "segments": len([s for s in self.segments if s.rows]),
            "column_bytes": col_bytes,
            "dictionary_bytes": dict_bytes,
            "total_bytes": col_bytes + dict_bytes,
            "cardinalities": {d: e.cardinality for d, e in self.encoders.items()},
            "ingested": self.ingested,
            "late_accepted": self.late_accepted,
            "late_dropped": self.late_dropped,
            "watermark": self.watermark,
            "rollup_cells": [len(r.cells) for r in self.rollups],
        }


class RowStore:
    """Baseline: list of dicts, every query materialises every column.

    Exists so the columnar advantage is measured, not asserted. Its
    ``bytes_touched`` counts the full row payload for each scanned row.
    """

    def __init__(self, dimensions: list[str], measures: list[str]) -> None:
        self.dimensions = list(dimensions)
        self.measures = list(measures)
        self.rows: list[dict[str, Any]] = []

    def ingest(self, event: dict[str, Any]) -> bool:
        self.rows.append(dict(event))
        return True

    def ingest_batch(self, events: Iterable[dict[str, Any]]) -> dict[str, int]:
        n = 0
        for e in events:
            self.ingest(e)
            n += 1
        return {"accepted": n, "dropped": 0}

    def _row_bytes(self, row: dict[str, Any]) -> int:
        total = 8  # ts
        for d in self.dimensions:
            total += len(str(row[d]).encode("utf-8"))
        total += 8 * len(self.measures)
        return total

    def query(self, group_by=None, aggregates=None, filters=None,
              ts_from=None, ts_to=None, bucket_seconds=None) -> QueryResult:
        group_by = list(group_by or [])
        aggregates = list(aggregates or [("count", "count")])
        filters = list(filters or [])
        start = time.perf_counter()
        stats = ScanStats(path="row", segments_total=1, segments_scanned=1)
        stats.columns_touched = list(self.dimensions) + list(self.measures) + ["ts"]
        groups: dict[tuple, dict[str, list[float]]] = {}
        for row in self.rows:
            stats.rows_scanned += 1
            stats.bytes_touched += self._row_bytes(row)
            if ts_from is not None and row["ts"] < ts_from:
                continue
            if ts_to is not None and row["ts"] >= ts_to:
                continue
            ok = True
            for f in filters:
                x = row[f.column]
                if f.op == "in":
                    ok = x in f.value
                else:
                    ok = {"==": x == f.value, "!=": x != f.value, "<": x < f.value,
                          "<=": x <= f.value, ">": x > f.value, ">=": x >= f.value}[f.op]
                if not ok:
                    break
            if not ok:
                continue
            stats.rows_matched += 1
            key_parts: list[Any] = []
            if bucket_seconds:
                key_parts.append((row["ts"] // bucket_seconds) * bucket_seconds)
            key_parts.extend(row[g] for g in group_by)
            key = tuple(key_parts)
            accs = groups.get(key)
            if accs is None:
                accs = {f"{m}_{fn}": [0.0, 0, float("inf"), float("-inf")]
                        for m, fn in aggregates}
                groups[key] = accs
            for m, fn in aggregates:
                acc = accs[f"{m}_{fn}"]
                acc[1] += 1
                if fn != "count":
                    x = float(row[m])
                    acc[0] += x
                    acc[2] = min(acc[2], x)
                    acc[3] = max(acc[3], x)
        # Reuse the columnar materialiser shape via a tiny shim.
        helper = ColumnarEngine.__new__(ColumnarEngine)
        helper.encoders = {}
        rows = helper._materialise(groups, group_by, aggregates, bucket_seconds, decode=False)
        stats.elapsed_ms = (time.perf_counter() - start) * 1000
        return QueryResult(rows=rows, stats=stats)
