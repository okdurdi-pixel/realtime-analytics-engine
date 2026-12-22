import random
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pulseboard import ColumnarEngine, DictionaryEncoder, Filter, Rollup, RowStore  # noqa: E402

DIMS = ["country", "plan", "event_type"]
MEASURES = ["revenue", "latency_ms"]


def make_events(n=2000, seed=42, start=1_700_000_000):
    rng = random.Random(seed)
    return [{
        "ts": start + i * 7,
        "country": rng.choice(["IN", "US", "DE", "BR"]),
        "plan": rng.choice(["free", "pro", "team"]),
        "event_type": rng.choice(["click", "signup", "purchase", "view"]),
        "revenue": round(rng.uniform(0, 100), 2),
        "latency_ms": round(rng.uniform(5, 400), 1),
    } for i in range(n)]


def brute_force(events, group_by, aggregates, filters=(), ts_from=None, ts_to=None,
                bucket_seconds=None):
    """Independent oracle: plain dict loops, no shared code with the engine."""
    groups = {}
    for e in events:
        if ts_from is not None and e["ts"] < ts_from:
            continue
        if ts_to is not None and e["ts"] >= ts_to:
            continue
        ok = True
        for f in filters:
            x = e[f.column]
            if f.op == "in":
                ok = x in f.value
            elif f.op == "==":
                ok = x == f.value
            elif f.op == "!=":
                ok = x != f.value
            elif f.op == "<":
                ok = x < f.value
            elif f.op == "<=":
                ok = x <= f.value
            elif f.op == ">":
                ok = x > f.value
            else:
                ok = x >= f.value
            if not ok:
                break
        if not ok:
            continue
        key = ((e["ts"] // bucket_seconds) * bucket_seconds,) if bucket_seconds else ()
        key += tuple(e[g] for g in group_by)
        groups.setdefault(key, []).append(e)
    rows = []
    for key, members in groups.items():
        row = {}
        pos = 0
        if bucket_seconds:
            row["bucket"] = key[0]
            pos = 1
        for j, g in enumerate(group_by):
            row[g] = key[pos + j]
        for m, fn in aggregates:
            name = "count" if fn == "count" else f"{m}_{fn}"
            vals = [float(x[m]) for x in members] if fn != "count" else []
            if fn == "count":
                row[name] = len(members)
            elif fn == "sum":
                row[name] = sum(vals)
            elif fn == "avg":
                row[name] = sum(vals) / len(vals)
            elif fn == "min":
                row[name] = min(vals)
            else:
                row[name] = max(vals)
        rows.append(row)
    return rows


def assert_rows_equal(case, got, want):
    def norm(rows):
        return sorted(rows, key=lambda r: tuple(str(r[k]) for k in sorted(r)
                                                if not isinstance(r[k], float)))
    got, want = norm(got), norm(want)
    case.assertEqual(len(got), len(want), f"{got} vs {want}")
    for g, w in zip(got, want, strict=False):
        case.assertEqual(set(g), set(w))
        for k in w:
            if isinstance(w[k], float):
                case.assertAlmostEqual(g[k], w[k], places=6, msg=k)
            else:
                case.assertEqual(g[k], w[k], msg=k)


class TestEncoding(unittest.TestCase):
    def test_dense_codes_and_decode(self):
        enc = DictionaryEncoder()
        self.assertEqual([enc.encode(v) for v in ["IN", "US", "IN", "DE"]], [0, 1, 0, 2])
        self.assertEqual(enc.decode(1), "US")
        self.assertEqual(enc.cardinality, 3)

    def test_code_for_missing_does_not_insert(self):
        enc = DictionaryEncoder()
        enc.encode("IN")
        self.assertIsNone(enc.code_for("XX"))
        self.assertEqual(enc.cardinality, 1)

    def test_non_string_rejected(self):
        with self.assertRaises(TypeError):
            DictionaryEncoder().encode(42)


class TestAggregationOracle(unittest.TestCase):
    def setUp(self):
        self.events = make_events()
        self.engine = ColumnarEngine(DIMS, MEASURES, segment_size=256)
        self.engine.ingest_batch(self.events)

    def test_group_by_matches_oracle(self):
        aggs = [("revenue", "sum"), ("revenue", "avg"), ("count", "count")]
        got = self.engine.query(group_by=["country"], aggregates=aggs)
        assert_rows_equal(self, got.rows, brute_force(self.events, ["country"], aggs))

    def test_multi_dim_group_and_filter(self):
        aggs = [("latency_ms", "max"), ("latency_ms", "min")]
        filters = [Filter("plan", "==", "pro"), Filter("revenue", ">", 50)]
        got = self.engine.query(group_by=["country", "event_type"],
                                aggregates=aggs, filters=filters)
        assert_rows_equal(self, got.rows, brute_force(
            self.events, ["country", "event_type"], aggs, filters))

    def test_in_and_not_equal_filters(self):
        aggs = [("count", "count")]
        filters = [Filter("country", "in", ["IN", "DE"]), Filter("plan", "!=", "free")]
        got = self.engine.query(group_by=["plan"], aggregates=aggs, filters=filters)
        assert_rows_equal(self, got.rows, brute_force(self.events, ["plan"], aggs, filters))

    def test_time_bucket_and_range(self):
        aggs = [("revenue", "sum")]
        start = self.events[0]["ts"]
        got = self.engine.query(group_by=["plan"], aggregates=aggs, bucket_seconds=3600,
                                ts_from=start, ts_to=start + 7200)
        assert_rows_equal(self, got.rows, brute_force(
            self.events, ["plan"], aggs, ts_from=start, ts_to=start + 7200,
            bucket_seconds=3600))

    def test_property_random_queries_match_oracle(self):
        rng = random.Random(99)
        for _trial in range(30):
            group_by = rng.sample(DIMS, rng.randint(0, 2))
            measure = rng.choice(MEASURES)
            aggs = [(measure, rng.choice(["sum", "avg", "min", "max"])),
                    ("count", "count")]
            filters = []
            if rng.random() < 0.7:
                filters.append(Filter("country", "==", rng.choice(["IN", "US", "DE", "BR"])))
            if rng.random() < 0.5:
                filters.append(Filter("revenue", ">=", rng.uniform(0, 80)))
            got = self.engine.query(group_by=group_by, aggregates=aggs, filters=filters)
            assert_rows_equal(self, got.rows,
                              brute_force(self.events, group_by, aggs, filters))

    def test_unknown_dimension_value_returns_empty(self):
        got = self.engine.query(group_by=["country"], aggregates=[("count", "count")],
                                filters=[Filter("country", "==", "XX")])
        self.assertEqual(got.rows, [])

    def test_invalid_query_rejected(self):
        with self.assertRaises(ValueError):
            self.engine.query(group_by=["revenue"])
        with self.assertRaises(ValueError):
            self.engine.query(aggregates=[("revenue", "median")])
        with self.assertRaises(ValueError):
            Filter("country", "=~", "IN")


class TestSegmentsAndStats(unittest.TestCase):
    def test_segment_pruning_by_zone_map(self):
        events = make_events(2000)
        engine = ColumnarEngine(DIMS, MEASURES, segment_size=200)
        engine.ingest_batch(events)
        start = events[0]["ts"]
        got = engine.query(group_by=["country"], aggregates=[("count", "count")],
                           ts_from=start, ts_to=start + 700)
        self.assertGreater(got.stats.segments_pruned, 0)
        self.assertLess(got.stats.rows_scanned, 2000)

    def test_only_referenced_columns_touched(self):
        engine = ColumnarEngine(DIMS, MEASURES, segment_size=10000)
        engine.ingest_batch(make_events(1000))
        got = engine.query(group_by=["country"], aggregates=[("count", "count")])
        self.assertEqual(got.stats.columns_touched, ["country"])

    def test_columnar_touches_fewer_bytes_than_row_store(self):
        events = make_events(5000)
        col = ColumnarEngine(DIMS, MEASURES, segment_size=10000)
        row = RowStore(DIMS, MEASURES)
        col.ingest_batch(events)
        row.ingest_batch(events)
        q = dict(group_by=["country"], aggregates=[("revenue", "sum")])
        c, r = col.query(**q), row.query(**q)
        assert_rows_equal(self, c.rows, r.rows)
        self.assertLess(c.stats.bytes_touched, r.stats.bytes_touched)


class TestStreamingAndRollups(unittest.TestCase):
    def test_late_event_within_grace_accepted_beyond_dropped(self):
        engine = ColumnarEngine(DIMS, MEASURES, allowed_lateness_seconds=300)
        base = {"country": "IN", "plan": "pro", "event_type": "click",
                "revenue": 1.0, "latency_ms": 10.0}
        engine.ingest({**base, "ts": 10_000})
        # watermark = 9700; grace floor = 9400
        self.assertTrue(engine.ingest({**base, "ts": 9_500}))   # late, in grace
        self.assertFalse(engine.ingest({**base, "ts": 9_000}))  # beyond grace
        self.assertEqual((engine.late_accepted, engine.late_dropped), (1, 1))
        self.assertEqual(engine.row_count, 2)

    def test_malformed_event_rejected(self):
        engine = ColumnarEngine(DIMS, MEASURES)
        with self.assertRaises(ValueError):
            engine.ingest({"ts": 1, "country": "IN"})

    def test_rollup_matches_raw_and_oracle(self):
        events = make_events(4000)
        rollup = Rollup(3600, ["country", "plan"], MEASURES)
        engine = ColumnarEngine(DIMS, MEASURES, segment_size=512, rollups=[rollup])
        engine.ingest_batch(events)
        aggs = [("revenue", "sum"), ("revenue", "avg"), ("count", "count")]
        via_rollup = engine.query(group_by=["country"], aggregates=aggs,
                                  bucket_seconds=3600)
        self.assertEqual(via_rollup.stats.path, "rollup")
        assert_rows_equal(self, via_rollup.rows,
                          brute_force(events, ["country"], aggs, bucket_seconds=3600))

    def test_rollup_not_used_for_measure_filter(self):
        events = make_events(1000)
        engine = ColumnarEngine(DIMS, MEASURES,
                                rollups=[Rollup(3600, ["country"], MEASURES)])
        engine.ingest_batch(events)
        got = engine.query(group_by=["country"], aggregates=[("count", "count")],
                           filters=[Filter("revenue", ">", 90)])
        self.assertEqual(got.stats.path, "raw")

    def test_rollup_updated_by_late_event_in_grace(self):
        rollup = Rollup(3600, ["country"], MEASURES)
        engine = ColumnarEngine(DIMS, MEASURES, allowed_lateness_seconds=7200,
                                rollups=[rollup])
        base = {"country": "IN", "plan": "pro", "event_type": "click",
                "revenue": 10.0, "latency_ms": 1.0}
        engine.ingest({**base, "ts": 7200})
        engine.ingest({**base, "ts": 3600, "revenue": 5.0})  # late, in grace
        got = engine.query(group_by=["country"], aggregates=[("revenue", "sum")],
                           bucket_seconds=3600)
        self.assertEqual(got.stats.path, "rollup")
        sums = {r["bucket"]: r["revenue_sum"] for r in got.rows}
        self.assertEqual(sums, {3600: 5.0, 7200: 10.0})

    def test_storage_stats_shape(self):
        engine = ColumnarEngine(DIMS, MEASURES, segment_size=100)
        engine.ingest_batch(make_events(350))
        stats = engine.storage_stats()
        self.assertEqual(stats["rows"], 350)
        self.assertEqual(stats["segments"], 4)
        self.assertLessEqual(stats["cardinalities"]["country"], 4)


if __name__ == "__main__":
    unittest.main()
