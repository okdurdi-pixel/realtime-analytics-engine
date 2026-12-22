"""Pulseboard demo: ingest synthetic product events, query columnar vs
row store, show rollup path and late-event handling. Stdlib only."""
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "src"))

from pulseboard import ColumnarEngine, Filter, Rollup, RowStore  # noqa: E402

DIMS = ["country", "plan", "event_type", "device"]
MEASURES = ["revenue", "latency_ms"]


def synthetic_events(n=60_000, seed=42):
    rng = random.Random(seed)
    start = 1_700_000_000
    for i in range(n):
        yield {
            "ts": start + i * 2,
            "country": rng.choice(["IN", "US", "DE", "BR", "JP"]),
            "plan": rng.choice(["free", "pro", "team", "enterprise"]),
            "event_type": rng.choice(["view", "click", "signup", "purchase"]),
            "device": rng.choice(["web", "ios", "android"]),
            "revenue": round(rng.uniform(0, 120), 2),
            "latency_ms": round(rng.uniform(5, 450), 1),
        }


def main() -> None:
    events = list(synthetic_events())
    rollup = Rollup(3600, ["country", "plan"], MEASURES)
    engine = ColumnarEngine(DIMS, MEASURES, segment_size=8192,
                            allowed_lateness_seconds=600, rollups=[rollup])
    row_store = RowStore(DIMS, MEASURES)
    engine.ingest_batch(events)
    row_store.ingest_batch(events)

    print("== storage ==")
    for k, v in engine.storage_stats().items():
        print(f"  {k}: {v}")

    print("\n== query: revenue by country (plan=pro) ==")
    q = dict(group_by=["country"],
             aggregates=[("revenue", "sum"), ("revenue", "avg"), ("count", "count")],
             filters=[Filter("plan", "==", "pro")])
    col = engine.query(**q, prefer_rollup=False)
    row = row_store.query(**q)
    for r in col.rows:
        print(f"  {r['country']}: sum={r['revenue_sum']:.2f} "
              f"avg={r['revenue_avg']:.2f} n={r['count']}")
    print(f"  columnar: {col.stats.elapsed_ms:.2f} ms, "
          f"{col.stats.bytes_touched:,} bytes touched, cols={col.stats.columns_touched}")
    print(f"  row store: {row.stats.elapsed_ms:.2f} ms, "
          f"{row.stats.bytes_touched:,} bytes touched, cols={row.stats.columns_touched}")

    print("\n== rollup path: hourly revenue by plan ==")
    rolled = engine.query(group_by=["plan"], aggregates=[("revenue", "sum")],
                          bucket_seconds=3600)
    print(f"  path={rolled.stats.path} cells_scanned={rolled.stats.rows_scanned} "
          f"elapsed={rolled.stats.elapsed_ms:.2f} ms")
    for r in rolled.rows[:4]:
        print(f"  bucket={r['bucket']} plan={r['plan']} revenue_sum={r['revenue_sum']:.2f}")

    print("\n== late events ==")
    base = {"country": "IN", "plan": "pro", "event_type": "purchase",
            "device": "web", "revenue": 49.0, "latency_ms": 80.0}
    newest = events[-1]["ts"]
    print("  in-grace late event accepted:",
          engine.ingest({**base, "ts": newest - 900}))
    print("  beyond-grace late event accepted:",
          engine.ingest({**base, "ts": newest - 100_000}))
    print(f"  late_accepted={engine.late_accepted} late_dropped={engine.late_dropped}")


if __name__ == "__main__":
    main()
