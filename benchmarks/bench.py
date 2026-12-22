"""Local benchmark: columnar vs row store vs rollup on synthetic events.
Numbers are this-machine, this-run only; rerun before quoting them."""
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from demo import DIMS, MEASURES, synthetic_events  # noqa: E402
from pulseboard import ColumnarEngine, Filter, Rollup, RowStore  # noqa: E402


def timed(fn, repeats=5):
    samples = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        result = fn()
        samples.append((time.perf_counter() - t0) * 1000)
    return statistics.median(samples), result


def main() -> None:
    for n in (50_000, 200_000):
        events = list(synthetic_events(n))
        engine = ColumnarEngine(DIMS, MEASURES, segment_size=8192,
                                rollups=[Rollup(3600, ["country", "plan"], MEASURES)])
        row_store = RowStore(DIMS, MEASURES)
        t0 = time.perf_counter()
        engine.ingest_batch(events)
        ingest_ms = (time.perf_counter() - t0) * 1000
        row_store.ingest_batch(events)

        q = dict(group_by=["country"],
                 aggregates=[("revenue", "sum"), ("count", "count")],
                 filters=[Filter("plan", "==", "pro")])
        col_ms, col = timed(lambda e=engine, q=q: e.query(**q, prefer_rollup=False))
        row_ms, row = timed(lambda r=row_store, q=q: r.query(**q))
        roll_ms, rolled = timed(lambda e=engine: e.query(
            group_by=["country"], aggregates=[("revenue", "sum")], bucket_seconds=3600))
        print(f"n={n:,} ingest={ingest_ms:.1f}ms "
              f"({n / (ingest_ms / 1000):,.0f} events/s)")
        print(f"  columnar raw : {col_ms:.2f} ms median, "
              f"{col.stats.bytes_touched:,} bytes touched")
        print(f"  row store    : {row_ms:.2f} ms median, "
              f"{row.stats.bytes_touched:,} bytes touched")
        print(f"  rollup hourly: {roll_ms:.2f} ms median, "
              f"{rolled.stats.rows_scanned} cells scanned")
        print(f"  storage      : {engine.storage_stats()['total_bytes']:,} bytes columnar")


if __name__ == "__main__":
    main()
