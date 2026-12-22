"""Pulseboard: columnar OLAP mini-engine (dictionary encoding, vectorised
aggregation, rollups, streaming ingestion with watermarks)."""
from .encoding import DictionaryEncoder
from .engine import ColumnarEngine, Filter, QueryResult, Rollup, RowStore, ScanStats

__all__ = ["ColumnarEngine", "DictionaryEncoder", "Filter", "QueryResult",
           "Rollup", "RowStore", "ScanStats"]
__version__ = "0.1.0"
