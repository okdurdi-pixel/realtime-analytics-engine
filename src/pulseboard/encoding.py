"""Dictionary encoding for low-cardinality dimension columns.

A dimension such as ``country`` repeats the same few strings millions of
times. Storing the string per row wastes memory and makes comparisons
expensive. Dictionary encoding stores each distinct value once and keeps a
small integer code per row, so filters compare ints and group-by keys are
tuples of ints. This is the same basic idea ClickHouse/Druid use for
``LowCardinality`` / dictionary-encoded dimensions, reduced to stdlib
``array`` storage.
"""
from __future__ import annotations

from array import array


class DictionaryEncoder:
    """Maps distinct string values to dense integer codes (0..n-1)."""

    def __init__(self) -> None:
        self._values: list[str] = []
        self._codes: dict[str, int] = {}

    def encode(self, value: str) -> int:
        if not isinstance(value, str):
            raise TypeError(f"dimension values must be str, got {type(value).__name__}")
        code = self._codes.get(value)
        if code is None:
            code = len(self._values)
            self._codes[value] = code
            self._values.append(value)
        return code

    def code_for(self, value: str) -> int | None:
        """Return the code for ``value`` or None if never seen (no insert)."""
        return self._codes.get(value)

    def decode(self, code: int) -> str:
        return self._values[code]

    @property
    def cardinality(self) -> int:
        return len(self._values)

    @property
    def values(self) -> list[str]:
        return list(self._values)

    def dictionary_bytes(self) -> int:
        return sum(len(v.encode("utf-8")) + 8 for v in self._values)


def codes_array() -> array:
    # 'i' is at least 4 bytes; codes stay small ints in a packed array
    # instead of a list of Python int objects (28 bytes each).
    return array("i")


def estimate_raw_string_bytes(values: list[str]) -> int:
    """Bytes a row store would spend repeating these strings (payload only)."""
    return sum(len(v.encode("utf-8")) for v in values)
