"""Shared test setup: sender/ on sys.path and a stand-in for numpy where it is not installed."""

import os
import sys
import types

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SENDER = os.path.join(ROOT, "sender")
for _p in (ROOT, SENDER):
    if _p not in sys.path:
        sys.path.insert(0, _p)


class _FakeArray:
    """Only what the capture loop needs: frombuffer(...).reshape(shape).copy()."""

    def __init__(self, raw: bytes, shape=None):
        self.raw = raw
        self.shape = shape if shape is not None else (len(raw),)

    def reshape(self, shape):
        size = 1
        for dim in shape:
            size *= dim
        if size != len(self.raw):
            raise ValueError(f"cannot reshape array of size {len(self.raw)} into shape {shape}")
        return _FakeArray(self.raw, tuple(shape))

    def copy(self):
        return _FakeArray(self.raw, self.shape)


def ensure_numpy() -> None:
    try:
        import numpy  # noqa: F401
    except ImportError:
        fake = types.ModuleType("numpy")
        fake.ndarray = _FakeArray
        fake.uint8 = "uint8"
        fake.frombuffer = lambda raw, dtype=None: _FakeArray(bytes(raw))
        sys.modules["numpy"] = fake
