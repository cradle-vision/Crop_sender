"""JPEG_OPTIMIZE=1 must give smaller files that decode to exactly the same pixels.

Run: python3 tests/test_jpeg_optimize.py   (needs libturbojpeg, PyTurboJPEG, numpy)
"""
import importlib
import os
import sys

import numpy as np

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "sender"))


def encode_all(setting, pictures):
    os.environ.pop("TJ_OPTIMIZE", None)
    os.environ["JPEG_OPTIMIZE"] = setting
    import jpeg_utils

    importlib.reload(jpeg_utils)
    return [jpeg_utils.encode_jpeg_bgr(p, quality=75) for p in pictures], jpeg_utils._TURBO


def main():
    rng = np.random.default_rng(1)
    pictures = []
    for _ in range(100):
        h, w = int(rng.integers(120, 700)), int(rng.integers(60, 320))
        smooth = np.linspace(0, 200, h)[:, None, None] + np.linspace(0, 40, w)[None, :, None]
        pictures.append(np.clip(smooth + rng.normal(0, 6, (h, w, 3)), 0, 255).astype(np.uint8))
    plain, turbo = encode_all("0", pictures)
    small, _ = encode_all("1", pictures)
    for a, b in zip(plain, small):
        assert np.array_equal(turbo.decode(a), turbo.decode(b)), "pixels differ"
    before, after = sum(map(len, plain)), sum(map(len, small))
    print(f"{len(pictures)} pictures, {100 * (1 - after / before):.1f}% smaller, pixels identical")
    assert after < before, "this libturbojpeg ignores TJ_OPTIMIZE: the setting would do nothing"


if __name__ == "__main__":
    main()
