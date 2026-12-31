from __future__ import annotations

import os
from typing import Optional

import numpy as np

try:
    from turbojpeg import TJPF_BGR, TurboJPEG

    _TURBO = TurboJPEG()
except Exception:
    _TURBO = None


# Smaller files with the same pixels: libjpeg-turbo builds its Huffman tables from each picture
# (TJ_OPTIMIZE=1). Lossless, so recognition results do not change. Off by default.
if os.getenv("JPEG_OPTIMIZE", "").strip().lower() in ("1", "true", "yes", "on"):
    os.environ["TJ_OPTIMIZE"] = "1"


def encode_jpeg_bgr(frame: np.ndarray, quality: int = 100) -> Optional[bytes]:
    """Encode BGR frame to JPEG bytes with TurboJPEG only."""
    q = max(1, min(int(quality), 100))
    try:
        if _TURBO is None:
            raise RuntimeError("TurboJPEG unavailable")
        return _TURBO.encode(frame, quality=q, pixel_format=TJPF_BGR)
    except Exception:
        print("[JPEG] Encode failed")
        return None
