"""
Snapshot Capture Agent
Captures frames from camera via FFmpeg; samples with the fps filter (not -r on raw output).
Capture thread reads as fast as FFmpeg emits; worker thread(s) run the callback so the pipe
does not stall.

Processing queue: bounded backlog between capture and detection. Larger maxsize tolerates
bursts and slow inference (fewer dropped frames) at the cost of higher latency and RAM; when
full, oldest pending frames are dropped so capture never blocks indefinitely.

The backlog has two limits and the tighter one wins: a frame count, and the memory the
pending frames hold. The count alone is not a memory bound: 500 frames of 1080p BGR are 3.1 GB.
"""

import os
import select
import signal
import subprocess
import time
import threading
from queue import Queue, Full, Empty
from typing import Callable, Optional, Tuple, Union

import numpy as np

from nv12_frame import Nv12Frame

_PROCESS_SENTINEL = object()

_DEFAULT_CAPTURE_FPS = 5.0
_MAX_PROCESSING_QUEUE = 500
_DEFAULT_PROCESSING_QUEUE_MAX = 500
# Memory the pending frames of one camera may hold. 256 MB is 43 frames of 1080p BGR
# (14 s at 3 fps) or 86 frames of 1080p NV12. 0 turns the memory limit off.
_DEFAULT_PROCESSING_QUEUE_MAX_MB = 256
_MAX_PROCESSING_QUEUE_MB = 4096
_DROP_LOG_INTERVAL_SEC = 60.0
_MAX_PROCESSING_WORKERS = 16
_DEFAULT_PROCESSING_WORKERS = 3
_DEFAULT_RTSP_TIMEOUT_US = 5_000_000  # 5s socket I/O timeout (FFmpeg -timeout, microseconds)
_DEFAULT_RECONNECT_SEC = 3.0
_DEFAULT_FFPROBE_TIMEOUT_SEC = 8.0
_DEFAULT_WATCHDOG_SEC = 90.0
_OFFLINE_LOG_INTERVAL_SEC = 60.0
_MAX_FFPROBE_TIMEOUT_SEC = 30.0
# Stream codec (ffprobe codec_name) -> Quick Sync decoder. Anything else is decoded in software.
_QSV_DECODERS = {"h264": "h264_qsv", "hevc": "hevc_qsv"}
# GPU connections in a row that gave no frame although the probe had just succeeded.
_HW_NO_FRAME_LIMIT = 3
_DEFAULT_HWACCEL_RETRY_SEC = 600.0


def _vaapi_device_from_env() -> Optional[str]:
    """auto: use the iGPU when the device node is visible. off: always software decode."""
    mode = os.environ.get("FFMPEG_HWACCEL", "auto").strip().lower()
    if mode in ("0", "off", "false", "software", "none", "sw"):
        return None
    device = os.environ.get("FFMPEG_VAAPI_DEVICE", "/dev/dri/renderD128").strip() or "/dev/dri/renderD128"
    if mode in ("auto", "") and not os.path.exists(device):
        return None
    if mode in ("auto", "", "vaapi", "on", "true", "1"):
        return device
    return None


def _stderr_is_hwaccel_failure(stderr_tail: str) -> bool:
    low = (stderr_tail or "").lower()
    return any(
        token in low
        for token in (
            "error creating a mfx session",
            "failed to set value",
            "device creation failed",
            "no va display",
            "no device available for decoder",
        )
    )

# Cached RTSP socket timeout CLI flag: "-timeout" (most builds) or "-stimeout" (some newer).
_rtsp_timeout_cli_flag: Optional[str] = None
_rtsp_timeout_flag_logged = False


def _env_float(key: str, default: float) -> float:
    v = os.getenv(key)
    if v is None or not str(v).strip():
        return default
    try:
        return float(v)
    except ValueError:
        return default


def _env_int(key: str, default: int) -> int:
    v = os.getenv(key)
    if v is None or not str(v).strip():
        return default
    try:
        return int(v)
    except ValueError:
        return default


def _rtsp_timeout_us_from_env() -> int:
    """CAPTURE_RTSP_TIMEOUT_US or legacy CAPTURE_RTSP_STIMEOUT_US."""
    if os.getenv("CAPTURE_RTSP_TIMEOUT_US"):
        return _env_int("CAPTURE_RTSP_TIMEOUT_US", _DEFAULT_RTSP_TIMEOUT_US)
    return _env_int("CAPTURE_RTSP_STIMEOUT_US", _DEFAULT_RTSP_TIMEOUT_US)


def _detect_rtsp_timeout_cli_flag() -> Optional[str]:
    """Pick -timeout or -stimeout from ffmpeg RTSP demuxer help (Docker often lacks -stimeout)."""
    override = (os.getenv("CAPTURE_RTSP_TIMEOUT_FLAG") or "").strip().lower()
    if override in ("none", "off", "0"):
        return None
    if override in ("timeout", "-timeout"):
        return "-timeout"
    if override in ("stimeout", "-stimeout"):
        return "-stimeout"
    try:
        r = subprocess.run(
            ["ffmpeg", "-hide_banner", "-h", "demuxer=rtsp"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        text = (r.stdout or "") + (r.stderr or "")
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("-stimeout ") or stripped.startswith("-stimeout\t"):
                return "-stimeout"
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("-timeout ") and "microsecond" in stripped.lower():
                return "-timeout"
        if "-timeout" in text:
            return "-timeout"
    except Exception:
        pass
    return "-timeout"


def _rtsp_socket_timeout_args(timeout_us: int) -> list[str]:
    global _rtsp_timeout_cli_flag, _rtsp_timeout_flag_logged
    if _rtsp_timeout_cli_flag is None:
        _rtsp_timeout_cli_flag = _detect_rtsp_timeout_cli_flag()
        if not _rtsp_timeout_flag_logged:
            _rtsp_timeout_flag_logged = True
            if _rtsp_timeout_cli_flag:
                print(
                    f"[Capture] RTSP socket timeout: {_rtsp_timeout_cli_flag} "
                    f"{timeout_us} us (CAPTURE_RTSP_TIMEOUT_US)"
                )
            else:
                print(
                    "[Capture] RTSP socket timeout flag disabled; "
                    "rely on CAPTURE_FRAME_STALL_SEC watchdog only"
                )
    if not _rtsp_timeout_cli_flag:
        return []
    return [_rtsp_timeout_cli_flag, str(timeout_us)]


def _frame_nbytes(frame) -> int:
    """Memory a queued frame holds (ndarray and Nv12Frame both report nbytes)."""
    try:
        return max(0, int(getattr(frame, "nbytes", 0) or 0))
    except (TypeError, ValueError):
        return 0


class _StreamProbeFailed(Exception):
    """ffprobe could not describe the stream, so no connection is opened."""


class SnapshotCaptureAgent:
    """Agent for capturing snapshots from camera."""

    def __init__(
        self,
        source: Union[int, str] = 0,
        fps: float = _DEFAULT_CAPTURE_FPS,
        width: int = 640,
        height: int = 480,
        camera_id: str = "camera_0",
        camera_type: str = "rtsp",
        processing_queue_max: int = _DEFAULT_PROCESSING_QUEUE_MAX,
        processing_workers: int = _DEFAULT_PROCESSING_WORKERS,
        processing_queue_max_mb: int = _DEFAULT_PROCESSING_QUEUE_MAX_MB,
    ):
        self.source = source
        self.fps = max(0.0, float(fps))
        self.width = width
        self.height = height
        self.camera_id = camera_id
        self.camera_type = camera_type
        self.frame_interval = (1.0 / self.fps) if self.fps > 0 else 0.0

        pq = int(processing_queue_max)
        self.processing_queue_max = min(_MAX_PROCESSING_QUEUE, max(1, pq))
        pw = int(processing_workers)
        self.processing_workers = min(_MAX_PROCESSING_WORKERS, max(1, pw))
        queue_mb = min(_MAX_PROCESSING_QUEUE_MB, max(0, int(processing_queue_max_mb)))
        self._queue_max_bytes = queue_mb * 1024 * 1024
        # Bytes held by frames waiting in processing_queue; changed by capture and workers.
        self._queued_bytes = 0
        self._queue_bytes_lock = threading.Lock()
        self.frames_dropped = 0
        self._drops_unreported = 0
        self._last_drop_log = float("-inf")

        self._input_for_ffmpeg: Optional[str] = None
        self.is_running = False
        self.capture_thread: Optional[threading.Thread] = None
        self.processing_threads: list[threading.Thread] = []
        self.processing_queue: Queue = Queue(maxsize=self.processing_queue_max)
        self.callback: Optional[Callable] = None
        self._ffmpeg_proc: Optional[subprocess.Popen] = None
        self._rtsp_timeout_us = _rtsp_timeout_us_from_env()
        self._reconnect_sec = max(1.0, _env_float("CAPTURE_RECONNECT_SEC", _DEFAULT_RECONNECT_SEC))
        self._ffprobe_timeout_sec = max(2.0, _env_float("CAPTURE_FFPROBE_TIMEOUT_SEC", _DEFAULT_FFPROBE_TIMEOUT_SEC))
        stall = _env_float("CAPTURE_FRAME_STALL_SEC", 0.0)
        if stall > 0:
            self._frame_stall_sec = stall
        elif self.fps > 0:
            self._frame_stall_sec = max(20.0, 5.0 + 3.0 / self.fps)
        else:
            self._frame_stall_sec = 25.0
        self._stream_healthy = False
        self.last_error = ""
        self.last_frame_unix = 0.0
        self._last_offline_log = 0.0
        self._last_frame_at = time.monotonic()
        # What the current connection was opened with; set from ffprobe on every connect.
        self._last_good_resolution: Tuple[int, int] = (0, 0)
        self._conn_hw_decoder: Optional[str] = None
        self._probe_failures = 0
        self._hw_no_frame_streak = 0
        self._hw_retry_at = 0.0
        self._hw_retry_sec = max(0.0, _env_float("CAPTURE_HWACCEL_RETRY_SEC", _DEFAULT_HWACCEL_RETRY_SEC))
        self._reconnect_attempts = 0
        watchdog = _env_float("CAPTURE_WATCHDOG_SEC", _DEFAULT_WATCHDOG_SEC)
        self._watchdog_sec = max(30.0, watchdog) if watchdog > 0 else 0.0
        self._watchdog_thread: Optional[threading.Thread] = None
        self._vaapi_device = _vaapi_device_from_env()
        self._vaapi_failed = False
        decode = f"qsv:{self._vaapi_device}" if self._vaapi_device else "software"
        print(
            f"[Capture Agent {self.camera_id}] Processing queue depth: {self.processing_queue_max}, "
            f"memory: {f'{queue_mb} MB' if queue_mb else 'unlimited'}, "
            f"workers: {self.processing_workers}, decode={decode} "
            f"(higher queue = more backlog tolerance, more latency/RAM if detection is slow)"
        )

    def start(self, callback: Optional[Callable] = None):
        if self.is_running:
            return
        self.callback = callback
        ctype = self.camera_type

        if ctype == "rtsp":
            self._input_for_ffmpeg = str(self.source).strip()
        elif ctype == "http":
            self._input_for_ffmpeg = str(self.source).strip()
        elif ctype == "file":
            self._input_for_ffmpeg = str(self.source).strip()
        else:
            self._input_for_ffmpeg = str(self.source).strip()

        self.is_running = True
        self._last_frame_at = time.monotonic()
        self.capture_thread = threading.Thread(target=self._capture_loop_ffmpeg, daemon=True)
        self.capture_thread.start()
        if self._watchdog_sec > 0:
            self._watchdog_thread = threading.Thread(
                target=self._watchdog_loop, name=f"capture-watchdog-{self.camera_id}", daemon=True
            )
            self._watchdog_thread.start()
        if self.callback is not None:
            for i in range(self.processing_workers):
                thread = threading.Thread(
                    target=self._processing_loop,
                    name=f"capture-proc-{self.camera_id}-{i}",
                    daemon=True,
                )
                thread.start()
                self.processing_threads.append(thread)
        if self.fps > 0:
            print(
                f"[Capture Agent {self.camera_id}] Capture started "
                f"(FFmpeg fps filter: {self.fps}; decoder is chosen per connection)"
            )
        else:
            print(f"[Capture Agent {self.camera_id}] Capture started (full decode rate; high CPU/bandwidth)")

    def stop(self):
        self.is_running = False
        self._force_kill_ffmpeg()
        if self._watchdog_thread:
            self._watchdog_thread.join(timeout=2.0)
            self._watchdog_thread = None
        if self.capture_thread:
            self.capture_thread.join(timeout=3.0)
        if self.processing_threads:
            for _ in self.processing_threads:
                while True:
                    try:
                        self.processing_queue.put_nowait(_PROCESS_SENTINEL)
                        break
                    except Full:
                        try:
                            self._forget_queued(self.processing_queue.get_nowait())
                        except Empty:
                            pass
            for thread in self.processing_threads:
                thread.join(timeout=10.0)
            self.processing_threads = []
        print(f"[Capture Agent {self.camera_id}] Capture stopped")

    def _rtsp_input_opts(self) -> list[str]:
        return ["-rtsp_transport", "tcp"] + _rtsp_socket_timeout_args(self._rtsp_timeout_us)

    def _probe_timeout_sec(self) -> float:
        """A camera that answers slowly gets more time on each failed try, up to a cap."""
        grown = self._ffprobe_timeout_sec * (1.0 + 0.5 * self._probe_failures)
        return min(max(self._ffprobe_timeout_sec, _MAX_FFPROBE_TIMEOUT_SEC), grown)

    def _probe_stream(self) -> tuple[int, int, str]:
        """(width, height, codec_name) of the video stream, or (0, 0, "") when it is not known."""
        inp = self._input_for_ffmpeg or str(self.source)
        cmd = [
            "ffprobe", "-v", "error", "-select_streams", "v:0",
            "-show_entries", "stream=codec_name,width,height", "-of", "default=nw=1",
        ]
        if self.camera_type == "rtsp":
            cmd += self._rtsp_input_opts() + [inp]
        else:
            cmd.append(inp)
        try:
            out = subprocess.run(
                cmd, capture_output=True, text=True, timeout=self._probe_timeout_sec(), check=False
            )
            if out.returncode != 0:
                return 0, 0, ""
            fields: dict[str, str] = {}
            for line in (out.stdout or "").splitlines():
                key, sep, value = line.strip().partition("=")
                if sep and key not in fields:
                    fields[key] = value.strip()
            w, h = int(fields.get("width", "0")), int(fields.get("height", "0"))
            if w > 0 and h > 0:
                return w, h, fields.get("codec_name", "").lower()
        except Exception:
            return 0, 0, ""
        return 0, 0, ""

    def _select_hw_decoder(self, codec: str, width: int, height: int) -> Optional[str]:
        """Quick Sync decoder for this stream, or None for software decode."""
        if not self._vaapi_device or self._vaapi_failed:
            return None
        if time.monotonic() < self._hw_retry_at:
            return None
        if width % 2 or height % 2:
            return None  # NV12 output needs even sizes
        return _QSV_DECODERS.get(codec)

    def _ffmpeg_hwaccel_args(self) -> list[str]:
        """Intel Quick Sync. VAAPI on ffmpeg 7 aborts the N150 decoder after one bad frame."""
        if not self._conn_hw_decoder:
            return []
        return [
            "-hwaccel", "qsv",
            "-qsv_device", self._vaapi_device,
            "-hwaccel_output_format", "qsv",
            "-c:v", self._conn_hw_decoder,
        ]

    def _ffmpeg_decode_prefix(self) -> list[str]:
        inp = self._input_for_ffmpeg or str(self.source)
        base = ["ffmpeg", "-y", "-nostdin", "-loglevel", "error"]
        hw = self._ffmpeg_hwaccel_args()
        if self.camera_type == "rtsp":
            return base + hw + self._rtsp_input_opts() + ["-i", inp]
        if self.camera_type == "http":
            return base + hw + ["-rw_timeout", "5000000", "-i", inp]
        if self.camera_type == "file":
            return base + hw + ["-i", inp]
        return base + hw + ["-i", inp]

    def _ffmpeg_output_suffix(self) -> list[str]:
        """Output raw BGR24. Use fps filter for steady sampling; avoid -r on rawvideo (dup/drop)."""
        out: list[str] = []
        if self._raw_is_nv12():
            vf = "hwdownload,format=nv12"
            if self.fps > 0:
                vf += f",fps={self.fps}"
            out.extend(["-vf", vf, "-f", "rawvideo", "-pix_fmt", "nv12", "-an", "-"])
            return out
        if self.fps > 0:
            out.extend(["-vf", f"fps={self.fps}"])
        out.extend(["-f", "rawvideo", "-pix_fmt", "bgr24", "-an", "-"])
        return out

    def _raw_is_nv12(self) -> bool:
        """GPU decode stays NV12. Software decode still sends BGR."""
        return bool(self._conn_hw_decoder)

    def _offer_processing(self, item: Tuple[float, np.ndarray]) -> None:
        """Enqueue for the worker; drop oldest pending frames if the queue is full.

        Full means the frame count or the memory limit, whichever is reached first."""
        self._last_frame_at = time.monotonic()
        size = _frame_nbytes(item[1])
        limit = self._queue_max_bytes
        while limit and self._queued_bytes + size > limit:
            if not self._drop_oldest_pending():
                break  # nothing is pending: one frame over the limit is still processed
        with self._queue_bytes_lock:
            # Before the put: a worker may take the frame and subtract it right away.
            self._queued_bytes += size
        while True:
            try:
                self.processing_queue.put_nowait(item)
                return
            except Full:
                self._drop_oldest_pending()

    def _drop_oldest_pending(self) -> bool:
        """Drop the oldest pending frame. False when the queue was already empty."""
        try:
            item = self.processing_queue.get_nowait()
        except Empty:
            return False
        self._forget_queued(item)
        if item is _PROCESS_SENTINEL:
            return True
        self.frames_dropped += 1
        self._drops_unreported += 1
        now = time.monotonic()
        if now - self._last_drop_log >= _DROP_LOG_INTERVAL_SEC:
            # Dropping was silent before; a store that falls behind should show it in the log.
            print(
                f"[Capture Agent {self.camera_id}] Detection is behind: dropped "
                f"{self._drops_unreported} pending frame(s) since the last report "
                f"(queue {self.processing_queue.qsize()} frames, "
                f"{self._queued_bytes // (1024 * 1024)} MB)"
            )
            self._drops_unreported = 0
            self._last_drop_log = now
        return True

    def _forget_queued(self, item) -> None:
        """Take a frame that left the queue off the memory count."""
        if item is _PROCESS_SENTINEL:
            return
        size = _frame_nbytes(item[1])
        with self._queue_bytes_lock:
            self._queued_bytes = max(0, self._queued_bytes - size)

    def _processing_loop(self) -> None:
        while True:
            try:
                item = self.processing_queue.get(timeout=0.5)
            except Empty:
                continue
            if item is _PROCESS_SENTINEL:
                break
            self._forget_queued(item)
            ts, frame = item
            if self.callback is None:
                continue
            try:
                self.callback(frame, ts)
            except Exception as e:
                print(f"[Capture Agent {self.camera_id}] Callback error: {e}")

    def _read_exact_with_timeout(self, stream, size: int, timeout_sec: float) -> Optional[bytes]:
        """Read exactly `size` bytes or None on timeout/EOF (avoids blocking forever when camera is down)."""
        deadline = time.monotonic() + timeout_sec
        chunks: list[bytes] = []
        remaining = size
        while remaining > 0 and self.is_running:
            wait = deadline - time.monotonic()
            if wait <= 0:
                return None
            try:
                ready, _, _ = select.select([stream], [], [], min(wait, 1.0))
            except (ValueError, OSError):
                return None
            if not ready:
                continue
            chunk = stream.read(remaining)
            if not chunk:
                return None
            chunks.append(chunk)
            remaining -= len(chunk)
        if remaining > 0:
            return None
        return b"".join(chunks)

    def _start_stderr_drain(self, proc: subprocess.Popen) -> tuple[list[bytes], threading.Thread]:
        chunks: list[bytes] = []

        def _run() -> None:
            if proc.stderr is None:
                return
            try:
                while proc.poll() is None:
                    block = proc.stderr.read(4096)
                    if not block:
                        break
                    chunks.append(block)
                    if sum(len(c) for c in chunks) > 12000:
                        del chunks[:-3]
            except Exception:
                pass

        thread = threading.Thread(target=_run, daemon=True)
        thread.start()
        return chunks, thread

    def _force_kill_ffmpeg(self) -> None:
        proc = self._ffmpeg_proc
        self._ffmpeg_proc = None
        self._stderr_drain_thread = None
        self._stderr_chunks = None
        if proc is None:
            return
        try:
            if proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, OSError, AttributeError):
                    try:
                        proc.kill()
                    except Exception:
                        pass
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
        except Exception:
            pass

    def _stop_ffmpeg(self, reason: str = "") -> None:
        proc = self._ffmpeg_proc
        self._ffmpeg_proc = None
        drain = getattr(self, "_stderr_drain_thread", None)
        stderr_chunks = getattr(self, "_stderr_chunks", None)
        self._stderr_drain_thread = None
        self._stderr_chunks = None
        if proc is None:
            return
        try:
            if proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                except (ProcessLookupError, OSError, AttributeError):
                    proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except Exception:
                    try:
                        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                    except (ProcessLookupError, OSError, AttributeError):
                        proc.kill()
                    try:
                        proc.wait(timeout=1.0)
                    except Exception:
                        pass
        except Exception:
            pass
        if drain is not None:
            drain.join(timeout=1.0)
        if reason:
            print(f"[Capture Agent {self.camera_id}] {reason}")

    def _resolve_frame_size(self) -> Tuple[int, int, int]:
        """Probe the stream and fix size and decoder for this connection.

        Raw video has no frame boundaries, so a guessed size would cut the byte stream into
        garbage frames that still look like a healthy camera. Without a probe: (0, 0, 0).
        """
        w, h, codec = self._probe_stream()
        if w <= 0 or h <= 0:
            self._probe_failures = min(self._probe_failures + 1, 8)
            self._conn_hw_decoder = None
            return 0, 0, 0
        self._probe_failures = 0
        decoder = self._select_hw_decoder(codec, w, h)
        if (w, h) != self._last_good_resolution or decoder != self._conn_hw_decoder:
            print(
                f"[Capture Agent {self.camera_id}] Stream {codec or '?'} {w}x{h}, "
                f"decode={decoder or 'software'}"
            )
        self._last_good_resolution = (w, h)
        self._conn_hw_decoder = decoder
        if decoder:
            return w, h, w * h * 3 // 2
        return w, h, w * h * 3

    def _note_hw_connection_result(self, got_frame: bool, stderr_tail: str) -> None:
        """Decide whether this camera keeps using the GPU decoder after a connection ended."""
        if got_frame:
            self._hw_no_frame_streak = 0
            return
        if _stderr_is_hwaccel_failure(stderr_tail):
            self._vaapi_failed = True
            print(
                f"[Capture Agent {self.camera_id}] Quick Sync device is not usable; "
                "using software decode"
            )
            return
        # The probe succeeded seconds ago, so the camera was reachable and the decoder is suspect.
        self._hw_no_frame_streak += 1
        if self._hw_no_frame_streak >= _HW_NO_FRAME_LIMIT:
            self._hw_no_frame_streak = 0
            if self._hw_retry_sec > 0:
                self._hw_retry_at = time.monotonic() + self._hw_retry_sec
                retry = f"retrying Quick Sync in {self._hw_retry_sec:.0f}s"
            else:
                self._vaapi_failed = True
                retry = "Quick Sync stays off for this camera"
            print(
                f"[Capture Agent {self.camera_id}] {_HW_NO_FRAME_LIMIT} Quick Sync connections "
                f"gave no frame; using software decode ({retry})"
            )

    def _watchdog_loop(self) -> None:
        while self.is_running:
            time.sleep(min(30.0, max(10.0, self._watchdog_sec / 3)))
            if not self.is_running:
                break
            stale = time.monotonic() - self._last_frame_at
            if stale < self._watchdog_sec:
                continue
            print(
                f"[Capture Agent {self.camera_id}] Watchdog: no frames for {stale:.0f}s "
                f"(limit {self._watchdog_sec:.0f}s) — forcing FFmpeg reconnect"
            )
            self._last_frame_at = time.monotonic()
            self._force_kill_ffmpeg()

    def _log_offline_periodic(self) -> None:
        now = time.time()
        if now - self._last_offline_log >= _OFFLINE_LOG_INTERVAL_SEC:
            self._last_offline_log = now
            print(
                f"[Capture Agent {self.camera_id}] Camera still offline; "
                f"retrying every {self._reconnect_sec:.0f}s"
            )

    def _mark_stream_lost(self, reason: str) -> None:
        self.last_error = reason or "stream lost"
        if self._stream_healthy:
            print(f"[Capture Agent {self.camera_id}] Stream lost ({reason})")
        self._stream_healthy = False

    def _mark_stream_restored(self) -> None:
        if not self._stream_healthy:
            print(f"[Capture Agent {self.camera_id}] Stream restored — camera back online")
        self._stream_healthy = True
        self.last_error = ""
        self.last_frame_unix = time.time()
        self._last_offline_log = 0.0

    def _capture_loop_ffmpeg(self):
        while self.is_running:
            disconnect_reason = ""
            self._reconnect_attempts += 1
            print(
                f"[Capture Agent {self.camera_id}] Connecting to camera "
                f"(attempt {self._reconnect_attempts})"
            )
            got_frame = False
            hw_used = False
            try:
                w, h, frame_size = self._resolve_frame_size()
                if frame_size <= 0:
                    raise _StreamProbeFailed("stream probe failed (camera offline or not answering)")
                hw_used = bool(self._conn_hw_decoder)
                cmd = self._ffmpeg_decode_prefix() + self._ffmpeg_output_suffix()
                proc_env = os.environ.copy()
                if self._ffmpeg_hwaccel_args():
                    proc_env.setdefault("LIBVA_DRIVER_NAME", "iHD")
                self._ffmpeg_proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    stdin=subprocess.DEVNULL,
                    start_new_session=True,
                    env=proc_env,
                )
                self._stderr_chunks, self._stderr_drain_thread = self._start_stderr_drain(
                    self._ffmpeg_proc
                )
                assert self._ffmpeg_proc.stdout is not None
                got_frame = False
                while self.is_running and self._ffmpeg_proc.poll() is None:
                    raw = self._read_exact_with_timeout(
                        self._ffmpeg_proc.stdout, frame_size, self._frame_stall_sec
                    )
                    if raw is None:
                        disconnect_reason = (
                            "no frame within {:.0f}s (camera offline or stalled)".format(
                                self._frame_stall_sec
                            )
                        )
                        break
                    if len(raw) != frame_size:
                        disconnect_reason = "incomplete frame"
                        break
                    if not self.is_running:
                        break
                    got_frame = True
                    self._mark_stream_restored()
                    current_time = time.time()
                    self.last_frame_unix = current_time
                    if self.callback is not None:
                        if self._raw_is_nv12():
                            nv = np.frombuffer(raw, dtype=np.uint8).reshape((h * 3 // 2, w)).copy()
                            frame = Nv12Frame(nv, w, h)
                        else:
                            frame = np.frombuffer(raw, dtype=np.uint8).reshape((h, w, 3)).copy()
                        self._offer_processing((current_time, frame))
                if self.is_running and not got_frame and not disconnect_reason:
                    code = self._ffmpeg_proc.poll() if self._ffmpeg_proc else None
                    disconnect_reason = f"ffmpeg exited (code={code})"
            except _StreamProbeFailed as e:
                disconnect_reason = str(e)
                if not self._stream_healthy:
                    self._log_offline_periodic()
            except Exception as e:
                disconnect_reason = str(e)
                print(f"[Capture Agent {self.camera_id}] Capture error: {e}")
            finally:
                proc = self._ffmpeg_proc
                stderr_tail = ""
                if drain := getattr(self, "_stderr_drain_thread", None):
                    drain.join(timeout=1.0)
                if chunks := getattr(self, "_stderr_chunks", None):
                    stderr_tail = b"".join(chunks).decode(errors="replace").strip()[-400:]
                elif proc is not None and proc.stderr is not None:
                    try:
                        err_b = proc.stderr.read()
                        stderr_tail = (err_b or b"").decode(errors="replace").strip()[-400:]
                    except Exception:
                        pass
                self._stop_ffmpeg()
                if self.is_running and hw_used:
                    self._note_hw_connection_result(got_frame, stderr_tail)
                if self.is_running and disconnect_reason:
                    self._mark_stream_lost(disconnect_reason)
                    if stderr_tail and not self._stream_healthy:
                        print(
                            f"[Capture Agent {self.camera_id}] FFmpeg: {stderr_tail}"
                        )
            if self.is_running:
                time.sleep(self._reconnect_sec)

    def update_fps(self, new_fps: float):
        self.fps = max(0.0, float(new_fps))
        self.frame_interval = (1.0 / self.fps) if self.fps > 0 else 0.0
        print(
            f"[Capture Agent {self.camera_id}] FPS set to {self.fps} "
            f"(applied on next FFmpeg reconnect after a stream error or restart)"
        )
