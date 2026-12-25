import json
import os
import threading
import time
import uuid
import io
import itertools
from collections import deque
import numpy as np
from concurrent.futures import ThreadPoolExecutor
from typing import Optional, Dict, Any, Tuple, List, Callable, Set

import yaml

from jpeg_utils import encode_jpeg_bgr

try:
    from confluent_kafka import Producer
    HAS_KAFKA = True
except ImportError:
    HAS_KAFKA = False

try:
    from minio import Minio
    import urllib3
    HAS_MINIO = True
except ImportError:
    HAS_MINIO = False
    urllib3 = None  # type: ignore[assignment,misc]

# Spilled JPEGs without a queue entry are tolerated up to this count before the byte limit
# goes looking for them (finding them means reading every queued record).
_UNQUEUED_SPILL_SLACK = 16
# A JPEG younger than this may belong to a crop that another thread is about to queue.
_UNQUEUED_SPILL_MIN_AGE_SEC = 120.0
# While over the byte limit, re-measure the disk at most this often; in between, the running
# total (every add and remove is recorded) decides.
_DISK_RESCAN_SEC = 60.0
# Below the limit, still re-measure this often: files the running total never saw (a JPEG
# whose queueing failed, anything written by hand) would otherwise go unnoticed.
_DISK_RESYNC_SEC = 600.0
# Oldest queue records remembered from one directory listing, for dropping at the item limit.
_OLDEST_QUEUED_CACHE = 1000
# Leftover spill is rare; looking for it means reading every queued record.
_ORPHAN_REPLAY_INTERVAL_SEC = 60.0


class KafkaSenderAgent:
    """Agent: crop → JPEG encode → MinIO.put_object() → Kafka.send(metadata + object_key).

    When Kafka is unreachable, metadata is queued on disk (FIFO) and replayed automatically
    when the broker recovers. Original detection timestamps are preserved on replay.
    """

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        topic: str = "snapshots",
        jpeg_quality: int = 75,
        minio_config: Optional[Dict[str, Any]] = None,
        resilience_config: Optional[Dict[str, Any]] = None,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.jpeg_quality = jpeg_quality
        self._minio_config = minio_config or {}
        self._use_minio = bool(self._minio_config.get("enabled")) and HAS_MINIO
        self._minio_client: Optional[Any] = None
        self._minio_bucket = self._minio_config.get("bucket", "crops")

        rc = resilience_config or {}
        self._reconnect_sec = float(rc.get("reconnect_sec", 15))
        self._offline_log_sec = float(rc.get("offline_log_sec", 60))
        self._broker_check_sec = float(rc.get("broker_check_sec", 10))
        self._delivery_timeout_sec = float(rc.get("delivery_timeout_sec", 10))
        self._minio_connect_timeout_sec = float(rc.get("minio_connect_timeout_sec", 10))
        self._minio_read_timeout_sec = float(rc.get("minio_read_timeout_sec", 60))
        self._buffer_enabled = bool(rc.get("buffer_enabled", True))
        self._buffer_max_items = int(rc.get("buffer_max_items", 340000))
        self._buffer_dir = str(rc.get("buffer_dir", "/app/config/kafka_buffer"))
        self._buffer_replay_batch = int(rc.get("buffer_replay_batch", 1000))
        self._buffer_replay_max_rounds = int(rc.get("buffer_replay_max_rounds", 30))
        self._drain_poll_sec = float(rc.get("drain_poll_sec", 2))
        self._buffer_max_bytes = rc.get("buffer_max_bytes")
        if self._buffer_max_bytes is not None:
            self._buffer_max_bytes = int(self._buffer_max_bytes)
        self._local_spill_enabled = bool(rc.get("local_spill_enabled", True))
        self._local_spill_dir = str(rc.get("local_spill_dir", "/app/config/kafka_spill"))
        self._drain_backlog_before_live = bool(rc.get("drain_backlog_before_live", True))
        self._replay_minio_workers = int(rc.get("replay_minio_workers", 8))
        self._replay_prefetch_ahead = int(rc.get("replay_prefetch_ahead", 32))
        # Queued crops sent to Kafka per wait for its confirmation; 1 waits after every crop.
        self._replay_kafka_batch = max(1, int(rc.get("replay_kafka_batch", 20)))
        self._replay_minio_retries = int(rc.get("replay_minio_retries", 3))

        if self.bootstrap_servers:
            self.bootstrap_servers = (
                str(self.bootstrap_servers).replace("http://", "").replace("https://", "").rstrip("/")
            )

        self._producer: Optional[Producer] = None
        self._minio_connected = False
        self._kafka_healthy = False
        self._kafka_lock = threading.Lock()
        # Reentrant: the queue helpers take it themselves and are also called while it is held.
        self._buffer_lock = threading.RLock()
        # Running totals, so queueing a crop does not list the queue or walk the spill directory.
        # None means "not measured yet". Lock order: _buffer_lock, then _stats_lock.
        self._stats_lock = threading.Lock()
        self._queued_count: Optional[int] = None
        self._disk_bytes: Optional[int] = None
        self._disk_scanned_at = 0.0
        self._unqueued_spill_pending = False
        self._oldest_queued: deque = deque()
        # Queue records the drain loop has taken for the batch it is sending. Set and read under
        # _buffer_lock. The limits must not drop these: both sides work on the oldest records,
        # and a crop could otherwise be sent and reported as dropped at the same time.
        self._replaying: Set[str] = set()
        self._wake = threading.Event()
        self._last_broker_check = float("-inf")
        self._next_orphan_replay = 0.0
        self._buffer_seq = 0
        self._buffer_enqueue_count = 0
        self._sent_count = 0
        self._reconnect_thread: Optional[threading.Thread] = None
        self._reconnect_stop = threading.Event()
        self._last_offline_log = 0.0
        self._kafka_unhealthy_reason = ""
        self._was_draining_backlog = False
        self._camera_prefix_cache: Dict[str, str] = {}
        self._camera_prefix_cache_mtime: float = 0.0

    def _producer_config(self) -> dict:
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "socket.timeout.ms": 30000,
            "metadata.max.age.ms": 300000,
            "message.timeout.ms": 120000,
            "acks": "1",
            "retries": 5,
            "retry.backoff.ms": 500,
        }

    def connect(self) -> bool:
        """Connect MinIO (required unless local spill) and attempt Kafka (optional at boot)."""
        if not HAS_KAFKA:
            print("[Kafka Sender Agent] ✗ confluent_kafka not installed. pip install confluent-kafka")
            return False
        if not self._use_minio and not self._local_spill_enabled:
            print(
                "[Kafka Sender Agent] ✗ MinIO is required (or enable local spill). "
                "Set minio.enabled: true in config."
            )
            return False

        if self._buffer_enabled:
            self._ensure_buffer_dir()
            self._init_buffer_seq()
            pending = self._buffer_count()
            spill = self._spill_jpg_count()
            if pending or spill:
                print(
                    f"[Kafka Sender Agent] Found backlog from previous run "
                    f"({pending} buffered, {spill} spill file(s))"
                )
                self._was_draining_backlog = True

        minio_ok = self._connect_minio()
        if not minio_ok and not self._local_spill_enabled:
            print("[Kafka Sender Agent] ✗ MinIO unreachable and local spill disabled")
            return False

        if self._connect_kafka():
            self._mark_kafka_healthy()
            print(
                f"[Kafka Sender Agent] ✓ Flow: JPEG → MinIO → Kafka. "
                f"bucket={self._minio_bucket}, topic={self.topic}"
            )
        else:
            self._mark_kafka_unhealthy("broker unreachable at startup")
            print(
                f"[Kafka Sender Agent] Kafka offline at startup (capture continues). "
                f"MinIO={'ok' if minio_ok else 'offline/spill'}. topic={self.topic}"
            )
        return True

    def _minio_http_client(self, maxsize: int = 10) -> Any:
        if urllib3 is None:
            raise RuntimeError("urllib3 required for MinIO timeouts")
        return urllib3.PoolManager(
            timeout=urllib3.Timeout(
                connect=self._minio_connect_timeout_sec,
                read=self._minio_read_timeout_sec,
            ),
            maxsize=max(4, maxsize),
            cert_reqs="CERT_REQUIRED" if self._minio_config.get("secure") else "CERT_NONE",
        )

    def _create_minio_client(self, pool_size: Optional[int] = None) -> Any:
        endpoint = (
            self._minio_config.get("endpoint", "localhost:9000")
            .replace("http://", "")
            .replace("https://", "")
            .rstrip("/")
        )
        secure = self._minio_config.get("secure", False)
        http_max = pool_size if pool_size is not None else max(10, self._replay_minio_workers + 2)
        client = Minio(
            endpoint,
            access_key=self._minio_config.get("access_key", "minioadmin"),
            secret_key=self._minio_config.get("secret_key", "minioadmin"),
            secure=secure,
            http_client=self._minio_http_client(maxsize=http_max),
        )
        if not client.bucket_exists(self._minio_bucket):
            client.make_bucket(self._minio_bucket)
        return client

    def _connect_minio(self) -> bool:
        if not self._use_minio:
            return False
        try:
            self._minio_client = self._create_minio_client()
            self._minio_connected = True
            return True
        except Exception as e:
            print(f"[Kafka Sender Agent] MinIO connect failed: {e}")
            self._minio_client = None
            self._minio_connected = False
            return False

    def _connect_kafka(self) -> bool:
        if not HAS_KAFKA:
            return False
        try:
            with self._kafka_lock:
                if self._producer is None:
                    self._producer = Producer(self._producer_config())
                self._producer.list_topics(timeout=self._broker_check_sec)
            return True
        except Exception as e:
            with self._kafka_lock:
                self._producer = None
            print(f"[Kafka Sender Agent] Kafka connect/check failed: {e}")
            return False

    def _spill_jpg_count(self) -> int:
        if not self._local_spill_enabled or not os.path.isdir(self._local_spill_dir):
            return 0
        total = 0
        for root, _dirs, files in os.walk(self._local_spill_dir):
            total += sum(
                1 for name in files if name.endswith(".jpg") and not name.endswith(".tmp")
            )
        return total

    def _has_backlog(self) -> bool:
        return self._buffer_count() > 0 or self._spill_jpg_count() > 0

    def _should_store_locally(self) -> bool:
        """Keep new crops on disk while replay queue is non-empty (FIFO drain before live)."""
        return self._drain_backlog_before_live and self._has_backlog()

    def _check_backlog_drained(self) -> None:
        draining = self._should_store_locally()
        if self._was_draining_backlog and not draining:
            print("[Kafka Sender Agent] Backlog drained — live publishing resumed")
        self._was_draining_backlog = draining

    def _mark_kafka_healthy(self) -> None:
        with self._kafka_lock:
            was_unhealthy = not self._kafka_healthy
            self._kafka_healthy = True
            self._kafka_unhealthy_reason = ""
        if was_unhealthy:
            if self._should_store_locally():
                pending = self._buffer_count()
                spill = self._spill_jpg_count()
                print(
                    "[Kafka Sender Agent] Kafka recovered — draining backlog before live "
                    f"({pending} buffered, {spill} spill file(s))"
                )
                self._was_draining_backlog = True
            else:
                print("[Kafka Sender Agent] Kafka recovered — publishing resumed")

    def _mark_kafka_unhealthy(self, reason: str) -> None:
        with self._kafka_lock:
            was_healthy = self._kafka_healthy
            self._kafka_healthy = False
            self._kafka_unhealthy_reason = reason or "unknown"
            self._producer = None
        if was_healthy:
            print(f"[Kafka Sender Agent] Kafka offline: {reason} (capture continues)")

    def start_auto_reconnect(self) -> None:
        if self._reconnect_thread and self._reconnect_thread.is_alive():
            return
        self._reconnect_stop.clear()
        self._reconnect_thread = threading.Thread(
            target=self._reconnect_loop,
            name="kafka-reconnect",
            daemon=True,
        )
        self._reconnect_thread.start()
        print(
            f"[Kafka Sender Agent] Auto-reconnect started "
            f"(retry every {self._reconnect_sec:.0f}s)"
        )

    def stop_auto_reconnect(self) -> None:
        self._reconnect_stop.set()
        self._wake.set()
        if self._reconnect_thread and self._reconnect_thread.is_alive():
            self._reconnect_thread.join(timeout=5)

    def _drain_buffer_when_healthy(self) -> None:
        """Replay multiple batches per wake cycle while Kafka is up."""
        # The loop now also wakes for every new crop; the broker check keeps its old pace
        # (a failed send marks Kafka unhealthy on its own).
        now = time.monotonic()
        if now - self._last_broker_check >= self._drain_poll_sec:
            self._last_broker_check = now
            with self._kafka_lock:
                if self._producer:
                    self._producer.list_topics(timeout=self._broker_check_sec)

        rounds = 0
        while self._kafka_healthy and self._has_backlog() and rounds < self._buffer_replay_max_rounds:
            before = self._buffer_count()
            self._replay_buffer()
            rounds += 1
            if self._buffer_count() >= before:
                break

    def _reconnect_loop(self) -> None:
        while not self._reconnect_stop.is_set():
            try:
                if self._use_minio and not self._minio_connected:
                    self._connect_minio()
                if (
                    self._use_minio
                    and self._minio_connected
                    and time.monotonic() >= self._next_orphan_replay
                ):
                    self._next_orphan_replay = time.monotonic() + _ORPHAN_REPLAY_INTERVAL_SEC
                    self._replay_orphan_spill_batch()

                if self._kafka_healthy:
                    try:
                        self._drain_buffer_when_healthy()
                    except Exception as e:
                        self._mark_kafka_unhealthy(str(e))
                else:
                    now = time.time()
                    if now - self._last_offline_log >= self._offline_log_sec:
                        pending = self._buffer_count()
                        print(
                            f"[Kafka Sender Agent] Kafka still offline; retrying every "
                            f"{self._reconnect_sec:.0f}s "
                            f"({pending} buffered)"
                        )
                        self._last_offline_log = now
                    if self._connect_kafka():
                        self._mark_kafka_healthy()
                        try:
                            self._drain_buffer_when_healthy()
                        except Exception as e:
                            self._mark_kafka_unhealthy(str(e))
            except Exception as e:
                print(f"[Kafka Sender Agent] Reconnect loop error: {e}")

            sleep_sec = self._drain_poll_sec if self._has_backlog() else self._reconnect_sec
            self._wait_for_work(sleep_sec)

    def _wait_for_work(self, timeout: float) -> None:
        """Sleep until the timer, a stop request, or a newly queued crop that Kafka can take."""
        deadline = time.monotonic() + timeout
        while not self._reconnect_stop.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            if self._wake.wait(remaining):
                self._wake.clear()
                if self._kafka_healthy:
                    return
                # Kafka is down: a new crop does not make the next reconnect attempt due sooner.

    def disconnect(self) -> None:
        self.stop_auto_reconnect()
        with self._kafka_lock:
            if self._producer:
                try:
                    self._producer.flush(timeout=10)
                except Exception:
                    pass
                self._producer = None
        self._minio_client = None
        self._minio_connected = False
        self._kafka_healthy = False
        print("[Kafka Sender Agent] Disconnected")

    def _ensure_buffer_dir(self) -> None:
        os.makedirs(self._buffer_dir, exist_ok=True)
        if self._local_spill_enabled:
            os.makedirs(self._local_spill_dir, exist_ok=True)

    def _list_buffer_files(self) -> List[str]:
        if not os.path.isdir(self._buffer_dir):
            return []
        names = [
            n for n in os.listdir(self._buffer_dir)
            if n.endswith(".json") and not n.endswith(".tmp")
        ]
        names.sort()
        return [os.path.join(self._buffer_dir, n) for n in names]

    def _buffer_count(self) -> int:
        count = self._queued_count
        if count is not None:
            return count
        with self._buffer_lock:
            return self._recount_queue(self._list_buffer_files())

    def _recount_queue(self, files: List[str]) -> int:
        """Take a fresh directory listing as the truth. Caller holds _buffer_lock."""
        with self._stats_lock:
            self._queued_count = len(files)
        return len(files)

    def _track(self, count: int = 0, size: int = 0) -> None:
        """Record a queue record or bytes added (+) or removed (-) on disk."""
        with self._stats_lock:
            if count and self._queued_count is not None:
                self._queued_count = max(0, self._queued_count + count)
            if size and self._disk_bytes is not None:
                self._disk_bytes = max(0, self._disk_bytes + size)

    def _unlink(self, path: str) -> int:
        """os.remove that also takes the file off the running disk total. Raises like os.remove."""
        size = os.path.getsize(path)
        os.remove(path)
        self._track(size=-size)
        return size

    def _remove_buffer_record(self, path: str) -> int:
        """Remove one queue record and keep the running totals right. Raises like os.remove."""
        size = self._unlink(path)
        self._track(count=-1)
        return size

    def _buffer_bytes(self) -> int:
        """Measure queue + spill on disk. Costs one stat per file, so not for the per-crop path."""
        with self._buffer_lock:
            files = self._list_buffer_files()
            total = 0
            for path in files:
                try:
                    total += os.path.getsize(path)
                except OSError:
                    pass
            jpgs = 0
            if self._local_spill_enabled and os.path.isdir(self._local_spill_dir):
                for root, _dirs, names in os.walk(self._local_spill_dir):
                    for name in names:
                        try:
                            total += os.path.getsize(os.path.join(root, name))
                        except OSError:
                            continue
                        if name.endswith(".jpg"):
                            jpgs += 1
            with self._stats_lock:
                self._queued_count = len(files)
                self._disk_bytes = total
            self._disk_scanned_at = time.monotonic()
            # More JPEGs than queue records: some have no record and only this scan can see them.
            self._unqueued_spill_pending = jpgs > len(files) + _UNQUEUED_SPILL_SLACK
            return total

    def _init_buffer_seq(self) -> None:
        files = self._list_buffer_files()
        self._recount_queue(files)
        if not files:
            self._buffer_seq = 0
            return
        last_name = os.path.basename(files[-1])
        try:
            self._buffer_seq = int(last_name.split("_", 1)[0])
        except (ValueError, IndexError):
            self._buffer_seq = len(files)

    def _next_buffer_seq(self) -> int:
        self._buffer_seq += 1
        return self._buffer_seq

    def _discard_corrupt_buffer_file(self, path: str, reason: str) -> None:
        name = os.path.basename(path)
        try:
            self._remove_buffer_record(path)
            print(f"[Kafka Sender Agent] Dropped corrupt buffer file {name}: {reason}")
        except OSError as e:
            print(f"[Kafka Sender Agent] Failed to drop corrupt buffer file {name}: {e}")

    def _read_buffer_record(self, path: str) -> Optional[Tuple[dict, str]]:
        """Load one buffer JSON; discard and return None when file is corrupt."""
        try:
            if os.path.getsize(path) <= 0:
                self._discard_corrupt_buffer_file(path, "empty file")
                return None
            with open(path, encoding="utf-8") as f:
                record = json.load(f)
        except json.JSONDecodeError as e:
            self._discard_corrupt_buffer_file(path, f"invalid JSON ({e})")
            return None
        except OSError as e:
            print(f"[Kafka Sender Agent] Cannot read buffer file {os.path.basename(path)}: {e}")
            return None

        if not isinstance(record, dict):
            self._discard_corrupt_buffer_file(path, "root is not an object")
            return None
        payload = record.get("payload")
        if not isinstance(payload, dict):
            self._discard_corrupt_buffer_file(path, "missing payload object")
            return None
        camera_key = record.get("camera_key") or payload.get("camera_id", "unknown")
        return payload, str(camera_key)

    def _is_kafka_transport_error(self, exc: BaseException) -> bool:
        if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
            return True
        msg = str(exc).lower()
        needles = (
            "kafka",
            "broker",
            "transport",
            "timed out",
            "connection",
            "disconnect",
        )
        return any(n in msg for n in needles)

    def _remove_spill_file(self, local_path: str) -> int:
        """Delete a spilled JPEG and its .meta.json; return the bytes freed."""
        freed = 0
        for path in (local_path, local_path + ".meta.json"):
            try:
                freed += self._unlink(path)
            except OSError:
                pass
        return freed

    def _pop_droppable(self) -> Optional[str]:
        while self._oldest_queued:
            path = self._oldest_queued.popleft()
            # Skip what the drain loop is sending now, and what it has sent since the listing.
            if path not in self._replaying and os.path.exists(path):
                return path
        return None

    def _next_oldest_queued(self) -> Optional[str]:
        """Oldest queue record that may be dropped. One directory listing serves many calls.

        None when the queue is empty or all of it is on its way to Kafka. Caller holds
        _buffer_lock."""
        path = self._pop_droppable()
        if path is None:
            files = self._list_buffer_files()
            self._recount_queue(files)
            # Records are only ever added with a higher sequence number, so the oldest
            # ones seen now stay the oldest until they are gone.
            droppable = (f for f in files if f not in self._replaying)
            self._oldest_queued.extend(itertools.islice(droppable, _OLDEST_QUEUED_CACHE))
            path = self._pop_droppable()
        return path

    def _drop_oldest_buffered(self, reason: str) -> Optional[int]:
        """Drop the oldest queued crop together with its spilled JPEG.

        Returns the bytes freed, or None when nothing could be dropped."""
        oldest = self._next_oldest_queued()
        if oldest is None:
            return None
        visitor_ts = None
        local_path = None
        try:
            with open(oldest, encoding="utf-8") as f:
                record = json.load(f)
            payload = record.get("payload", {})
            visitor_ts = payload.get("timestamp")
            if payload.get("local_spill"):
                local_path = payload.get("local_path")
        except Exception:
            pass
        try:
            freed = self._remove_buffer_record(oldest)
        except OSError as e:
            print(f"[Kafka Sender Agent] Failed to drop oldest buffer file: {e}")
            return None
        if local_path:
            # The JPEG is what takes the space; left behind it would never reach Kafka anyway.
            freed += self._remove_spill_file(str(local_path))
        print(
            f"[Kafka Sender Agent] {reason}; "
            f"dropped oldest queued crop (visitor_ts={visitor_ts}) — storing newest instead"
        )
        return freed

    def _drop_unqueued_spill(self, need: int, keep_path: Optional[str]) -> bool:
        """Delete the oldest spilled JPEGs no queue entry points to, until `need` bytes are freed.

        Returns True while more of them are left for a later call."""
        queued = self._buffered_spill_paths()
        keep = os.path.normpath(keep_path) if keep_path else None
        cutoff = time.time() - _UNQUEUED_SPILL_MIN_AGE_SEC
        candidates = []
        for root, _dirs, files in os.walk(self._local_spill_dir):
            for name in files:
                if not name.endswith(".jpg"):
                    continue
                path = os.path.normpath(os.path.join(root, name))
                if path == keep or path in queued:
                    continue
                try:
                    if os.path.getmtime(path) > cutoff:
                        continue  # may belong to a crop another thread is about to queue
                except OSError:
                    continue
                candidates.append(path)
        candidates.sort(key=os.path.basename)  # file names start with the capture time in ms
        freed = 0
        dropped = 0
        for path in candidates:
            if freed > need:
                break
            freed += self._remove_spill_file(path)
            dropped += 1
        if dropped:
            print(
                f"[Kafka Sender Agent] Buffer over {self._buffer_max_bytes} bytes; "
                f"dropped {dropped} spilled JPEG(s) that had no queue entry"
            )
        return dropped < len(candidates)

    def _enforce_buffer_byte_limit(self, incoming_path: Optional[str]) -> None:
        """Free space until buffer + spill fit under buffer_max_bytes. Caller holds _buffer_lock."""
        limit = self._buffer_max_bytes
        measured = self._disk_bytes
        age = time.monotonic() - self._disk_scanned_at
        if (
            measured is None
            or age >= _DISK_RESYNC_SEC
            or (measured >= limit and age >= _DISK_RESCAN_SEC)
        ):
            measured = self._buffer_bytes()
        if measured < limit:
            return
        # Dropping queued crops cannot free JPEGs the queue does not point to, so those go first.
        # A little extra is freed so the next crops do not each need another pass over the queue.
        if self._unqueued_spill_pending:
            self._unqueued_spill_pending = self._drop_unqueued_spill(
                measured - limit + limit // 100, incoming_path
            )
        while self._disk_bytes >= limit:
            if self._drop_oldest_buffered(f"Buffer over {limit} bytes") is None:
                break

    @staticmethod
    def _spill_size(local_path: Optional[str]) -> int:
        """Bytes a spilled crop takes on disk: the JPEG and its .meta.json."""
        if not local_path:
            return 0
        total = 0
        for path in (local_path, local_path + ".meta.json"):
            try:
                total += os.path.getsize(path)
            except OSError:
                pass
        return total

    def _enqueue_buffer(self, payload: dict, camera_key: str) -> bool:
        if not self._buffer_enabled:
            return False
        with self._buffer_lock:
            while self._buffer_count() >= self._buffer_max_items:
                if self._drop_oldest_buffered(f"Buffer full ({self._buffer_max_items})") is None:
                    break
            if self._buffer_max_bytes:
                incoming = payload.get("local_path") if payload.get("local_spill") else None
                # The JPEG of this crop is already on disk but not yet in the running total.
                # (A fresh measurement inside the call below would include it anyway.)
                self._track(size=self._spill_size(incoming))
                self._enforce_buffer_byte_limit(incoming)

            seq = self._next_buffer_seq()
            filename = f"{seq:012d}_{uuid.uuid4().hex[:8]}.json"
            path = os.path.join(self._buffer_dir, filename)
            record = {
                "payload": payload,
                "camera_key": camera_key,
                "queued_at": time.time(),
            }
            tmp_path = path + ".tmp"
            try:
                with open(tmp_path, "w", encoding="utf-8") as f:
                    json.dump(record, f, ensure_ascii=False)
                os.replace(tmp_path, path)
            except Exception as e:
                try:
                    if os.path.exists(tmp_path):
                        os.remove(tmp_path)
                except OSError:
                    pass
                print(f"[Kafka Sender Agent] Buffer enqueue failed: {e}")
                return False

            try:
                record_size = os.path.getsize(path)
            except OSError:
                record_size = 0
            self._track(count=1, size=record_size)
            self._wake.set()  # let the drain loop send it now instead of at its next timer
            self._buffer_enqueue_count += 1
            if self._buffer_enqueue_count == 1 or self._buffer_enqueue_count % 25 == 0:
                print(
                    f"[Kafka Sender Agent] Buffered crop #{self._buffer_enqueue_count} "
                    f"(visitor_ts={payload.get('timestamp')}, queue={self._buffer_count()})"
                )
            return True

    def _send_kafka_payload(self, payload: dict, camera_key: str) -> None:
        """Send one message and wait until Kafka has confirmed it. Raises if it did not."""
        error = self._send_kafka_batch([(payload, camera_key)])[0]
        if error is not None:
            raise error

    def _send_kafka_batch(
        self, messages: List[Tuple[dict, str]]
    ) -> List[Optional[Exception]]:
        """Hand messages to Kafka in order and wait once for all of them.

        Returns one entry per message: None when the broker confirmed it, otherwise why it
        did not. Waiting once for a group costs one trip to the broker; waiting after every
        message costs one trip each. Raises only when there is no producer at all.
        """
        confirmed = object()
        outcomes: List[Any] = [None] * len(messages)  # None here: not handed to Kafka yet
        handed_over = 0

        def _on_delivery(index: int) -> Callable[[Any, Any], None]:
            def _callback(err, _msg):
                # err is the client's own error object; not every version can be raised.
                outcomes[index] = (
                    confirmed if err is None else RuntimeError(f"Kafka delivery failed: {err}")
                )

            return _callback

        with self._kafka_lock:
            producer = self._producer
            if producer is None:
                raise RuntimeError("Kafka producer not connected")
            for index, (payload, camera_key) in enumerate(messages):
                value = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                try:
                    producer.produce(
                        self.topic,
                        value=value,
                        key=camera_key.encode("utf-8"),
                        callback=_on_delivery(index),
                    )
                except Exception as e:  # e.g. BufferError: the producer's own queue is full
                    outcomes[index] = e
                    break  # the rest would overtake this one
                handed_over += 1
                producer.poll(0)
            remaining = producer.flush(timeout=self._delivery_timeout_sec)

        for index, outcome in enumerate(outcomes):
            if outcome is confirmed:
                outcomes[index] = None
            elif outcome is None and index < handed_over:
                outcomes[index] = TimeoutError(
                    f"Kafka flush timed out ({remaining} message(s) still in queue)"
                )
            elif outcome is None:
                outcomes[index] = RuntimeError("not sent: an earlier message was not accepted")

        sent = sum(1 for outcome in outcomes if outcome is None)
        if (self._sent_count + sent) // 50 > self._sent_count // 50:
            print(f"[Kafka Sender Agent] Published {self._sent_count + sent} messages")
        self._sent_count += sent
        return outcomes

    def _send_replay_group(self, group: List[Tuple[str, dict, str]]) -> Tuple[int, bool]:
        """Send queued records (path, payload, key) as one group and empty the list.

        Every record Kafka confirmed is removed from the queue, also when another one in
        the group failed: keeping it would send it a second time on the next round.
        Returns how many were sent and whether all of them were.
        """
        if not group:
            return 0, True
        try:
            outcomes = self._send_kafka_batch([(payload, key) for _path, payload, key in group])
        except Exception as e:
            outcomes = [e] * len(group)

        sent = 0
        failed: Optional[Tuple[str, Exception]] = None
        for (path, _payload, _key), error in zip(group, outcomes):
            if error is not None:
                failed = failed or (path, error)
                continue
            sent += 1
            try:
                self._remove_buffer_record(path)
            except OSError as e:
                print(
                    f"[Kafka Sender Agent] Sent {os.path.basename(path)} but could not "
                    f"remove it from the queue: {e}"
                )
        del group[:]

        if failed is None:
            return sent, True
        path, error = failed
        print(f"[Kafka Sender Agent] Replay stopped at {os.path.basename(path)}: {error}")
        if self._is_kafka_transport_error(error):
            self._mark_kafka_unhealthy(str(error))
        return sent, False

    @staticmethod
    def _slug(value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = str(value or "").strip()
        value = "".join(c for c in value if c.isprintable() or c.isspace()).strip()
        if not value:
            return None
        value = value.lower().replace(" ", "-")
        value = "".join(c for c in value if c.isalnum() or c in "-_")
        return value or None

    def _camera_crop_prefixes(self) -> Dict[str, str]:
        path = os.getenv("CAMERAS_CONFIG_PATH", "/app/config/cameras.yaml")
        try:
            mtime = os.path.getmtime(path)
        except OSError:
            return self._camera_prefix_cache

        if mtime == self._camera_prefix_cache_mtime and self._camera_prefix_cache:
            return self._camera_prefix_cache

        prefixes: Dict[str, str] = {}
        try:
            with open(path, encoding="utf-8") as f:
                doc = yaml.safe_load(f) or {}
            cameras = doc.get("cameras") if isinstance(doc, dict) else doc
            if not isinstance(cameras, list):
                cameras = []
            for cam in cameras:
                if not isinstance(cam, dict):
                    continue
                camera_id = str(cam.get("camera_id") or "").strip()
                if not camera_id:
                    continue
                path_parts = ["crops"]
                cam_slug = self._slug(cam.get("name"))
                if cam_slug:
                    path_parts.append(cam_slug)
                building_id = cam.get("building_id")
                if building_id:
                    path_parts.append(str(building_id))
                path_parts.append(camera_id)
                prefixes[camera_id] = "/".join(path_parts)
        except Exception as e:
            print(f"[Kafka Sender Agent] Camera prefix load failed: {e}")
            return self._camera_prefix_cache

        self._camera_prefix_cache = prefixes
        self._camera_prefix_cache_mtime = mtime
        return prefixes

    def _clear_spill_payload_refs(self, payload: dict, local_path: Optional[str] = None) -> None:
        payload.pop("local_spill", None)
        payload.pop("local_path", None)
        if local_path:
            meta_path = local_path + ".meta.json"
            try:
                if os.path.isfile(meta_path):
                    self._unlink(meta_path)
            except OSError:
                pass

    def _object_exists(self, client: Any, bucket: str, object_key: str) -> bool:
        """True if object is in MinIO.

        Uses list_objects(prefix=object_key) rather than stat/get_object: some
        deployments grant PutObject + ListBucket but deny HeadObject/GetObject,
        so stat_object would raise AccessDenied even for existing objects.
        Transient errors propagate (caller retries/stops); a clean empty listing
        means the object is genuinely absent (so the caller may discard)."""
        for obj in client.list_objects(bucket, prefix=object_key, recursive=True):
            if obj.object_name == object_key:
                return True
        return False

    def _upload_spill_to_minio_with_client(self, payload: dict, client: Any) -> None:
        local_path = payload.get("local_path")
        object_key = payload.get("object_key")
        bucket = payload.get("bucket", self._minio_bucket)
        if not object_key:
            raise ValueError("payload missing object_key for spill upload")

        if local_path and os.path.isfile(local_path):
            with open(local_path, "rb") as f:
                data = f.read()
            client.put_object(
                bucket,
                object_key,
                data=io.BytesIO(data),
                length=len(data),
                content_type="image/jpeg",
            )
            try:
                self._unlink(local_path)
            except OSError:
                pass
            self._clear_spill_payload_refs(payload, local_path)
            return

        if local_path and not os.path.isfile(local_path):
            # Local file gone. Either the upload already succeeded (and Kafka failed
            # afterwards, so this is a retry) or the spill file was truly lost.
            # Confirm against MinIO so we never drop metadata for an image that IS
            # stored (which would orphan it) and never send Kafka for one that isn't.
            if self._object_exists(client, bucket, object_key):
                print(
                    f"[Kafka Sender Agent] Spill file absent but {bucket}/{object_key} "
                    f"already in MinIO; sending Kafka"
                )
                self._clear_spill_payload_refs(payload, local_path)
                return
            raise FileNotFoundError(
                f"spill JPEG missing and not in MinIO: {local_path}"
            )

        # No local_path at all — orphan spill batch likely uploaded it already.
        if object_key and not self._object_exists(client, bucket, object_key):
            raise FileNotFoundError(
                f"spill payload has no local file and {bucket}/{object_key} not in MinIO"
            )
        self._clear_spill_payload_refs(payload, local_path)

    def _upload_spill_to_minio(self, payload: dict) -> None:
        if not self._minio_client:
            if not self._connect_minio():
                raise RuntimeError("MinIO unavailable for spill upload")
        self._upload_spill_to_minio_with_client(payload, self._minio_client)

    def _replay_minio_upload(self, payload: dict, client: Any) -> None:
        """Upload one spill file during replay; retries without blocking other workers."""
        if not payload.get("local_spill"):
            return
        last_err: Optional[BaseException] = None
        attempts = max(1, self._replay_minio_retries)
        for attempt in range(attempts):
            try:
                self._upload_spill_to_minio_with_client(payload, client)
                return
            except FileNotFoundError:
                # Definitive: file gone and object not in MinIO. Retrying won't help.
                raise
            except Exception as e:
                last_err = e
                if attempt + 1 < attempts:
                    time.sleep(0.5 * (attempt + 1))
        if last_err is not None:
            raise last_err

    def _ensure_payload_in_minio(self, payload: dict) -> None:
        """Upload spill files before Kafka; direct uploads are already in MinIO."""
        if not self._use_minio:
            return
        if payload.get("local_spill"):
            self._upload_spill_to_minio(payload)

    def _buffered_spill_paths(self) -> set:
        paths: set = set()
        for path in self._list_buffer_files():
            try:
                with open(path, encoding="utf-8") as f:
                    record = json.load(f)
                payload = record.get("payload") or {}
                local_path = payload.get("local_path")
                if payload.get("local_spill") and local_path:
                    paths.add(os.path.normpath(str(local_path)))
            except Exception:
                continue
        return paths

    def _replay_orphan_spill_batch(self) -> None:
        """Upload spilled JPEGs not referenced by pending kafka_buffer entries."""
        if not self._local_spill_enabled or not self._minio_client:
            return
        if not os.path.isdir(self._local_spill_dir):
            return

        buffered_spill_paths = self._buffered_spill_paths()
        prefixes = self._camera_crop_prefixes()
        if not prefixes:
            return

        uploaded = 0
        for camera_id in sorted(os.listdir(self._local_spill_dir)):
            spill_dir = os.path.join(self._local_spill_dir, camera_id)
            if not os.path.isdir(spill_dir):
                continue
            prefix = prefixes.get(camera_id)
            if not prefix:
                continue
            names = sorted(
                n for n in os.listdir(spill_dir)
                if n.endswith(".jpg") and not n.endswith(".tmp")
            )
            for name in names[: self._buffer_replay_batch]:
                local_path = os.path.join(spill_dir, name)
                if os.path.normpath(local_path) in buffered_spill_paths:
                    continue
                meta_path = local_path + ".meta.json"
                object_key = None
                bucket = self._minio_bucket
                if os.path.isfile(meta_path):
                    try:
                        with open(meta_path, encoding="utf-8") as f:
                            meta = json.load(f)
                        object_key = meta.get("object_key")
                        bucket = meta.get("bucket", bucket)
                    except Exception:
                        object_key = None
                if not object_key and prefix:
                    object_key = f"{prefix}/{name}"
                if not object_key:
                    continue
                try:
                    with open(local_path, "rb") as f:
                        data = f.read()
                    self._minio_client.put_object(
                        bucket,
                        object_key,
                        data=io.BytesIO(data),
                        length=len(data),
                        content_type="image/jpeg",
                    )
                    self._unlink(local_path)
                    if os.path.isfile(meta_path):
                        self._unlink(meta_path)
                    uploaded += 1
                except Exception as e:
                    print(
                        f"[Kafka Sender Agent] Orphan spill upload stopped at "
                        f"{object_key}: {e}"
                    )
                    self._minio_client = None
                    self._minio_connected = False
                    break
            if not self._minio_connected:
                break

        if uploaded:
            remaining = sum(
                len([
                    n for n in os.listdir(os.path.join(self._local_spill_dir, cid))
                    if n.endswith(".jpg") and not n.endswith(".tmp")
                ])
                for cid in os.listdir(self._local_spill_dir)
                if os.path.isdir(os.path.join(self._local_spill_dir, cid))
            )
            print(
                f"[Kafka Sender Agent] Uploaded {uploaded} orphan spill crop(s) to MinIO "
                f"({remaining} remaining locally)"
            )
        self._check_backlog_drained()

    def _replay_buffer(self) -> None:
        if not self._kafka_healthy:
            return
        with self._buffer_lock:
            # This listing is needed anyway; it also corrects the running count.
            files = self._list_buffer_files()
            self._recount_queue(files)
            batch = files[: self._buffer_replay_batch]
            # Taken under the lock a drop holds from start to end, so a record is either
            # dropped before this point or left alone until the batch is over.
            self._replaying = set(batch)
        if not batch:
            return

        try:
            if self._replay_minio_workers > 1 and self._use_minio:
                self._replay_buffer_parallel(batch)
            else:
                self._replay_buffer_sequential(batch)
        finally:
            with self._buffer_lock:
                self._replaying = set()

    def _log_replay_batch_result(self, replayed: int, discarded: int) -> None:
        if replayed or discarded:
            remaining = self._buffer_count()
            parts = []
            if replayed:
                parts.append(f"replayed {replayed}")
            if discarded:
                parts.append(f"discarded {discarded} corrupt")
            print(
                f"[Kafka Sender Agent] Buffer drain: {', '.join(parts)} "
                f"({remaining} remaining)"
            )
        self._check_backlog_drained()

    def _replay_buffer_sequential(self, files: List[str]) -> None:
        replayed = 0
        discarded = 0
        group: List[Tuple[str, dict, str]] = []  # ready for Kafka, oldest first
        for path in files:
            loaded = self._read_buffer_record(path)
            if loaded is None:
                discarded += 1
                continue
            payload, camera_key = loaded
            try:
                if payload.get("local_spill"):
                    self._upload_spill_to_minio(payload)
            except FileNotFoundError as e:
                self._discard_corrupt_buffer_file(path, f"missing spill JPEG ({e})")
                discarded += 1
                continue
            except Exception as e:
                print(f"[Kafka Sender Agent] Replay stopped at {os.path.basename(path)}: {e}")
                if self._is_kafka_transport_error(e):
                    self._mark_kafka_unhealthy(str(e))
                break

            group.append((path, payload, camera_key))
            if len(group) >= self._replay_kafka_batch:
                sent, ok = self._send_replay_group(group)
                replayed += sent
                if not ok:
                    break

        if group and self._kafka_healthy:
            replayed += self._send_replay_group(group)[0]

        self._log_replay_batch_result(replayed, discarded)

    def _replay_buffer_parallel(self, files: List[str]) -> None:
        """Parallel MinIO uploads; Kafka sends strictly in FIFO order."""
        class _ReplayItem:
            __slots__ = ("path", "payload", "camera_key", "minio_ready", "minio_error", "needs_minio")

            def __init__(self, path: str, payload: dict, camera_key: str):
                self.path = path
                self.payload = payload
                self.camera_key = camera_key
                self.needs_minio = bool(payload.get("local_spill"))
                self.minio_ready = threading.Event()
                self.minio_error: Optional[BaseException] = None
                if not self.needs_minio:
                    self.minio_ready.set()

        items: List[_ReplayItem] = []
        discarded = 0
        for path in files:
            loaded = self._read_buffer_record(path)
            if loaded is None:
                discarded += 1
                continue
            payload, camera_key = loaded
            items.append(_ReplayItem(path, payload, camera_key))

        if not items:
            self._log_replay_batch_result(0, discarded)
            return

        minio_wait_sec = self._minio_connect_timeout_sec + self._minio_read_timeout_sec + 15.0
        minio_local = threading.local()
        submit_lock = threading.Lock()
        scheduled: Set[int] = set()
        next_submit_idx = 0

        def _worker_minio_client() -> Any:
            client = getattr(minio_local, "client", None)
            if client is None:
                client = self._create_minio_client(pool_size=4)
                minio_local.client = client
            return client

        def _minio_worker(item: _ReplayItem) -> None:
            try:
                self._replay_minio_upload(item.payload, _worker_minio_client())
            except Exception as e:
                item.minio_error = e
            finally:
                item.minio_ready.set()

        def _schedule_prefetch(kafka_idx: int, executor: ThreadPoolExecutor) -> None:
            nonlocal next_submit_idx
            limit = min(len(items), kafka_idx + self._replay_prefetch_ahead)
            with submit_lock:
                while next_submit_idx < limit:
                    idx = next_submit_idx
                    next_submit_idx += 1
                    if idx in scheduled:
                        continue
                    item = items[idx]
                    if not item.needs_minio or item.minio_ready.is_set():
                        continue
                    scheduled.add(idx)
                    executor.submit(_minio_worker, item)

        replayed = 0
        group: List[Tuple[str, dict, str]] = []  # ready for Kafka, oldest first
        workers = max(2, self._replay_minio_workers)
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="replay-minio") as executor:
            for kafka_idx, item in enumerate(items):
                if not self._kafka_healthy:
                    break

                _schedule_prefetch(kafka_idx, executor)

                if not item.minio_ready.wait(timeout=minio_wait_sec):
                    print(
                        f"[Kafka Sender Agent] Replay stopped at {os.path.basename(item.path)}: "
                        f"MinIO upload timed out after {minio_wait_sec:.0f}s"
                    )
                    self._minio_connected = False
                    break

                if item.minio_error is not None:
                    err = item.minio_error
                    if isinstance(err, FileNotFoundError):
                        self._discard_corrupt_buffer_file(
                            item.path, f"missing spill JPEG ({err})"
                        )
                        discarded += 1
                        continue
                    print(
                        f"[Kafka Sender Agent] Replay stopped at {os.path.basename(item.path)}: "
                        f"{err}"
                    )
                    self._minio_client = None
                    self._minio_connected = False
                    break

                group.append((item.path, item.payload, item.camera_key))
                if len(group) >= self._replay_kafka_batch:
                    sent, ok = self._send_replay_group(group)
                    replayed += sent
                    if not ok:
                        break

            # What was ready before the loop ended, or before it stopped on a MinIO problem.
            if group and self._kafka_healthy:
                replayed += self._send_replay_group(group)[0]

        self._log_replay_batch_result(replayed, discarded)

    def send_snapshot(
        self,
        frame: np.ndarray,
        timestamp: float,
        camera_id: str = "camera_0",
        company_id: Optional[str] = None,
        building_id: Optional[str] = None,
        company_name: Optional[str] = None,
        building_name: Optional[str] = None,
        camera_name: Optional[str] = None,
        defer_to_disk: bool = False,
    ) -> bool:
        """JPEG encode → MinIO (or local spill) → Kafka or disk buffer. Non-blocking for Kafka."""
        def _sanitize(value: Optional[str]) -> Optional[str]:
            if value is None:
                return None
            value = str(value or "").strip()
            value = "".join(c for c in value if c.isprintable() or c.isspace()).strip()
            return value or None

        camera_id = _sanitize(camera_id) or "unknown"
        company_id = _sanitize(company_id)
        building_id = _sanitize(building_id)
        company_name = _sanitize(company_name)
        building_name = _sanitize(building_name)
        camera_name = _sanitize(camera_name)

        try:
            payload, camera_key = self._upload_crop(
                frame=frame,
                timestamp=timestamp,
                camera_id=camera_id,
                company_id=company_id,
                building_id=building_id,
                company_name=company_name,
                building_name=building_name,
                camera_name=camera_name,
                _slug=self._slug,
                force_disk=defer_to_disk or self._should_store_locally(),
            )
        except Exception as e:
            print(f"[Kafka Sender Agent] Crop upload failed: {e}")
            return False

        if payload is None:
            return False

        if defer_to_disk or self._should_store_locally():
            if self._enqueue_buffer(payload, camera_key):
                self._was_draining_backlog = True
                return True
            return False

        if self._use_minio:
            try:
                self._ensure_payload_in_minio(payload)
            except Exception as e:
                print(f"[Kafka Sender Agent] MinIO not ready for crop: {e}")
                if self._enqueue_buffer(payload, camera_key):
                    return True
                return False

        if self._kafka_healthy:
            try:
                self._send_kafka_payload(payload, camera_key)
                return True
            except Exception as e:
                self._mark_kafka_unhealthy(str(e))

        if self._enqueue_buffer(payload, camera_key):
            return True
        return False

    def _upload_crop(
        self,
        *,
        frame: np.ndarray,
        timestamp: float,
        camera_id: str,
        company_id: Optional[str],
        building_id: Optional[str],
        company_name: Optional[str],
        building_name: Optional[str],
        camera_name: Optional[str],
        _slug: Callable[[Optional[str]], Optional[str]],
        force_disk: bool = False,
    ) -> Tuple[Optional[dict], str]:
        data = encode_jpeg_bgr(frame, quality=self.jpeg_quality)
        if data is None:
            print("[Kafka Sender Agent] Image encode error")
            return None, camera_id

        ts_ms = int(timestamp * 1000)
        path_parts = ["crops"]
        cam_name_slug = _slug(camera_name)
        if cam_name_slug:
            path_parts.append(cam_name_slug)
        if building_id:
            path_parts.append(str(building_id))
        path_parts.append(camera_id)
        prefix = "/".join(path_parts)
        file_id = uuid.uuid4().hex[:8]
        object_name = f"{prefix}/{ts_ms}_{file_id}.jpg"

        payload: Dict[str, Any] = {
            "camera_id": camera_id,
            "timestamp": ts_ms,
            "format": "jpeg",
            "bucket": self._minio_bucket,
            "object_key": object_name,
        }
        if company_id:
            payload["company_id"] = company_id
        if building_id:
            payload["building_id"] = building_id
        if company_name:
            payload["company_name"] = company_name
        if building_name:
            payload["building_name"] = building_name

        uploaded = False
        if self._use_minio and not force_disk:
            if not self._minio_client:
                self._connect_minio()
            if self._minio_client:
                try:
                    self._minio_client.put_object(
                        self._minio_bucket,
                        object_name,
                        data=io.BytesIO(data),
                        length=len(data),
                        content_type="image/jpeg",
                    )
                    uploaded = True
                    self._minio_connected = True
                except Exception as e:
                    print(f"[Kafka Sender Agent] MinIO upload failed: {e}")
                    self._minio_client = None
                    self._minio_connected = False

        if not uploaded:
            if not self._local_spill_enabled:
                return None, camera_id
            spill_dir = os.path.join(self._local_spill_dir, camera_id)
            os.makedirs(spill_dir, exist_ok=True)
            local_path = os.path.join(spill_dir, f"{ts_ms}_{file_id}.jpg")
            tmp_path = local_path + ".tmp"
            with open(tmp_path, "wb") as f:
                f.write(data)
            os.replace(tmp_path, local_path)
            meta_path = local_path + ".meta.json"
            with open(meta_path, "w", encoding="utf-8") as f:
                json.dump(
                    {"object_key": object_name, "bucket": self._minio_bucket},
                    f,
                    ensure_ascii=False,
                )
            payload["local_spill"] = True
            payload["local_path"] = local_path

        return payload, camera_id
