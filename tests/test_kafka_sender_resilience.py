"""Buffer / replay behaviour of KafkaSenderAgent with a fake producer (no broker needed)."""
import os
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "sender"))

import kafka_sender_agent as ksa  # noqa: E402


class FakeProducer:
    """confluent_kafka.Producer stand-in. mode: 'ok' delivers, 'fail' reports an error, 'hang' never reports."""

    def __init__(self, mode="ok"):
        self.mode = mode
        self.pending = []
        self.delivered = []
        self.flush_calls = 0
        self.purged = 0
        self.lock = threading.Lock()

    def produce(self, topic, value=None, key=None, callback=None):
        with self.lock:
            self.pending.append((value, callback))

    def _serve(self):
        with self.lock:
            items, self.pending = (self.pending, []) if self.mode != "hang" else ([], self.pending)
        for value, cb in items:
            if self.mode == "ok":
                self.delivered.append(value)
                cb(None, None)
            else:
                cb("Broker: transport failure", None)

    def poll(self, timeout=0):
        self._serve()
        return 0

    def flush(self, timeout=None):
        self.flush_calls += 1
        self._serve()
        with self.lock:
            return len(self.pending)

    def purge(self, in_queue=True, in_flight=True, blocking=True):
        with self.lock:
            self.purged += len(self.pending)
            self.pending = []

    def list_topics(self, timeout=None):
        return None


def make_agent(tmp_path, **rc):
    cfg = {
        "buffer_dir": str(tmp_path / "buf"),
        "local_spill_dir": str(tmp_path / "spill"),
        "local_spill_enabled": True,
        "buffer_min_free_pct": 0,
        "drain_backlog_before_live": False,
    }
    cfg.update(rc)
    a = ksa.KafkaSenderAgent(bootstrap_servers="x:9092", topic="t", resilience_config=cfg)
    a._ensure_buffer_dir()
    a._init_buffer_seq()
    return a


def payload(i):
    return {"camera_id": "c1", "timestamp": 1000 + i, "object_key": f"k{i}"}


def test_replay_sends_backlog_in_batches_and_removes_files(tmp_path):
    a = make_agent(tmp_path, replay_kafka_batch=50)
    for i in range(120):
        assert a._enqueue_buffer(payload(i), "c1")
    prod = FakeProducer("ok")
    a._producer = prod
    a._kafka_healthy = True
    a._replay_buffer_sequential(a._list_buffer_files())
    assert a._buffer_count() == 0
    assert len(prod.delivered) == 120
    # One flush per batch of 50, not one per record (was 120 flushes).
    assert prod.flush_calls == 3
    # FIFO order kept.
    ts = [int(v.split(b'"timestamp": ')[1].split(b",")[0]) for v in prod.delivered]
    assert ts == sorted(ts)


def test_replay_keeps_undelivered_records_and_purges(tmp_path):
    a = make_agent(tmp_path, replay_kafka_batch=10, delivery_timeout_sec=0.01)
    for i in range(10):
        a._enqueue_buffer(payload(i), "c1")
    prod = FakeProducer("hang")
    a._producer = prod
    a._kafka_healthy = True
    a._replay_buffer_sequential(a._list_buffer_files())
    assert a._buffer_count() == 10, "nothing delivered, so nothing may leave the buffer"
    assert prod.purged == 10, "queued records must be purged, or they arrive later as duplicates"
    assert a._kafka_healthy is False


def test_live_async_failure_goes_to_disk_buffer(tmp_path):
    a = make_agent(tmp_path)
    prod = FakeProducer("fail")
    a._producer = prod
    a._kafka_healthy = True
    a._send_kafka_payload_async(payload(1), "c1")
    prod.poll(0)
    assert a._buffer_count() == 1
    assert a._kafka_healthy is False
    assert a._inflight == 0


def test_live_async_success_does_not_wait_for_broker(tmp_path):
    a = make_agent(tmp_path)
    prod = FakeProducer("hang")
    a._producer = prod
    a._kafka_healthy = True
    t0 = time.monotonic()
    for i in range(100):
        a._send_kafka_payload_async(payload(i), "c1")
    assert time.monotonic() - t0 < 0.5
    assert a._inflight == 100


def test_hot_path_counts_do_not_list_directory_every_crop(tmp_path, monkeypatch):
    a = make_agent(tmp_path, backlog_count_cache_sec=60)
    for i in range(5):
        a._enqueue_buffer(payload(i), "c1")
    calls = {"n": 0}
    real = a._list_buffer_files

    def counting():
        calls["n"] += 1
        return real()

    monkeypatch.setattr(a, "_list_buffer_files", counting)
    for _ in range(200):
        a._has_backlog()
        a._buffer_count_fast()
    assert calls["n"] <= 1
    assert a._buffer_count_fast() == 5


def test_enqueue_cap_drops_oldest_and_its_spill_jpeg(tmp_path):
    a = make_agent(tmp_path, buffer_max_items=3)
    spill = tmp_path / "spill" / "c1"
    spill.mkdir(parents=True)
    jpg = spill / "old.jpg"
    jpg.write_bytes(b"x" * 10)
    (spill / "old.jpg.meta.json").write_text("{}")
    first = dict(payload(0), local_spill=True, local_path=str(jpg))
    a._enqueue_buffer(first, "c1")
    for i in range(1, 4):
        a._enqueue_buffer(payload(i), "c1")
    assert a._buffer_count() == 3
    assert not jpg.exists(), "dropped record's JPEG must not stay as an orphan"
    assert not (spill / "old.jpg.meta.json").exists()


def test_disk_guard_drops_oldest_when_disk_is_low(tmp_path, monkeypatch):
    a = make_agent(tmp_path, buffer_min_free_pct=10)
    for i in range(3):
        a._enqueue_buffer(payload(i), "c1")
    free = iter([5.0, 50.0, 50.0, 50.0])
    monkeypatch.setattr(a, "_disk_free_pct", lambda _p: next(free))
    a._enqueue_buffer(payload(9), "c1")
    assert a._buffer_count() == 3  # one old dropped, one new stored


def test_minio_failure_pauses_direct_uploads(tmp_path, monkeypatch):
    a = make_agent(tmp_path, minio_retry_sec=60)
    a._use_minio = True

    class BrokenMinio:
        calls = 0

        def put_object(self, *a, **k):
            BrokenMinio.calls += 1
            raise ConnectionError("timed out")

    a._minio_client = BrokenMinio()
    monkeypatch.setattr(a, "_connect_minio", lambda: False)
    monkeypatch.setattr(ksa, "encode_jpeg_bgr", lambda frame, quality=100: b"\xff\xd8jpeg")
    np = pytest.importorskip("numpy")
    frame = np.zeros((32, 32, 3), dtype=np.uint8)
    for i in range(5):
        p, _ = a._upload_crop(
            frame=frame, timestamp=1.0 + i, camera_id="c1", company_id=None, building_id=None,
            company_name=None, building_name=None, camera_name=None, _slug=a._slug,
        )
        assert p["local_spill"] is True
    assert BrokenMinio.calls == 1, "after one failure the next crops spill without waiting on MinIO"
