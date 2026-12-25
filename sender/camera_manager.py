import errno
import functools
import yaml
import os
import json
import ssl
import stat
import subprocess
import tempfile
import threading
import urllib.request
import urllib.parse
from typing import List, Dict, Optional, Union, Set
from urllib.parse import urlparse
from dataclasses import dataclass, asdict, fields


@dataclass
class CameraInfo:
    """Camera information"""
    camera_id: str
    name: str
    source: Union[int, str]  # URL/path for stream source
    type: str  # 'rtsp', 'http', 'file'
    ip_address: Optional[str] = None
    # IP the backend reported last. ip_address can differ after a local MAC rediscovery.
    backend_ip_address: Optional[str] = None
    health_ip_address: Optional[str] = None
    mac_address: Optional[str] = None
    port: Optional[int] = None
    username: Optional[str] = None
    password: Optional[str] = None
    rtsp_path: Optional[str] = None
    fps: float = 3.0
    width: int = 1920
    height: int = 1080
    enabled: bool = True
    description: str = ""
    # Optional metadata for MinIO pathing and backend
    company_id: Optional[str] = None
    building_id: Optional[str] = None
    company_name: Optional[str] = None
    building_name: Optional[str] = None
    # Optional tripwire line config (from cameras.yaml/backend)
    line_x1: Optional[int] = None
    line_y1: Optional[int] = None
    line_x2: Optional[int] = None
    line_y2: Optional[int] = None
    inside_x: Optional[int] = None
    inside_y: Optional[int] = None
    line_active: Optional[bool] = None
    roi_updated_at: Optional[str] = None
    # Exclude zones (pixel rects); applied when exclude_zones_active is not False
    exclude_zones: Optional[List] = None
    exclude_zones_active: Optional[bool] = None


# ROI state arrives on its own channel (roi-sync / control WS). The camera list may leave these
# fields out, and "left out" must not be read as "cleared".
_ROI_FIELDS = (
    "line_x1", "line_y1", "line_x2", "line_y2", "inside_x", "inside_y", "line_active",
    "roi_updated_at", "exclude_zones", "exclude_zones_active",
)


# A cameras.yaml that did not exist before is created readable for everyone: the streaming agent
# reads it from its own container, and the host user edits it.
_NEW_FILE_MODE = 0o644


def _write_file_atomically(path: str, text: str) -> None:
    """Replace path with text so that nobody ever sees a half-written file.

    The text goes to a temp file next to the target, is flushed to disk, and is then renamed
    over the target. A power cut and a concurrent reader (the streaming agent reads this file
    from its own container) both get either the old file or the new one.
    """
    directory = os.path.dirname(path) or "."
    try:
        existing = os.stat(path)
    except OSError:
        existing = None
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".cameras-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        # mkstemp makes the file private (0600) and ours. Keep what the old file had, so the
        # host user and the other container can still read and edit it.
        os.chmod(tmp_path, stat.S_IMODE(existing.st_mode) if existing else _NEW_FILE_MODE)
        if existing is not None:
            try:
                os.chown(tmp_path, existing.st_uid, existing.st_gid)
            except OSError:
                pass  # not root: the file becomes ours, like any file we create
        try:
            os.replace(tmp_path, path)
        except OSError as e:
            if e.errno not in (errno.EBUSY, errno.EXDEV):
                raise
            # The file is itself a mount point (bind-mounted on its own, like .env), so it
            # cannot be renamed over. Write it in place: not atomic, but saved.
            print(f"[Camera Manager] {path} cannot be replaced ({e}); writing it in place")
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            return
    finally:
        try:
            os.unlink(tmp_path)  # already renamed away after a successful replace
        except OSError:
            pass
    try:
        dir_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(dir_fd)  # make the rename itself survive a power cut
        finally:
            os.close(dir_fd)
    except OSError:
        pass


def _locked(method):
    """Run a CameraManager method while holding its lock."""
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self.lock:
            return method(self, *args, **kwargs)
    return wrapper


def backend_ip_decision(effective_ip: str, last_backend_ip: Optional[str], backend_ip: str) -> str:
    """Who owns the camera IP after a backend reload.

    effective_ip: what capture uses now (may be a local MAC rediscovery).
    last_backend_ip: what the backend reported on the previous load, None if never recorded.
    backend_ip: what the backend reports now.
    """
    if not effective_ip or not backend_ip or effective_ip == backend_ip:
        return "same"
    if last_backend_ip is None:
        return "unknown"  # saved by an older agent: cannot tell who changed the IP
    if backend_ip == last_backend_ip:
        return "keep_recovered"  # backend did not change anything; our rediscovery stands
    return "backend_moved"


class CameraManager:
    """Camera manager"""
    
    def __init__(self, config_file: str = "cameras.yaml", auto_save: bool = True):
        """
        Initialize camera manager
        
        Args:
            config_file: Path to camera config file
            auto_save: Auto-save changes
        """
        self.config_file = config_file
        self.auto_save = auto_save
        # Writers (reload, ROI sync, MAC recovery, save) run on different threads and take this
        # lock. Frame threads read without it: self.cameras is only ever replaced as a whole.
        self.lock = threading.RLock()
        self.cameras: Dict[str, CameraInfo] = {}
        self._ip_changed_camera_ids: List[str] = []
        self._kept_recovered_ips: List[tuple[str, str, str]] = []
        if config_file and os.path.exists(config_file) and not os.path.isdir(config_file):
            self.load_cameras()
    
    @_locked
    def load_cameras_from_data(self, data: dict) -> None:
        """Load cameras from dict (same structure as YAML or API: { 'cameras': [ {...}, ... ] })."""
        try:
            from camera_net import replace_host_in_url
        except ImportError:
            from sender.camera_net import replace_host_in_url  # type: ignore
        previous_cameras = dict(self.cameras)
        previous_state = {
            cid: (
                str(getattr(cam, "ip_address", None) or "").strip(),
                getattr(cam, "mac_address", None),
                getattr(cam, "backend_ip_address", None),
            )
            for cid, cam in previous_cameras.items()
        }
        loaded: Dict[str, CameraInfo] = {}
        self._ip_changed_camera_ids: List[str] = []
        self._kept_recovered_ips: List[tuple[str, str, str]] = []
        cameras_list = data.get('cameras')
        if not isinstance(cameras_list, list):
            for key in ('items', 'data', 'results', 'content', 'records'):
                cameras_list = data.get(key)
                if isinstance(cameras_list, list):
                    break
            else:
                cameras_list = data if isinstance(data, list) else []
        valid_keys = {f.name for f in fields(CameraInfo)}
        def _parse_bool(value):
            if isinstance(value, bool):
                return value
            if value is None:
                return None
            if isinstance(value, (int, float)):
                return bool(value)
            if isinstance(value, str):
                s = value.strip().lower()
                if s in ("1", "true", "yes", "y", "on"):
                    return True
                if s in ("0", "false", "no", "n", "off"):
                    return False
            return None

        def _to_int(value):
            if value is None:
                return None
            try:
                return int(value)
            except (TypeError, ValueError):
                return None

        def _pick(src: dict, keys):
            for k in keys:
                if k in src and src.get(k) is not None:
                    return src.get(k)
            return None

        def _extract_line_config(src: dict) -> dict:
            line = {}
            line["line_x1"] = _to_int(_pick(src, ("line_x1", "lineX1", "x1", "start_x")))
            line["line_y1"] = _to_int(_pick(src, ("line_y1", "lineY1", "y1", "start_y")))
            line["line_x2"] = _to_int(_pick(src, ("line_x2", "lineX2", "x2", "end_x")))
            line["line_y2"] = _to_int(_pick(src, ("line_y2", "lineY2", "y2", "end_y")))
            line["inside_x"] = _to_int(_pick(src, ("inside_x", "insideX", "inside_point_x", "insidePointX", "ix")))
            line["inside_y"] = _to_int(_pick(src, ("inside_y", "insideY", "inside_point_y", "insidePointY", "iy")))
            line["line_active"] = _parse_bool(_pick(src, ("line_active", "lineActive", "is_active", "isActive", "active", "enabled")))
            return line

        # Map backend format (backend_cameras.json: device_id, device_ip, login, password, ddns_rtsp_url, companyId, buildingId, companyName, buildingName, ...) to cameras.yaml (camera_id, source, ip_address, username, password, company_id, building_id, company_name, building_name, ...)
        def normalize(c: dict) -> dict:
            out = dict(c)
            # camelCase -> snake_case
            for camel, snake in [('cameraId', 'camera_id'), ('streamUrl', 'stream_url'), ('rtspUrl', 'rtsp_url'),
                                 ('ipAddress', 'ip_address'), ('rtspPath', 'rtsp_path')]:
                if camel in out and snake not in out:
                    out[snake] = out[camel]
            # company/building ids/names from backend (companyId/buildingId -> company_id/building_id, companyName/buildingName -> company_name/building_name)
            for camel, snake in [('companyId', 'company_id'), ('buildingId', 'building_id'),
                                 ('companyName', 'company_name'), ('buildingName', 'building_name')]:
                if camel in out and snake not in out:
                    out[snake] = out[camel]
            # Optional line filter config:
            # - preferred: camera_line or line
            # - backend DB compatibility: camera_roi may also contain line_* fields
            top_line = _extract_line_config(out)
            line_obj = out.get('camera_line') or out.get('line') or out.get('camera_roi')
            nested_line = _extract_line_config(line_obj) if isinstance(line_obj, dict) else {}
            if isinstance(line_obj, dict) and line_obj.get('updated_at'):
                out['roi_updated_at'] = line_obj.get('updated_at')
            merged_line = {}
            for key in ("line_x1", "line_y1", "line_x2", "line_y2", "inside_x", "inside_y", "line_active"):
                merged_line[key] = top_line.get(key) if top_line.get(key) is not None else nested_line.get(key)
            if None not in (
                merged_line.get("line_x1"),
                merged_line.get("line_y1"),
                merged_line.get("line_x2"),
                merged_line.get("line_y2"),
                merged_line.get("inside_x"),
                merged_line.get("inside_y"),
            ):
                out.setdefault("line_x1", merged_line["line_x1"])
                out.setdefault("line_y1", merged_line["line_y1"])
                out.setdefault("line_x2", merged_line["line_x2"])
                out.setdefault("line_y2", merged_line["line_y2"])
                out.setdefault("inside_x", merged_line["inside_x"])
                out.setdefault("inside_y", merged_line["inside_y"])
            if "line_active" not in out and merged_line.get("line_active") is not None:
                    out["line_active"] = merged_line["line_active"]
            # Exclude zones from camera_roi / top-level (bootstrap from cameras API)
            roi_obj = out.get("camera_roi") if isinstance(out.get("camera_roi"), dict) else {}
            ez = out.get("exclude_zones")
            if ez is None and isinstance(roi_obj, dict):
                ez = roi_obj.get("exclude_zones")
            if ez is not None:
                try:
                    from person_crop import parse_exclude_zones
                except ImportError:
                    from sender.person_crop import parse_exclude_zones  # type: ignore
                out["exclude_zones"] = [list(z) for z in parse_exclude_zones(ez)]
            eza = out.get("exclude_zones_active")
            if eza is None and isinstance(roi_obj, dict):
                eza = roi_obj.get("exclude_zones_active")
            if eza is not None:
                parsed = _parse_bool(eza)
                if parsed is not None:
                    out["exclude_zones_active"] = parsed
            # camera_id: БЕРЁМ ИМЕННО id из backend (основной ключ камеры),
            # а device_id используем только как fallback, если id нет.
            if 'id' in out:
                out['camera_id'] = str(out['id'])
            elif 'device_id' in out and 'camera_id' not in out:
                out['camera_id'] = str(out['device_id'])
            # ip_address: backend uses device_ip; prefer live health_ip when present
            health_ip = _pick(out, ("health_ip_address", "healthIpAddress"))
            device_ip = out.get("device_ip") or out.get("ip_address")
            if health_ip:
                out["health_ip_address"] = str(health_ip).strip()
            if device_ip and not out.get("ip_address"):
                out["ip_address"] = str(device_ip).strip()
            elif device_ip:
                out["ip_address"] = str(device_ip).strip()
            mac_raw = _pick(out, (
                "mac_address", "macAddress", "device_mac", "deviceMac", "mac", "mac_addr",
            ))
            if mac_raw:
                try:
                    from camera_net import normalize_mac
                    out["mac_address"] = normalize_mac(str(mac_raw))
                except Exception:
                    out["mac_address"] = str(mac_raw).strip() or None
            # username / password: backend uses login / password
            if 'login' in out and out.get('login') and not out.get('username'):
                out['username'] = str(out['login']).strip()
            if 'password' in out:
                out['password'] = str(out['password']) if out['password'] is not None else ''
            # source: prefer full URL from backend (ddns_rtsp_url, ddns_stream_url), else build from device_ip + login + password
            if 'ddns_rtsp_url' in out and out.get('ddns_rtsp_url'):
                out['source'] = out['ddns_rtsp_url']
            elif 'ddns_stream_url' in out and out.get('ddns_stream_url'):
                out['source'] = out['ddns_stream_url']
            elif 'stream_url' in out and out.get('stream_url'):
                out['source'] = out['stream_url']
            elif 'streamUrl' in out and out.get('streamUrl'):
                out['source'] = out['streamUrl']
            elif 'url' in out and out.get('url'):
                out['source'] = out['url']
            elif 'rtsp_url' in out and out.get('rtsp_url'):
                out['source'] = out['rtsp_url']
            elif 'rtspUrl' in out and out.get('rtspUrl'):
                out['source'] = out['rtspUrl']
            else:
                # Build RTSP URL from device_ip (ip_address), login (username), password, port 554
                ip = out.get('ip_address') or out.get('device_ip')
                login = out.get('username') or out.get('login') or ''
                pwd = out.get('password') or ''
                port = out.get('port') or 554
                path = (out.get('rtsp_path') or '/').strip()
                if not path.startswith('/'):
                    path = '/' + path
                if ip:
                    if login and pwd:
                        out['source'] = f"rtsp://{login}:{pwd}@{ip}:{port}{path}"
                    else:
                        out['source'] = f"rtsp://{ip}:{port}{path}"
                    if 'port' not in out or out.get('port') is None:
                        out['port'] = port
                else:
                    out['source'] = ''

            source_lower = str(out.get('source') or '').strip().lower()
            if source_lower.startswith('rtsp://') or source_lower.startswith('rtsps://'):
                out['type'] = 'rtsp'
            elif source_lower.startswith('http://') or source_lower.startswith('https://'):
                out['type'] = 'http'
            elif source_lower:
                out['type'] = 'file'
            else:
                out['type'] = 'rtsp'
            # name
            if 'label' in out and out.get('label'):
                out['name'] = out['label']
            if 'device_name' in out and (not out.get('name') or out.get('name') == 'camera'):
                out['name'] = (out['device_name'] or out.get('name') or '').strip() or out.get('camera_id') or 'camera'
            if not out.get('name'):
                out['name'] = out.get('camera_id') or out.get('cameraId') or 'camera'
            return out
        for cam_data in cameras_list:
            if not isinstance(cam_data, dict):
                continue
            cam_data = normalize(cam_data)
            if 'camera_id' in cam_data:
                camera_id = str(cam_data['camera_id']).encode('utf-8', errors='ignore').decode('utf-8').strip()
                if not camera_id:
                    continue
                cam_data = {**cam_data, 'camera_id': camera_id}
            filtered = {k: v for k, v in cam_data.items() if k in valid_keys}
            if not filtered.get('camera_id'):
                continue
            # Allow camera with only id/name (source can be empty until backend provides ddns_rtsp_url/ddns_stream_url)
            if not filtered.get('source'):
                filtered['source'] = ''
            if not filtered.get('type'):
                filtered['type'] = 'rtsp'
            if not filtered.get('name'):
                filtered['name'] = filtered.get('camera_id') or 'camera'
            cam_key = str(filtered.get("camera_id"))
            previous_camera = previous_cameras.get(cam_key)
            if previous_camera is not None:
                for roi_field in _ROI_FIELDS:
                    if filtered.get(roi_field) is None:
                        filtered[roi_field] = getattr(previous_camera, roi_field, None)
            prev_ip, prev_mac, prev_backend_ip = previous_state.get(cam_key, ("", None, None))
            new_ip = str(filtered.get("ip_address") or "").strip()
            filtered["backend_ip_address"] = new_ip or None
            decision = backend_ip_decision(prev_ip, prev_backend_ip, new_ip)
            if decision == "backend_moved":
                # Backend moved this camera to another IP — drop old MAC and re-learn.
                filtered["mac_address"] = None
                self._ip_changed_camera_ids.append(cam_key)
                print(
                    f"[Camera Manager] Backend IP changed for {cam_key}: "
                    f"{prev_backend_ip} -> {new_ip}; clearing MAC for re-learn"
                )
            elif not filtered.get("mac_address"):
                # Keep the locally learned MAC: the backend did not move the camera.
                filtered["mac_address"] = prev_mac
            try:
                camera = CameraInfo(**filtered)
                if decision == "keep_recovered":
                    camera.ip_address = prev_ip
                    if isinstance(camera.source, str) and camera.source:
                        camera.source = replace_host_in_url(camera.source, new_ip, prev_ip)
                    self._kept_recovered_ips.append((cam_key, new_ip, prev_ip))
                    print(
                        f"[Camera Manager] Backend still has old IP {new_ip} for {cam_key}; "
                        f"keeping recovered {prev_ip}"
                    )
                elif decision == "unknown":
                    print(
                        f"[Camera Manager] IP for {cam_key} differs from saved "
                        f"({prev_ip} -> {new_ip}); using backend IP, MAC kept for rediscovery"
                    )
                loaded[camera.camera_id] = camera
                print(f"[Camera Manager] Mapped backend camera: id={camera.camera_id}, name={camera.name}, ip={camera.ip_address}, mac={getattr(camera, 'mac_address', None) or '-'}")
            except Exception as e:
                print(f"[Camera Manager] Skip camera {cam_data.get('camera_id', '?')}: {e}")
        self.cameras = loaded
        if len(self.cameras) == 0 and cameras_list:
            first = cameras_list[0] if cameras_list and isinstance(cameras_list[0], dict) else None
            print(f"[Camera Manager] Backend returned 0 cameras after mapping. Top-level keys: {list(data.keys())}")
            if first:
                print(f"[Camera Manager] First item keys: {list(first.keys())} (add mapping in camera_manager if needed)")
        elif len(self.cameras) == 0:
            print(f"[Camera Manager] Backend returned no camera list (empty or unknown structure). Keys: {list(data.keys())}")
        print(f"[Camera Manager] Loaded {len(self.cameras)} cameras from backend/data")
    
    @staticmethod
    def fetch_cameras_from_backend(url: str, timeout: float = 10.0, token: Optional[str] = None) -> Optional[dict]:
        """
        GET url, expect JSON { 'cameras': [ ... ] } or { 'items': [ ... ] }.
        Returns normalized dict for load_cameras_from_data; raw response is in the tuple from fetch_cameras_from_backend_raw.
        Optional Bearer token: Authorization: Bearer <token>.
        """
        raw = CameraManager._fetch_cameras_from_backend_raw(url, timeout, token)
        if raw is None:
            return None
        return CameraManager._normalize_backend_response(raw)

    @staticmethod
    def _fetch_cameras_from_backend_raw(url: str, timeout: float, token: Optional[str]) -> Optional[dict]:
        """GET and return raw JSON (for saving to backend_cameras.json)."""
        try:
            req = urllib.request.Request(url, method='GET')
            req.add_header('Accept', 'application/json')
            if token:
                t = str(token).strip()
                req.add_header('Authorization', f'Bearer {t}')
                print(f"[Camera Manager] Requesting cameras with Bearer token ({len(t)} chars)")
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                body = resp.read().decode('utf-8')
            return json.loads(body)
        except Exception as e:
            print(f"[Camera Manager] Backend fetch error: {e}")
            return None

    @staticmethod
    def fetch_backend_token(
        token_url: str,
        username: str,
        password: str,
        timeout: float = 10.0,
        scope: str = 'camera:read',
    ) -> Optional[str]:
        """
        POST token_url with application/x-www-form-urlencoded:
        grant_type=&username=...&password=...&scope=camera:read&client_id=&client_secret=
        Returns access_token from JSON response (OAuth2-style).
        """
        try:
            data = urllib.parse.urlencode({
                'grant_type': '',
                'username': username,
                'password': password,
                'scope': scope or '',
                'client_id': '',
                'client_secret': '',
            }).encode('utf-8')
            req = urllib.request.Request(token_url, data=data, method='POST')
            req.add_header('Accept', 'application/json')
            req.add_header('Content-Type', 'application/x-www-form-urlencoded')
            ctx = ssl.create_default_context()
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                body = resp.read().decode('utf-8')
            out = json.loads(body)
            token = None
            if isinstance(out, str):
                token = out.strip() or None
            elif isinstance(out, dict):
                token = out.get('access_token') or out.get('token')
                if token is None and isinstance(out.get('data'), dict):
                    token = out['data'].get('access_token') or out['data'].get('token')
            if token:
                token = str(token).strip()
                print(f"[Camera Manager] Backend token obtained via username/password")
            else:
                print(f"[Camera Manager] Token response missing access_token. Keys: {list(out.keys()) if isinstance(out, dict) else 'not dict'}")
            return token
        except Exception as e:
            print(f"[Camera Manager] Token fetch error: {e}")
            return None

    @staticmethod
    def _normalize_backend_response(data: dict) -> Optional[dict]:
        """Convert backend response to { 'cameras': [ ... ] } for load_cameras_from_data."""
        if not isinstance(data, dict):
            return {'cameras': data if isinstance(data, list) else []}
        keys = list(data.keys())
        if 'cameras' in data and isinstance(data['cameras'], list):
            print(f"[Camera Manager] Backend response keys: {keys}, using 'cameras' list len={len(data['cameras'])}")
            return data
        if 'items' in data and isinstance(data['items'], list):
            print(f"[Camera Manager] Backend response keys: {keys}, using 'items' list len={len(data['items'])}")
            return {'cameras': data['items']}
        for key in ('data', 'results', 'content', 'records'):
            if key in data and isinstance(data[key], list):
                print(f"[Camera Manager] Backend response keys: {keys}, using '{key}' list len={len(data[key])}")
                return {'cameras': data[key]}
        if 'data' in data and isinstance(data['data'], dict):
            inner = data['data']
            if 'items' in inner and isinstance(inner['items'], list):
                print(f"[Camera Manager] Backend response keys: {keys}, using 'data.items' list len={len(inner['items'])}")
                return {'cameras': inner['items']}
            if 'content' in inner and isinstance(inner['content'], list):
                print(f"[Camera Manager] Backend response keys: {keys}, using 'data.content' list len={len(inner['content'])}")
                return {'cameras': inner['content']}
        print(f"[Camera Manager] Backend response keys: {keys}, no known list found")
        return data
    
    def reload(self) -> bool:
        """Reload cameras from config file (or leave to MainAgent for backend fetch).

        Returns False when the file could not be read; the cameras already loaded are kept.
        """
        if self.config_file and os.path.isfile(self.config_file):
            return self.load_cameras()
        raise RuntimeError("No cameras config file to reload")

    @_locked
    def load_cameras(self) -> bool:
        """Load cameras from config file. If path is a directory (e.g. Docker mount), use ../config/cameras.yaml.

        A file that cannot be read or is not a camera list changes nothing: the cameras already
        loaded keep running. An entry that cannot become a camera is skipped on its own.
        Returns True when the file was read as a camera list.
        """
        if not self.config_file:
            self.cameras = {}
            return False
        load_path = self.config_file
        if os.path.isdir(self.config_file):
            load_path = os.path.normpath(os.path.join(os.path.dirname(self.config_file), 'config', 'cameras.yaml'))
            if not os.path.isfile(load_path):
                print(f"[Camera Manager] Config path is a directory; expected file at {load_path} (create or fetch from backend)")
                self.cameras = {}
                return False
        if not os.path.exists(load_path):
            print(f"[Camera Manager] Config file not found: {load_path}")
            self.cameras = {}
            return False
        try:
            with open(load_path, 'r', encoding='utf-8') as f:
                data = yaml.safe_load(f)
            if data is None:
                data = {}
            if not isinstance(data, dict):
                raise ValueError(f"expected a mapping with a 'cameras' list, got {type(data).__name__}")
            cameras_list = data.get('cameras')
            if cameras_list is None:
                cameras_list = []
            if not isinstance(cameras_list, list):
                raise ValueError(f"'cameras' must be a list, got {type(cameras_list).__name__}")
        except Exception as e:
            print(
                f"[Camera Manager] Config load error in {load_path}: {e}. "
                f"Keeping the {len(self.cameras)} camera(s) already loaded"
            )
            return False
        valid_keys = {f.name for f in fields(CameraInfo)}
        unknown_keys: Set[str] = set()
        loaded = dict(self.cameras)
        for index, cam_data in enumerate(cameras_list):
            try:
                if not isinstance(cam_data, dict):
                    raise TypeError(f"expected a mapping, got {type(cam_data).__name__}")
                # A file written by a newer version can carry fields this one does not know.
                unknown_keys.update(k for k in cam_data if k not in valid_keys)
                cam_data = {k: v for k, v in cam_data.items() if k in valid_keys}
                if 'camera_id' in cam_data:
                    camera_id = str(cam_data['camera_id'])
                    camera_id = camera_id.encode('utf-8', errors='ignore').decode('utf-8')
                    if not camera_id:
                        continue
                    cam_data['camera_id'] = camera_id
                camera = CameraInfo(**cam_data)
            except Exception as e:
                print(f"[Camera Manager] Skip camera entry #{index + 1} in {load_path}: {e}")
                continue
            loaded[camera.camera_id] = camera
        self.cameras = loaded
        if unknown_keys:
            print(f"[Camera Manager] Ignored unknown field(s) in {load_path}: {', '.join(sorted(map(str, unknown_keys)))}")
        print(f"[Camera Manager] Loaded {len(self.cameras)} cameras from {load_path}")
        return True
    
    @_locked
    def save_cameras(self):
        """Save cameras to config file. If path is a directory, save to ../config/cameras.yaml."""
        try:
            save_path = self.config_file
            if save_path and os.path.isdir(save_path):
                save_path = os.path.normpath(os.path.join(os.path.dirname(save_path), 'config', 'cameras.yaml'))
            if not save_path:
                return False
            cameras_list = [asdict(cam) for cam in self.cameras.values()]
            data = {'cameras': cameras_list}
            parent = os.path.dirname(save_path)
            if parent:
                os.makedirs(parent, exist_ok=True)
            # Build the whole text first: a camera that cannot be written must not cost the file.
            text = yaml.dump(data, default_flow_style=False, allow_unicode=True, sort_keys=False)
            _write_file_atomically(save_path, text)

            print(f"[Camera Manager] Saved {len(self.cameras)} cameras to {save_path}")
            return True
        except Exception as e:
            print(f"[Camera Manager] Save error: {e}")
            return False
    
    @_locked
    def add_camera(self, camera: CameraInfo) -> bool:
        """
        Add camera
        
        Args:
            camera: Camera information
            
        Returns:
            True if successful
        """
        if camera.camera_id in self.cameras:
            print(f"[Camera Manager] Camera {camera.camera_id} already exists")
            return False
        
        self.cameras[camera.camera_id] = camera
        print(f"[Camera Manager] Added camera: {camera.camera_id} ({camera.name})")
        
        if self.auto_save:
            self.save_cameras()
        
        return True
    
    @_locked
    def remove_camera(self, camera_id: str) -> bool:
        """Remove camera"""
        if camera_id in self.cameras:
            del self.cameras[camera_id]
            print(f"[Camera Manager] Removed camera: {camera_id}")
            
            if self.auto_save:
                self.save_cameras()
            
            return True
        return False
    
    def get_camera(self, camera_id: str) -> Optional[CameraInfo]:
        """Get camera information"""
        return self.cameras.get(camera_id)
    
    def get_all_cameras(self) -> List[CameraInfo]:
        """Get list of all cameras"""
        return list(self.cameras.values())
    
    def get_enabled_cameras(self) -> List[CameraInfo]:
        """Get list of enabled cameras"""
        return [cam for cam in self.cameras.values() if cam.enabled]
    
    @_locked
    def update_camera(self, camera_id: str, **kwargs) -> bool:
        """Update camera parameters"""
        if camera_id not in self.cameras:
            return False
        
        camera = self.cameras[camera_id]
        for key, value in kwargs.items():
            if hasattr(camera, key):
                setattr(camera, key, value)
        
        if self.auto_save:
            self.save_cameras()
        
        return True

    def consume_ip_changed_camera_ids(self) -> List[str]:
        """Camera IDs whose backend IP changed on the last load (MAC was cleared)."""
        changed = list(getattr(self, "_ip_changed_camera_ids", []) or [])
        self._ip_changed_camera_ids = []
        return changed

    def consume_kept_recovered_ips(self) -> List[tuple[str, str, str]]:
        """(camera_id, backend_ip, recovered_ip) kept on the last load against a stale backend IP."""
        kept = list(getattr(self, "_kept_recovered_ips", []) or [])
        self._kept_recovered_ips = []
        return kept

    def resolve_connectivity(self, *, lan_scan: bool = False) -> List[tuple[str, str, str]]:
        """Align RTSP host for all enabled cameras (shared with streaming-agent).

        Only health_ip / configured IP / MAC rediscovery — no credential LAN scan.
        Returns list of (camera_id, old_ip, new_ip) for cameras that changed.
        """
        try:
            from camera_net import resolve_effective_ip
        except ImportError:
            from sender.camera_net import resolve_effective_ip  # type: ignore

        updated: List[tuple[str, str, str]] = []
        skip_ips: Set[str] = set()
        for camera in self.get_enabled_cameras():
            if camera.type != "rtsp":
                continue
            old_ip = str(camera.ip_address or "").strip()
            health_ip = str(getattr(camera, "health_ip_address", "") or "").strip() or None
            path = "/"
            if isinstance(camera.source, str) and "://" in camera.source:
                parsed = urlparse(camera.source)
                if parsed.path:
                    path = parsed.path
            new_ip = resolve_effective_ip(
                ip=old_ip or None,
                health_ip=health_ip,
                username=camera.username,
                password=camera.password,
                port=int(camera.port or 554),
                path=path,
                mac=getattr(camera, "mac_address", None),
                lan_scan=lan_scan,
                skip_ips=skip_ips,
            )
            if not new_ip or new_ip == old_ip:
                if new_ip:
                    skip_ips.add(new_ip)
                continue
            if self.apply_discovered_ip(camera.camera_id, new_ip, camera.mac_address):
                updated.append((camera.camera_id, old_ip, new_ip))
                skip_ips.add(new_ip)
        return updated

    @_locked
    def apply_discovered_ip(self, camera_id: str, new_ip: str, mac_address: Optional[str] = None) -> bool:
        """Rewrite local RTSP/HTTP source after MAC-based IP rediscovery."""
        camera = self.cameras.get(camera_id)
        if not camera:
            return False
        new_ip = str(new_ip or "").strip()
        if not new_ip:
            return False
        try:
            from camera_net import normalize_mac, replace_host_in_url
        except ImportError:
            from sender.camera_net import normalize_mac, replace_host_in_url  # type: ignore
        old_ip = camera.ip_address
        camera.ip_address = new_ip
        if isinstance(camera.source, str) and camera.source:
            camera.source = replace_host_in_url(camera.source, old_ip, new_ip)
        else:
            camera.source = self._build_source_url(camera)
        if mac_address:
            camera.mac_address = normalize_mac(mac_address) or camera.mac_address
        if self.auto_save:
            self.save_cameras()
        print(
            f"[Camera Manager] Camera {camera_id} IP updated {old_ip} -> {new_ip} "
            f"mac={camera.mac_address or '-'}"
        )
        return True

    @_locked
    def apply_roi_sync(
        self,
        camera_id: str,
        *,
        camera_line: Optional[dict] = None,
        camera_roi: Optional[dict] = None,
        exclude_zones=None,
        exclude_zones_active=None,
        persist: bool = False,
    ) -> bool:
        """Apply ROI/line/exclude-zone changes from backend (overwrites current values)."""
        camera = self.cameras.get(camera_id)
        if not camera:
            return False

        line_obj: dict = {}
        if isinstance(camera_line, dict):
            line_obj.update(camera_line)
        if isinstance(camera_roi, dict):
            for key in (
                "line_x1", "line_y1", "line_x2", "line_y2",
                "inside_x", "inside_y", "line_active", "updated_at",
            ):
                if key in camera_roi and camera_roi.get(key) is not None:
                    line_obj[key] = camera_roi[key]

        updates = {}
        for key in ("line_x1", "line_y1", "line_x2", "line_y2", "inside_x", "inside_y", "line_active"):
            if key in line_obj:
                updates[key] = line_obj[key]
        if "updated_at" in line_obj and line_obj.get("updated_at"):
            updates["roi_updated_at"] = str(line_obj["updated_at"])

        # Prefer top-level exclude fields; fallback to camera_roi
        ez = exclude_zones
        eza = exclude_zones_active
        if ez is None and isinstance(camera_roi, dict) and "exclude_zones" in camera_roi:
            ez = camera_roi.get("exclude_zones")
        if eza is None and isinstance(camera_roi, dict) and "exclude_zones_active" in camera_roi:
            eza = camera_roi.get("exclude_zones_active")

        if ez is not None:
            try:
                from person_crop import parse_exclude_zones
            except ImportError:
                from sender.person_crop import parse_exclude_zones  # type: ignore
            updates["exclude_zones"] = [list(z) for z in parse_exclude_zones(ez)]
        if eza is not None:
            if isinstance(eza, bool):
                updates["exclude_zones_active"] = eza
            elif isinstance(eza, str):
                s = eza.strip().lower()
                if s in ("1", "true", "yes", "y", "on"):
                    updates["exclude_zones_active"] = True
                elif s in ("0", "false", "no", "n", "off"):
                    updates["exclude_zones_active"] = False
            else:
                updates["exclude_zones_active"] = bool(eza)

        if not updates:
            return False

        for key, value in updates.items():
            setattr(camera, key, value)
        if persist or self.auto_save:
            self.save_cameras()
        print(f"[Camera Manager] ROI/line sync for camera {camera_id}: {list(updates.keys())}")
        return True
    
    def scan_usb_cameras(self, max_index: int = 10) -> List[int]:
        """USB cameras are not supported in this project."""
        print("[Camera Manager] USB cameras are disabled")
        return []
    
    def test_camera(self, camera: CameraInfo) -> bool:
        """
        Test camera connection
        
        Args:
            camera: Camera information
            
        Returns:
            True if camera is available
        """
        source = self._build_source_url(camera)
        timeout = 20.0
        cmd = ["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error"]
        try:
            if camera.type == "rtsp":
                cmd += ["-rtsp_transport", "tcp", "-i", str(source), "-frames:v", "1", "-f", "null", "-"]
            else:
                cmd += ["-i", str(source), "-frames:v", "1", "-f", "null", "-"]
            r = subprocess.run(cmd, capture_output=True, timeout=timeout, check=False)
            if r.returncode == 0:
                print(f"[Camera Manager] ✓ Camera {camera.camera_id} available")
                return True
            err = (r.stderr or b"").decode(errors="replace")[:300]
            print(f"[Camera Manager] ✗ Camera {camera.camera_id} not responding: {err or r.returncode}")
            return False
        except subprocess.TimeoutExpired:
            print(f"[Camera Manager] ✗ Camera {camera.camera_id} test timed out")
            return False
        except Exception as e:
            print(f"[Camera Manager] Camera test error {camera.camera_id}: {e}")
            return False

    def _build_source_url(self, camera: CameraInfo) -> Union[int, str]:
        """
        Build source URL for camera
        
        Args:
            camera: Camera information
            
        Returns:
            URL or source index
        """
        if camera.type in ('rtsp', 'http') and isinstance(camera.source, str) and '://' in camera.source:
            return camera.source
        elif camera.type == 'rtsp':
            # RTSP URL format: rtsp://[username:password@]ip:port/path
            url = "rtsp://"
            if camera.username and camera.password:
                url += f"{camera.username}:{camera.password}@"
            url += f"{camera.ip_address}"
            if camera.port:
                url += f":{camera.port}"
            if camera.rtsp_path:
                url += camera.rtsp_path
            return url
        
        elif camera.type == 'http':
            # HTTP/MJPEG URL
            protocol = "http://"
            if camera.username and camera.password:
                url = f"{protocol}{camera.username}:{camera.password}@{camera.ip_address}"
            else:
                url = f"{protocol}{camera.ip_address}"
            if camera.port:
                url += f":{camera.port}"
            if camera.rtsp_path:
                url += camera.rtsp_path
            return url
        
        elif camera.type == 'file':
            return str(camera.source)
        
        return camera.source
    
    def create_rtsp_camera(self, camera_id: str, name: str, ip_address: str,
                          port: int = 554, rtsp_path: str = "/stream1",
                          username: str = None, password: str = None,
                          fps: float = 10.0, width: int = 640, height: int = 480) -> CameraInfo:
        """Create RTSP camera"""
        camera = CameraInfo(
            camera_id=camera_id,
            name=name,
            source="",  # Will be built automatically
            type="rtsp",
            ip_address=ip_address,
            port=port,
            username=username,
            password=password,
            rtsp_path=rtsp_path,
            fps=fps,
            width=width,
            height=height
        )
        camera.source = self._build_source_url(camera)
        return camera
    
    def create_http_camera(self, camera_id: str, name: str, ip_address: str,
                          port: int = 80, path: str = "/mjpeg",
                          username: str = None, password: str = None,
                          fps: float = 10.0, width: int = 640, height: int = 480) -> CameraInfo:
        """Create HTTP/MJPEG camera"""
        camera = CameraInfo(
            camera_id=camera_id,
            name=name,
            source="",  # Will be built automatically
            type="http",
            ip_address=ip_address,
            port=port,
            username=username,
            password=password,
            rtsp_path=path,
            fps=fps,
            width=width,
            height=height
        )
        camera.source = self._build_source_url(camera)
        return camera
    
    def create_file_camera(self, camera_id: str, name: str, file_path: str,
                          fps: float = 10.0, width: int = 640, height: int = 480) -> CameraInfo:
        """Create camera from video file"""
        return CameraInfo(
            camera_id=camera_id,
            name=name,
            source=file_path,
            type="file",
            fps=fps,
            width=width,
            height=height
        )
