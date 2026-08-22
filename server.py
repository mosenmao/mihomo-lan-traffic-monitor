#!/usr/bin/env python3
"""Mihomo LAN Traffic Monitor.

Small, dependency-free local service for Clash Verge Rev/Mihomo.  It samples
the controller's connection snapshot and persists only traffic deltas, grouped
by day, LAN source address and egress category.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import socket
import threading
import time
import ctypes
from ctypes import wintypes
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address, ip_network
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
DB_PATH = DATA_DIR / "traffic.sqlite3"
CONFIG_PATH = DATA_DIR / "config.json"
# Listen on all interfaces so private-LAN devices can view the dashboard.
# Handler-level checks below reject non-private remote clients.
HOST = "0.0.0.0"
PORT = 3012
POLL_SECONDS = 1.0
PIPE_CONTROLLER = "pipe://verge-mihomo"
AUTO_CONTROLLERS = (PIPE_CONTROLLER, "http://127.0.0.1:9097", "http://127.0.0.1:9090")
CATEGORIES = ("DIRECT", "GLOBAL", "PROXY", "REJECT", "UNKNOWN")

DEFAULT_CONFIG = {
    "controller_url": "",
    "secret": "",
    "poll_seconds": POLL_SECONDS,
    "retention_days": 0,
}


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def today() -> str:
    return datetime.now().astimezone().date().isoformat()


def local_day_offset(days_ago: int) -> str:
    """Return an ISO date relative to the computer's local calendar day."""
    return (datetime.now().astimezone().date() - timedelta(days=days_ago)).isoformat()


def lan_urls() -> list[str]:
    """Return best-effort private IPv4 dashboard addresses for the UI."""
    addresses: set[str] = set()
    try:
        for item in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            candidate = item[4][0]
            if is_lan_address(candidate) and not candidate.startswith("127."):
                addresses.add(candidate)
    except OSError:
        pass
    # UDP connect does not send traffic; it selects the currently active route.
    try:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.connect(("192.168.1.1", 80))
        candidate = probe.getsockname()[0]
        probe.close()
        if is_lan_address(candidate) and not candidate.startswith("127."):
            addresses.add(candidate)
    except OSError:
        pass
    return [f"http://{address}:{PORT}" for address in sorted(addresses)]


def is_lan_address(raw_address: str) -> bool:
    """Allow real RFC1918 LAN ranges plus local/ULA IPv6, excluding TUN ranges."""
    address = ip_address(raw_address)
    if address.is_loopback:
        return True
    if address.version == 4:
        return any(address in ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))
    return address.is_private or address.is_link_local


def decode_chunked(data: bytes) -> bytes:
    """Decode the small chunked HTTP responses used by some Mihomo builds."""
    output = bytearray()
    position = 0
    while True:
        line_end = data.find(b"\r\n", position)
        if line_end < 0:
            raise RuntimeError("分块 HTTP 响应不完整")
        length = int(data[position:line_end].split(b";", 1)[0], 16)
        position = line_end + 2
        if not length:
            return bytes(output)
        if position + length > len(data):
            raise RuntimeError("分块 HTTP 响应长度无效")
        output.extend(data[position:position + length])
        position += length + 2


class Store:
    """SQLite store. Connection state is deliberately limited to active flows."""

    def __init__(self, path: Path) -> None:
        DATA_DIR.mkdir(exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        with self.conn:
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.execute("PRAGMA temp_store=MEMORY")
            self.conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS daily_usage (
                  day TEXT NOT NULL,
                  source_ip TEXT NOT NULL,
                  category TEXT NOT NULL,
                  upload INTEGER NOT NULL DEFAULT 0,
                  download INTEGER NOT NULL DEFAULT 0,
                  updated_at TEXT NOT NULL,
                  PRIMARY KEY (day, source_ip, category)
                );
                CREATE TABLE IF NOT EXISTS active_connections (
                  connection_id TEXT PRIMARY KEY,
                  source_ip TEXT NOT NULL,
                  category TEXT NOT NULL,
                  upload INTEGER NOT NULL,
                  download INTEGER NOT NULL,
                  seen_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS devices (
                  source_ip TEXT PRIMARY KEY,
                  label TEXT NOT NULL DEFAULT '',
                  updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS hourly_usage (
                  day TEXT NOT NULL,
                  hour INTEGER NOT NULL CHECK(hour BETWEEN 0 AND 23),
                  source_ip TEXT NOT NULL,
                  category TEXT NOT NULL,
                  upload INTEGER NOT NULL DEFAULT 0,
                  download INTEGER NOT NULL DEFAULT 0,
                  updated_at TEXT NOT NULL,
                  PRIMARY KEY (day, hour, source_ip, category)
                );
                CREATE INDEX IF NOT EXISTS idx_daily_usage_day ON daily_usage(day);
                CREATE INDEX IF NOT EXISTS idx_daily_usage_ip ON daily_usage(source_ip);
                CREATE INDEX IF NOT EXISTS idx_hourly_usage_day ON hourly_usage(day, hour);
                """
            )

    def ingest(self, connections: list[dict[str, Any]], mode: str) -> tuple[int, dict[str, Any]]:
        """Atomically add deltas and derive a per-second rate from snapshots."""
        observed: set[str] = set()
        stamp = now_iso()
        day = today()
        hour = datetime.now().astimezone().hour
        deltas: dict[tuple[str, str], list[int]] = {}
        rates = empty_live_rates()
        states: list[tuple[str, str, str, int, int, str]] = []

        with self.lock, self.conn:
            previous = {
                row["connection_id"]: row
                for row in self.conn.execute(
                    "SELECT connection_id, upload, download, seen_at FROM active_connections"
                )
            }
            for connection in connections:
                cid = str(connection.get("id") or "")
                metadata = connection.get("metadata") or {}
                source_ip = str(metadata.get("sourceIP") or "LOCAL")
                if not cid:
                    # Older cores should still generate stable IDs, but avoid
                    # counting an anonymous flow repeatedly if they do not.
                    continue
                observed.add(cid)
                upload = max(0, int(connection.get("upload") or 0))
                download = max(0, int(connection.get("download") or 0))
                category = classify(connection, mode)
                old = previous.get(cid)
                if old is None:
                    delta_up, delta_down = upload, download
                    elapsed = 0.0
                else:
                    # A core restart or an ID collision resets counters. In that
                    # case current counters are the new baseline contribution.
                    delta_up = upload - int(old["upload"])
                    delta_down = download - int(old["download"])
                    if delta_up < 0:
                        delta_up = upload
                    if delta_down < 0:
                        delta_down = download
                    try:
                        elapsed = (datetime.fromisoformat(stamp) - datetime.fromisoformat(old["seen_at"])).total_seconds()
                    except (TypeError, ValueError):
                        elapsed = 0.0
                if delta_up or delta_down:
                    bucket = deltas.setdefault((source_ip, category), [0, 0])
                    bucket[0] += delta_up
                    bucket[1] += delta_down
                # GET /connections exposes cumulative byte counters rather than
                # an instantaneous speed field. Derive the current rate from
                # consecutive full snapshots; ignore stale post-restart state.
                if 0.1 <= elapsed <= 15:
                    rate_up = int(delta_up / elapsed)
                    rate_down = int(delta_down / elapsed)
                    rates["categories"][category]["upload"] += rate_up
                    rates["categories"][category]["download"] += rate_down
                    rates["total"]["upload"] += rate_up
                    rates["total"]["download"] += rate_down
                    device_rate = rates["devices"].setdefault(source_ip, {"upload": 0, "download": 0})
                    device_rate["upload"] += rate_up
                    device_rate["download"] += rate_down
                states.append((cid, source_ip, category, upload, download, stamp))

            for (source_ip, category), (upload, download) in deltas.items():
                self.conn.execute(
                    """
                    INSERT INTO daily_usage(day, source_ip, category, upload, download, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(day, source_ip, category) DO UPDATE SET
                      upload = upload + excluded.upload,
                      download = download + excluded.download,
                      updated_at = excluded.updated_at
                    """,
                    (day, source_ip, category, upload, download, stamp),
                )
                self.conn.execute(
                    """
                    INSERT INTO hourly_usage(day, hour, source_ip, category, upload, download, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(day, hour, source_ip, category) DO UPDATE SET
                      upload = upload + excluded.upload,
                      download = download + excluded.download,
                      updated_at = excluded.updated_at
                    """,
                    (day, hour, source_ip, category, upload, download, stamp),
                )
            self.conn.executemany(
                """
                INSERT INTO active_connections(connection_id, source_ip, category, upload, download, seen_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(connection_id) DO UPDATE SET
                  source_ip=excluded.source_ip, category=excluded.category,
                  upload=excluded.upload, download=excluded.download, seen_at=excluded.seen_at
                """,
                states,
            )
            # /connections is a full snapshot, so unseen flows have ended. This
            # keeps this table bounded by current activity rather than history.
            if observed:
                placeholders = ",".join("?" for _ in observed)
                self.conn.execute(
                    f"DELETE FROM active_connections WHERE connection_id NOT IN ({placeholders})",
                    tuple(observed),
                )
            else:
                self.conn.execute("DELETE FROM active_connections")
        return len(observed), rates

    def summary(self, days: int) -> dict[str, Any]:
        days = max(1, min(days, 3650))
        start_day = local_day_offset(days - 1)
        with self.lock:
            rows = self.conn.execute(
                """
                SELECT u.day, u.source_ip, u.category, u.upload, u.download,
                       COALESCE(d.label, '') AS label
                FROM daily_usage u LEFT JOIN devices d USING(source_ip)
                WHERE u.day >= ?
                ORDER BY u.day, (u.upload + u.download) DESC
                """,
                (start_day,),
            ).fetchall()
            active = self.conn.execute("SELECT COUNT(*) AS n FROM active_connections").fetchone()["n"]

        total_up = total_down = 0
        category_totals = {name: {"upload": 0, "download": 0} for name in CATEGORIES}
        device_map: dict[str, dict[str, Any]] = {}
        day_map: dict[str, dict[str, int]] = {}
        for row in rows:
            upload, download = int(row["upload"]), int(row["download"])
            total_up += upload
            total_down += download
            cat = row["category"] if row["category"] in category_totals else "UNKNOWN"
            category_totals[cat]["upload"] += upload
            category_totals[cat]["download"] += download
            device = device_map.setdefault(
                row["source_ip"],
                {
                    "ip": row["source_ip"], "label": row["label"], "upload": 0,
                    "download": 0, "categories": {name: 0 for name in CATEGORIES},
                },
            )
            device["upload"] += upload
            device["download"] += download
            device["categories"][cat] += upload + download
            per_day = day_map.setdefault(row["day"], {"upload": 0, "download": 0})
            per_day["upload"] += upload
            per_day["download"] += download
        devices = sorted(device_map.values(), key=lambda item: item["upload"] + item["download"], reverse=True)
        return {
            "range_days": days,
            "totals": {"upload": total_up, "download": total_down, "all": total_up + total_down},
            "categories": category_totals,
            "devices": devices,
            "daily": [{"day": day, **value} for day, value in sorted(day_map.items())],
            "active_connections": active,
        }

    def set_label(self, source_ip: str, label: str) -> None:
        label = label.strip()[:80]
        with self.lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO devices(source_ip, label, updated_at) VALUES (?, ?, ?)
                ON CONFLICT(source_ip) DO UPDATE SET label=excluded.label, updated_at=excluded.updated_at
                """,
                (source_ip.strip(), label, now_iso()),
            )

    def prune(self, days: int) -> None:
        if days <= 0:
            return
        oldest_day = local_day_offset(days)
        with self.lock, self.conn:
            self.conn.execute("DELETE FROM daily_usage WHERE day < ?", (oldest_day,))
            self.conn.execute("DELETE FROM hourly_usage WHERE day < ?", (oldest_day,))

    def day_detail(self, day: str) -> dict[str, Any]:
        """A selected day's totals plus 24 hourly buckets and device breakdown."""
        try:
            selected = datetime.strptime(day, "%Y-%m-%d").date().isoformat()
        except ValueError:
            raise ValueError("日期格式应为 YYYY-MM-DD")
        with self.lock:
            daily_rows = self.conn.execute(
                """
                SELECT u.source_ip, u.category, u.upload, u.download, COALESCE(d.label, '') AS label
                FROM daily_usage u LEFT JOIN devices d USING(source_ip)
                WHERE u.day = ? ORDER BY (u.upload + u.download) DESC
                """,
                (selected,),
            ).fetchall()
            hourly_rows = self.conn.execute(
                """
                SELECT source_ip, category, hour, upload, download
                FROM hourly_usage WHERE day = ? ORDER BY hour
                """,
                (selected,),
            ).fetchall()

        hourly = [{"hour": hour, "upload": 0, "download": 0} for hour in range(24)]
        device_map: dict[str, dict[str, Any]] = {}
        total_up = total_down = 0
        for row in daily_rows:
            upload, download = int(row["upload"]), int(row["download"])
            total_up += upload
            total_down += download
            device = device_map.setdefault(row["source_ip"], {
                "ip": row["source_ip"], "label": row["label"], "upload": 0, "download": 0,
                "categories": {name: 0 for name in CATEGORIES},
                "hourly": [{"hour": hour, "upload": 0, "download": 0} for hour in range(24)],
            })
            device["upload"] += upload
            device["download"] += download
            category = row["category"] if row["category"] in CATEGORIES else "UNKNOWN"
            device["categories"][category] += upload + download
        for row in hourly_rows:
            hour = int(row["hour"])
            upload, download = int(row["upload"]), int(row["download"])
            hourly[hour]["upload"] += upload
            hourly[hour]["download"] += download
            device = device_map.get(row["source_ip"])
            if device:
                device["hourly"][hour]["upload"] += upload
                device["hourly"][hour]["download"] += download
        devices = sorted(device_map.values(), key=lambda item: item["upload"] + item["download"], reverse=True)
        return {
            "day": selected,
            "totals": {"upload": total_up, "download": total_down, "all": total_up + total_down},
            "hourly": hourly,
            "devices": devices,
        }


def classify(connection: dict[str, Any], mode: str) -> str:
    chains = [str(item).upper() for item in (connection.get("chains") or [])]
    if any(item.startswith("REJECT") for item in chains):
        return "REJECT"
    # Mihomo puts the selected outbound first, followed by its proxy-group
    # path. A direct connection can therefore look like
    # ["DIRECT", "🎯Direct"] or ["DIRECT", "🎯Direct", "Microsoft"].
    # Checking the final item would incorrectly label those connections PROXY.
    if chains and chains[0] == "DIRECT":
        return "DIRECT"
    if mode.lower() == "global":
        return "GLOBAL"
    if chains:
        return "PROXY"
    return "UNKNOWN"


def empty_live_rates() -> dict[str, Any]:
    """Return the compact runtime-only rate shape used by the status API."""
    categories = {name: {"upload": 0, "download": 0} for name in CATEGORIES}
    return {"total": {"upload": 0, "download": 0}, "categories": categories, "devices": {}}


class Collector:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.status_lock = threading.Lock()
        self.status: dict[str, Any] = {
            "state": "starting", "controller": "", "mode": "unknown", "last_poll": "",
            "last_success": "", "active_connections": 0, "error": "",
            "rates": empty_live_rates(),
        }
        self.config_lock = threading.Lock()
        self.config = self.load_config()
        self.stop_event = threading.Event()
        self.active_controller = ""

    def load_config(self) -> dict[str, Any]:
        DATA_DIR.mkdir(exist_ok=True)
        try:
            data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            data = {}
        return {**DEFAULT_CONFIG, **{key: data[key] for key in DEFAULT_CONFIG if key in data}}

    def save_config(self, values: dict[str, Any]) -> None:
        with self.config_lock:
            updated = {**self.config, **values}
            updated["controller_url"] = str(updated["controller_url"]).strip().rstrip("/")
            updated["secret"] = str(updated["secret"]).strip()
            updated["poll_seconds"] = max(0.5, min(float(updated["poll_seconds"]), 10.0))
            updated["retention_days"] = max(0, min(int(updated["retention_days"]), 3650))
            CONFIG_PATH.write_text(json.dumps(updated, ensure_ascii=False, indent=2), encoding="utf-8")
            self.config = updated
            self.active_controller = ""

    def public_config(self) -> dict[str, Any]:
        with self.config_lock:
            return {key: value for key, value in self.config.items() if key != "secret"} | {
                "has_secret": bool(self.config.get("secret") or self.discover_verge_secret())
            }

    @staticmethod
    def discover_verge_secret() -> str:
        """Read only the local Verge controller secret; never expose it via API."""
        appdata = os.environ.get("APPDATA", "")
        if not appdata:
            return ""
        base = Path(appdata) / "io.github.clash-verge-rev.clash-verge-rev"
        for filename in ("clash-verge.yaml", "clash-verge-check.yaml", "config.yaml"):
            try:
                text = (base / filename).read_text(encoding="utf-8", errors="replace")
                match = re.search(r"(?m)^secret:\s*['\"]?([^\r\n'\"]+)", text)
                if match:
                    return match.group(1).strip()
            except OSError:
                continue
        return ""

    def api_json(self, base: str, endpoint: str) -> dict[str, Any]:
        if base == PIPE_CONTROLLER:
            return self.pipe_json(endpoint)
        headers = {"Accept": "application/json"}
        secret = self.config.get("secret", "") or self.discover_verge_secret()
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        request = Request(f"{base}{endpoint}", headers=headers)
        with urlopen(request, timeout=2.5) as response:
            return json.loads(response.read().decode("utf-8"))

    def pipe_json(self, endpoint: str) -> dict[str, Any]:
        """Issue one HTTP GET request over Mihomo's Windows named pipe."""
        if os.name != "nt":
            raise RuntimeError("Windows 命名管道控制器仅支持 Windows")
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateFileW.argtypes = (
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
            wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        )
        kernel32.CreateFileW.restype = wintypes.HANDLE
        kernel32.WaitNamedPipeW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD)
        kernel32.WaitNamedPipeW.restype = wintypes.BOOL
        kernel32.WriteFile.argtypes = (
            wintypes.HANDLE, wintypes.LPCVOID, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID,
        )
        kernel32.WriteFile.restype = wintypes.BOOL
        kernel32.ReadFile.argtypes = (
            wintypes.HANDLE, wintypes.LPVOID, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID,
        )
        kernel32.ReadFile.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL
        pipe_name = r"\\.\pipe\verge-mihomo"
        invalid_handle = wintypes.HANDLE(-1).value
        handle = invalid_handle
        open_error = 0
        # Mihomo serves one pipe client at a time. A polling request can arrive
        # during disposal of the preceding connection, so wait and retry on
        # ERROR_PIPE_BUSY instead of declaring the controller disconnected.
        for _ in range(3):
            handle = kernel32.CreateFileW(
                ctypes.c_wchar_p(pipe_name), 0x80000000 | 0x40000000, 0, None, 3, 0, None,
            )
            if handle != invalid_handle:
                break
            open_error = ctypes.get_last_error()
            if open_error != 231:  # ERROR_PIPE_BUSY
                break
            kernel32.WaitNamedPipeW(ctypes.c_wchar_p(pipe_name), 1500)
        if handle == invalid_handle:
            raise RuntimeError(f"无法打开 Mihomo 命名管道（Windows 错误 {open_error}）")
        try:
            secret = self.config.get("secret", "") or self.discover_verge_secret()
            request = f"GET {endpoint} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nConnection: close\r\n"
            if secret:
                request += f"Authorization: Bearer {secret}\r\n"
            payload = (request + "\r\n").encode("utf-8")
            written = wintypes.DWORD(0)
            if not kernel32.WriteFile(handle, payload, len(payload), ctypes.byref(written), None):
                raise RuntimeError(f"写入 Mihomo 命名管道失败（Windows 错误 {ctypes.get_last_error()}）")
            raw = bytearray()
            header_end, content_length = -1, None
            while True:
                buffer, read = ctypes.create_string_buffer(65536), wintypes.DWORD(0)
                ok = kernel32.ReadFile(handle, buffer, len(buffer), ctypes.byref(read), None)
                if not ok:
                    error = ctypes.get_last_error()
                    if error in (109, 232):  # ERROR_BROKEN_PIPE / ERROR_NO_DATA
                        break
                    raise RuntimeError(f"读取 Mihomo 命名管道失败（Windows 错误 {error}）")
                if not read.value:
                    break
                raw.extend(buffer.raw[:read.value])
                if header_end < 0:
                    header_end = raw.find(b"\r\n\r\n")
                    if header_end >= 0:
                        header_text = raw[:header_end].decode("iso-8859-1", errors="replace")
                        match = re.search(r"(?im)^content-length:\s*(\d+)", header_text)
                        content_length = int(match.group(1)) if match else None
                if header_end >= 0 and content_length is not None and len(raw) >= header_end + 4 + content_length:
                    break
            if header_end < 0:
                raise RuntimeError("Mihomo 命名管道返回了无效 HTTP 响应")
            header_text = raw[:header_end].decode("iso-8859-1", errors="replace")
            status = header_text.split("\r\n", 1)[0]
            if " 200 " not in status:
                raise RuntimeError(f"Mihomo 控制器返回 {status}")
            body = bytes(raw[header_end + 4:])
            if "transfer-encoding: chunked" in header_text.lower():
                body = decode_chunked(body)
            return json.loads(body.decode("utf-8"))
        finally:
            kernel32.CloseHandle(handle)

    def choose_controller(self) -> str:
        configured = self.config.get("controller_url", "")
        candidates = (configured,) if configured else AUTO_CONTROLLERS
        if self.active_controller:
            candidates = (self.active_controller,) + tuple(item for item in candidates if item != self.active_controller)
        last_error: Exception | None = None
        for controller in candidates:
            try:
                self.api_json(controller, "/connections")
                self.active_controller = controller
                return controller
            except (HTTPError, URLError, TimeoutError, ValueError, RuntimeError) as exc:
                last_error = exc
        raise RuntimeError(f"无法连接 Mihomo 控制器（尝试：{'、'.join(candidates)}）：{last_error}")

    def run(self) -> None:
        while not self.stop_event.is_set():
            started = time.monotonic()
            try:
                controller = self.choose_controller()
                snapshot = self.api_json(controller, "/connections")
                try:
                    mode = str(self.api_json(controller, "/configs").get("mode") or "rule")
                except (HTTPError, URLError, TimeoutError, ValueError, RuntimeError):
                    mode = "rule"
                connections = list(snapshot.get("connections") or [])
                count, rates = self.store.ingest(connections, mode)
                self.store.prune(int(self.config["retention_days"]))
                self.set_status(
                    state="connected", controller=controller, mode=mode, last_poll=now_iso(),
                    last_success=now_iso(), active_connections=count, rates=rates, error="",
                )
            except Exception as exc:  # Keep the dashboard usable while Clash restarts.
                self.active_controller = ""
                # A named-pipe controller may briefly be busy between requests.
                # Preserve the usable connected indication until a real outage
                # occurs; before the first successful poll it remains waiting.
                if self.get_status()["state"] == "connected":
                    self.set_status(last_poll=now_iso(), error=str(exc)[:300])
                else:
                    self.set_status(state="waiting", last_poll=now_iso(), error=str(exc)[:300])
            elapsed = time.monotonic() - started
            wait = max(0.1, float(self.config["poll_seconds"]) - elapsed)
            self.stop_event.wait(wait)

    def set_status(self, **values: Any) -> None:
        with self.status_lock:
            self.status.update(values)

    def get_status(self) -> dict[str, Any]:
        with self.status_lock:
            return dict(self.status)


STORE = Store(DB_PATH)
COLLECTOR = Collector(STORE)


class Handler(SimpleHTTPRequestHandler):
    server_version = "MihomoLanMonitor/1.0"

    def log_message(self, format: str, *args: Any) -> None:
        # Browser polling should not fill a console buffer indefinitely.
        if not self.path.startswith("/api/"):
            super().log_message(format, *args)

    def private_client(self) -> bool:
        try:
            return is_lan_address(self.client_address[0])
        except ValueError:
            return False

    def reject_public_client(self) -> bool:
        if self.private_client():
            return False
        self.send_json({"error": "仅允许本机和私有局域网访问"}, 403)
        return True

    def do_GET(self) -> None:  # noqa: N802
        if self.reject_public_client():
            return
        parsed = urlparse(self.path)
        if parsed.path == "/api/summary":
            query = parse_qs(parsed.query)
            try:
                days = int(query.get("days", ["30"])[0])
            except ValueError:
                days = 30
            return self.send_json(STORE.summary(days))
        if parsed.path == "/api/day":
            day = parse_qs(parsed.query).get("day", [today()])[0]
            try:
                return self.send_json(STORE.day_detail(day))
            except ValueError as exc:
                return self.send_json({"error": str(exc)}, 400)
        if parsed.path == "/api/status":
            return self.send_json(COLLECTOR.get_status())
        if parsed.path == "/api/client":
            return self.send_json({"ip": self.client_address[0]})
        if parsed.path == "/api/config":
            return self.send_json(COLLECTOR.public_config())
        if parsed.path == "/api/health":
            return self.send_json({"ok": True})
        if parsed.path == "/api/access":
            urls = lan_urls()
            ips = [url[len("http://"):].rsplit(":", 1)[0] for url in urls]
            return self.send_json({"ips": ips, "urls": urls, "port": PORT})
        if parsed.path in ("/", "/index.html"):
            self.path = "/index.html"
        return super().do_GET()

    def do_POST(self) -> None:  # noqa: N802
        if self.reject_public_client():
            return
        parsed = urlparse(self.path)
        try:
            length = int(self.headers.get("Content-Length", "0"))
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
        except (ValueError, json.JSONDecodeError):
            return self.send_json({"error": "请求 JSON 无效"}, 400)
        if parsed.path == "/api/config":
            allowed = {key: payload[key] for key in DEFAULT_CONFIG if key in payload}
            try:
                COLLECTOR.save_config(allowed)
            except (TypeError, ValueError) as exc:
                return self.send_json({"error": f"设置无效：{exc}"}, 400)
            return self.send_json(COLLECTOR.public_config())
        if parsed.path == "/api/device":
            source_ip = str(payload.get("source_ip", "")).strip()
            if not source_ip:
                return self.send_json({"error": "缺少 source_ip"}, 400)
            STORE.set_label(source_ip, str(payload.get("label", "")))
            return self.send_json({"ok": True})
        return self.send_json({"error": "未找到接口"}, 404)

    def send_json(self, data: Any, status: int = 200) -> None:
        encoded = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)


class MonitorHTTPServer(ThreadingHTTPServer):
    """Use exclusive binding so repeated BAT clicks cannot create collectors."""

    allow_reuse_address = False
    allow_reuse_port = False

    def server_bind(self) -> None:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        super().server_bind()


def main() -> None:
    thread = threading.Thread(target=COLLECTOR.run, name="mihomo-collector", daemon=True)
    thread.start()
    server = MonitorHTTPServer((HOST, PORT), Handler)
    print(f"Mihomo LAN Traffic Monitor: http://{HOST}:{PORT}")
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        COLLECTOR.stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()
