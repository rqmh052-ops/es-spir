#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SCE Squad Controller - single-process, no database.

Key properties:
- Uses the supplied real SCE API shapes for login/create/delete/join acceptance.
- One requests.Session + one WebSocket worker per live squad/account.
- Engine.IO/Socket.IO chat connection with reconnect + auth replay + catch-up.
- Independent join-request polling with locking and automatic acceptance + welcome.
- Real broadcast announcement to every currently managed squad.
- Optional automatic clan-chat response using the configured announcement text,
  with per-sender cooldown to avoid loops/floods.
- Live in-memory statistics and paginated Telegram control panels.
- No SQLite/DB and no user-account creation.
"""

from __future__ import annotations

import asyncio
import base64
import html
import json
import logging
import os
import random
import re
import string
import threading
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Deque, Dict, Iterable, List, Optional, Tuple

import requests
import websocket
from requests import Session
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, NetworkError, TimedOut
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BOT_TOKEN = os.getenv("SCE_BOT_TOKEN", "PUT_NEW_TELEGRAM_BOT_TOKEN_HERE")
ADMIN_ID = int(os.getenv("SCE_ADMIN_ID", "123456789"))

BASE_URL = "https://backend.scesport.com"
LOGIN_URL = f"{BASE_URL}/api/users/user-login"
SQUAD_DETAILS_URL = f"{BASE_URL}/api/squads/me/details"
CREATE_SQUAD_URL = f"{BASE_URL}/api/squads/create"
DELETE_SQUAD_URL = f"{BASE_URL}/api/squads/me"
SQUAD_JOIN_REQUESTS_URL = f"{BASE_URL}/api/squadJoins/my-squad/requests"
ACCEPT_JOIN_URL = f"{BASE_URL}/api/squadJoins/accept-request"
WS_URL = "wss://backend.scesport.com/socket.io/?EIO=4&transport=websocket"

BASE_USERNAME = os.getenv("SCE_BASE_USERNAME", "AYMAN")
ACCOUNT_START = int(os.getenv("SCE_ACCOUNT_START", "1"))
ACCOUNT_END = int(os.getenv("SCE_ACCOUNT_END", "200"))
ACCOUNT_PASSWORD = os.getenv("SCE_ACCOUNT_PASSWORD", "")

SQUAD_NAME_PREFIX = os.getenv("SCE_SQUAD_NAME_PREFIX", "AYMAN777x")
BANNER_ITEM_ID = "69cdd61dcf7667d36e1559ea"

IMAGE_PATH = Path(__file__).with_name("squad-avatar.jpeg")
STATE_PATH = Path(os.getenv("SCE_STATE_PATH", "squad_state.json"))

REQUEST_TIMEOUT = (8, 20)
MAX_HTTP_WORKERS = 10
CREATE_RETRIES = 5
JOIN_POLL_SECONDS = 3.0
HEALTH_REFRESH_SECONDS = 45.0
MAX_MESSAGE_QUEUE = 200
MAX_SEEN_REQUESTS = 4000
AUTO_REPLY_COOLDOWN = 5.0
BROADCAST_WORKERS = 12
BROADCAST_SPACING = 0.02
PAGE_SIZE = 8

DEFAULT_ANNOUNCEMENT = """🔥 كلان فري فاير | مسابقات أسبوعية 🎁💎

🏆 مسابقات أسبوعية على:
جواهر + بويا باس 💎🎁

📌 الشروط:
• لفل 40+
• تجمع جلوري 🔥

👥 للتقديم: أرسل طلب صداقة:
4453360429
📩 وبعدها اكتب اسم حسابك تحت 👆"""

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(threadName)s | %(message)s",
)
log = logging.getLogger("sce-controller")
logging.getLogger("websocket").setLevel(logging.WARNING)

# ---------------------------------------------------------------------------
# Global runtime state (memory only)
# ---------------------------------------------------------------------------

RUNNING = False
RUNTIMES_LOCK = threading.RLock()
RUNTIMES: Dict[int, "AccountRuntime"] = {}

ACCOUNT_LOCKS_GUARD = threading.Lock()
ACCOUNT_LOCKS: Dict[int, threading.Lock] = {}

SCAN_LOCK = threading.Lock()
CREATE_LOCK = threading.Lock()
ANNOUNCEMENT_LOCK = threading.Lock()
CURRENT_SCAN_TASK: Optional[asyncio.Task] = None
CURRENT_CREATE_TASK: Optional[asyncio.Task] = None
CURRENT_ANNOUNCEMENT_TASK: Optional[asyncio.Task] = None

BOT_APP: Optional[Application] = None
NOTIFY_LOOP: Optional[asyncio.AbstractEventLoop] = None
CONTROL_MESSAGES: Dict[int, int] = {}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def account_name(account_no: int) -> str:
    return f"{BASE_USERNAME}{account_no}"


def now_ts() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def safe_html(value: Any, limit: int = 450) -> str:
    return html.escape(str(value or "")[:limit])


def json_obj(response: requests.Response) -> Dict[str, Any]:
    try:
        data = response.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def make_slug(length: int = 5) -> str:
    chars = string.ascii_lowercase + string.digits
    return "".join(random.choices(chars, k=length))


def load_image() -> bytes:
    if not IMAGE_PATH.exists():
        raise FileNotFoundError(
            f"صورة الكلان غير موجودة بجانب السكربت: {IMAGE_PATH.name}"
        )
    data = IMAGE_PATH.read_bytes()
    if not data:
        raise ValueError("صورة الكلان فارغة.")
    return data


def chunks(text: str, size: int = 3900) -> Iterable[str]:
    text = text or ""
    while len(text) > size:
        cut = text.rfind("\n", 0, size)
        if cut <= 0:
            cut = size
        yield text[:cut]
        text = text[cut:].lstrip("\n")
    if text:
        yield text


def account_lock(account_no: int) -> threading.Lock:
    with ACCOUNT_LOCKS_GUARD:
        return ACCOUNT_LOCKS.setdefault(account_no, threading.Lock())


def is_admin(update: Update) -> bool:
    user = update.effective_user
    return bool(user and user.id == ADMIN_ID)


def status_icon(connected: bool, auth_done: bool, running: bool = True) -> str:
    if not running:
        return "⏹️"
    if connected and auth_done:
        return "🟢"
    if connected:
        return "🟡"
    return "🔴"


# ---------------------------------------------------------------------------
# Real SCE HTTP client
# ---------------------------------------------------------------------------


class SCEClient:
    """Dedicated HTTP session per account/squad."""

    def __init__(self) -> None:
        self.session: Session = requests.Session()
        self.session.headers.update(
            {
                "Accept": "application/json, text/plain, */*",
                "User-Agent": "okhttp/4.12.0",
                "Accept-Encoding": "gzip",
            }
        )
        self.http_lock = threading.RLock()
        self.last_user_id = ""

    def close(self) -> None:
        try:
            self.session.close()
        except Exception:
            pass

    def login(self, username: str, password: str) -> Tuple[str, str]:
        try:
            with self.http_lock:
                response = self.session.post(
                    LOGIN_URL,
                    json={"name": username, "password": password},
                    headers={"Content-Type": "application/json"},
                    timeout=REQUEST_TIMEOUT,
                )
        except requests.RequestException as exc:
            return "server", f"network: {exc}"

        data = json_obj(response)
        if response.status_code == 401:
            return "bad_password", "اسم المستخدم أو كلمة المرور غير صحيحة."
        if response.status_code == 404:
            return "missing", "الحساب غير موجود."
        if not response.ok:
            message = data.get("message") or response.text[:300]
            return "server", f"HTTP {response.status_code}: {message}"

        token = ((data.get("data") or {}).get("token"))
        if not token:
            return "server", "لم يتم العثور على token في استجابة الدخول."

        body = data.get("data") or {}
        user = body.get("user") or body.get("account") or {}
        if isinstance(user, dict):
            self.last_user_id = str(user.get("_id") or user.get("id") or "")

        return "ok", str(token).strip()

    def get_squad(
        self,
        token: str,
    ) -> Tuple[Optional[Dict[str, Any]], str]:
        headers = {
            "Authorization": f"Bearer {token}",
            "User-Agent": "okhttp/4.12.0",
            "Accept": "application/json, text/plain, */*",
            "Cache-Control": "no-cache",
        }
        try:
            with self.http_lock:
                response = self.session.get(
                    SQUAD_DETAILS_URL,
                    headers=headers,
                    timeout=REQUEST_TIMEOUT,
                )
        except requests.RequestException as exc:
            return None, f"network: {exc}"

        if response.status_code == 401:
            return None, "AUTH_EXPIRED"
        if response.status_code == 304:
            return None, ""
        if response.status_code != 200:
            return None, f"HTTP {response.status_code}: {response.text[:300]}"

        data = json_obj(response)
        squad = ((data.get("data") or {}).get("squad"))
        if isinstance(squad, dict):
            return squad, ""
        return None, ""

    def create_squad(
        self,
        token: str,
        name: str,
        image: bytes,
    ) -> Tuple[bool, str, Optional[str]]:
        headers = {
            "Authorization": f"Bearer {token}",
            "User-Agent": "okhttp/4.12.0",
        }
        for attempt in range(1, CREATE_RETRIES + 1):
            slug = make_slug()
            try:
                with self.http_lock:
                    response = self.session.post(
                        CREATE_SQUAD_URL,
                        data={
                            "name": name,
                            "slug": slug,
                            "bannerItemId": BANNER_ITEM_ID,
                        },
                        files={
                            "image": ("squad-avatar.jpeg", image, "image/jpeg")
                        },
                        headers=headers,
                        timeout=REQUEST_TIMEOUT,
                    )
            except requests.RequestException as exc:
                if attempt >= CREATE_RETRIES:
                    return False, f"network: {exc}", None
                time.sleep(min(0.5 * attempt, 2.0))
                continue

            data = json_obj(response)
            if response.status_code == 201:
                squad_id = ((data.get("data") or {}).get("_id"))
                if squad_id:
                    return True, "تم إنشاء الكلان.", str(squad_id)
                return False, "الخادم أعاد نجاحًا بدون squad_id.", None

            message = data.get("message") or response.text[:500]
            if "slugAlreadyTaken" in str(message):
                continue
            if "alreadyHasSquad" in str(message):
                return False, "الحساب لديه كلان بالفعل.", None
            if response.status_code in {408, 425, 429, 500, 502, 503, 504}:
                if attempt < CREATE_RETRIES:
                    time.sleep(min(0.5 * attempt, 2.0))
                    continue
            return False, f"HTTP {response.status_code}: {message}", None

        return False, "انتهت محاولات الإنشاء.", None

    def delete_squad(self, token: str) -> Tuple[bool, str]:
        headers = {
            "Authorization": f"Bearer {token}",
            "User-Agent": "okhttp/4.12.0",
            "Accept": "application/json, text/plain, */*",
        }
        try:
            with self.http_lock:
                response = self.session.delete(
                    DELETE_SQUAD_URL,
                    headers=headers,
                    timeout=REQUEST_TIMEOUT,
                )
        except requests.RequestException as exc:
            return False, f"network: {exc}"

        data = json_obj(response)
        if not response.ok:
            message = data.get("message") or response.text[:500]
            return False, f"HTTP {response.status_code}: {message}"
        if data.get("ok") is False:
            return False, data.get("message") or "الخادم رفض حذف الكلان."
        return True, "تم حذف الكلان."

    def get_join_requests(
        self,
        token: str,
    ) -> Tuple[List[Dict[str, Any]], str]:
        headers = {
            "Authorization": f"Bearer {token}",
            "User-Agent": "okhttp/4.12.0",
        }
        pending: List[Dict[str, Any]] = []
        for page in range(1, 6):
            try:
                with self.http_lock:
                    response = self.session.get(
                        SQUAD_JOIN_REQUESTS_URL,
                        headers=headers,
                        params={"page": page, "limit": 50},
                        timeout=REQUEST_TIMEOUT,
                    )
            except requests.RequestException as exc:
                return pending, f"network: {exc}"

            if response.status_code == 401:
                return pending, "AUTH_EXPIRED"
            if response.status_code != 200:
                return pending, f"HTTP {response.status_code}: {response.text[:300]}"

            data = json_obj(response)
            if not data or not data.get("ok"):
                return pending, data.get("message", "استجابة غير صالحة.")

            body = data.get("data") or {}
            items = body.get("items") or []
            for item in items:
                if isinstance(item, dict) and item.get("status") == "pending":
                    pending.append(item)
            if not body.get("hasMore"):
                break
        return pending, ""

    def accept_join_request(self, token: str, join_id: str) -> Tuple[bool, str]:
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "User-Agent": "okhttp/4.12.0",
        }
        try:
            with self.http_lock:
                response = self.session.post(
                    ACCEPT_JOIN_URL,
                    json={"joinId": join_id},
                    headers=headers,
                    timeout=REQUEST_TIMEOUT,
                )
        except requests.RequestException as exc:
            return False, f"network: {exc}"

        data = json_obj(response)
        if response.status_code == 401:
            return False, "AUTH_EXPIRED"
        if response.status_code == 200 and data.get("ok", True):
            return True, ""
        detail = (
            data.get("message")
            or data.get("error")
            or response.text[:500]
        )
        return False, f"HTTP {response.status_code}: {detail}"


# ---------------------------------------------------------------------------
# Member/stat extraction - only from fields actually returned by the details API
# ---------------------------------------------------------------------------


def extract_members(squad: Dict[str, Any]) -> Tuple[int, List[str], bool]:
    """Return (count, names, source_available) from known squad payload shapes."""
    for key in ("members", "users", "participants", "players"):
        value = squad.get(key)
        if not isinstance(value, list):
            continue
        names: List[str] = []
        unique_ids: set[str] = set()
        for member in value:
            if not isinstance(member, dict):
                continue
            mid = str(member.get("_id") or member.get("id") or "")
            if mid and mid in unique_ids:
                continue
            if mid:
                unique_ids.add(mid)
            name = str(
                member.get("name")
                or member.get("username")
                or member.get("displayName")
                or ""
            ).strip()
            if name:
                names.append(name)
        count = len(value)
        return count, names, True
    return 0, [], False


# ---------------------------------------------------------------------------
# Runtime model
# ---------------------------------------------------------------------------


@dataclass
class AccountRuntime:
    account_no: int
    username: str
    token: str
    client: SCEClient
    squad_id: str
    squad_name: str
    worker: Optional["SquadWorker"] = None
    member_count: int = 0
    member_names: List[str] = field(default_factory=list)
    member_data_available: bool = False
    observed_messages: int = 0
    sent_messages: int = 0
    accepted_joins: int = 0
    last_seq: int = 0
    reconnects: int = 0
    connection_started_at: float = 0.0
    last_connected_at: float = 0.0
    last_heartbeat_at: float = 0.0
    last_message_at: float = 0.0
    last_error: str = ""
    created_at: float = field(default_factory=time.time)
    lock: threading.RLock = field(default_factory=threading.RLock)

    def connection_age(self) -> str:
        if not self.last_connected_at:
            return "—"
        seconds = max(0, int(time.time() - self.last_connected_at))
        if seconds < 60:
            return f"{seconds}ث"
        minutes = seconds // 60
        if minutes < 60:
            return f"{minutes}د"
        return f"{minutes // 60}س"


class SquadWorker:
    """Independent Socket.IO + HTTP worker for one account/squad."""

    def __init__(self, runtime: AccountRuntime) -> None:
        self.runtime = runtime
        self.stop_event = threading.Event()
        self.thread: Optional[threading.Thread] = None
        self.join_thread: Optional[threading.Thread] = None
        self.health_thread: Optional[threading.Thread] = None
        self.ws = None
        self.ws_lock = threading.RLock()
        self.state_lock = threading.RLock()
        self.connected = False
        self.auth_done = False
        self.reconnect_delay = 1.0
        self.last_seq = 0
        self.message_queue: Deque[str] = deque(maxlen=MAX_MESSAGE_QUEUE)
        self.seen_requests: set[str] = set()
        self.seen_request_order: Deque[str] = deque()
        self.join_check_lock = threading.Lock()
        self.last_poll_log = 0.0
        self.last_health_refresh = 0.0
        self.auto_reply_seen: Dict[str, float] = {}
        self.seen_message_seqs: set[int] = set()
        self.seen_message_order: Deque[int] = deque()

    # ---------------- WebSocket lifecycle ----------------
    def start(self) -> None:
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread = threading.Thread(
            target=self.run_socket,
            daemon=True,
            name=f"ws-{self.runtime.account_no}",
        )
        self.join_thread = threading.Thread(
            target=self.join_request_loop,
            daemon=True,
            name=f"joins-{self.runtime.account_no}",
        )
        self.health_thread = threading.Thread(
            target=self.health_loop,
            daemon=True,
            name=f"health-{self.runtime.account_no}",
        )
        self.thread.start()
        self.join_thread.start()
        self.health_thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        with self.ws_lock:
            socket_obj = self.ws
            self.ws = None
        if socket_obj is not None:
            try:
                socket_obj.close()
            except Exception:
                pass
        with self.state_lock:
            self.connected = False
            self.auth_done = False

    def run_socket(self) -> None:
        first = True
        while not self.stop_event.is_set():
            with self.state_lock:
                self.connected = False
                self.auth_done = False
            if not first:
                self.runtime.reconnects += 1
            first = False

            try:
                ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self.on_open,
                    on_message=self.on_message,
                    on_error=self.on_error,
                    on_close=self.on_close,
                    header=[
                        "User-Agent: okhttp/4.12.0",
                    ],
                )
                with self.ws_lock:
                    self.ws = ws
                ws.run_forever(
                    ping_interval=None,
                    ping_timeout=None,
                    origin=f"{BASE_URL}:443",
                    suppress_origin=False,
                )
            except Exception as exc:
                self.runtime.last_error = f"WebSocket: {exc}"
                log.warning("[%s] WebSocket loop error: %s", self.runtime.username, exc)
            finally:
                with self.state_lock:
                    self.connected = False
                    self.auth_done = False
                with self.ws_lock:
                    self.ws = None

            if self.stop_event.is_set():
                break
            self.stop_event.wait(self.reconnect_delay)
            self.reconnect_delay = min(self.reconnect_delay * 2.0, 30.0)

    def on_open(self, ws) -> None:
        log.info("[%s] WebSocket opened", self.runtime.username)

    def on_error(self, ws, error) -> None:
        self.runtime.last_error = f"WebSocket: {error}"
        with self.state_lock:
            self.connected = False
            self.auth_done = False

    def on_close(self, ws, close_status_code, close_msg) -> None:
        self.runtime.last_error = (
            f"WebSocket closed: {close_status_code} {close_msg or ''}".strip()
        )
        with self.state_lock:
            self.connected = False
            self.auth_done = False
        log.info(
            "[%s] WebSocket closed (%s)",
            self.runtime.username,
            close_status_code,
        )

    def on_message(self, ws, message: str) -> None:
        try:
            if message.startswith("0"):
                auth_packet = json.dumps(
                    {
                        "token": self.runtime.token,
                        "sessionId": str(uuid.uuid4()),
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                ws.send("40" + auth_packet)
                return

            if message.startswith("40"):
                with self.state_lock:
                    self.connected = True
                    self.auth_done = True
                    self.runtime.last_connected_at = time.time()
                    self.runtime.last_heartbeat_at = time.time()
                    self.runtime.connection_started_at = time.time()
                    self.runtime.last_error = ""
                    self.reconnect_delay = 1.0

                self.send_raw('42["app:state",{"state":"active"}]', False)
                self.send_raw(
                    f'42["squadChat:catchUp",{{"lastSeq":{int(self.last_seq)}}}]',
                    False,
                )
                self.flush_queue()
                return

            if message == "2":
                with self.state_lock:
                    self.runtime.last_heartbeat_at = time.time()
                try:
                    ws.send("3")
                except Exception:
                    pass
                return

            if message == "1":
                return

            if not message.startswith("42"):
                return

            parsed = json.loads(message[2:])
            if not isinstance(parsed, list) or len(parsed) != 2:
                return
            event_name, payload = parsed
            payload = payload if isinstance(payload, dict) else {}

            if event_name == "squadChat:newMessage":
                self.handle_new_message(payload)
                return

            if event_name == "squadChat:messageConfirm":
                seq = payload.get("seq")
                if seq is not None:
                    try:
                        self.last_seq = max(self.last_seq, int(seq))
                    except (TypeError, ValueError):
                        pass
                return

            if event_name == "squadChat:catchUpResponse":
                messages = payload.get("messages") or []
                for item in messages:
                    if not isinstance(item, dict):
                        continue
                    self._record_message(item)
                return

            if event_name == "notification:new":
                extra = payload.get("extraData") or {}
                if extra.get("kind") == "squad_join_request_received":
                    threading.Thread(
                        target=self.process_join_requests,
                        daemon=True,
                        name=f"join-event-{self.runtime.account_no}",
                    ).start()
                return

            if event_name in {
                "squadChat:deliveryUpdate",
                "squadChat:readUpdate",
                "squadChat:delivered",
            }:
                seq = payload.get("seq")
                if seq is not None:
                    try:
                        self.last_seq = max(self.last_seq, int(seq))
                    except (TypeError, ValueError):
                        pass
        except Exception as exc:
            self.runtime.last_error = f"message parse: {exc}"
            log.exception("[%s] message processing error", self.runtime.username)

    # ---------------- Sending ----------------
    def send_raw(self, data: str, queue_if_unready: bool = True) -> bool:
        with self.state_lock:
            ready = self.connected and self.auth_done
        with self.ws_lock:
            socket_obj = self.ws

        if ready and socket_obj is not None:
            try:
                socket_obj.send(data)
                return True
            except Exception as exc:
                self.runtime.last_error = f"send: {exc}"

        if queue_if_unready and not self.stop_event.is_set():
            # deque(maxlen=...) intentionally prevents unbounded growth.
            self.message_queue.append(data)
        return False

    def flush_queue(self) -> None:
        while not self.stop_event.is_set():
            with self.state_lock:
                if not (self.connected and self.auth_done):
                    return
            with self.ws_lock:
                socket_obj = self.ws
            if socket_obj is None or not self.message_queue:
                return
            msg = self.message_queue[0]
            try:
                socket_obj.send(msg)
                self.message_queue.popleft()
            except Exception as exc:
                self.runtime.last_error = f"flush: {exc}"
                return

    def send_message(self, text: str) -> str:
        if not text.strip():
            return "empty"
        client_message_id = str(uuid.uuid4())
        payload = json.dumps(
            {
                "message": text,
                "clientMessageId": client_message_id,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )
        sent_now = self.send_raw(
            f'42["squadChat:sendMessage",{payload}]',
            queue_if_unready=True,
        )
        with self.runtime.lock:
            self.runtime.sent_messages += 1
        return "sent" if sent_now else "queued"

    # ---------------- Chat / auto response ----------------
    def _record_message(self, message: Dict[str, Any]) -> None:
        seq = message.get("seq")
        seq_i: Optional[int] = None
        if seq is not None:
            try:
                seq_i = int(seq)
            except (TypeError, ValueError):
                seq_i = None
        if seq_i is not None:
            if seq_i in self.seen_message_seqs:
                self.last_seq = max(self.last_seq, seq_i)
                with self.runtime.lock:
                    self.runtime.last_seq = self.last_seq
                return
            self.seen_message_seqs.add(seq_i)
            self.seen_message_order.append(seq_i)
            if len(self.seen_message_order) > 5000:
                old = self.seen_message_order.popleft()
                self.seen_message_seqs.discard(old)
            self.last_seq = max(self.last_seq, seq_i)
        with self.runtime.lock:
            self.runtime.observed_messages += 1
            self.runtime.last_message_at = time.time()
            self.runtime.last_seq = self.last_seq

    def handle_new_message(self, payload: Dict[str, Any]) -> None:
        message = payload.get("message") or {}
        if not isinstance(message, dict):
            return
        self._record_message(message)

        seq = message.get("seq")
        if seq is not None:
            try:
                seq_i = int(seq)
                self.last_seq = max(self.last_seq, seq_i)
                self.send_raw(f'42["squadChat:delivered",{{"seq":{seq_i}}}]', False)
                self.send_raw(f'42["squadChat:markRead",{{"seq":{seq_i}}}]', False)
            except (TypeError, ValueError):
                pass

        sender = message.get("senderId") or {}
        sender_id = ""
        sender_name = ""
        if isinstance(sender, dict):
            sender_id = str(sender.get("_id") or sender.get("id") or "")
            sender_name = str(
                sender.get("name")
                or sender.get("username")
                or sender.get("displayName")
                or ""
            ).strip()

        # Ignore messages we can confidently identify as our own account.
        if sender_id and self.runtime.client.last_user_id and sender_id == self.runtime.client.last_user_id:
            return
        if sender_name and sender_name == self.runtime.username:
            return

        key = sender_id or sender_name or f"seq:{message.get('seq')}"
        current = time.time()
        last = self.auto_reply_seen.get(key, 0.0)
        if current - last < AUTO_REPLY_COOLDOWN:
            return
        self.auto_reply_seen[key] = current
        # Keep this dictionary bounded over long runtimes.
        if len(self.auto_reply_seen) > 5000:
            cutoff = current - (AUTO_REPLY_COOLDOWN * 10)
            self.auto_reply_seen = {
                k: v for k, v in self.auto_reply_seen.items() if v >= cutoff
            }

        announcement = DEFAULT_ANNOUNCEMENT
        self.send_message(announcement)

    # ---------------- Join requests ----------------
    def process_join_requests(self) -> None:
        if not self.join_check_lock.acquire(blocking=False):
            return
        try:
            requests_list, error = self.runtime.client.get_join_requests(
                self.runtime.token
            )
            if error == "AUTH_EXPIRED":
                self.refresh_login()
                return
            if error:
                if time.time() - self.last_poll_log > 20:
                    self.runtime.last_error = f"join poll: {error}"
                    self.last_poll_log = time.time()
                return

            for req in requests_list:
                join_id = str(req.get("_id") or "")
                if not join_id or req.get("status") != "pending":
                    continue
                if join_id in self.seen_requests:
                    continue

                self.seen_requests.add(join_id)
                self.seen_request_order.append(join_id)
                if len(self.seen_request_order) > MAX_SEEN_REQUESTS:
                    old = self.seen_request_order.popleft()
                    self.seen_requests.discard(old)

                requester = req.get("requester") or {}
                requester_name = str(
                    requester.get("name")
                    or requester.get("username")
                    or ""
                ).strip()

                accepted, detail = self.runtime.client.accept_join_request(
                    self.runtime.token,
                    join_id,
                )
                if not accepted and detail == "AUTH_EXPIRED":
                    self.seen_requests.discard(join_id)
                    try:
                        self.seen_request_order.remove(join_id)
                    except ValueError:
                        pass
                    self.refresh_login()
                    return

                if not accepted:
                    self.seen_requests.discard(join_id)
                    try:
                        self.seen_request_order.remove(join_id)
                    except ValueError:
                        pass
                    self.runtime.last_error = f"join {join_id}: {detail}"
                    continue

                with self.runtime.lock:
                    self.runtime.accepted_joins += 1

                # Real welcome message in the squad chat after successful acceptance.
                welcome = f"اهلا بك {requester_name}" if requester_name else "اهلا بك"
                self.send_message(welcome)

                schedule_admin_notification(
                    "✅ <b>تم قبول عضو جديد</b>\n\n"
                    f"🏰 الكلان: <code>{safe_html(self.runtime.squad_name)}</code>\n"
                    f"👤 الاسم: <b>{safe_html(requester_name or 'غير معروف')}</b>\n"
                    f"🆔 الطلب: <code>{safe_html(join_id)}</code>\n"
                    f"👤 الحساب: <code>{safe_html(self.runtime.username)}</code>"
                )
        finally:
            self.join_check_lock.release()

    def join_request_loop(self) -> None:
        # Immediate first pass, then fixed cadence.
        self.process_join_requests()
        while not self.stop_event.wait(JOIN_POLL_SECONDS):
            self.process_join_requests()

    # ---------------- Health / re-login ----------------
    def refresh_login(self) -> bool:
        status, value = self.runtime.client.login(
            self.runtime.username,
            ACCOUNT_PASSWORD,
        )
        if status != "ok":
            self.runtime.last_error = f"re-login: {value}"
            return False
        self.runtime.token = value
        return True

    def health_loop(self) -> None:
        while not self.stop_event.wait(HEALTH_REFRESH_SECONDS):
            try:
                squad, error = self.runtime.client.get_squad(self.runtime.token)
                if error == "AUTH_EXPIRED":
                    if not self.refresh_login():
                        continue
                    squad, error = self.runtime.client.get_squad(self.runtime.token)
                if error:
                    self.runtime.last_error = f"health: {error}"
                    continue
                if not squad:
                    self.runtime.last_error = "health: squad no longer returned"
                    continue

                count, names, available = extract_members(squad)
                with self.runtime.lock:
                    if available:
                        self.runtime.member_count = count
                        self.runtime.member_names = names[:200]
                        self.runtime.member_data_available = True
            except Exception as exc:
                self.runtime.last_error = f"health exception: {exc}"



# ---------------------------------------------------------------------------
# Persistent managed-clan state (small JSON file, no SQL/SQLite)
# ---------------------------------------------------------------------------

STATE_LOCK = threading.RLock()


def _empty_state() -> Dict[str, Any]:
    return {"version": 1, "accounts": {}}


def load_state() -> Dict[str, Any]:
    with STATE_LOCK:
        if not STATE_PATH.exists():
            return _empty_state()
        try:
            raw = json.loads(STATE_PATH.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return _empty_state()
            accounts = raw.get("accounts")
            if not isinstance(accounts, dict):
                raw["accounts"] = {}
            raw.setdefault("version", 1)
            return raw
        except (OSError, ValueError, TypeError) as exc:
            log.warning("Cannot read state file %s: %s", STATE_PATH, exc)
            return _empty_state()


def save_state(state: Dict[str, Any]) -> None:
    STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_PATH.with_suffix(STATE_PATH.suffix + ".tmp")
    with STATE_LOCK:
        tmp.write_text(
            json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True),
            encoding="utf-8",
        )
        os.replace(tmp, STATE_PATH)


def get_managed_record(account_no: int) -> Optional[Dict[str, Any]]:
    state = load_state()
    record = state.get("accounts", {}).get(str(account_no))
    return record if isinstance(record, dict) else None


def is_managed_squad(account_no: int, squad: Optional[Dict[str, Any]]) -> bool:
    if not squad:
        return False
    record = get_managed_record(account_no)
    if not record:
        return False
    saved_id = str(record.get("squad_id") or "")
    current_id = str(squad.get("_id") or "")
    return bool(saved_id and current_id and saved_id == current_id)


def remember_managed_squad(
    account_no: int,
    username: str,
    squad_id: str,
    squad_name: str,
) -> None:
    state = load_state()
    accounts = state.setdefault("accounts", {})
    accounts[str(account_no)] = {
        "account_no": account_no,
        "username": str(username),
        "squad_id": str(squad_id),
        "squad_name": str(squad_name),
        "created_at": now_ts(),
    }
    save_state(state)


def forget_managed_squad(account_no: int) -> None:
    state = load_state()
    accounts = state.get("accounts", {})
    if str(account_no) in accounts:
        accounts.pop(str(account_no), None)
        save_state(state)


def managed_records() -> List[Dict[str, Any]]:
    state = load_state()
    records = [
        value for value in state.get("accounts", {}).values()
        if isinstance(value, dict) and value.get("account_no") is not None
    ]
    return sorted(records, key=lambda x: int(x.get("account_no", 0)))


def next_squad_name() -> str:
    used_numbers: set[int] = set()
    for record in managed_records():
        name = str(record.get("squad_name") or "")
        match = re.search(rf"^{re.escape(SQUAD_NAME_PREFIX)}(\d+)$", name)
        if match:
            used_numbers.add(int(match.group(1)))

    with RUNTIMES_LOCK:
        for runtime in RUNTIMES.values():
            match = re.search(rf"^{re.escape(SQUAD_NAME_PREFIX)}(\d+)$", runtime.squad_name)
            if match:
                used_numbers.add(int(match.group(1)))

    idx = 1
    while idx in used_numbers:
        idx += 1
    return f"{SQUAD_NAME_PREFIX}{idx}"


# ---------------------------------------------------------------------------
# Runtime management
# ---------------------------------------------------------------------------


def stop_all_squad_workers() -> None:
    with RUNTIMES_LOCK:
        workers = [r.worker for r in RUNTIMES.values() if r.worker]
    for worker in workers:
        worker.stop()


def clear_runtimes() -> None:
    with RUNTIMES_LOCK:
        values = list(RUNTIMES.values())
        RUNTIMES.clear()
    for runtime in values:
        if runtime.worker:
            runtime.worker.stop()
        runtime.client.close()


def register_runtime(runtime: AccountRuntime) -> None:
    with RUNTIMES_LOCK:
        old = RUNTIMES.get(runtime.account_no)
        if old:
            if old.worker:
                old.worker.stop()
            old.client.close()
        RUNTIMES[runtime.account_no] = runtime

    worker = SquadWorker(runtime)
    runtime.worker = worker
    if RUNNING:
        worker.start()


def unregister_runtime(account_no: int) -> None:
    with RUNTIMES_LOCK:
        old = RUNTIMES.pop(account_no, None)
    if old:
        if old.worker:
            old.worker.stop()
        old.client.close()


def probe_account(number: int) -> Tuple[int, str, Optional[SCEClient], Optional[str], Optional[Dict[str, Any]], str]:
    username = account_name(number)
    client = SCEClient()
    status, value = client.login(username, ACCOUNT_PASSWORD)
    if status != "ok":
        client.close()
        return number, status, None, None, None, value

    token = value
    squad, error = client.get_squad(token)
    if error == "AUTH_EXPIRED":
        status2, value2 = client.login(username, ACCOUNT_PASSWORD)
        if status2 != "ok":
            client.close()
            return number, "server", None, None, None, value2
        token = value2
        squad, error = client.get_squad(token)
    if error:
        client.close()
        return number, "server", None, None, None, error
    return number, "ok", client, token, squad, ""


def classify_stats() -> Dict[str, int]:
    return {
        "checked": 0,
        "login_ok": 0,
        "with_squad": 0,
        "without_squad": 0,
        "bad_password": 0,
        "missing": 0,
        "errors": 0,
    }


def apply_probe(number: int, status: str, client: Optional[SCEClient], token: Optional[str], squad: Optional[Dict[str, Any]], detail: str, stats: Dict[str, int]) -> Optional[AccountRuntime]:
    stats["checked"] += 1
    if status == "bad_password":
        stats["bad_password"] += 1
        return None
    if status == "missing":
        stats["missing"] += 1
        return None
    if status != "ok" or client is None or token is None:
        stats["errors"] += 1
        return None

    stats["login_ok"] += 1
    if not squad:
        stats["without_squad"] += 1
        client.close()
        return None

    stats["with_squad"] += 1
    squad_id = str(squad.get("_id") or "")
    squad_name = str(squad.get("name") or "?")
    count, names, available = extract_members(squad)
    runtime = AccountRuntime(
        account_no=number,
        username=account_name(number),
        token=token,
        client=client,
        squad_id=squad_id,
        squad_name=squad_name,
        member_count=count,
        member_names=names[:200],
        member_data_available=available,
    )
    return runtime



def scan_accounts(limit: int, progress: Optional[Any] = None) -> Tuple[List[AccountRuntime], Dict[str, int]]:
    """Read-only sequential scan of the first `limit` accounts."""
    if limit <= 0:
        return [], classify_stats()
    if not SCAN_LOCK.acquire(blocking=False):
        return list(RUNTIMES.values()), {"busy": 1}

    try:
        stats = classify_stats()
        discovered: List[AccountRuntime] = []

        end_number = min(ACCOUNT_START + limit - 1, ACCOUNT_END)
        for number in range(ACCOUNT_START, end_number + 1):
            if not RUNNING:
                break

            result = probe_account(number)
            number, status, client, token, squad, detail = result
            runtime = apply_probe(number, status, client, token, squad, detail, stats)

            if status == "bad_password":
                action = "🔐 كلمة المرور خاطئة"
            elif status == "missing":
                action = "🆕 الحساب غير موجود"
            elif status != "ok":
                action = f"⚠️ خطأ: {detail}"
            elif squad:
                action = f"🏰 لديه كلان: <code>{safe_html(squad.get('name') or '?')}</code>"
            else:
                action = "⭕ بدون كلان"

            if runtime:
                discovered.append(runtime)
                register_runtime(runtime)

            if progress:
                progress(
                    account_no=number,
                    stats=stats.copy(),
                    action=action,
                    last_account=number,
                )

        return discovered, stats
    finally:
        SCAN_LOCK.release()


def create_requested_squads(
    wanted: int,
    progress: Optional[Any] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, int], str]:
    """
    Create exactly `wanted` NEW managed clans.

    Rules:
    - Sequentially inspect accounts and stop as soon as `wanted` new clans exist.
    - Existing clan whose exact squad_id is in our JSON state is protected.
    - Existing clan not in our JSON state is deleted, then a new clan is created.
    - Squad creation request follows the original script, including a 5-char slug,
      bannerItemId, and the supplied squad image.
    """
    if not CREATE_LOCK.acquire(blocking=False):
        return [], {"busy": 1}, "هناك عملية إنشاء تعمل بالفعل."

    try:
        stats = classify_stats()
        stats.update({"create_failures": 0, "delete_failures": 0, "_created_now": 0})
        created: List[Dict[str, Any]] = []
        image = load_image()

        for number in range(ACCOUNT_START, ACCOUNT_END + 1):
            if len(created) >= wanted or not RUNNING:
                break

            username = account_name(number)
            client = SCEClient()

            def emit(action: str) -> None:
                stats["_created_now"] = len(created)
                if progress:
                    progress(
                        account_no=number,
                        stats=stats.copy(),
                        action=action,
                        last_account=number,
                    )

            emit(f"🔎 جاري فحص الحساب {username}")
            status, value = client.login(username, ACCOUNT_PASSWORD)
            stats["checked"] += 1

            if status == "bad_password":
                stats["bad_password"] += 1
                emit(f"🔐 {username} — كلمة المرور خاطئة")
                client.close()
                continue
            if status == "missing":
                stats["missing"] += 1
                emit(f"🆕 {username} — الحساب غير موجود")
                client.close()
                continue
            if status != "ok":
                stats["errors"] += 1
                emit(f"⚠️ {username} — فشل تسجيل الدخول: {value}")
                client.close()
                continue

            stats["login_ok"] += 1
            token = value
            emit(f"✅ {username} — Login ناجح، جاري فحص الكلان")

            squad, error = client.get_squad(token)
            if error == "AUTH_EXPIRED":
                status2, value2 = client.login(username, ACCOUNT_PASSWORD)
                if status2 != "ok":
                    stats["errors"] += 1
                    emit(f"⚠️ {username} — انتهت الجلسة وفشل إعادة الدخول")
                    client.close()
                    continue
                token = value2
                squad, error = client.get_squad(token)

            if error:
                stats["errors"] += 1
                emit(f"⚠️ {username} — فشل فحص الكلان: {error}")
                client.close()
                continue

            if squad:
                stats["with_squad"] += 1
                current_id = str(squad.get("_id") or "")
                current_name = str(squad.get("name") or "?")

                if is_managed_squad(number, squad):
                    emit(
                        f"🛡️ {username} — "
                        f"الكلان مُسجّل في JSON، لن يتم حذفه: "
                        f"{current_name}"
                    )
                    if current_id:
                        runtime = AccountRuntime(
                            account_no=number,
                            username=username,
                            token=token,
                            client=client,
                            squad_id=current_id,
                            squad_name=current_name,
                        )
                        register_runtime(runtime)
                    else:
                        client.close()
                    continue

                emit(
                    f"🗑️ {username} — "
                    f"كلان غير مُسجّل: {current_name}، جاري الحذف"
                )
                deleted, delete_detail = client.delete_squad(token)
                if not deleted:
                    stats["delete_failures"] += 1
                    stats["errors"] += 1
                    emit(
                        f"❌ {username} — "
                        f"فشل حذف الكلان: {delete_detail}"
                    )
                    client.close()
                    continue

                emit(
                    f"✅ {username} — "
                    f"تم حذف الكلان القديم، جاري إنشاء الكلان المطلوب"
                )
            else:
                stats["without_squad"] += 1
                emit(f"⭕ {username} — بدون كلان، جاهز للإنشاء")

            squad_name = next_squad_name()
            emit(
                f"🏗️ {username} — "
                f"جاري إنشاء {squad_name}"
            )
            ok, detail, squad_id = client.create_squad(token, squad_name, image)

            if not ok or not squad_id:
                stats["create_failures"] += 1
                emit(
                    f"❌ {username} — "
                    f"فشل إنشاء {squad_name}: {detail}"
                )
                client.close()
                continue

            remember_managed_squad(number, username, str(squad_id), squad_name)
            runtime = AccountRuntime(
                account_no=number,
                username=username,
                token=token,
                client=client,
                squad_id=str(squad_id),
                squad_name=squad_name,
            )
            register_runtime(runtime)

            created.append(
                {
                    "username": username,
                    "account_no": number,
                    "squad_name": squad_name,
                    "squad_id": str(squad_id),
                }
            )
            stats["_created_now"] = len(created)

            emit(
                f"✅ {username} — "
                f"تم إنشاء الكلان: {squad_name} "
                f"(ID: {squad_id})"
            )

        if len(created) >= wanted:
            note = ""
        elif not RUNNING:
            note = "تم إيقاف العملية قبل الوصول للعدد المطلوب."
        else:
            note = "انتهت الحسابات المتاحة قبل الوصول للعدد المطلوب."

        return created, stats, note
    finally:
        CREATE_LOCK.release()


def _login_for_account(account_no: int) -> Tuple[Optional[SCEClient], Optional[str], str]:
    username = account_name(account_no)
    client = SCEClient()
    status, value = client.login(username, ACCOUNT_PASSWORD)
    if status != "ok":
        client.close()
        return None, None, f"تسجيل الدخول لـ {username} فشل: {value}"

    token = value
    squad, error = client.get_squad(token)
    if error == "AUTH_EXPIRED":
        status, value = client.login(username, ACCOUNT_PASSWORD)
        if status != "ok":
            client.close()
            return None, None, f"إعادة تسجيل الدخول لـ {username} فشلت: {value}"
        token = value
        squad, error = client.get_squad(token)

    if error:
        client.close()
        return None, None, f"فشل فحص الكلان: {error}"
    return client, token, ""


def delete_squad(account_no: int) -> Tuple[bool, str]:
    lock = account_lock(account_no)
    if not lock.acquire(blocking=False):
        return False, "هناك عملية أخرى تعمل على هذا الحساب."

    try:
        username = account_name(account_no)
        client, token, error = _login_for_account(account_no)
        if error:
            return False, error
        assert client is not None and token is not None

        squad, error = client.get_squad(token)
        if error:
            client.close()
            return False, f"فشل فحص الكلان: {error}"
        if not squad:
            client.close()
            return False, f"{username} لا يملك كلانًا."

        name = str(squad.get("name") or "?")
        ok, detail = client.delete_squad(token)
        client.close()

        if ok:
            forget_managed_squad(account_no)
            unregister_runtime(account_no)
            return True, f"تم حذف الكلان {name} من {username}."
        return False, detail
    finally:
        lock.release()


# ---------------------------------------------------------------------------
# Broadcast / notifications
# ---------------------------------------------------------------------------



def restore_persisted_runtimes() -> None:
    """Reconnect only accounts/clans that are present in the JSON state."""
    for record in managed_records():
        try:
            account_no = int(record.get("account_no"))
        except (TypeError, ValueError):
            continue

        username = account_name(account_no)
        client = SCEClient()
        status, value = client.login(username, ACCOUNT_PASSWORD)
        if status != "ok":
            client.close()
            log.warning("[%s] persisted-clan login failed: %s", username, value)
            continue

        token = value
        squad, error = client.get_squad(token)
        if error == "AUTH_EXPIRED":
            status, value = client.login(username, ACCOUNT_PASSWORD)
            if status != "ok":
                client.close()
                continue
            token = value
            squad, error = client.get_squad(token)

        if error:
            client.close()
            continue
        if not squad:
            client.close()
            forget_managed_squad(account_no)
            continue
        if not is_managed_squad(account_no, squad):
            client.close()
            continue

        runtime = AccountRuntime(
            account_no=account_no,
            username=username,
            token=token,
            client=client,
            squad_id=str(squad.get("_id") or record.get("squad_id") or ""),
            squad_name=str(squad.get("name") or record.get("squad_name") or "?"),
        )
        register_runtime(runtime)


def live_runtimes() -> List[AccountRuntime]:
    with RUNTIMES_LOCK:
        return sorted(RUNTIMES.values(), key=lambda r: r.account_no)


def broadcast_announcement(text: str) -> Dict[str, int]:
    summary = {"total": 0, "sent": 0, "queued": 0, "failed": 0}
    runtimes = live_runtimes()
    summary["total"] = len(runtimes)
    if not runtimes:
        return summary

    def send_one(runtime: AccountRuntime) -> Tuple[int, str]:
        try:
            result = runtime.worker.send_message(text) if runtime.worker else "failed"
            return runtime.account_no, result
        except Exception as exc:
            runtime.last_error = f"broadcast: {exc}"
            return runtime.account_no, "failed"

    with ThreadPoolExecutor(max_workers=min(BROADCAST_WORKERS, len(runtimes))) as pool:
        futures = []
        for runtime in runtimes:
            futures.append(pool.submit(send_one, runtime))
            if BROADCAST_SPACING:
                time.sleep(BROADCAST_SPACING)
        for future in as_completed(futures):
            _, result = future.result()
            if result == "sent":
                summary["sent"] += 1
            elif result == "queued":
                summary["queued"] += 1
            else:
                summary["failed"] += 1
    return summary


def schedule_admin_notification(text: str) -> None:
    loop = NOTIFY_LOOP
    app = BOT_APP
    if loop is None or app is None:
        log.info("ADMIN NOTICE: %s", text.replace("\n", " | "))
        return

    async def send() -> None:
        try:
            for part in chunks(text):
                await app.bot.send_message(
                    chat_id=ADMIN_ID,
                    text=part,
                    parse_mode="HTML",
                )
        except Exception:
            log.exception("Failed to send admin notification")

    try:
        asyncio.run_coroutine_threadsafe(send(), loop)
    except Exception:
        log.exception("Failed to schedule admin notification")


# ---------------------------------------------------------------------------
# Statistics and Telegram rendering
# ---------------------------------------------------------------------------


def global_stats() -> Dict[str, int]:
    runtimes = live_runtimes()
    stats = {
        "squads": len(runtimes),
        "members": 0,
        "member_known": 0,
        "observed_messages": 0,
        "sent_messages": 0,
        "joins": 0,
        "online": 0,
        "reconnecting": 0,
    }
    for runtime in runtimes:
        with runtime.lock:
            stats["members"] += runtime.member_count
            if runtime.member_data_available:
                stats["member_known"] += 1
            stats["observed_messages"] += runtime.observed_messages
            stats["sent_messages"] += runtime.sent_messages
            stats["joins"] += runtime.accepted_joins
            if runtime.worker and runtime.worker.connected and runtime.worker.auth_done:
                stats["online"] += 1
            else:
                stats["reconnecting"] += 1
    return stats


def main_text() -> str:
    stats = global_stats()
    return (
        "🏰 <b>SCE Squad Controller</b>\n\n"
        f"الحالة: {'🟢 يعمل' if RUNNING else '🔴 متوقف'}\n"
        f"النطاق: <code>{safe_html(BASE_USERNAME)}{ACCOUNT_START} → {BASE_USERNAME}{ACCOUNT_END}</code>\n\n"
        "<b>لوحة الإجماليات</b>\n"
        f"🏰 الكلانات: <b>{stats['squads']}</b>\n"
        f"👥 الأعضاء: <b>{stats['members']}</b>"
        + (f" / معلومين: {stats['member_known']}" if stats["squads"] else "")
        + "\n"
        f"💬 رسائل مرصودة: <b>{stats['observed_messages']}</b>\n"
        f"📤 رسائل مرسلة: <b>{stats['sent_messages']}</b>\n"
        f"✅ طلبات مقبولة: <b>{stats['joins']}</b>\n"
        f"🟢 متصلة: <b>{stats['online']}</b>\n"
        f"🔄 إعادة اتصال/غير جاهزة: <b>{stats['reconnecting']}</b>\n\n"
        "اختر القسم:"
    )


def main_menu() -> InlineKeyboardMarkup:
    run_label = "⏸️ النظام يعمل" if RUNNING else "▶️ تشغيل النظام"
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🏰 الكلانات والإحصائيات", callback_data="squads:0")],
            [
                InlineKeyboardButton(run_label, callback_data="run_toggle"),
                InlineKeyboardButton("🔄 تحديث", callback_data="home_refresh"),
            ],
            [InlineKeyboardButton("🔎 فحص مباشر للحسابات", callback_data="scan")],
            [InlineKeyboardButton("📢 بدء الإعلان", callback_data="announce")],
            [InlineKeyboardButton("➕ إنشاء كلانات", callback_data="create")],
            [InlineKeyboardButton("🗑️ حذف كلان", callback_data="delete_list:0")],
        ]
    )


def squad_list_text(page: int) -> str:
    runtimes = live_runtimes()
    stats = global_stats()
    pages = max(1, (len(runtimes) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, pages - 1))
    start = page * PAGE_SIZE
    current = runtimes[start : start + PAGE_SIZE]
    lines = [
        "🏰 <b>لوحة الكلانات</b>",
        "",
        f"الإجمالي: <b>{stats['squads']}</b>",
        f"الأعضاء: <b>{stats['members']}</b>",
        f"رسائل مرصودة: <b>{stats['observed_messages']}</b>",
        f"متصلة الآن: <b>{stats['online']}</b>",
        "",
    ]
    if not current:
        lines.append("لا يوجد كلان مُكتشف بعد.")
    else:
        for runtime in current:
            worker = runtime.worker
            icon = status_icon(
                bool(worker and worker.connected),
                bool(worker and worker.auth_done),
                RUNNING,
            )
            lines.append(
                f"{icon} <b>{safe_html(runtime.squad_name)}</b> — "
                f"{safe_html(runtime.username)} — 👥 {runtime.member_count} — "
                f"💬 {runtime.observed_messages}"
            )
    lines.append("")
    lines.append(f"الصفحة <b>{page + 1}</b>/<b>{pages}</b>")
    return "\n".join(lines)


def squad_list_menu(page: int) -> InlineKeyboardMarkup:
    runtimes = live_runtimes()
    pages = max(1, (len(runtimes) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, pages - 1))
    start = page * PAGE_SIZE
    current = runtimes[start : start + PAGE_SIZE]
    rows: List[List[InlineKeyboardButton]] = []
    for runtime in current:
        rows.append(
            [
                InlineKeyboardButton(
                    f"🏰 {runtime.squad_name[:24]}",
                    callback_data=f"squad:{runtime.account_no}",
                )
            ]
        )
    nav: List[InlineKeyboardButton] = []
    if page > 0:
        nav.append(InlineKeyboardButton("◀️", callback_data=f"squads:{page - 1}"))
    if page + 1 < pages:
        nav.append(InlineKeyboardButton("▶️", callback_data=f"squads:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append(
        [
            InlineKeyboardButton("🔄 تحديث", callback_data=f"squads:{page}"),
            InlineKeyboardButton("🔙 الرئيسية", callback_data="home"),
        ]
    )
    return InlineKeyboardMarkup(rows)


def squad_detail_text(runtime: AccountRuntime) -> str:
    worker = runtime.worker
    connected = bool(worker and worker.connected)
    auth_done = bool(worker and worker.auth_done)
    with runtime.lock:
        members = runtime.member_count
        names = list(runtime.member_names)
        observed = runtime.observed_messages
        sent = runtime.sent_messages
        joins = runtime.accepted_joins
        last_seq = runtime.last_seq
        reconnects = runtime.reconnects
        last_message = runtime.last_message_at
        heartbeat = runtime.last_heartbeat_at
        last_error = runtime.last_error
        data_available = runtime.member_data_available

    lines = [
        f"🏰 <b>{safe_html(runtime.squad_name)}</b>",
        "",
        f"👤 الحساب: <code>{safe_html(runtime.username)}</code>",
        f"🆔 Squad ID: <code>{safe_html(runtime.squad_id)}</code>",
        f"🔌 الاتصال: {status_icon(connected, auth_done, RUNNING)} "
        f"{'جاهز' if connected and auth_done else 'غير جاهز'}",
        f"⏱️ مدة الاتصال: <b>{runtime.connection_age()}</b>",
        f"🔁 إعادة الاتصال: <b>{reconnects}</b>",
        f"💓 آخر heartbeat: <b>{time.strftime('%H:%M:%S', time.localtime(heartbeat)) if heartbeat else '—'}</b>",
        "",
        f"👥 عدد الأعضاء: <b>{members if data_available else 'غير متاح من details'}</b>",
        f"💬 رسائل مرصودة: <b>{observed}</b>",
        f"🔢 آخر seq: <b>{last_seq}</b>",
        f"📤 رسائل مرسلة: <b>{sent}</b>",
        f"✅ طلبات مقبولة: <b>{joins}</b>",
        f"🕐 آخر رسالة: <b>{time.strftime('%H:%M:%S', time.localtime(last_message)) if last_message else '—'}</b>",
    ]
    if last_error:
        lines.extend(["", f"⚠️ <b>آخر خطأ:</b> {safe_html(last_error, 300)}"])
    if names:
        lines.extend(["", "<b>أسماء الأعضاء المتاحة:</b>"])
        for name in names[:40]:
            lines.append(f"• {safe_html(name, 80)}")
        if len(names) > 40:
            lines.append(f"… و{len(names)-40} اسمًا آخر")
    return "\n".join(lines)


def squad_detail_menu(account_no: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🔄 تحديث الكلان", callback_data=f"squad:{account_no}")],
            [InlineKeyboardButton("📢 إرسال إعلان لهذا الكلان", callback_data=f"announce_one:{account_no}")],
            [InlineKeyboardButton("🗑️ حذف هذا الكلان", callback_data=f"delete_confirm:{account_no}")],
            [InlineKeyboardButton("🔙 قائمة الكلانات", callback_data="squads:0")],
        ]
    )


def delete_list_text(page: int = 0) -> str:
    records = managed_records()
    pages = max(1, (len(records) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, pages - 1))
    return (
        "🗑️ <b>حذف كلان</b>\n\n"
        "القائمة مبنية على الكلانات التي أنشأها البوت والمسجلة في JSON.\n"
        "الحذف اليدوي يزيل الحماية من سجل الحساب أيضًا.\n\n"
        f"الإجمالي: <b>{len(records)}</b>\n"
        f"الصفحة <b>{page+1}</b>/<b>{pages}</b>"
    )


def delete_list_menu(page: int = 0) -> InlineKeyboardMarkup:
    records = managed_records()
    pages = max(1, (len(records) + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(0, min(page, pages - 1))
    current = records[page * PAGE_SIZE : page * PAGE_SIZE + PAGE_SIZE]
    rows = []
    for record in current:
        try:
            account_no = int(record.get("account_no"))
        except (TypeError, ValueError):
            continue
        rows.append(
            [
                InlineKeyboardButton(
                    f"🗑️ {str(record.get('squad_name') or '?')[:22]}",
                    callback_data=f"delete_confirm:{account_no}",
                )
            ]
        )

    nav: List[InlineKeyboardButton] = []
    if page > 0:
        nav.append(InlineKeyboardButton("◀️", callback_data=f"delete_list:{page-1}"))
    if page + 1 < pages:
        nav.append(InlineKeyboardButton("▶️", callback_data=f"delete_list:{page+1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🔙 الرئيسية", callback_data="home")])
    return InlineKeyboardMarkup(rows)

def confirm_delete_menu(account_no: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✅ نعم، احذف", callback_data=f"delete_do:{account_no}"),
                InlineKeyboardButton("❌ إلغاء", callback_data=f"squad:{account_no}"),
            ]
        ]
    )


def back_menu(target: str = "home") -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("🔙 رجوع", callback_data=target)]])


# ---------------------------------------------------------------------------
# Panel editing: intentionally never creates duplicate keyboard messages
# ---------------------------------------------------------------------------


async def edit_panel(query, text: str, markup: Optional[InlineKeyboardMarkup]) -> None:
    try:
        await query.edit_message_text(
            text=text,
            reply_markup=markup,
            parse_mode="HTML",
        )
    except BadRequest as exc:
        # Never fall back to reply_text here: that is the exact source of duplicated panels.
        if "Message is not modified" in str(exc):
            return
        log.warning("Panel edit failed: %s", exc)


async def send_new_panel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    message = update.effective_message
    if not message:
        return
    sent = await message.reply_text(
        main_text(),
        parse_mode="HTML",
        reply_markup=main_menu(),
    )
    chat = update.effective_chat
    if chat:
        CONTROL_MESSAGES[chat.id] = sent.message_id


# ---------------------------------------------------------------------------
# Telegram handlers
# ---------------------------------------------------------------------------


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_admin(update):
        return
    # Reset transient states whenever /start is used.
    for key in ("await_create_count", "await_scan_count", "await_announcement", "await_announcement_one"):
        context.user_data.pop(key, None)
    await send_new_panel(update, context)


async def callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    global RUNNING, CURRENT_SCAN_TASK, CURRENT_CREATE_TASK, CURRENT_ANNOUNCEMENT_TASK
    query = update.callback_query
    if not query:
        return
    if query.from_user.id != ADMIN_ID:
        await query.answer("غير مصرح.", show_alert=True)
        return
    await query.answer()

    action = query.data or ""

    if action == "home" or action == "home_refresh":
        context.user_data.clear()
        await edit_panel(query, main_text(), main_menu())
        return

    if action == "run_toggle":
        RUNNING = not RUNNING
        if not RUNNING:
            if CURRENT_CREATE_TASK and not CURRENT_CREATE_TASK.done():
                CURRENT_CREATE_TASK.cancel()
            stop_all_squad_workers()
            await edit_panel(query, main_text(), main_menu())
            return

        # Starting after a restart restores only clans recorded by our JSON state.
        await edit_panel(
            query,
            "🟡 <b>تهيئة النظام...</b>\nجاري استعادة الكلانات المُدارة من ملف JSON فقط.",
            back_menu("home"),
        )
        try:
            if not live_runtimes():
                restore_persisted_runtimes()
            for runtime in live_runtimes():
                if runtime.worker:
                    runtime.worker.start()
            await edit_panel(query, main_text(), main_menu())
        except Exception as exc:
            RUNNING = False
            await edit_panel(query, f"❌ فشل التشغيل:\n{safe_html(exc)}", main_menu())
        return

    if action.startswith("squads:"):
        try:
            page = int(action.split(":", 1)[1])
        except ValueError:
            page = 0
        await edit_panel(query, squad_list_text(page), squad_list_menu(page))
        return

    if action.startswith("squad:"):
        try:
            account_no = int(action.split(":", 1)[1])
        except ValueError:
            await edit_panel(query, "❌ رقم كلان غير صالح.", back_menu("squads:0"))
            return
        with RUNTIMES_LOCK:
            runtime = RUNTIMES.get(account_no)
        if not runtime:
            await edit_panel(query, "❌ الكلان لم يعد مُسجّلًا في الذاكرة.", back_menu("squads:0"))
            return
        await edit_panel(query, squad_detail_text(runtime), squad_detail_menu(account_no))
        return

    if action == "scan":
        if not RUNNING:
            await edit_panel(query, "🔴 النظام متوقف. اضغط تشغيل النظام أولًا.", main_menu())
            return
        if CURRENT_SCAN_TASK and not CURRENT_SCAN_TASK.done():
            await edit_panel(query, "⏳ هناك فحص يعمل بالفعل...", main_menu())
            return

        context.user_data.clear()
        context.user_data["await_scan_count"] = True
        await edit_panel(
            query,
            "🔎 <b>فحص الحسابات</b>\n\n"
            "أرسل عدد الحسابات التي تريد فحصها.\n"
            "سيبدأ من الحساب الأول في النطاق ويتوقف عند العدد الذي تحدده.\n\n"
            "مثال: <code>20</code>",
            back_menu("home"),
        )
        return

    if action == "create":
        if not RUNNING:
            await edit_panel(query, "🔴 النظام متوقف. اضغط تشغيل النظام أولًا.", main_menu())
            return
        context.user_data.clear()
        context.user_data["await_create_count"] = True
        await edit_panel(
            query,
            "➕ <b>إنشاء كلانات</b>\n\nأرسل عدد الكلانات المطلوب فقط.\nمثال: <code>5</code>\n\nسيُستخدم فقط حساب موجود وبدون كلان.",
            back_menu("home"),
        )
        return

    if action == "announce":
        if not RUNNING:
            await edit_panel(query, "🔴 النظام متوقف. اضغط تشغيل النظام أولًا.", main_menu())
            return
        if not live_runtimes():
            await edit_panel(query, "❌ لا توجد كلانات مُدارة حاليًا.", main_menu())
            return
        context.user_data.clear()
        context.user_data["await_announcement"] = True
        await edit_panel(
            query,
            "📢 <b>بدء الإعلان</b>\n\nأرسل الرسالة الآن، وستُرسل فعليًا إلى جميع الكلانات المُدارة.\n\nيمكن أن يكون نصًا عاديًا أو عدة أسطر.",
            back_menu("home"),
        )
        return

    if action.startswith("announce_one:"):
        try:
            account_no = int(action.split(":", 1)[1])
        except ValueError:
            await edit_panel(query, "❌ رقم غير صالح.", back_menu("squads:0"))
            return
        with RUNTIMES_LOCK:
            runtime = RUNTIMES.get(account_no)
        if not runtime:
            await edit_panel(query, "❌ الكلان غير موجود.", back_menu("squads:0"))
            return
        context.user_data.clear()
        context.user_data["await_announcement_one"] = account_no
        await edit_panel(
            query,
            f"📢 <b>إعلان لكلان واحد</b>\n\nالكلان: <code>{safe_html(runtime.squad_name)}</code>\nأرسل الرسالة الآن.",
            back_menu(f"squad:{account_no}"),
        )
        return

    if action.startswith("delete_list:"):
        try:
            page = int(action.split(":", 1)[1])
        except ValueError:
            page = 0
        await edit_panel(query, delete_list_text(page), delete_list_menu(page))
        return

    if action.startswith("delete_confirm:"):
        try:
            account_no = int(action.split(":", 1)[1])
        except ValueError:
            await edit_panel(query, "❌ رقم غير صالح.", back_menu("delete_list:0"))
            return
        with RUNTIMES_LOCK:
            runtime = RUNTIMES.get(account_no)
        record = get_managed_record(account_no)
        if runtime:
            squad_name = runtime.squad_name
            username = runtime.username
        elif record:
            squad_name = str(record.get("squad_name") or "?")
            username = account_name(account_no)
        else:
            await edit_panel(query, "❌ الكلان غير مسجل في قائمة الإدارة.", back_menu("delete_list:0"))
            return
        await edit_panel(
            query,
            "⚠️ <b>تأكيد الحذف</b>\n\n"
            f"🏰 الكلان: <code>{safe_html(squad_name)}</code>\n"
            f"👤 الحساب: <code>{safe_html(username)}</code>\n\n"
            "سيتم تنفيذ DELETE ثم إزالة الحساب من سجل JSON.",
            confirm_delete_menu(account_no),
        )
        return

    if action.startswith("delete_do:"):
        try:
            account_no = int(action.split(":", 1)[1])
        except ValueError:
            await edit_panel(query, "❌ رقم غير صالح.", back_menu("delete_list:0"))
            return
        await edit_panel(query, "⏳ جاري حذف الكلان المحدد...", back_menu("home"))
        ok, detail = await asyncio.to_thread(delete_squad, account_no)
        await edit_panel(query, ("✅ " if ok else "❌ ") + safe_html(detail), main_menu())
        return


async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    global CURRENT_CREATE_TASK, CURRENT_ANNOUNCEMENT_TASK
    if not is_admin(update):
        return
    text = (update.effective_message.text or "").strip()

    if context.user_data.pop("await_scan_count", False):
        try:
            requested_scan = int(text)
        except ValueError:
            await update.effective_message.reply_text("❌ أرسل رقمًا صحيحًا فقط.")
            context.user_data["await_scan_count"] = True
            return

        max_possible = ACCOUNT_END - ACCOUNT_START + 1
        if requested_scan < 1 or requested_scan > max_possible:
            await update.effective_message.reply_text(
                f"❌ العدد يجب أن يكون بين 1 و{max_possible}."
            )
            context.user_data["await_scan_count"] = True
            return
        if not RUNNING:
            await update.effective_message.reply_text("🔴 النظام متوقف.")
            return
        if CURRENT_SCAN_TASK and not CURRENT_SCAN_TASK.done():
            await update.effective_message.reply_text("⚠️ هناك فحص يعمل بالفعل.")
            return

        progress_message = await update.effective_message.reply_text(
            f"🔎 <b>فحص الحسابات</b>\n\n"
            f"المطلوب: <b>{requested_scan}</b>\n"
            f"الحساب الحالي: —\n"
            f"✅ Login ناجح: <b>0</b>\n"
            f"🏰 لديها كلان: <b>0</b>\n"
            f"⭕ بدون كلان: <b>0</b>\n"
            f"🔐 كلمة مرور خاطئة: <b>0</b>\n"
            f"🆕 غير موجود: <b>0</b>\n"
            f"⚠️ أخطاء: <b>0</b>\n\n"
            "جاري البدء...",
            parse_mode="HTML",
            reply_markup=back_menu("home"),
        )

        def progress_sync(**payload: Any) -> None:
            loop = NOTIFY_LOOP
            if not loop or not loop.is_running():
                return
            stats = payload.get("stats") or {}
            action = str(payload.get("action") or "")
            account_no = payload.get("account_no")
            account_text = account_name(int(account_no)) if account_no is not None else "—"
            content = (
                "🔎 <b>فحص الحسابات</b>\n\n"
                f"المطلوب: <b>{requested_scan}</b>\n"
                f"الحساب الحالي: <code>{safe_html(account_text)}</code>\n"
                f"{safe_html(action, 1200)}\n\n"
                f"✅ Login ناجح: <b>{stats.get('login_ok', 0)}</b>\n"
                f"🏰 لديها كلان: <b>{stats.get('with_squad', 0)}</b>\n"
                f"⭕ بدون كلان: <b>{stats.get('without_squad', 0)}</b>\n"
                f"🔐 كلمة مرور خاطئة: <b>{stats.get('bad_password', 0)}</b>\n"
                f"🆕 غير موجود: <b>{stats.get('missing', 0)}</b>\n"
                f"⚠️ أخطاء: <b>{stats.get('errors', 0)}</b>"
            )
            future = asyncio.run_coroutine_threadsafe(
                progress_message.edit_text(
                    content, parse_mode="HTML", reply_markup=back_menu("home")
                ),
                loop,
            )
            try:
                future.result(timeout=20)
            except Exception:
                pass

        async def scan_job() -> None:
            global CURRENT_SCAN_TASK
            try:
                discovered, stats = await asyncio.to_thread(
                    scan_accounts, requested_scan, progress_sync
                )
                lines = [
                    "🔎 <b>نتيجة الفحص</b>",
                    "",
                    f"حسابات مفحوصة: <b>{stats['checked']}</b>",
                    f"✅ Login ناجح: <b>{stats['login_ok']}</b>",
                    f"🏰 لديها كلان: <b>{stats['with_squad']}</b>",
                    f"⭕ بدون كلان: <b>{stats['without_squad']}</b>",
                    f"🔐 كلمة مرور خاطئة: <b>{stats['bad_password']}</b>",
                    f"🆕 غير موجود: <b>{stats['missing']}</b>",
                    f"⚠️ أخطاء: <b>{stats['errors']}</b>",
                    "",
                    f"🏰 الكلانات المكتشفة: <b>{len(discovered)}</b>",
                ]
                await progress_message.edit_text(
                    "\n".join(lines),
                    parse_mode="HTML",
                    reply_markup=(squad_list_menu(0) if discovered else main_menu()),
                )
            except asyncio.CancelledError:
                await progress_message.edit_text(
                    "⏹️ <b>تم إيقاف الفحص.</b>",
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )
            except Exception as exc:
                await progress_message.edit_text(
                    f"❌ <b>فشل الفحص:</b>\n{safe_html(exc)}",
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )

        CURRENT_SCAN_TASK = asyncio.create_task(scan_job())
        return

    if context.user_data.pop("await_create_count", False):
        try:
            wanted = int(text)
        except ValueError:
            await update.effective_message.reply_text("❌ أرسل رقمًا صحيحًا فقط.")
            context.user_data["await_create_count"] = True
            return

        max_possible = ACCOUNT_END - ACCOUNT_START + 1
        if wanted < 1 or wanted > max_possible:
            await update.effective_message.reply_text(
                f"❌ العدد يجب أن يكون بين 1 و{max_possible}."
            )
            context.user_data["await_create_count"] = True
            return
        if not RUNNING:
            await update.effective_message.reply_text("🔴 النظام متوقف.")
            return
        if CURRENT_CREATE_TASK and not CURRENT_CREATE_TASK.done():
            await update.effective_message.reply_text("⚠️ هناك عملية إنشاء تعمل بالفعل.")
            return

        progress_message = await update.effective_message.reply_text(
            f"🏰 <b>إنشاء الكلانات</b>\n\n"
            f"المطلوب: <b>{wanted}</b>\n"
            f"تم إنشاؤه: <b>0</b>\n"
            f"حسابات مفحوصة: <b>0</b>\n"
            f"Login ناجح: <b>0</b>\n"
            f"بدون كلان: <b>0</b>\n"
            f"لديها كلان: <b>0</b>\n"
            f"كلمة مرور خاطئة: <b>0</b>\n"
            f"غير موجود: <b>0</b>\n"
            f"أخطاء: <b>0</b>\n"
            f"فشل إنشاء: <b>0</b>\n"
            f"فشل حذف: <b>0</b>\n\n"
            "جاري البدء...",
            parse_mode="HTML",
            reply_markup=back_menu("home"),
        )

        def progress_sync(**payload: Any) -> None:
            loop = NOTIFY_LOOP
            if not loop or not loop.is_running():
                return
            stats = payload.get("stats") or {}
            action = str(payload.get("action") or "")
            account_no = payload.get("account_no")
            account_text = account_name(int(account_no)) if account_no is not None else "—"
            content = "\n".join([
                "🏰 <b>إنشاء الكلانات</b>",
                "",
                f"المطلوب: <b>{wanted}</b>",
                f"تم إنشاؤه: <b>{stats.get('_created_now', 0)}</b>",
                f"الحساب الحالي: <code>{safe_html(account_text)}</code>",
                "",
                safe_html(action, 1200),
                "",
                f"حسابات مفحوصة: <b>{stats.get('checked', 0)}</b>",
                f"Login ناجح: <b>{stats.get('login_ok', 0)}</b>",
                f"بدون كلان: <b>{stats.get('without_squad', 0)}</b>",
                f"لديها كلان: <b>{stats.get('with_squad', 0)}</b>",
                f"كلمة مرور خاطئة: <b>{stats.get('bad_password', 0)}</b>",
                f"غير موجود: <b>{stats.get('missing', 0)}</b>",
                f"أخطاء: <b>{stats.get('errors', 0)}</b>",
                f"فشل إنشاء: <b>{stats.get('create_failures', 0)}</b>",
                f"فشل حذف: <b>{stats.get('delete_failures', 0)}</b>",
            ])
            future = asyncio.run_coroutine_threadsafe(
                progress_message.edit_text(
                    content, parse_mode="HTML", reply_markup=back_menu("home")
                ),
                loop,
            )
            try:
                future.result(timeout=20)
            except Exception:
                pass

        async def create_job() -> None:
            global CURRENT_CREATE_TASK
            try:
                created, stats, note = await asyncio.to_thread(
                    create_requested_squads, wanted, progress_sync
                )
                lines = [
                    "🏰 <b>نتيجة إنشاء الكلانات</b>",
                    "",
                    f"المطلوب: <b>{wanted}</b>",
                    f"تم إنشاؤه: <b>{len(created)}</b>",
                    f"حسابات مفحوصة: <b>{stats['checked']}</b>",
                    f"Login ناجح: <b>{stats['login_ok']}</b>",
                    f"بدون كلان: <b>{stats['without_squad']}</b>",
                    f"لديها كلان: <b>{stats['with_squad']}</b>",
                    f"كلمة مرور خاطئة: <b>{stats['bad_password']}</b>",
                    f"غير موجود: <b>{stats['missing']}</b>",
                    f"أخطاء: <b>{stats['errors']}</b>",
                    f"فشل إنشاء: <b>{stats['create_failures']}</b>",
                    f"فشل حذف: <b>{stats['delete_failures']}</b>",
                ]
                if note:
                    lines.extend(["", safe_html(note)])
                if created:
                    lines.extend(["", "<b>الكلانات الجديدة:</b>"])
                    for item in created[:45]:
                        lines.append(
                            f"✅ <code>{safe_html(item['username'])}</code> → "
                            f"<code>{safe_html(item['squad_name'])}</code> "
                            f"(ID: <code>{safe_html(item['squad_id'])}</code>)"
                        )
                    if len(created) > 45:
                        lines.append(
                            f"... و<b>{len(created)-45}</b> كلان آخر محفوظ في ملف JSON."
                        )
                await progress_message.edit_text(
                    "\n".join(lines),
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )
            except asyncio.CancelledError:
                await progress_message.edit_text(
                    "⏹️ <b>تم إيقاف عملية الإنشاء.</b>",
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )
            except Exception as exc:
                await progress_message.edit_text(
                    f"❌ <b>خطأ أثناء الإنشاء:</b>\n{safe_html(exc)}",
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )

        CURRENT_CREATE_TASK = asyncio.create_task(create_job())
        return

    if "await_announcement_one" in context.user_data:
        account_no = int(context.user_data.pop("await_announcement_one"))
        with RUNTIMES_LOCK:
            runtime = RUNTIMES.get(account_no)
        if not runtime:
            await update.effective_message.reply_text("❌ الكلان غير موجود.", reply_markup=main_menu())
            return
        worker = runtime.worker
        if worker is None:
            await update.effective_message.reply_text("❌ جلسة الكلان غير جاهزة.", reply_markup=main_menu())
            return
        result = worker.send_message(text)
        await update.effective_message.reply_text(
            f"{'✅' if result in {'sent','queued'} else '❌'} تم التعامل مع إعلان الكلان: <b>{safe_html(runtime.squad_name)}</b>\nالحالة: <code>{safe_html(result)}</code>",
            parse_mode="HTML",
            reply_markup=squad_detail_menu(account_no),
        )
        return

    if context.user_data.pop("await_announcement", False):
        if not text:
            await update.effective_message.reply_text("❌ الرسالة فارغة.")
            context.user_data["await_announcement"] = True
            return
        if not RUNNING:
            await update.effective_message.reply_text("🔴 النظام متوقف.")
            return
        if CURRENT_ANNOUNCEMENT_TASK and not CURRENT_ANNOUNCEMENT_TASK.done():
            await update.effective_message.reply_text("⚠️ هناك إعلان يعمل بالفعل.")
            return
        if not live_runtimes():
            await update.effective_message.reply_text("❌ لا توجد كلانات مُدارة حاليًا.", reply_markup=main_menu())
            return

        await update.effective_message.reply_text("📢 جاري الإرسال إلى جميع الكلانات...")

        async def announcement_job() -> None:
            global CURRENT_ANNOUNCEMENT_TASK
            if not ANNOUNCEMENT_LOCK.acquire(blocking=False):
                await update.effective_message.reply_text("⚠️ هناك إعلان آخر يعمل بالفعل.")
                return
            try:
                summary = await asyncio.to_thread(broadcast_announcement, text)
                await update.effective_message.reply_text(
                    "📢 <b>نتيجة الإعلان</b>\n\n"
                    f"🏰 الكلانات: <b>{summary['total']}</b>\n"
                    f"✅ أُرسل الآن: <b>{summary['sent']}</b>\n"
                    f"🕐 دخل الطابور: <b>{summary['queued']}</b>\n"
                    f"❌ فشل: <b>{summary['failed']}</b>",
                    parse_mode="HTML",
                    reply_markup=main_menu(),
                )
            finally:
                ANNOUNCEMENT_LOCK.release()

        CURRENT_ANNOUNCEMENT_TASK = asyncio.create_task(announcement_job())
        return

    await update.effective_message.reply_text("استخدم /start ثم الأزرار.", reply_markup=main_menu())


async def telegram_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    error = context.error
    if isinstance(error, (NetworkError, TimedOut)):
        log.warning("Telegram network error: %s", error)
        return
    log.exception("Unhandled Telegram error: %s", error)


async def on_post_init(app: Application) -> None:
    global BOT_APP, NOTIFY_LOOP
    BOT_APP = app
    NOTIFY_LOOP = asyncio.get_running_loop()
    log.info("Telegram online; manual Start controls worker activation.")


async def on_post_shutdown(app: Application) -> None:
    global RUNNING, CURRENT_CREATE_TASK, CURRENT_SCAN_TASK, CURRENT_ANNOUNCEMENT_TASK
    RUNNING = False
    for task in (CURRENT_CREATE_TASK, CURRENT_SCAN_TASK, CURRENT_ANNOUNCEMENT_TASK):
        if task and not task.done():
            task.cancel()
    stop_all_squad_workers()
    clear_runtimes()


def build_app() -> Application:
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(on_post_init)
        .post_shutdown(on_post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", start_command))
    app.add_handler(CallbackQueryHandler(callbacks))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))
    app.add_error_handler(telegram_error_handler)
    return app


def main() -> None:
    if not BOT_TOKEN or BOT_TOKEN.startswith("PUT_"):
        raise SystemExit("ضع SCE_BOT_TOKEN أو استبدل BOT_TOKEN في البيئة.")
    if ADMIN_ID <= 0:
        raise SystemExit("ضع SCE_ADMIN_ID صحيحًا.")
    if not ACCOUNT_PASSWORD:
        raise SystemExit("ضع كلمة مرور الحسابات في SCE_ACCOUNT_PASSWORD.")
    if ACCOUNT_START > ACCOUNT_END:
        raise SystemExit("ACCOUNT_START يجب أن يكون أصغر أو مساويًا لـ ACCOUNT_END.")
    if not IMAGE_PATH.exists():
        raise SystemExit(f"الصورة المطلوبة غير موجودة: {IMAGE_PATH.name}")

    log.info(
        "Starting controller for accounts %s%d..%s%d",
        BASE_USERNAME,
        ACCOUNT_START,
        BASE_USERNAME,
        ACCOUNT_END,
    )
    build_app().run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()
