#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Telegram controller for SCE squads only.

Features:
- Admin-only Telegram bot.
- Direct BOT_TOKEN / ADMIN_ID configuration.
- Live account scan: AYMAN1..AYMAN_MAX.
- Inspect current squad for every loginable account.
- Create a requested number of squads on existing accounts without squads.
- Delete a squad from a selected account.
- Start / Stop worker state manually.
- No SQLite, no database, no backup system, no WebSocket.
- Existing account errors never trigger account creation.
"""

from __future__ import annotations

import asyncio
import logging
import random
import string
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest
from telegram.request import HTTPXRequest
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ============================================================
# CONFIG
# ============================================================

BOT_TOKEN = "8737177889:AAGnnxZq9Yyptc1cdLTpEv5FoNbT5Jn8SQY"
ADMIN_ID = 8287678319

BASE_URL = "https://backend.scesport.com"

LOGIN_URL = f"{BASE_URL}/api/users/user-login"
SQUAD_DETAILS_URL = f"{BASE_URL}/api/squads/me/details"
CREATE_SQUAD_URL = f"{BASE_URL}/api/squads/create"
DELETE_SQUAD_URL = f"{BASE_URL}/api/squads/me"

BASE_USERNAME = "AYMAN"
ACCOUNT_PASSWORD = "Zz111222&"

# Maximum account number that the live scanner will inspect.
# Increase this when you have a larger sequence.
AYMAN_MAX = 200

SQUAD_PREFIX = "AYMAN777x"
BANNER_ITEM_ID = "69cdd61dcf7667d36e1559ea"

# Put squad-avatar.jpeg beside main.py to use your own image.
IMAGE_FILE = Path(__file__).with_name("squad-avatar.jpeg")

# Small fallback JPEG. The real image file is preferred.
# This avoids embedding the original huge Base64 blob in the program.
FALLBACK_JPEG = bytes.fromhex(
    "FFD8FFE000104A46494600010100000100010000"
    "FFDB004300080606070605080707070909080A0C14"
    "0D0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C0C"
    "C00011080001000103012200021101031101"
    "FFC4001400010000000000000000000000000000"
    "0000000008FFDA000C03010002110311003F00D2CF20"
    "FFD9"
)

REQUEST_TIMEOUT = (8, 20)
MAX_RETRIES = 3
SCAN_PAUSE = 0.05

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("squad-bot")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram.request").setLevel(logging.WARNING)


# ============================================================
# RUNTIME STATE
# ============================================================

RUNNING = False
CURRENT_JOB: Optional[asyncio.Task] = None


def admin_only(update: Update) -> bool:
    user = update.effective_user
    return bool(user and user.id == ADMIN_ID)


def response_json(r: requests.Response) -> Dict[str, Any]:
    try:
        data = r.json()
        return data if isinstance(data, dict) else {}
    except ValueError:
        return {}


def image_bytes() -> bytes:
    if IMAGE_FILE.exists():
        data = IMAGE_FILE.read_bytes()
        if data:
            return data
    return FALLBACK_JPEG


def random_slug() -> str:
    chars = string.ascii_lowercase + string.digits
    return "".join(random.choices(chars, k=8))


# ============================================================
# SCE API
# ============================================================

class SCE:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update(
            {
                "Accept": "application/json, text/plain, */*",
                "User-Agent": "SCE-Squad-Controller/1.0",
            }
        )

    def login(self, username: str, password: str) -> Tuple[str, str]:
        """
        Returns:
            ("ok", token)
            ("missing", detail)
            ("bad_password", detail)
            ("server", detail)
            ("network", detail)

        Creation of user accounts is deliberately NOT part of this build.
        """
        try:
            r = self.session.post(
                LOGIN_URL,
                json={"name": username, "password": password},
                headers={"Content-Type": "application/json"},
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as exc:
            return "network", str(exc)

        data = response_json(r)

        if r.status_code == 401:
            return "bad_password", "اسم المستخدم أو كلمة المرور غير صحيحة."

        if r.status_code == 404:
            return "missing", "الحساب غير موجود."

        if r.status_code in {408, 425, 429, 500, 502, 503, 504}:
            return "server", f"خطأ خادم HTTP {r.status_code}"

        if not r.ok:
            msg = data.get("message") or r.text[:250]
            return "server", f"HTTP {r.status_code}: {msg}"

        token = ((data.get("data") or {}).get("token"))
        if not token:
            return "server", "لم يتم العثور على token."

        return "ok", str(token).strip()

    def get_squad(self, token: str) -> Tuple[Optional[Dict[str, Any]], str]:
        try:
            r = self.session.get(
                SQUAD_DETAILS_URL,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json, text/plain, */*",
                },
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as exc:
            return None, f"network: {exc}"

        if r.status_code == 304:
            return None, ""

        if r.status_code in {408, 425, 429, 500, 502, 503, 504}:
            return None, f"server: HTTP {r.status_code}"

        if r.status_code != 200:
            return None, f"server: HTTP {r.status_code}"

        data = response_json(r)
        squad = ((data.get("data") or {}).get("squad"))
        if isinstance(squad, dict):
            return squad, ""

        return None, ""

    def create_squad(
        self,
        token: str,
        name: str,
        image: bytes,
        banner_item_id: str,
    ) -> Tuple[bool, str, Optional[str]]:
        for attempt in range(1, MAX_RETRIES + 1):
            slug = random_slug()
            try:
                r = self.session.post(
                    CREATE_SQUAD_URL,
                    data={
                        "name": name,
                        "slug": slug,
                        "bannerItemId": banner_item_id,
                    },
                    files={
                        "image": ("squad-avatar.jpeg", image, "image/jpeg"),
                    },
                    headers={"Authorization": f"Bearer {token}"},
                    timeout=REQUEST_TIMEOUT,
                )
            except requests.RequestException as exc:
                if attempt == MAX_RETRIES:
                    return False, f"network: {exc}", None
                time.sleep(0.4)
                continue

            data = response_json(r)

            if r.status_code == 201:
                squad_id = ((data.get("data") or {}).get("_id"))
                if squad_id:
                    return True, "تم إنشاء الكلان.", str(squad_id)
                return False, "الخادم أعاد نجاحًا بدون squad_id.", None

            text = data.get("message") or r.text[:300]

            if "slugAlreadyTaken" in str(text):
                time.sleep(0.2)
                continue

            if "alreadyHasSquad" in str(text):
                return False, "الحساب لديه كلان بالفعل.", None

            if r.status_code in {408, 425, 429, 500, 502, 503, 504} and attempt < MAX_RETRIES:
                time.sleep(0.5)
                continue

            return False, f"HTTP {r.status_code}: {text}", None

        return False, "فشلت كل المحاولات.", None

    def delete_squad(self, token: str) -> Tuple[bool, str]:
        try:
            r = self.session.delete(
                DELETE_SQUAD_URL,
                headers={"Authorization": f"Bearer {token}"},
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as exc:
            return False, f"network: {exc}"

        data = response_json(r)
        if not r.ok or data.get("ok") is False:
            text = data.get("message") or r.text[:300]
            return False, f"HTTP {r.status_code}: {text}"

        return True, "تم حذف الكلان."


# ============================================================
# LIVE ACCOUNT / SQUAD OPERATIONS
# ============================================================

def scan_accounts_sync(
    start: int = 1,
    end: int = AYMAN_MAX,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    client = SCE()
    found: List[Dict[str, Any]] = []
    stats = {
        "ok": 0,
        "missing": 0,
        "bad_password": 0,
        "server": 0,
        "network": 0,
        "with_squad": 0,
        "without_squad": 0,
    }

    for number in range(start, end + 1):
        username = f"{BASE_USERNAME}{number}"
        status, value = client.login(username, ACCOUNT_PASSWORD)

        if status != "ok":
            stats[status] = stats.get(status, 0) + 1
            continue

        stats["ok"] += 1
        token = value

        squad, error = client.get_squad(token)
        if error:
            stats["server"] += 1
            found.append(
                {
                    "number": number,
                    "username": username,
                    "token": token,
                    "squad": None,
                    "squad_error": error,
                }
            )
        else:
            if squad:
                stats["with_squad"] += 1
            else:
                stats["without_squad"] += 1

            found.append(
                {
                    "number": number,
                    "username": username,
                    "token": token,
                    "squad": squad,
                    "squad_error": "",
                }
            )

        time.sleep(SCAN_PAUSE)

    return found, stats


def create_squads_sync(
    wanted: int,
    start: int = 1,
    end: int = AYMAN_MAX,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """
    Only uses accounts that already exist and can log in.
    No user-account creation is performed.
    """
    client = SCE()
    image = image_bytes()
    created: List[Dict[str, Any]] = []

    stats = {
        "checked": 0,
        "login_ok": 0,
        "bad_password": 0,
        "missing": 0,
        "server": 0,
        "network": 0,
        "already_has_squad": 0,
        "created": 0,
        "failed_create": 0,
    }

    for number in range(start, end + 1):
        if len(created) >= wanted:
            break

        username = f"{BASE_USERNAME}{number}"
        stats["checked"] += 1

        status, value = client.login(username, ACCOUNT_PASSWORD)

        if status != "ok":
            stats[status] = stats.get(status, 0) + 1
            continue

        stats["login_ok"] += 1
        token = value

        squad, error = client.get_squad(token)
        if error:
            stats["server"] += 1
            continue

        if squad:
            stats["already_has_squad"] += 1
            continue

        squad_name = f"{SQUAD_PREFIX}{number}"
        ok, detail, squad_id = client.create_squad(
            token,
            squad_name,
            image,
            BANNER_ITEM_ID,
        )

        if ok:
            stats["created"] += 1
            created.append(
                {
                    "number": number,
                    "username": username,
                    "squad_name": squad_name,
                    "squad_id": squad_id or "?",
                }
            )
        else:
            stats["failed_create"] += 1

    return created, stats


def delete_squad_sync(account_number: int) -> Tuple[bool, str]:
    client = SCE()
    username = f"{BASE_USERNAME}{account_number}"

    status, value = client.login(username, ACCOUNT_PASSWORD)
    if status != "ok":
        return False, f"تسجيل الدخول فشل: {value}"

    token = value
    squad, error = client.get_squad(token)

    if error:
        return False, f"فشل فحص الكلان: {error}"

    if not squad:
        return False, "هذا الحساب لا يملك كلانًا."

    name = str(squad.get("name") or "?")
    ok, detail = client.delete_squad(token)
    if ok:
        return True, f"تم حذف الكلان: {name}"
    return False, detail


# ============================================================
# TELEGRAM UI
# ============================================================

def main_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🏰 الكلانات", callback_data="squads")],
            [
                InlineKeyboardButton("▶️ تشغيل", callback_data="start"),
                InlineKeyboardButton("⏹️ إيقاف", callback_data="stop"),
            ],
            [InlineKeyboardButton("🔎 فحص الكلانات", callback_data="scan")],
            [InlineKeyboardButton("➕ بدء إنشاء الكلانات", callback_data="create")],
            [InlineKeyboardButton("🗑️ حذف كلان", callback_data="delete_menu")],
        ]
    )


def back_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("🔙 رجوع", callback_data="home")]]
    )


async def safe_edit(query, text: str, reply_markup=None) -> None:
    """Edit the current message; fall back to sending a new one on Telegram 400s."""
    try:
        await query.edit_message_text(text, reply_markup=reply_markup)
        return
    except BadRequest as exc:
        if "message is not modified" in str(exc).lower():
            return
        try:
            await query.message.reply_text(text, reply_markup=reply_markup)
            return
        except Exception:
            raise exc


def squad_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton("🔎 فحص الكلانات", callback_data="scan")],
            [InlineKeyboardButton("➕ بدء إنشاء الكلانات", callback_data="create")],
            [InlineKeyboardButton("🗑️ حذف كلان", callback_data="delete_menu")],
            [InlineKeyboardButton("🔙 رجوع", callback_data="home")],
        ]
    )


async def start_cmd(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    if not admin_only(update):
        return

    text = (
        "🏰 SCE Squad Controller\n\n"
        f"الحالة: {'🟢 يعمل' if RUNNING else '🔴 متوقف'}\n"
        f"النطاق: {BASE_USERNAME}1 → {BASE_USERNAME}{AYMAN_MAX}\n\n"
        "اختر العملية:"
    )
    await update.effective_message.reply_text(
        text,
                reply_markup=main_keyboard(),
    )


async def callback(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    global RUNNING, CURRENT_JOB

    query = update.callback_query
    if not query:
        return

    if query.from_user.id != ADMIN_ID:
        await query.answer("غير مصرح.", show_alert=True)
        return

    await query.answer()
    action = query.data or ""

    if action == "home":
        await safe_edit(
            query,
            "🏰 SCE Squad Controller\n\nاختر العملية:",
            main_keyboard(),
        )
        return

    if action == "start":
        RUNNING = True
        await safe_edit(
            query,
            "🟢 تم تشغيل النظام.\n\nالعمليات تبدأ فقط عند الضغط على أزرارها.",
            main_keyboard(),
        )
        return

    if action == "stop":
        RUNNING = False
        if CURRENT_JOB and not CURRENT_JOB.done():
            CURRENT_JOB.cancel()
        CURRENT_JOB = None
        await safe_edit(
            query,
            "⏹️ تم الإيقاف.",
            main_keyboard(),
        )
        return

    if action == "squads":
        if not RUNNING:
            await safe_edit(query, "🔴 النظام متوقف.\nاضغط ▶️ تشغيل أولًا.", main_keyboard())
            return
        await safe_edit(
            query,
            "🏰 إدارة الكلانات\n\nاختر العملية:",
            squad_keyboard(),
        )
        return

    if action == "scan":
        if not RUNNING:
            await safe_edit(query, "🔴 النظام متوقف.\nاضغط ▶️ تشغيل أولًا.", main_keyboard())
            return

        await safe_edit(query, "🔎 جاري فحص الكلانات مباشرة...", None)
        accounts, stats = await asyncio.to_thread(scan_accounts_sync)

        lines = [
            "🔎 الفحص المباشر انتهى",
            "",
            f"الحسابات التي سجلت دخولًا: {stats['ok']}",
            f"لديها كلان: {stats['with_squad']}",
            f"بدون كلان: {stats['without_squad']}",
            f"كلمة مرور خاطئة: {stats['bad_password']}",
            f"غير موجودة: {stats['missing']}",
            f"أخطاء السيرفر/الشبكة: {stats['server'] + stats['network']}",
            "",
        ]

        squads = [x for x in accounts if x.get("squad")]
        if squads:
            lines.append("الكلانات الموجودة:")
            for item in squads[:60]:
                squad = item["squad"]
                lines.append(
                    f"• {item['username']} → {squad.get('name', '?')} "
                    f"(ID: {squad.get('_id', '?')})"
                )
            if len(squads) > 60:
                lines.append(f"... ويوجد {len(squads) - 60} كلانًا إضافيًا")
        else:
            lines.append("لا توجد كلانات على الحسابات التي أمكن تسجيل الدخول إليها.")

        await safe_edit(query, "\n".join(lines), squad_keyboard())
        return

    if action == "create":
        if not RUNNING:
            await safe_edit(query, "🔴 النظام متوقف.\nاضغط ▶️ تشغيل أولًا.", main_keyboard())
            return

        context.user_data["waiting_for_create_count"] = True
        await safe_edit(
            query,
            "➕ بدء إنشاء الكلانات\n\n"
            "أرسل الآن عدد الكلانات المطلوب إنشاؤها، مثال:\n"
            "5\n\n"
            "سيتم تسجيل الدخول إلى AYMAN1 ثم AYMAN2 وهكذا، "
            "وسيتم إنشاء الكلان فقط على حساب موجود وبدون كلان.",
            back_keyboard(),
        )
        return

    if action == "delete_menu":
        if not RUNNING:
            await safe_edit(query, "🔴 النظام متوقف.\nاضغط ▶️ تشغيل أولًا.", main_keyboard())
            return

        await safe_edit(
            query,
            "🗑️ أرسل رقم الحساب الذي تريد حذف الكلان منه.\nمثال: <code>7</code>",
            back_keyboard(),
        )
        context.user_data["waiting_for_delete_account"] = True
        return


async def text_handler(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    if not admin_only(update):
        return

    text = (update.effective_message.text or "").strip()

    if context.user_data.pop("waiting_for_create_count", False):
        try:
            wanted = int(text)
        except ValueError:
            await update.effective_message.reply_text("❌ أرسل رقمًا صحيحًا.")
            return

        if wanted <= 0 or wanted > AYMAN_MAX:
            await update.effective_message.reply_text(
                f"❌ العدد يجب أن يكون بين 1 و{AYMAN_MAX}."
            )
            return

        if not RUNNING:
            await update.effective_message.reply_text("🔴 النظام متوقف.")
            return

        global CURRENT_JOB
        await update.effective_message.reply_text(
            f"⏳ بدأ إنشاء <b>{wanted}</b> كلانات...",
                    )

        async def job() -> None:
            try:
                created, stats = await asyncio.to_thread(
                    create_squads_sync,
                    wanted,
                )

                lines = [
                    "✅ انتهى إنشاء الكلانات",
                    "",
                    f"المطلوب: {wanted}",
                    f"تم إنشاءه: {len(created)}",
                    f"الحسابات المفحوصة: {stats['checked']}",
                    f"دخول ناجح: {stats['login_ok']}",
                    f"لديها كلان مسبقًا: {stats['already_has_squad']}",
                    f"فشل الإنشاء: {stats['failed_create']}",
                    "",
                ]

                for item in created:
                    lines.append(
                        f"🏰 {item['username']} → {item['squad_name']}"
                    )

                await update.effective_message.reply_text(
                    "\n".join(lines),
                                        reply_markup=main_keyboard(),
                )
            except asyncio.CancelledError:
                await update.effective_message.reply_text("⏹️ تم إيقاف العملية.")
            except Exception as exc:
                await update.effective_message.reply_text(
                    f"❌ حدث خطأ:\n{exc}",
                                    )

        CURRENT_JOB = asyncio.create_task(job())
        return

    if context.user_data.pop("waiting_for_delete_account", False):
        try:
            number = int(text)
        except ValueError:
            await update.effective_message.reply_text("❌ أرسل رقم الحساب فقط.")
            return

        if number < 1 or number > AYMAN_MAX:
            await update.effective_message.reply_text("❌ رقم الحساب خارج النطاق.")
            return

        if not RUNNING:
            await update.effective_message.reply_text("🔴 النظام متوقف.")
            return

        await update.effective_message.reply_text(
            f"⏳ أفحص {BASE_USERNAME}{number} ثم أحذف الكلان إن وُجد..."
        )
        ok, detail = await asyncio.to_thread(delete_squad_sync, number)
        await update.effective_message.reply_text(
            ("✅ " if ok else "❌ ") + detail,
            reply_markup=main_keyboard(),
        )
        return

    await update.effective_message.reply_text(
        "استخدم /start ثم أزرار التحكم."
    )


async def error_handler(
    update: object,
    context: ContextTypes.DEFAULT_TYPE,
) -> None:
    err = context.error
    log.exception("Unhandled Telegram error: %s", err)


def build_app() -> Application:
    request = HTTPXRequest(
        connection_pool_size=8,
        connect_timeout=15.0,
        read_timeout=35.0,
        write_timeout=35.0,
        pool_timeout=15.0,
    )
    get_updates_request = HTTPXRequest(
        connection_pool_size=4,
        connect_timeout=15.0,
        read_timeout=60.0,
        write_timeout=35.0,
        pool_timeout=15.0,
    )
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .request(request)
        .get_updates_request(get_updates_request)
        .build()
    )
    app.add_handler(CommandHandler("start", start_cmd))
    app.add_handler(CallbackQueryHandler(callback))
    app.add_handler(
        MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler)
    )
    app.add_error_handler(error_handler)
    return app


def main() -> None:
    if not BOT_TOKEN or BOT_TOKEN.startswith("PUT_"):
        raise SystemExit("ضع Bot Token الجديد في BOT_TOKEN أعلى الملف.")
    if not isinstance(ADMIN_ID, int) or ADMIN_ID <= 0:
        raise SystemExit("ضع ADMIN_ID صحيحًا أعلى الملف.")

    log.info("Starting squad-only Telegram controller...")
    log.info("Workers are manual. Current state: stopped")
    build_app().run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )


if __name__ == "__main__":
    main()
