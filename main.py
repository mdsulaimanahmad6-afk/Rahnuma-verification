import os
import re
import time
import random
import asyncio
import logging
from datetime import datetime
from zoneinfo import ZoneInfo
from aiohttp import web
from bson import ObjectId
from dotenv import load_dotenv
from telethon import TelegramClient, events, Button
from telethon.sessions import StringSession
from telethon.errors import (
    PhoneCodeInvalidError, PhoneCodeExpiredError, SessionPasswordNeededError,
    PhoneNumberInvalidError, PasswordHashInvalidError, FloodWaitError
)
from telethon.tl.functions import PingRequest
from motor.motor_asyncio import AsyncIOMotorClient

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
log = logging.getLogger("bot")

API_ID = int(os.getenv("API_ID", "0"))
API_HASH = os.getenv("API_HASH", "")
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
MONGO_URI = os.getenv("MONGO_URI", "")
PORT = int(os.getenv("PORT", 8080))
IST_TZ = ZoneInfo("Asia/Kolkata")
START_MEDIA = "https://files.catbox.moe/35bl05.mp4"

# ═══════════════════ AUTO COMMENT TUNING (SUPERFAST) ═══════════════════
AC_EVENT_MODE = True
AC_POLL_INTERVAL = 0.1
AC_SEND_GAP = 0.2
AC_BATCH_LIMIT = 3
AC_PING_INTERVAL = 8

# ═══════════════════════════════════════════════════════════════════════
# DATABASE SETUP
# ═══════════════════════════════════════════════════════════════════════
db_client = None
users_col = None
sessions_col = None
sched_col = None
pending_col = None
blocked_col = None
approvals_col = None
blocked_cmds_col = None

async def init_mongo():
    global db_client, users_col, sessions_col, sched_col, pending_col, blocked_col, approvals_col, blocked_cmds_col
    db_client = AsyncIOMotorClient(MONGO_URI)
    db = db_client["schedule_x_bot"]
    users_col = db["users"]
    sessions_col = db["sessions"]
    sched_col = db["schedules"]
    pending_col = db["pending_logins"]
    blocked_col = db["blocked"]
    approvals_col = db["approvals"]
    blocked_cmds_col = db["blocked_cmds"]

    await users_col.create_index("owner_id", unique=True)
    await sessions_col.create_index("owner_id", unique=True)
    await sched_col.create_index([("owner_id", 1), ("status", 1)])
    await approvals_col.create_index("owner_id", unique=True)

# ═══════════════════════════════════════════════════════════════════════
# GLOBALS & USERBOT MANAGER
# ═══════════════════════════════════════════════════════════════════════
bot: TelegramClient = None
user_bots: dict[int, TelegramClient] = {}
_TEMP_CLIENTS: dict[str, TelegramClient] = {}
_login_steps: dict[int, str] = {}
PING_OFFSET = 0.088
# cache of blocked commands (lowercase)
_blocked_cmds: set[str] = set()

# ═══════════════════ AUTO COMMENT GLOBALS ═══════════════════
auto_comment_defaults = [
    "Nice post! ❤️",
    "Great content 🔥",
    "Awesome share 👍",
    "Loved this 😍",
    "Keep it up ✨",
    "Beautiful post 🌸",
    "Superb 💯",
]
auto_comment_channels = {}
auto_comment_tasks = {}

# ═══════════════════ AUTO COMMENT SPAM (INTERVAL) GLOBALS ═══════════════════
auto_comment_spam_channels = {}
auto_comment_spam_tasks = {}
auto_comment_spam_defaults = [
    "Nice post! ❤️",
    "Great content 🔥",
    "Awesome share 👍",
    "Loved this 😍",
    "Keep it up ✨",
    "Beautiful post 🌸",
    "Superb 💯",
]

async def _safe_disconnect(cl):
    try: await cl.disconnect()
    except: pass

async def spawn_userbot(owner_id: int) -> TelegramClient | None:
    if await blocked_col.find_one({"owner_id": owner_id}): return None
    if owner_id in user_bots and user_bots[owner_id].is_connected(): return user_bots[owner_id]

    sess = await sessions_col.find_one({"owner_id": owner_id})
    if not sess: return None

    cl = TelegramClient(StringSession(sess["session_str"]), API_ID, API_HASH)
    try:
        await cl.connect()
        if not await cl.is_user_authorized():
            await _safe_disconnect(cl)
            return None
        user_bots[owner_id] = cl
        return cl
    except: return None

async def kill_userbot(owner_id: int, remove_session: bool = True):
    cl = user_bots.pop(owner_id, None)
    if cl: await _safe_disconnect(cl)
    if remove_session:
        await users_col.update_one({"owner_id": owner_id}, {"$set": {"active": False}})
        await sessions_col.delete_one({"owner_id": owner_id})
    for key in list(auto_comment_channels.keys()):
        if key[0] == owner_id:
            info = auto_comment_channels.pop(key, None)
            if info and info.get("handler"):
                try: cl.remove_event_handler(info["handler"])
                except: pass
            t = auto_comment_tasks.pop(key, None)
            if t: t.cancel()
    for key in list(auto_comment_spam_channels.keys()):
        if key[0] == owner_id:
            auto_comment_spam_channels.pop(key, None)
            t = auto_comment_spam_tasks.pop(key, None)
            if t: t.cancel()

async def restore_all_userbots():
    cursor = users_col.find({"active": True})
    async for u in cursor:
        await spawn_userbot(u["owner_id"])

# ═══════════════════════════════════════════════════════════════════════
# SCHEDULER CORE
# ═══════════════════════════════════════════════════════════════════════
def _fmt_ist_12h(ts: float) -> str: return datetime.fromtimestamp(ts, IST_TZ).strftime("%I:%M:%S %p IST")
def _fmt_ist_full(ts: float) -> str: return datetime.fromtimestamp(ts, IST_TZ).strftime("%d %b %Y, %I:%M:%S %p IST")

async def _scheduler_runner(cl: TelegramClient, doc: dict):
    try:
        target_ts = float(doc["scheduled_ts"])
        fire_ts = target_ts - PING_OFFSET
        while True:
            diff = fire_ts - time.time()
            if diff <= 2.0: break
            if diff > 120: await asyncio.sleep(min(60, diff - 10))
            elif diff > 10: await asyncio.sleep(2.0)
            elif diff > 2: await asyncio.sleep(0.3)

        fresh = await sched_col.find_one({"_id": doc["_id"]})
        if not fresh or fresh.get("status") != "pending": return

        send_text = fresh["text"]
        target = fresh["target_id"]
        comment_to = fresh.get("comment_to")
        reply_to = fresh.get("reply_to_msg_id")

        try: await asyncio.wait_for(cl(PingRequest(ping_id=random.randint(1, 10**9))), timeout=1.5)
        except: pass

        async def _real_send():
            try:
                if comment_to:
                    try: await cl.send_message(target, send_text, comment_to=int(comment_to))
                    except: await cl.send_message(target, send_text)
                elif reply_to:
                    try: await cl.send_message(target, send_text, reply_to=reply_to)
                    except: await cl.send_message(target, send_text)
                else: await cl.send_message(target, send_text)

                await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"status": "sent", "sent_at": time.time()}})

                if fresh.get("confirm_chat_id") and fresh.get("confirm_msg_id"):
                    try: await bot.delete_messages(int(fresh["confirm_chat_id"]), [int(fresh["confirm_msg_id"])])
                    except: pass
            except Exception as e:
                await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"status": "failed", "error": str(e)[:200]}})

        while True:
            remaining = fire_ts - time.time()
            if remaining <= 0: break
            if remaining > 0.1: await asyncio.sleep(0.01)
            else: await asyncio.sleep(0)
        asyncio.create_task(_real_send())
    except Exception as e: log.error(f"runner error: {e}")

# ═══════════════════════════════════════════════════════════════════════
# HELPERS
# ═══════════════════════════════════════════════════════════════════════
def get_args(m) -> str:
    if not m or not m.message: return ""
    p = m.message.split(None, 1)
    return p[1] if len(p) > 1 else ""

def _parse_schedule_time(date_str: str, time_str: str):
    dt_date = None
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"):
        try: dt_date = datetime.strptime(date_str.strip(), fmt); break
        except: pass
    if dt_date is None: raise ValueError("Date `YYYY-MM-DD` ya `DD-MM-YYYY`")

    t = time_str.strip().upper().replace(".", "")
    dt_time = None
    if "AM" in t or "PM" in t:
        for fmt in ("%I:%M:%S %p", "%I:%M %p", "%I %p"):
            try: dt_time = datetime.strptime(t, fmt); break
            except: pass
    else:
        for fmt in ("%H:%M:%S", "%H:%M"):
            try: dt_time = datetime.strptime(t, fmt); break
            except: pass
    if dt_time is None: raise ValueError("Time format galat hai.")
    return dt_date.replace(hour=dt_time.hour, minute=dt_time.minute, second=dt_time.second, tzinfo=IST_TZ)

async def _resolve_user_id(raw: str) -> int | None:
    """Accept numeric ID, @username, or t.me link — return owner_id (bot user id) or tg_id."""
    s = raw.strip()
    if "t.me/" in s:
        s = s.split("t.me/")[-1].split("/")[0]
    s = s.lstrip("@")
    if s.lstrip("-").isdigit():
        return int(s)
    # username lookup in DB
    u = await users_col.find_one({"username": s.lower()})
    if u: return int(u["owner_id"])
    # try telegram lookup via bot
    try:
        ent = await bot.get_entity(s)
        u = await users_col.find_one({"tg_id": ent.id})
        if u: return int(u["owner_id"])
    except: pass
    return None

def _cmd_key(text: str) -> str:
    """Return lowercase command token e.g. '.autocomment' or '/block'."""
    t = (text or "").strip()
    p = t.split(None, 1)
    if not p: return ""
    return p[0].lower()

# ═══════════════════════════════════════════════════════════════════════
# APPROVAL SYSTEM
# ═══════════════════════════════════════════════════════════════════════
APPROVAL_PENDING_TEXT = (
    "⏳ **APPROVAL PENDING**\n"
    "━━━━━━━━━━━━━━━━━━━━━\n\n"
    "Your login request has been sent to the owner...\n"
    "Your bot will start as soon as the owner approves it☺️\n\n"
    "🕐 Please wait a little😌\n"
    "Jazakumullahu khairan kaseera🌸"
)

async def _send_approval_request(uid: int, cli: TelegramClient, event):
    """Called after OTP/2FA success. Sends approval card to owner, keeps session in temp."""
    me = await cli.get_me()
    sess_str = cli.session.save()
    now_str = datetime.now(IST_TZ).strftime("%d %b %Y, %I:%M %p")

    # save pending approval (session kept here, not activated yet)
    await approvals_col.update_one(
        {"owner_id": uid},
        {"$set": {
            "owner_id": uid,
            "phone": me.phone,
            "tg_id": me.id,
            "first_name": me.first_name or "Unknown",
            "username": (me.username or "").lower(),
            "session_str": sess_str,
            "requested_at": time.time(),
            "status": "pending",
        }},
        upsert=True
    )
    _login_steps.pop(uid, None)
    _TEMP_CLIENTS.pop(uid, None)
    await pending_col.delete_one({"owner_id": uid})

    user_display = me.first_name or "Unknown"
    if getattr(me, "last_name", None):
        user_display += f" {me.last_name}"
    uname = f"@{me.username}" if me.username else "None"

    owner_text = (
        "🔔 **NEW LOGIN REQUEST**\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"👤 Name: **{user_display}**\n"
        f"🆔 TG ID: `{me.id}`\n"
        f"🎃 Username: {uname}\n"
        f"📱 Phone: `{me.phone}`\n"
        f"🕐 Time: {now_str}\n\n"
        "⚡ Approve karne par bot start hoga"
    )
    buttons = [
        [Button.inline("✅ Approve", data=f"appr_yes:{uid}".encode())],
        [Button.inline("❌ Reject", data=f"appr_no:{uid}".encode())],
    ]
    try:
        await bot.send_message(OWNER_ID, owner_text, buttons=buttons, parse_mode="markdown")
    except Exception as e:
        log.error(f"approval msg send fail: {e}")

    await event.reply(APPROVAL_PENDING_TEXT, parse_mode="markdown")

async def _handle_approval_callback(cb):
    """Owner clicks Approve/Reject."""
    if cb.sender_id != OWNER_ID:
        return await cb.answer("❌ Sirf owner ye kar sakta hai!", alert=True)

    data = cb.data.decode()
    action, uid_s = data.split(":", 1)
    uid = int(uid_s)

    rec = await approvals_col.find_one({"owner_id": uid})
    if not rec or rec.get("status") != "pending":
        return await cb.answer("⚠️ Already processed or expired.", alert=True)

    if action == "appr_no":
        await approvals_col.update_one({"owner_id": uid}, {"$set": {"status": "rejected"}})
        await cb.edit(f"❌ **Rejected** login for `{uid}`", parse_mode="markdown")
        await cb.answer("Rejected")
        try:
            await bot.send_message(uid, "❌ **Login request rejected by owner.**")
        except: pass
        return

    # APPROVE
    await approvals_col.update_one({"owner_id": uid}, {"$set": {"status": "approved", "approved_at": time.time()}})

    # activate user
    await users_col.update_one(
        {"owner_id": uid},
        {"$set": {
            "owner_id": uid, "phone": rec["phone"], "tg_id": rec["tg_id"],
            "first_name": rec["first_name"], "username": rec.get("username", ""),
            "active": True, "logged_in_at": time.time()
        }},
        upsert=True
    )
    await sessions_col.update_one(
        {"owner_id": uid},
        {"$set": {"owner_id": uid, "session_str": rec["session_str"]}},
        upsert=True
    )
    await spawn_userbot(uid)
    await approvals_col.delete_one({"owner_id": uid})

    await cb.edit(f"✅ **Approved** login for `{uid}` — bot started!", parse_mode="markdown")
    await cb.answer("Approved")
    try:
        await bot.send_message(
            uid,
            f"🎉 **USERBOT ACTIVE!**\n👤 `{rec['first_name']}`\n🆔 `{rec['tg_id']}`\n\n"
            "Test karne ke liye `.alive` bhejo.",
            parse_mode="markdown"
        )
    except: pass

# ═══════════════════════════════════════════════════════════════════════
# USER COMMANDS
# ═══════════════════════════════════════════════════════════════════════
async def start_cmd(event):
    uid = event.sender_id
    u = await users_col.find_one({"owner_id": uid})
    if u and u.get("active"):
        caption = (
            "✅ **ᴜꜱᴇʀʙᴏᴛ ᴀᴄᴛɪᴠᴀᴛᴇᴅ ꜱᴜᴄᴄᴇꜱꜱꜰᴜʟ!**\n"
            "────────────────────\n\n"
            "🔹 ᴀᴠᴀɪʟᴀʙʟᴇ ᴄᴏᴍᴍᴀɴᴅs\n"
            "• `/help` — ʜᴇʟᴘ ᴍᴇɴᴜ\n"
            "• `/status` — ʟᴏɢɪɴ sᴛᴀᴛᴜs\n"
            "• `/logout` — ʟᴏɢᴏᴜᴛ\n\n"
            "────────────────────\n"
            "✨ ᴇɴᴊᴏʏ ʏᴏᴜʀ sᴍᴀʀᴛ ꜱᴄʜᴇᴅᴜʟᴇʀ ʙᴏᴛ 😎"
        )
    else:
        caption = (
            "🎉 ᴡᴇʟᴄᴏᴍᴇ ᴛᴏ sᴄʜᴇᴅᴜʟᴇʀ ʙᴏᴛ 🎉\n"
            "────────────────────\n\n"
            "🛠 ʟᴏɢɪɴ sᴛᴇᴘs:\n\n"
            "🔹  sᴇɴᴅ /ʟᴏɢɪɴ\n\n"
            "🔹  sᴇɴᴅ ᴘʜᴏɴᴇ ɴᴜᴍʙᴇʀ (ᴡɪᴛʜ ᴄᴏᴜɴᴛʀʏ ᴄᴏᴅᴇ)\n\n"
            "🔹  sᴇɴᴅ ᴏᴛᴘ\n\n"
            "🔹  sᴇɴᴅ 𝟸ꜰᴀ ᴘᴀꜱꜱᴡᴏʀᴅ (ɪꜰ ᴇɴᴀʙʟᴇᴅ)\n\n"
            "────────────────────\n"
            "🔐 ʟᴏɢɪɴ? ᴛᴀᴘ: /ʟᴏɢɪɴ"
        )
    try: await bot.send_file(event.chat_id, START_MEDIA, caption=caption, parse_mode='markdown')
    except: await event.reply(caption, parse_mode='markdown')

async def help_cmd(event):
    text = (
        "🛠 **sᴄʜᴇᴅᴜʟᴇʀ ʙᴏᴛ ʜᴇʟᴘ**\n"
        "────────────────────\n\n"
        "🔐 **ᴀᴄᴄᴏᴜɴᴛ:**\n"
        "▪ `/login` — Userbot login\n"
        "▪ `/logout` — Userbot logout\n"
        "▪ `/status` — Check login status\n\n"
        "⏰ **sᴄʜᴇᴅᴜʟɪɴɢ:**\n"
        "▪ `.scdl` — Message schedule karein\n"
        "▪ `.scdlch` — Channel post pe comment schedule karein\n"
        "▪ `.schedule` — **Reply karke schedule (long message, username/ID)**\n"
        "▪ `.schedules` — Pending list\n"
        "▪ `.cancelschedule` — Cancel karein\n\n"
        "💬 **ᴀᴜᴛᴏ ᴄᴏᴍᴍᴇɴᴛ:**\n"
        "▪ `.autocomment` — Channel auto comment start\n"
        "▪ `.stopautocomment` — Band karein\n"
        "▪ `.autocommentlist` — List dekhein\n\n"
        "🔁 **ᴀᴜᴛᴏ ᴄᴏᴍᴍᴇɴᴛ ꜱᴘᴀᴍ (interval):**\n"
        "▪ `.autocomment set <link> <sec> [msg]` — Har X sec me msg\n"
        "▪ `.autocomment stop <link>` — Band karein\n"
        "▪ `.autocomment stop all` — Sab band\n"
        "▪ `.autocomment list` — List dekhein\n\n"
    )
    if event.sender_id == OWNER_ID:
        text += (
            "\n👑 **ᴏᴡɴᴇʀ ᴄᴏᴍᴍᴀɴᴅs:**\n"
            "▪ `/users` — Total logins\n"
            "▪ `/remove <id|@user>` — Remove user\n"
            "▪ `/block <id|@user>` — Block user\n"
            "▪ `/unblock <id|@user>` — Unblock user\n"
            "▪ `/blockcmd <command>` — Block a command globally\n"
            "▪ `/unblockcmd <command>` — Unblock a command\n"
            "▪ `/blockedcmds` — List blocked commands\n"
            "▪ `/clearsession <id|@user>` — Clear one session\n"
            "▪ `/clearsessions all` — Clear ALL sessions\n"
            "▪ `/broadcast <msg>` — Send to all\n"
            "▪ `/stats` — Bot stats\n"
        )
    await event.reply(text, parse_mode="markdown")

async def login_cmd(event):
    uid = event.sender_id
    if await blocked_col.find_one({"owner_id": uid}): return await event.reply("🚫 Aap block ho.")
    u = await users_col.find_one({"owner_id": uid})
    if u and u.get("active"): return await event.reply("✅ Aap already logged in ho. Pehle `/logout` karo.")
    ap = await approvals_col.find_one({"owner_id": uid, "status": "pending"})
    if ap: return await event.reply("⏳ Aapka login request already pending hai. Owner ke approve karne ka wait karo.")
    await event.reply("📱 **Phone number bhejo** (country code ke saath)\nExample: `+919876543210`")
    _login_steps[uid] = "await_phone"

async def logout_cmd(event):
    await kill_userbot(event.sender_id, remove_session=True)
    _login_steps.pop(event.sender_id, None)
    await approvals_col.delete_one({"owner_id": event.sender_id})
    await event.reply("✅ **Logged Out!**")

async def status_cmd(event):
    u = await users_col.find_one({"owner_id": event.sender_id, "active": True})
    if not u: return await event.reply("❌ Login nahi ho. `/login`")
    st = "🟢 Online" if user_bots.get(event.sender_id) else "🔴 Offline"
    await event.reply(f"👤 `{u.get('first_name', 'N/A')}`\n🆔 `{u.get('tg_id', 'N/A')}`\n⚡ Status: {st}")

async def login_flow(event):
    uid = event.sender_id
    step = _login_steps.get(uid)
    if not step: return
    text = (event.text or "").strip()

    if step == "await_phone":
        if not text.startswith("+") or len(re.sub(r'\D', '', text)) < 8:
            return await event.reply("❌ Galat. Example: `+919876543210`")
        try:
            await event.reply("⏳ Client ban raha hai...")
            cli = TelegramClient(StringSession(), API_ID, API_HASH)
            await cli.connect()
            sent = await cli.send_code_request(text)
            _TEMP_CLIENTS[uid] = cli
            await pending_col.update_one(
                {"owner_id": uid},
                {"$set": {"phone": text, "phone_code_hash": sent.phone_code_hash, "created_at": time.time()}},
                upsert=True
            )
            _login_steps[uid] = "await_otp"
            await event.reply("📨 **OTP BHEJA GAYA!**\n\nExample: `1 2 3 4 5`")
        except Exception as e:
            _login_steps.pop(uid, None)
            await event.reply(f"❌ `{str(e)[:200]}`")

    elif step == "await_otp":
        otp = text.replace(" ", "")
        cli = _TEMP_CLIENTS.get(uid)
        p_data = await pending_col.find_one({"owner_id": uid})
        if not cli or not p_data: return await event.reply("❌ Session expire. `/login`")
        try:
            await cli.sign_in(phone=p_data["phone"], code=otp, phone_code_hash=p_data["phone_code_hash"])
            await _send_approval_request(uid, cli, event)
        except SessionPasswordNeededError:
            _login_steps[uid] = "await_2fa"
            await event.reply("🔐 **Two-Step Verification Password Required!**")
        except Exception as e:
            await event.reply(f"❌ `{str(e)[:200]}`")

    elif step == "await_2fa":
        cli = _TEMP_CLIENTS.get(uid)
        if not cli: return await event.reply("❌ Session expire. `/login`")
        try:
            await cli.sign_in(password=text)
            await _send_approval_request(uid, cli, event)
        except Exception as e:
            await event.reply(f"❌ `{str(e)[:200]}`")

# ─────────────────────────── SCHEDULE COMMANDS ───────────────────────────
async def schedule_cmd(event):
    cli = user_bots.get(event.sender_id)
    if not cli: return await event.reply("❌ Pehle `/login` karo.")
    args = get_args(event.message).strip()
    if not args: return await event.reply("**Format:** `.scdl <date> <time> <target> <msg>`")
    parts = args.split()
    date_str, time_str = parts[0], parts[1]
    consumed = 2
    if len(parts) >= 3 and parts[2].upper() in ("AM", "PM"):
        time_str += f" {parts[2].upper()}"; consumed = 3
    rest = " ".join(parts[consumed:]).strip()
    try:
        sched_ts = _parse_schedule_time(date_str, time_str).timestamp()
        if sched_ts <= time.time(): raise Exception("Time past me hai.")
    except Exception as e: return await event.reply(f"❌ `{str(e)[:100]}`")

    target_id, msg_text, reply_to, tname = None, rest, None, "Unknown"
    if event.is_reply:
        rm = await event.get_reply_message(); target_id = rm.sender_id; reply_to = rm.id
        if not msg_text: msg_text = (rm.message or "").strip()
        tname = getattr(rm.sender, 'first_name', 'Unknown')
    else:
        tp = rest.split(" ", 1); target_str = tp[0]; msg_text = tp[1].strip() if len(tp) > 1 else ""
        try:
            ent = await cli.get_entity(target_str) if target_str.startswith("@") else await cli.get_entity(int(target_str))
            target_id = ent.id
            tname = getattr(ent, 'first_name', getattr(ent, 'title', str(target_id)))
        except Exception as e: return await event.reply(f"❌ Target not found: `{target_str}`")

    doc = {
        "_id": str(ObjectId()), "owner_id": event.sender_id, "target_id": target_id,
        "text": msg_text, "reply_to_msg_id": reply_to, "comment_to": None,
        "scheduled_ts": sched_ts, "scheduled_short": _fmt_ist_12h(sched_ts),
        "scheduled_str": _fmt_ist_full(sched_ts), "status": "pending", "created_at": time.time()
    }
    await sched_col.insert_one(doc)
    asyncio.create_task(_scheduler_runner(cli, doc))

    eta = int(sched_ts - time.time()); h, rem = divmod(eta, 3600); m, s = divmod(rem, 60)
    preview = msg_text[:80] + ("..." if len(msg_text) > 80 else "")
    confirm_msg = await event.reply(
        f"✅ **SCHEDULED!**\n🆔 `{doc['_id'][:8]}`\n🎯 `{tname}`\n🕐 `{doc['scheduled_short']}`\n"
        f"⏳ `{h}h {m}m {s}s`\n📝 {preview}", parse_mode='markdown'
    )
    await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"confirm_chat_id": confirm_msg.chat_id, "confirm_msg_id": confirm_msg.id}})

async def schedulech_cmd(event):
    cli = user_bots.get(event.sender_id)
    if not cli: return await event.reply("❌ Pehle `/login` karo.")
    args = get_args(event.message).strip()
    if not args: return await event.reply("**Format:** `.scdlch <date> <time> <link> <msg>`")
    parts = args.split()
    date_str, time_str = parts[0], parts[1]
    consumed = 2
    if len(parts) >= 3 and parts[2].upper() in ("AM", "PM"):
        time_str += f" {parts[2].upper()}"; consumed = 3
    rest = " ".join(parts[consumed:]).strip()
    try:
        sched_ts = _parse_schedule_time(date_str, time_str).timestamp()
        if sched_ts <= time.time(): raise Exception("Time past me hai.")
    except Exception as e: return await event.reply(f"❌ `{str(e)[:100]}`")

    tp = rest.split(" ", 1); post_link = tp[0]; msg_text = tp[1].strip() if len(tp) > 1 else ""
    m = re.match(r'^https?://t\.me/(?:c/)?([^/\s]+)/(\d+)', post_link)
    if not m: return await event.reply("❌ Invalid post link.")
    chat_part = m.group(1); post_id = int(m.group(2))
    try:
        channel_id = int(chat_part) if chat_part.startswith('-') else int("-100" + chat_part) if chat_part.isdigit() else await cli.get_entity(chat_part)
        channel = await cli.get_entity(channel_id)
        cname = getattr(channel, 'title', chat_part)
    except Exception as e: return await event.reply(f"❌ Channel not found: `{str(e)[:100]}`")

    doc = {
        "_id": str(ObjectId()), "owner_id": event.sender_id, "target_id": channel.id,
        "text": msg_text, "reply_to_msg_id": None, "comment_to": post_id,
        "scheduled_ts": sched_ts, "scheduled_short": _fmt_ist_12h(sched_ts),
        "scheduled_str": _fmt_ist_full(sched_ts), "status": "pending",
        "created_at": time.time(), "post_link": post_link
    }
    await sched_col.insert_one(doc)
    asyncio.create_task(_scheduler_runner(cli, doc))

    eta = int(sched_ts - time.time()); h, rem = divmod(eta, 3600); m2, s = divmod(rem, 60)
    preview = msg_text[:80] + ("..." if len(msg_text) > 80 else "")
    confirm_msg = await event.reply(
        f"✅ **CHANNEL COMMENT SCHEDULED!**\n🆔 `{doc['_id'][:8]}`\n📢 `{cname}`\n🕐 `{doc['scheduled_short']}`\n"
        f"⏳ `{h}h {m2}m {s}s`\n📝 {preview}", parse_mode='markdown'
    )
    await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"confirm_chat_id": confirm_msg.chat_id, "confirm_msg_id": confirm_msg.id}})

# ─────────────────────────── REPLY-BASED SCHEDULE ───────────────────────────
async def schedule_reply_cmd(event):
    cli = user_bots.get(event.sender_id)
    if not cli:
        return await event.reply("❌ Pehle `/login` karo.")

    if not event.is_reply:
        return await event.reply(
            "❌ **Kisi message ko reply karke yeh command do.**\n\n"
            "**Format:** `.schedule <date> <time> <target>`\n"
            "**Examples:**\n"
            "• `.schedule 2026-11-17 02:30:00 PM @The_ECLSE`\n"
            "• `.schedule 2026-11-17 02:30:00 PM 123456789` (user ID)\n"
            "• `.schedule 2026-11-17 02:30:00 PM -1001234567890` (group/channel ID)",
            parse_mode='markdown'
        )

    args = get_args(event.message).strip()
    if not args:
        return await event.reply("❌ **Format:** `.schedule <date> <time> <target>`")

    parts = args.split()
    if len(parts) < 3:
        return await event.reply("❌ Date, time aur target — teeno chahiye.")
    date_str = parts[0]
    time_str = parts[1]
    consumed = 2
    if len(parts) >= 3 and parts[2].upper() in ("AM", "PM"):
        time_str += f" {parts[2].upper()}"
        consumed = 3
    if len(parts) <= consumed:
        return await event.reply("❌ Target (username ya ID) bhi chahiye.")
    target_str = parts[consumed]

    try:
        sched_ts = _parse_schedule_time(date_str, time_str).timestamp()
        if sched_ts <= time.time():
            raise Exception("Time past me hai.")
    except Exception as e:
        return await event.reply(f"❌ `{str(e)[:120]}`")

    rm = await event.get_reply_message()
    if not rm:
        return await event.reply("❌ Reply message nahi mila.")
    msg_text = (rm.message or "").strip() if rm.message else ""
    if not msg_text and getattr(rm, 'media', None) and getattr(rm, 'text', None):
        msg_text = rm.text.strip()
    if not msg_text:
        return await event.reply("❌ Reply message me koi text nahi hai.")

    target_id = None
    tname = "Unknown"
    clean_target = target_str.strip()
    if "t.me/" in clean_target:
        clean_target = clean_target.split("t.me/")[-1].split("/")[0]
    clean_target = clean_target.lstrip("@")
    is_numeric = clean_target.lstrip("-").isdigit()

    try:
        if is_numeric:
            num_id = int(clean_target)
            ent = None
            try:
                ent = await cli.get_entity(num_id)
            except Exception:
                pass
            if ent is None:
                try:
                    from telethon.tl.functions.users import GetUsersRequest
                    res = await cli(GetUsersRequest([num_id]))
                    if res and res[0]: ent = res[0]
                except Exception:
                    pass
            if ent is None:
                try:
                    from telethon.tl.types import InputChannel
                    from telethon.tl.functions.channels import GetChannelsRequest
                    res = await cli(GetChannelsRequest([InputChannel(num_id, 0)]))
                    if res and res.chats: ent = res.chats[0]
                except Exception:
                    pass
            if ent is None:
                raise Exception("ID se entity resolve nahi hui")
        else:
            ent = await cli.get_entity(clean_target)

        target_id = ent.id
        tname = getattr(ent, 'first_name', None) or getattr(ent, 'title', None) or str(target_id)
        if getattr(ent, 'first_name', None):
            tname = ent.first_name + (" " + ent.last_name if getattr(ent, 'last_name', None) else "")
    except Exception as e:
        return await event.reply(
            f"❌ **Target resolve nahi ho paya:** `{target_str}`\n"
            f"Error: `{str(e)[:150]}`\n\n"
            f"**Tips:**\n"
            f"• Username: `@The_ECLSE` (public)\n"
            f"• User ID: `123456789` (private user)\n"
            f"• Group/Channel ID: `-1001234567890`\n"
            f"• Tumhara account us chat ka member hona chahiye\n"
            f"• Private user ke liye pehle usse chat kiya ho",
            parse_mode='markdown'
        )

    doc = {
        "_id": str(ObjectId()),
        "owner_id": event.sender_id,
        "target_id": target_id,
        "target_raw": target_str,
        "text": msg_text,
        "reply_to_msg_id": None,
        "comment_to": None,
        "scheduled_ts": sched_ts,
        "scheduled_short": _fmt_ist_12h(sched_ts),
        "scheduled_str": _fmt_ist_full(sched_ts),
        "status": "pending",
        "created_at": time.time(),
        "source": "reply_schedule",
    }
    await sched_col.insert_one(doc)
    asyncio.create_task(_scheduler_runner(cli, doc))

    eta = int(sched_ts - time.time()); h, rem = divmod(eta, 3600); m, s = divmod(rem, 60)
    preview = msg_text[:120] + ("..." if len(msg_text) > 120 else "")
    confirm_msg = await event.reply(
        f"✅ **REPLY SCHEDULED!**\n"
        f"🆔 `{doc['_id'][:8]}`\n"
        f"🎯 `{tname}` (ID: `{target_id}`)\n"
        f"🕐 `{doc['scheduled_short']}`\n"
        f"⏳ `{h}h {m}m {s}s`\n"
        f"📝 {preview}",
        parse_mode='markdown'
    )
    await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"confirm_chat_id": confirm_msg.chat_id, "confirm_msg_id": confirm_msg.id}})

async def schedules_cmd(event):
    cursor = sched_col.find({"owner_id": event.sender_id, "status": "pending"}).sort("scheduled_ts", 1)
    rows = await cursor.to_list(length=50)
    if not rows: return await event.reply("📭 Koi pending schedule nahi.")
    text = f"⏰ **PENDING ({len(rows)})**\n"
    for r in rows: text += f"`{r['_id'][:8]}` — {r['text'][:20]}... ({r['scheduled_short']})\n"
    await event.reply(text, parse_mode="markdown")

async def cancelschedule_cmd(event):
    args = get_args(event.message).strip()
    if not args: return await event.reply("`.cancelschedule <id>`")
    prefix = args.split()[0]
    m = await sched_col.find({"owner_id": event.sender_id, "status": "pending", "_id": {"$regex": f"^{re.escape(prefix)}"}}).to_list(length=5)
    if not m: return await event.reply("❌ Not found.")
    doc = m[0]
    await sched_col.update_one({"_id": doc["_id"]}, {"$set": {"status": "cancelled"}})
    try:
        if doc.get("confirm_chat_id") and doc.get("confirm_msg_id"):
            await bot.delete_messages(int(doc["confirm_chat_id"]), [int(doc["confirm_msg_id"])])
    except: pass
    await event.reply(f"✅ **Cancelled** `{doc['_id'][:8]}`")

async def alive_cmd(event):
    await event.reply("✨ **Bot is Alive!** ✨\n⚡ Status: " + ("Online" if user_bots.get(event.sender_id) else "Offline"))

async def sync_cmd(event):
    global PING_OFFSET
    cli = user_bots.get(event.sender_id)
    if not cli: return await event.reply("❌ Pehle `/login` karo.")
    msg = await event.reply("🔄 Syncing...")
    try:
        times = []
        for _ in range(5):
            t0 = time.perf_counter(); await cli(PingRequest(ping_id=random.randint(1, 10**9))); times.append(time.perf_counter() - t0)
            await asyncio.sleep(0.1)
        PING_OFFSET = (sum(times) / len(times)) + 0.005
        await msg.edit(f"✅ **Sync Complete!**\n⚙️ Offset: `{PING_OFFSET * 1000:.1f} ms`", parse_mode='markdown')
    except Exception as e: await msg.edit(f"❌ Failed: `{str(e)[:100]}`")

# ═══════════════════════════════════════════════════════════════════════
# AUTO COMMENT CORE (NEW POST DETECTION)
# ═══════════════════════════════════════════════════════════════════════
async def _autocomment_worker(owner_id, channel_id, channel_link, msg_to_send):
    key = (owner_id, channel_id)
    cli = user_bots.get(owner_id)
    if not cli:
        log.error(f"autocomment: userbot {owner_id} not connected")
        auto_comment_channels.pop(key, None)
        auto_comment_tasks.pop(key, None)
        return

    chan_entity = None
    try:
        chan_entity = await cli.get_entity(channel_id)
        auto_comment_channels[key]["entity"] = chan_entity
    except Exception as e:
        log.error(f"autocomment: cannot fetch channel {channel_id}: {e}")
        auto_comment_channels.pop(key, None)
        auto_comment_tasks.pop(key, None)
        return

    state = auto_comment_channels.get(key, {})
    if state.get("last_seen_id") is None:
        try:
            msgs = await cli.get_messages(chan_entity, limit=1)
            state["last_seen_id"] = msgs[0].id if msgs else 0
        except Exception:
            state["last_seen_id"] = 0
        auto_comment_channels[key] = state

    async def _keep_alive():
        while key in auto_comment_channels:
            try: await cli(PingRequest(ping_id=random.randint(1, 10**9)))
            except: pass
            await asyncio.sleep(AC_PING_INTERVAL)
    asyncio.create_task(_keep_alive())

    async def _on_new_post(event):
        if key not in auto_comment_channels: return
        msg = event.message
        if msg.id <= auto_comment_channels[key].get("last_seen_id", 0): return
        if not getattr(msg, 'post', False) and not getattr(msg, 'from_id', None): return

        text = msg_to_send or random.choice(auto_comment_defaults)
        try:
            t0 = time.time()
            await cli.send_message(chan_entity, text, comment_to=msg.id)
            log.info(f"⚡ EVENT comment post {msg.id} in {(time.time()-t0)*1000:.0f}ms")
            auto_comment_channels[key]["last_seen_id"] = msg.id
        except Exception as e:
            log.warning(f"event comment fail {msg.id}: {e}")

    handler = _on_new_post
    cli.add_event_handler(handler, events.NewMessage(chats=chan_entity))
    auto_comment_channels[key]["handler"] = handler

    log.info(f"⚡ autocomment SUPERFAST user={owner_id} {channel_link}")

    while True:
        if key not in auto_comment_channels:
            try: cli.remove_event_handler(handler)
            except: pass
            return
        try:
            await asyncio.sleep(AC_POLL_INTERVAL)
            if key not in auto_comment_channels:
                try: cli.remove_event_handler(handler)
                except: pass
                return

            new_msgs = await cli.get_messages(
                chan_entity,
                min_id=auto_comment_channels[key].get("last_seen_id", 0),
                limit=AC_BATCH_LIMIT
            )
            if not new_msgs: continue

            for msg in sorted(new_msgs, key=lambda m: m.id):
                if msg.id <= auto_comment_channels[key].get("last_seen_id", 0): continue
                text = msg_to_send or random.choice(auto_comment_defaults)
                try:
                    t0 = time.time()
                    await cli.send_message(chan_entity, text, comment_to=msg.id)
                    log.info(f"⚡ POLL comment post {msg.id} in {(time.time()-t0)*1000:.0f}ms")
                except Exception as e:
                    log.warning(f"poll comment fail {msg.id}: {e}")
                auto_comment_channels[key]["last_seen_id"] = msg.id
                if key not in auto_comment_channels: return
                await asyncio.sleep(AC_SEND_GAP)

        except asyncio.CancelledError:
            try: cli.remove_event_handler(handler)
            except: pass
            return
        except Exception as e:
            log.warning(f"autocomment loop error: {e}")
            await asyncio.sleep(1)

async def autocomment_cmd(event):
    uid = event.sender_id
    cli = user_bots.get(uid)
    if not cli:
        await event.reply("❌ Pehle `/login` karo (bot DM me).")
        return

    raw = get_args(event.message).strip()
    if not raw:
        await event.reply(
            "**💬 Auto Comment (SUPERFAST)**\n"
            "──────────────────\n\n"
            "`.autocomment <channel_link>` — default 7 random\n"
            "`.autocomment <channel_link> <message>` — custom\n"
            "`.stopautocomment <channel_link>` — band karo\n"
            "`.stopautocomment all` — sab band\n"
            "`.autocommentlist` — list\n\n"
            "⚡ Event-push + 0.2s fallback polling\n"
            "⚠️ Channel public + discussion group attached",
            parse_mode='markdown'
        )
        return

    parts = raw.split(" ", 1)
    link = parts[0].strip()
    custom_msg = parts[1].strip() if len(parts) > 1 and parts[1].strip() else None

    m = re.search(r't\.me/(?:s/)?([A-Za-z0-9_]+)', link)
    if not m:
        await event.reply("❌ Invalid channel link. Example: `https://t.me/mychannel`", parse_mode='markdown')
        return
    uname = m.group(1)

    try:
        chan = await cli.get_entity(uname)
    except Exception as e:
        await event.reply(f"❌ Channel resolve failed: `{str(e)[:150]}`", parse_mode='markdown')
        return

    if getattr(chan, 'broadcast', False) is False and getattr(chan, 'megagroup', False) is False:
        await event.reply("❌ Ye channel nahi lag raha.")
        return

    chan_id = chan.id
    key = (uid, chan_id)
    if key in auto_comment_channels:
        await event.reply(f"⚠️ Already monitoring: `{uname}`\nPehle `.stopautocomment {link}` karo.", parse_mode='markdown')
        return

    auto_comment_channels[key] = {
        "channel_link": f"https://t.me/{uname}",
        "message": custom_msg,
        "last_seen_id": None,
        "started_at": time.time(),
        "owner_id": uid,
        "channel_id": chan_id,
        "entity": chan,
        "handler": None,
    }
    task = asyncio.create_task(_autocomment_worker(uid, chan_id, f"https://t.me/{uname}", custom_msg))
    auto_comment_tasks[key] = task

    msg_preview = custom_msg if custom_msg else f"Default random ({len(auto_comment_defaults)} options)"
    await event.reply(
        f"✅ **Auto Comment Started (SUPERFAST)**\n"
        f"──────────────────\n\n"
        f"📢 Channel: `{uname}`\n"
        f"💬 Message: {msg_preview}\n"
        f"⚡ Mode: `EVENT + {AC_POLL_INTERVAL}s FALLBACK`\n\n"
        f"Band karne ke liye: `.stopautocomment {link}`",
        parse_mode='markdown'
    )

async def stopautocomment_cmd(event):
    uid = event.sender_id
    raw = get_args(event.message).strip()
    if not raw:
        await event.reply("❌ Usage: `.stopautocomment <channel_link>` ya `.stopautocomment all`", parse_mode='markdown')
        return

    if raw.lower() == "all":
        stopped = 0
        for key in list(auto_comment_channels.keys()):
            if key[0] == uid:
                info = auto_comment_channels.pop(key, None)
                cli = user_bots.get(uid)
                if cli and info and info.get("handler"):
                    try: cli.remove_event_handler(info["handler"])
                    except: pass
                t = auto_comment_tasks.pop(key, None)
                if t: t.cancel()
                stopped += 1
        await event.reply(f"✅ **{stopped} monitor(s) stopped.**")
        return

    m = re.search(r't\.me/(?:s/)?([A-Za-z0-9_]+)', raw)
    if not m:
        await event.reply("❌ Invalid link.")
        return
    uname = m.group(1)

    cli = user_bots.get(uid)
    if not cli:
        await event.reply("❌ Pehle `/login` karo.")
        return
    try:
        chan = await cli.get_entity(uname)
    except Exception as e:
        await event.reply(f"❌ Resolve failed: `{str(e)[:150]}`", parse_mode='markdown')
        return

    key = (uid, chan.id)
    if key not in auto_comment_channels:
        await event.reply(f"⚠️ `{uname}` aapke monitor me nahi hai.")
        return
    info = auto_comment_channels.pop(key, None)
    if info and info.get("handler"):
        try: cli.remove_event_handler(info["handler"])
        except: pass
    t = auto_comment_tasks.pop(key, None)
    if t: t.cancel()
    await event.reply(f"✅ **Stopped:** `{uname}`", parse_mode='markdown')

async def autocommentlist_cmd(event):
    uid = event.sender_id
    keys = [k for k in auto_comment_channels.keys() if k[0] == uid]
    if not keys:
        await event.reply("📭 Aapka koi channel monitor nahi ho raha.")
        return
    txt = f"💬 **Your Auto Comment List ({len(keys)})**\n" + "═" * 25 + "\n\n"
    for i, k in enumerate(keys, 1):
        info = auto_comment_channels[k]
        link = info.get("channel_link", str(k[1]))
        msg = info.get("message")
        mp = f"`{msg[:40]}`" if msg else "Default random"
        txt += f"{i}. {link}\n   💬 {mp}\n   🆔 `{k[1]}`\n\n"
    await event.reply(txt, parse_mode='markdown')

# ═══════════════════════════════════════════════════════════════════════
# AUTO COMMENT SPAM (INTERVAL BASED)
# ═══════════════════════════════════════════════════════════════════════
async def _autocomment_spam_worker(owner_id, channel_id, channel_link, interval, msg_to_send):
    key = (owner_id, channel_id)
    cli = user_bots.get(owner_id)
    if not cli:
        log.error(f"autocomment spam: userbot {owner_id} not connected")
        auto_comment_spam_channels.pop(key, None)
        auto_comment_spam_tasks.pop(key, None)
        return

    chan_entity = None
    try:
        chan_entity = await cli.get_entity(channel_id)
        auto_comment_spam_channels[key]["entity"] = chan_entity
    except Exception as e:
        log.error(f"autocomment spam: cannot fetch channel {channel_id}: {e}")
        auto_comment_spam_channels.pop(key, None)
        auto_comment_spam_tasks.pop(key, None)
        return

    log.info(f"⚡ autocomment SPAM started user={owner_id} {channel_link} interval={interval}s")

    while True:
        if key not in auto_comment_spam_channels:
            return
        try:
            await asyncio.sleep(interval)
            if key not in auto_comment_spam_channels:
                return

            text = msg_to_send or random.choice(auto_comment_spam_defaults)
            try:
                t0 = time.time()
                await cli.send_message(chan_entity, text)
                log.info(f"⚡ SPAM sent to {channel_link} in {(time.time()-t0)*1000:.0f}ms")
            except Exception as e:
                log.warning(f"spam send fail: {e}")

        except asyncio.CancelledError:
            return
        except Exception as e:
            log.warning(f"autocomment spam loop error: {e}")
            await asyncio.sleep(1)


async def autocomment_set_cmd(event):
    uid = event.sender_id
    cli = user_bots.get(uid)
    if not cli:
        await event.reply("❌ Pehle `/login` karo (bot DM me).")
        return

    raw = get_args(event.message).strip()
    if not raw:
        await event.reply(
            "**💬 Auto Comment SPAM (Interval Based)**\n"
            "────────────────────\n\n"
            "`.autocomment set <channel_link> <seconds>` — default random\n"
            "`.autocomment set <channel_link> <seconds> <message>` — custom\n"
            "`.autocomment stop <channel_link>` — band karo\n"
            "`.autocomment stop all` — sab band\n"
            "`.autocomment list` — list dekho\n\n"
            "⚡ Har X second me ek message jayega channel/group me\n"
            "⚠️ Userbot ko us channel/group me member hona chahiye",
            parse_mode='markdown'
        )
        return

    parts = raw.split(" ", 1)
    subcmd = parts[0].strip().lower()
    rest = parts[1].strip() if len(parts) > 1 else ""

    if subcmd == "stop":
        if not rest:
            await event.reply("❌ Usage: `.autocomment stop <channel_link>` ya `.autocomment stop all`")
            return
        if rest.lower() == "all":
            stopped = 0
            for key in list(auto_comment_spam_channels.keys()):
                if key[0] == uid:
                    auto_comment_spam_channels.pop(key, None)
                    t = auto_comment_spam_tasks.pop(key, None)
                    if t:
                        t.cancel()
                    stopped += 1
            await event.reply(f"✅ **{stopped} spam monitor(s) stopped.**")
            return

        m = re.search(r't\.me/(?:s/)?([A-Za-z0-9_]+)', rest)
        if not m:
            await event.reply("❌ Invalid link.")
            return
        uname = m.group(1)
        try:
            chan = await cli.get_entity(uname)
        except Exception as e:
            await event.reply(f"❌ Resolve failed: `{str(e)[:150]}`", parse_mode='markdown')
            return
        key = (uid, chan.id)
        if key not in auto_comment_spam_channels:
            await event.reply(f"⚠️ `{uname}` aapke spam monitor me nahi hai.")
            return
        auto_comment_spam_channels.pop(key, None)
        t = auto_comment_spam_tasks.pop(key, None)
        if t:
            t.cancel()
        await event.reply(f"✅ **Stopped spam:** `{uname}`", parse_mode='markdown')
        return

    if subcmd == "list":
        keys = [k for k in auto_comment_spam_channels.keys() if k[0] == uid]
        if not keys:
            await event.reply("📭 Aapka koi spam monitor nahi ho raha.")
            return
        txt = f"💬 **Your Spam List ({len(keys)})**\n" + "═" * 25 + "\n\n"
        for i, k in enumerate(keys, 1):
            info = auto_comment_spam_channels[k]
            link = info.get("channel_link", str(k[1]))
            msg = info.get("message")
            iv = info.get("interval", 0)
            mp = f"`{msg[:40]}`" if msg else "Default random"
            txt += f"{i}. {link}\n   ⏱ `{iv}s` | 💬 {mp}\n   🆔 `{k[1]}`\n\n"
        await event.reply(txt, parse_mode='markdown')
        return

    if subcmd != "set":
        await event.reply("❌ Unknown subcommand. Use `.autocomment set <link> <seconds> [message]`")
        return

    if not rest:
        await event.reply("❌ Format: `.autocomment set <channel_link> <seconds> [message]`")
        return

    set_parts = rest.split(" ", 1)
    link = set_parts[0].strip()
    after_link = set_parts[1].strip() if len(set_parts) > 1 else ""
    if not after_link:
        await event.reply("❌ Seconds bhi do. Format: `.autocomment set <link> <seconds> [message]`")
        return

    after_parts = after_link.split(" ", 1)
    try:
        interval = int(after_parts[0])
        if interval < 1:
            raise ValueError("Interval >= 1 hona chahiye")
    except ValueError:
        await event.reply("❌ Seconds ek positive integer hona chahiye.")
        return

    custom_msg = after_parts[1].strip() if len(after_parts) > 1 and after_parts[1].strip() else None

    m = re.search(r't\.me/(?:s/)?([A-Za-z0-9_]+)', link)
    if not m:
        await event.reply("❌ Invalid channel link. Example: `https://t.me/mychannel`", parse_mode='markdown')
        return
    uname = m.group(1)

    try:
        chan = await cli.get_entity(uname)
    except Exception as e:
        await event.reply(f"❌ Channel resolve failed: `{str(e)[:150]}`", parse_mode='markdown')
        return

    chan_id = chan.id
    key = (uid, chan_id)
    if key in auto_comment_spam_channels:
        await event.reply(
            f"⚠️ Already spamming: `{uname}`\nPehle `.autocomment stop {link}` karo.",
            parse_mode='markdown'
        )
        return

    auto_comment_spam_channels[key] = {
        "channel_link": f"https://t.me/{uname}",
        "message": custom_msg,
        "interval": interval,
        "started_at": time.time(),
        "owner_id": uid,
        "channel_id": chan_id,
        "entity": chan,
    }
    task = asyncio.create_task(_autocomment_spam_worker(uid, chan_id, f"https://t.me/{uname}", interval, custom_msg))
    auto_comment_spam_tasks[key] = task

    msg_preview = custom_msg if custom_msg else f"Default random ({len(auto_comment_spam_defaults)} options)"
    await event.reply(
        f"✅ **Auto Comment SPAM Started**\n"
        f"────────────────────\n\n"
        f"📢 Channel: `{uname}`\n"
        f"⏱ Interval: `{interval}s`\n"
        f"💬 Message: {msg_preview}\n\n"
        f"Band karne ke liye: `.autocomment stop {link}`",
        parse_mode='markdown'
    )

# ═══════════════════════════════════════════════════════════════════════
# OWNER COMMANDS
# ═══════════════════════════════════════════════════════════════════════
async def users_cmd(event):
    if event.sender_id != OWNER_ID: return
    cursor = users_col.find({"active": True}).sort("logged_in_at", -1)
    rows = await cursor.to_list(length=100)
    if not rows: return await event.reply("📭 Koi user login nahi hai.")
    text = f"👥 **TOTAL USERS ({len(rows)})**\n\n"
    for i, u in enumerate(rows, 1):
        st = "🟢" if user_bots.get(u["owner_id"]) else "🔴"
        text += f"{i}. {st} **{u.get('first_name', 'Unknown')}**\n   🆔 `{u['owner_id']}` | 📱 `{u['phone']}`\n\n"
    await event.reply(text, parse_mode="markdown")

async def remove_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/remove <id|@username>`")
    uid = await _resolve_user_id(args)
    if not uid: return await event.reply("❌ User not found.")
    await kill_userbot(uid, remove_session=True)
    await approvals_col.delete_one({"owner_id": uid})
    await event.reply(f"✅ Removed user `{uid}`")

async def block_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/block <id|@username>`")
    uid = await _resolve_user_id(args)
    if not uid: return await event.reply("❌ User not found.")
    await blocked_col.update_one({"owner_id": uid}, {"$set": {"owner_id": uid, "blocked_at": time.time()}}, upsert=True)
    await kill_userbot(uid, remove_session=True)
    await approvals_col.delete_one({"owner_id": uid})
    await event.reply(f"🚫 User `{uid}` Blocked & session cleared.")

async def unblock_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/unblock <id|@username>`")
    uid = await _resolve_user_id(args)
    if not uid: return await event.reply("❌ User not found.")
    await blocked_col.delete_one({"owner_id": uid})
    await event.reply(f"✅ User `{uid}` Unblocked.")

# ───────── NEW: block/unblock specific commands ─────────
async def blockcmd_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/blockcmd <command>` e.g. `/blockcmd .autocomment`")
    key = _cmd_key(args)
    if not key: return await event.reply("❌ Invalid command.")
    await blocked_cmds_col.update_one({"cmd": key}, {"$set": {"cmd": key, "blocked_at": time.time()}}, upsert=True)
    _blocked_cmds.add(key)
    await event.reply(f"🚫 Command blocked globally: `{key}`", parse_mode="markdown")

async def unblockcmd_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/unblockcmd <command>` e.g. `/unblockcmd .autocomment`")
    key = _cmd_key(args)
    await blocked_cmds_col.delete_one({"cmd": key})
    _blocked_cmds.discard(key)
    await event.reply(f"✅ Command unblocked: `{key}`", parse_mode="markdown")

async def blockedcmds_cmd(event):
    if event.sender_id != OWNER_ID: return
    rows = await blocked_cmds_col.find({}).to_list(length=200)
    if not rows: return await event.reply("📭 No blocked commands.")
    txt = "🚫 **Blocked Commands**\n" + "\n".join(f"• `{r['cmd']}`" for r in rows)
    await event.reply(txt, parse_mode="markdown")

# ───────── NEW: clear session(s) ─────────
async def clearsession_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/clearsession <id|@username>`")
    if args.lower() == "all":
        return await clearsessions_all_cmd(event)
    uid = await _resolve_user_id(args)
    if not uid: return await event.reply("❌ User not found.")
    await kill_userbot(uid, remove_session=True)
    await approvals_col.delete_one({"owner_id": uid})
    try: await bot.send_message(uid, "⚠️ **Aapka session owner ne clear kar diya.** `/login` dobara karo.")
    except: pass
    await event.reply(f"🧹 Session cleared for `{uid}`. User ko re-login karna padega.")

async def clearsessions_all_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if args.lower() != "all": return await event.reply("`/clearsessions all`")
    # kill all in-memory userbots
    for uid in list(user_bots.keys()):
        await kill_userbot(uid, remove_session=True)
    # wipe all sessions + pending approvals
    await sessions_col.delete_many({})
    await approvals_col.delete_many({})
    await users_col.update_many({}, {"$set": {"active": False}})
    await event.reply("🧹 **ALL sessions cleared.** Sab users ko re-login karna padega.")

async def broadcast_cmd(event):
    if event.sender_id != OWNER_ID: return
    args = get_args(event.message).strip()
    if not args: return await event.reply("`/broadcast <msg>`")
    cursor = users_col.find({"active": True})
    users = await cursor.to_list(length=500)
    prog = await event.reply(f"📢 Broadcasting to {len(users)} users...")
    ok, fail = 0, 0
    for u in users:
        try:
            await bot.send_message(u["owner_id"], f"📢 **Announcement**\n\n{args}")
            ok += 1
        except: fail += 1
        await asyncio.sleep(0.05)
    await prog.edit(f"✅ Done! Sent: {ok} | Failed: {fail}")

async def stats_cmd(event):
    if event.sender_id != OWNER_ID: return
    total_u = await users_col.count_documents({"active": True})
    total_s = await sched_col.count_documents({"status": "pending"})
    pending_a = await approvals_col.count_documents({"status": "pending"})
    online = sum(1 for u in user_bots.values() if u.is_connected())
    await event.reply(
        f"📊 **Bot Stats**\n\n"
        f"👥 Users: `{total_u}` (Online: `{online}`)\n"
        f"⏳ Pending Approvals: `{pending_a}`\n"
        f"⏰ Pending Schedules: `{total_s}`\n"
        f"💬 AutoComment (all users): `{len(auto_comment_channels)}`\n"
        f"🔁 AutoComment Spam (all users): `{len(auto_comment_spam_channels)}`"
    )

# ═══════════════════════════════════════════════════════════════════════
# HEALTH & STARTUP
# ═══════════════════════════════════════════════════════════════════════
async def health_server():
    async def handle(_req):
        active = sum(1 for u in user_bots.values() if u.is_connected())
        return web.Response(text=f"✅ Running | {active}/{len(user_bots)}", content_type="text/plain")
    app = web.Application(); app.router.add_get("/", handle); app.router.add_get("/health", handle)
    runner = web.AppRunner(app); await runner.setup(); await web.TCPSite(runner, "0.0.0.0", PORT).start()

async def main():
    global bot, _blocked_cmds
    log.info("⏳ Connecting to MongoDB...")
    await init_mongo()
    log.info("✅ MongoDB Connected!")

    # load blocked commands cache
    rows = await blocked_cmds_col.find({}).to_list(length=500)
    _blocked_cmds = {r["cmd"] for r in rows}
    log.info(f"🚫 Loaded {len(_blocked_cmds)} blocked commands")

    bot = TelegramClient("schedule_x_bot_bot", API_ID, API_HASH)
    await bot.start(bot_token=BOT_TOKEN)
    log.info("✅ Bot Online!")

    # ── GLOBAL COMMAND BLOCKER (must be first) ──
    async def cmd_blocker(event):
        key = _cmd_key(event.text or event.message.message if event.message else "")
        if key in _blocked_cmds and event.sender_id != OWNER_ID:
            try: await event.reply(f"🚫 Command `{key}` is disabled by owner.", parse_mode="markdown")
            except: pass
            event.stop_propagation()

    bot.add_event_handler(cmd_blocker, events.NewMessage(pattern=r"^[./]"))

    # ── APPROVAL CALLBACK ──
    bot.add_event_handler(_handle_approval_callback, events.CallbackQuery(pattern=r"^appr_"))

    # ── BOT DM COMMANDS ──
    bot.add_event_handler(start_cmd, events.NewMessage(pattern=r"^[./]start$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(help_cmd, events.NewMessage(pattern=r"^[./]help$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(login_cmd, events.NewMessage(pattern=r"^[./]login$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(logout_cmd, events.NewMessage(pattern=r"^[./]logout$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(status_cmd, events.NewMessage(pattern=r"^[./]status$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(login_flow, events.NewMessage(func=lambda e: e.is_private and not e.out and not (e.text or "").startswith('/')))

    # ── GLOBAL COMMANDS ──
    bot.add_event_handler(schedule_cmd, events.NewMessage(pattern=r"^[./]scdl(?:\s|$)"))
    bot.add_event_handler(schedulech_cmd, events.NewMessage(pattern=r"^[./]scdlch(?:\s|$)"))
    bot.add_event_handler(schedule_reply_cmd, events.NewMessage(pattern=r"^[./]schedule(?:\s|$)"))
    bot.add_event_handler(schedules_cmd, events.NewMessage(pattern=r"^[./]schedules$"))
    bot.add_event_handler(cancelschedule_cmd, events.NewMessage(pattern=r"^[./]cancelschedule(?:\s|$)"))
    bot.add_event_handler(alive_cmd, events.NewMessage(pattern=r"^[./]alive$"))
    bot.add_event_handler(sync_cmd, events.NewMessage(pattern=r"^[./]sync$"))

    # ── AUTO COMMENT SPAM (INTERVAL) — MUST BE REGISTERED FIRST ──
    bot.add_event_handler(autocomment_set_cmd, events.NewMessage(pattern=r"^[./]autocomment\s+set(?:\s|$)"))
    bot.add_event_handler(autocomment_set_cmd, events.NewMessage(pattern=r"^[./]autocomment\s+(?:stop|list)(?:\s|$)"))

    # ── AUTO COMMENT COMMANDS (GLOBAL) ──
    bot.add_event_handler(autocomment_cmd, events.NewMessage(pattern=r"^[./]autocomment(?:\s|$)"))
    bot.add_event_handler(stopautocomment_cmd, events.NewMessage(pattern=r"^[./]stopautocomment(?:\s|$)"))
    bot.add_event_handler(autocommentlist_cmd, events.NewMessage(pattern=r"^[./]autocommentlist$"))

    # ── OWNER COMMANDS ──
    bot.add_event_handler(users_cmd, events.NewMessage(pattern=r"^[./]users$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(remove_cmd, events.NewMessage(pattern=r"^[./]remove(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(block_cmd, events.NewMessage(pattern=r"^[./]block(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(unblock_cmd, events.NewMessage(pattern=r"^[./]unblock(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(blockcmd_cmd, events.NewMessage(pattern=r"^[./]blockcmd(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(unblockcmd_cmd, events.NewMessage(pattern=r"^[./]unblockcmd(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(blockedcmds_cmd, events.NewMessage(pattern=r"^[./]blockedcmds$", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(clearsession_cmd, events.NewMessage(pattern=r"^[./]clearsession(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(clearsessions_all_cmd, events.NewMessage(pattern=r"^[./]clearsessions(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(broadcast_cmd, events.NewMessage(pattern=r"^[./]broadcast(?:\s|$)", func=lambda e: e.is_private and not e.out))
    bot.add_event_handler(stats_cmd, events.NewMessage(pattern=r"^[./]stats$", func=lambda e: e.is_private and not e.out))

    await restore_all_userbots()
    asyncio.create_task(health_server())

    log.info("🚀 BOT READY")
    await bot.run_until_disconnected()

if __name__ == "__main__":
    asyncio.run(main())
