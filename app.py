import hashlib
import os
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from pydantic import BaseModel
from pymongo import MongoClient
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update, WebAppInfo
from telegram.ext import (
    Application,
    ChatJoinRequestHandler,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
)

# ==========================================
# ALL SECRETS COME FROM RENDER ENV VARIABLES
# ==========================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHANNEL_ID = int(os.getenv("CHANNEL_ID", "0"))
ADMIN_IDS = {
    int(uid.strip())
    for uid in os.getenv("ADMIN_IDS", "").split(",")
    if uid.strip().lstrip("-").isdigit()
}
META_PIXEL_ID = os.getenv("META_PIXEL_ID", "").strip()
META_CAPI_ACCESS_TOKEN = os.getenv("META_CAPI_ACCESS_TOKEN", "").strip()
META_TEST_EVENT_CODE = os.getenv("META_TEST_EVENT_CODE", "").strip()
MONGO_URI = os.getenv("MONGO_URI", "").strip()
WEBHOOK_URL = os.getenv("WEBHOOK_URL", "").strip()
MINI_APP_URL = os.getenv("MINI_APP_URL", "").strip()

IST = timezone(timedelta(hours=5, minutes=30))
BASE_DIR = Path(__file__).resolve().parent
MINIAPP_FILE = BASE_DIR / "miniapp.html"

mongo_client = (
    MongoClient(
        MONGO_URI,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        socketTimeoutMS=10000,
        retryWrites=True,
    )
    if MONGO_URI
    else None
)
db = mongo_client["karan_thakur_vip"] if mongo_client is not None else None
clicks_col = db["clicks"] if db is not None else None
events_col = db["events"] if db is not None else None
settings_col = db["settings"] if db is not None else None

ptb_app: Application | None = None

NO_CACHE_HEADERS = {
    "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0, s-maxage=0",
    "Pragma": "no-cache",
    "Expires": "0",
    "Surrogate-Control": "no-store",
}


def resolve_miniapp_url() -> str:
    if MINI_APP_URL:
        return MINI_APP_URL
    if WEBHOOK_URL:
        return f"{WEBHOOK_URL.rstrip('/')}/miniapp"
    return ""


def get_auto_approve() -> bool:
    if settings_col is None:
        return False
    try:
        doc = settings_col.find_one({"_id": "bot_config"})
        return bool(doc.get("auto_approve", False)) if doc else False
    except Exception:
        return False


def set_auto_approve(enabled: bool) -> bool:
    val = bool(enabled)
    if settings_col is not None:
        try:
            settings_col.update_one(
                {"_id": "bot_config"},
                {"$set": {"auto_approve": val, "updated_at": datetime.now(timezone.utc)}},
                upsert=True,
            )
        except Exception:
            pass
    return val


def sha256_norm(val: str | None) -> str | None:
    if not val:
        return None
    clean = val.strip().lower()
    if not clean:
        return None
    return hashlib.sha256(clean.encode("utf-8")).hexdigest()


async def send_meta_subscribe_capi(
    doc: dict,
    tg_user_id: int | None = None,
    username: str | None = None,
):
    """Fires Meta CAPI Subscribe after join is already marked joined=True in DB."""
    if clicks_col is None:
        return {"ok": False, "reason": "db_not_configured"}

    if doc.get("capi_sent"):
        return {"ok": True, "reason": "already_sent"}

    if not META_PIXEL_ID or not META_CAPI_ACCESS_TOKEN:
        clicks_col.update_one(
            {"_id": doc["_id"]},
            {
                "$set": {
                    "capi_sent": False,
                    "capi_status": "missing_meta_env",
                    "updated_at": datetime.now(timezone.utc),
                }
            },
        )
        return {"ok": False, "reason": "missing_meta_env"}

    event_id = doc.get("event_id") or f"sub_{doc.get('click_id', uuid.uuid4().hex)}"
    user_data: dict = {
        "client_ip_address": doc.get("ip_address") or "",
        "client_user_agent": doc.get("user_agent") or "",
    }
    if doc.get("fbc"):
        user_data["fbc"] = doc["fbc"]
    if doc.get("fbp"):
        user_data["fbp"] = doc["fbp"]
    if tg_user_id:
        hashed_uid = sha256_norm(str(tg_user_id))
        if hashed_uid:
            user_data["external_id"] = [hashed_uid]
    if username:
        hashed_un = sha256_norm(username)
        if hashed_un:
            user_data["fn"] = [hashed_un]

    payload: dict = {
        "data": [
            {
                "event_name": "Subscribe",
                "event_time": int(time.time()),
                "event_id": event_id,
                "action_source": "website",
                "event_source_url": doc.get("source_url") or "https://www.vkaddagency.online/kt",
                "user_data": user_data,
                "custom_data": {
                    "currency": "INR",
                    "value": 0,
                    "click_id": doc.get("click_id", ""),
                    "channel_id": str(CHANNEL_ID),
                },
            }
        ]
    }
    if META_TEST_EVENT_CODE:
        payload["test_event_code"] = META_TEST_EVENT_CODE

    url = f"https://graph.facebook.com/v21.0/{META_PIXEL_ID}/events"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, params={"access_token": META_CAPI_ACCESS_TOKEN}, json=payload)
            data = resp.json()
        success = resp.status_code == 200 and data.get("events_received", 0) >= 1
    except Exception as exc:
        success = False
        data = {"error": str(exc)}

    now = datetime.now(timezone.utc)
    clicks_col.update_one(
        {"_id": doc["_id"]},
        {
            "$set": {
                "capi_sent": success,
                "capi_status": "sent" if success else "failed",
                "capi_response": data,
                "updated_at": now,
            }
        },
    )

    if events_col is not None:
        try:
            events_col.insert_one(
                {
                    "type": "meta_capi_subscribe",
                    "click_id": doc.get("click_id"),
                    "tg_user_id": tg_user_id,
                    "success": success,
                    "response": data,
                    "created_at": now,
                }
            )
        except Exception:
            pass

    return {"ok": success, "response": data}


def miniapp_keyboard() -> InlineKeyboardMarkup | None:
    app_url = resolve_miniapp_url()
    if not app_url:
        return None
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("📊 Open VIP Analytics Mini App", web_app=WebAppInfo(url=app_url))]]
    )


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message:
        return

    if ADMIN_IDS and user.id in ADMIN_IDS:
        kb = miniapp_keyboard()
        if kb:
            await update.message.reply_text(
                "⚡ *Karan Thakur VIP Control Center*\nTap below to open your Mini App & Auto-Approve switch.",
                parse_mode="Markdown",
                reply_markup=kb,
            )
            return

    click_id = context.args[0].strip() if context.args else f"bot_{user.id}_{int(time.time())}"
    now = datetime.now(timezone.utc)

    invite_link = ""
    if CHANNEL_ID:
        try:
            invite = await context.bot.create_chat_invite_link(
                chat_id=CHANNEL_ID,
                name=f"trk:{click_id}"[:32],
                member_limit=1,
            )
            invite_link = invite.invite_link
        except Exception:
            invite_link = ""

    if clicks_col is not None:
        clicks_col.update_one(
            {"click_id": click_id},
            {
                "$setOnInsert": {
                    "click_id": click_id,
                    "event_id": f"sub_{click_id}",
                    "created_at": now,
                    "joined": False,
                    "capi_sent": False,
                },
                "$set": {
                    "bot_started": True,
                    "bot_started_at": now,
                    "tg_user_id": user.id,
                    "tg_username": user.username or "",
                    "tg_first_name": user.first_name or "",
                    "invite_link": invite_link,
                    "updated_at": now,
                },
            },
            upsert=True,
        )

    if invite_link:
        btn = InlineKeyboardMarkup([[InlineKeyboardButton("🚀 Join VIP Channel", url=invite_link)]])
        await update.message.reply_text(
            f"Welcome *{user.first_name or 'Member'}*!\n\nTap below to join the VIP channel.",
            parse_mode="Markdown",
            reply_markup=btn,
        )
    else:
        await update.message.reply_text("VIP Bot active.")


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message:
        return

    if ADMIN_IDS and user.id not in ADMIN_IDS:
        await update.message.reply_text("Unauthorized.")
        return

    kb = miniapp_keyboard()
    if not kb:
        await update.message.reply_text("Set WEBHOOK_URL or MINI_APP_URL in Render environment variables.")
        return

    await update.message.reply_text(
        "📊 *Live Funnel & Auto-Approve Mini App*",
        parse_mode="Markdown",
        reply_markup=kb,
    )


async def cmd_autoapprove(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    if not user or not update.message:
        return

    if ADMIN_IDS and user.id not in ADMIN_IDS:
        await update.message.reply_text("Unauthorized.")
        return

    arg = (context.args[0].strip().lower() if context.args else "")
    if arg in ("on", "true", "1", "enable"):
        state = set_auto_approve(True)
    elif arg in ("off", "false", "0", "disable"):
        state = set_auto_approve(False)
    else:
        state = set_auto_approve(not get_auto_approve())

    kb = miniapp_keyboard()
    status_txt = "ON (Auto-Approving Requests)" if state else "OFF (Manual Approval)"
    await update.message.reply_text(
        f"⚙️ Join Request Auto-Approve is now *{status_txt}*.",
        parse_mode="Markdown",
        reply_markup=kb,
    )


async def record_real_join(
    context: ContextTypes.DEFAULT_TYPE,
    tg_user,
    invite_url: str | None = None,
    prefix: str = "join",
):
    if clicks_col is None:
        return

    now = datetime.now(timezone.utc)
    user_id = tg_user.id if tg_user else None
    username = (tg_user.username or "") if tg_user else ""
    first_name = (tg_user.first_name or "") if tg_user else ""

    existing_sent = (
        clicks_col.find_one({"tg_user_id": user_id, "joined": True, "capi_sent": True})
        if user_id
        else None
    )
    if existing_sent:
        clicks_col.update_one(
            {"_id": existing_sent["_id"]},
            {"$set": {"joined": True, "joined_at": existing_sent.get("joined_at") or now, "updated_at": now}},
        )
        return

    doc = None
    if invite_url:
        doc = clicks_col.find_one({"invite_link": invite_url})
    if not doc and user_id:
        doc = clicks_col.find_one({"tg_user_id": user_id}, sort=[("updated_at", -1)])
    if not doc:
        cutoff = now - timedelta(minutes=20)
        doc = clicks_col.find_one(
            {"joined": False, "updated_at": {"$gte": cutoff}},
            sort=[("updated_at", -1)],
        )

    if not doc:
        uid_part = user_id if user_id else uuid.uuid4().hex[:8]
        cid = f"{prefix}_{uid_part}_{int(time.time())}"
        doc = {
            "click_id": cid,
            "event_id": f"sub_{cid}",
            "created_at": now,
            "joined": False,
            "capi_sent": False,
        }
        res = clicks_col.insert_one(doc)
        doc["_id"] = res.inserted_id

    # Mark real join immediately so Mini App shows it right away
    clicks_col.update_one(
        {"_id": doc["_id"]},
        {
            "$set": {
                "joined": True,
                "joined_at": doc.get("joined_at") or now,
                "tg_user_id": user_id,
                "tg_username": username,
                "tg_first_name": first_name,
                "updated_at": now,
            }
        },
    )
    doc["joined"] = True
    doc["joined_at"] = doc.get("joined_at") or now

    await send_meta_subscribe_capi(doc=doc, tg_user_id=user_id, username=username or None)


async def on_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cmu = update.chat_member
    if not cmu or cmu.chat.id != CHANNEL_ID:
        return

    old_status = cmu.old_chat_member.status
    new_status = cmu.new_chat_member.status
    if old_status in ("left", "kicked", "restricted") and new_status in ("member", "administrator", "creator"):
        invite_url = cmu.invite_link.invite_link if cmu.invite_link else None
        await record_real_join(
            context=context,
            tg_user=cmu.new_chat_member.user,
            invite_url=invite_url,
            prefix="join",
        )


async def on_join_request(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Fires immediately when a user submits a Join Request in the channel."""
    req = update.chat_join_request
    if not req or req.chat.id != CHANNEL_ID:
        return

    tg_user = req.from_user
    if get_auto_approve() and tg_user:
        try:
            await context.bot.approve_chat_join_request(chat_id=CHANNEL_ID, user_id=tg_user.id)
        except Exception:
            pass

    invite_url = req.invite_link.invite_link if req.invite_link else None
    await record_real_join(
        context=context,
        tg_user=tg_user,
        invite_url=invite_url,
        prefix="req",
    )


async def ensure_webhook_set():
    if ptb_app and WEBHOOK_URL:
        try:
            await ptb_app.bot.set_webhook(
                url=f"{WEBHOOK_URL.rstrip('/')}/tg-webhook",
                allowed_updates=["message", "chat_member", "chat_join_request", "callback_query"],
                drop_pending_updates=False,
            )
        except Exception:
            pass


@asynccontextmanager
async def lifespan(app: FastAPI):
    global ptb_app
    if BOT_TOKEN:
        ptb_app = Application.builder().token(BOT_TOKEN).build()
        ptb_app.add_handler(CommandHandler("start", cmd_start))
        ptb_app.add_handler(CommandHandler("stats", cmd_stats))
        ptb_app.add_handler(CommandHandler("autoapprove", cmd_autoapprove))
        ptb_app.add_handler(ChatMemberHandler(on_chat_member_update, ChatMemberHandler.CHAT_MEMBER))
        ptb_app.add_handler(ChatJoinRequestHandler(on_join_request))

        await ptb_app.initialize()
        await ptb_app.start()
        await ensure_webhook_set()

    yield

    if ptb_app:
        await ptb_app.stop()
        await ptb_app.shutdown()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class ClickPayload(BaseModel):
    event_type: str = "cta_click"
    click_id: str | None = None
    fbclid: str | None = ""
    fbc: str | None = ""
    fbp: str | None = ""
    utm_source: str | None = ""
    utm_campaign: str | None = ""
    source_url: str | None = ""
    user_agent: str | None = ""


class AutoApprovePayload(BaseModel):
    enabled: bool


@app.post("/tg-webhook")
async def tg_webhook(request: Request):
    if not ptb_app:
        raise HTTPException(status_code=503, detail="Bot not initialized")
    payload = await request.json()
    update = Update.de_json(payload, ptb_app.bot)
    await ptb_app.process_update(update)
    return JSONResponse(content={"ok": True}, headers=NO_CACHE_HEADERS)


@app.post("/api/track-click")
async def track_click(payload: ClickPayload, request: Request):
    ua = (payload.user_agent or request.headers.get("user-agent") or "").lower()
    bot_signatures = ("facebookexternalhit", "facebot", "bot", "crawler", "spider", "headless")
    if any(sig in ua for sig in bot_signatures):
        return JSONResponse(content={"ok": True, "filtered_bot": True}, headers=NO_CACHE_HEADERS)

    if clicks_col is None:
        return JSONResponse(content={"ok": False, "error": "mongo_not_configured"}, headers=NO_CACHE_HEADERS)

    ip_addr = request.headers.get("x-forwarded-for", "").split(",")[0].strip() or (
        request.client.host if request.client else ""
    )
    click_id = payload.click_id or f"trk_{uuid.uuid4().hex[:12]}"
    now = datetime.now(timezone.utc)

    clicks_col.update_one(
        {"click_id": click_id},
        {
            "$setOnInsert": {
                "click_id": click_id,
                "event_id": f"sub_{click_id}",
                "created_at": now,
                "joined": False,
                "capi_sent": False,
            },
            "$set": {
                "last_event": payload.event_type,
                "fbclid": payload.fbclid or "",
                "fbc": payload.fbc or "",
                "fbp": payload.fbp or "",
                "utm_source": payload.utm_source or "",
                "utm_campaign": payload.utm_campaign or "",
                "source_url": payload.source_url or "",
                "user_agent": payload.user_agent or request.headers.get("user-agent") or "",
                "ip_address": ip_addr,
                "updated_at": now,
            },
        },
        upsert=True,
    )
    return JSONResponse(content={"ok": True, "click_id": click_id}, headers=NO_CACHE_HEADERS)


@app.get("/api/stats")
async def api_stats(date: str | None = None):
    auto_approve = get_auto_approve()
    selected_date_str = ""
    click_filter: dict = {}
    join_filter: dict = {"joined": True}
    capi_filter: dict = {"capi_sent": True}

    if date:
        try:
            parsed_day = datetime.strptime(date.strip(), "%Y-%m-%d").date()
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD.")

        selected_date_str = parsed_day.isoformat()
        start_utc = datetime(parsed_day.year, parsed_day.month, parsed_day.day, 0, 0, 0, tzinfo=IST).astimezone(
            timezone.utc
        )
        end_utc = start_utc + timedelta(days=1)

        click_filter = {"created_at": {"$gte": start_utc, "$lt": end_utc}}
        join_filter = {
            "joined": True,
            "$or": [
                {"joined_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": {"$exists": False}, "created_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": None, "created_at": {"$gte": start_utc, "$lt": end_utc}},
            ],
        }
        capi_filter = {
            "capi_sent": True,
            "$or": [
                {"joined_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": {"$exists": False}, "created_at": {"$gte": start_utc, "$lt": end_utc}},
                {"joined_at": None, "created_at": {"$gte": start_utc, "$lt": end_utc}},
            ],
        }

    if clicks_col is None:
        return JSONResponse(
            content={
                "auto_approve": auto_approve,
                "selected_date": selected_date_str,
                "total_clicks": 0,
                "bot_starts": 0,
                "real_joins": 0,
                "capi_sent": 0,
                "join_rate": 0.0,
                "server_ts": int(time.time() * 1000),
                "recent": [],
            },
            headers=NO_CACHE_HEADERS,
        )

    total_clicks = clicks_col.count_documents(click_filter)
    bot_starts = clicks_col.count_documents({**click_filter, "bot_started": True})
    real_joins = clicks_col.count_documents(join_filter)
    capi_sent = clicks_col.count_documents(capi_filter)
    join_rate = round((real_joins / total_clicks) * 100, 1) if total_clicks > 0 else 0.0

    feed_query = (
        {
            "$or": [
                click_filter,
                {"joined": True, "joined_at": {"$gte": start_utc, "$lt": end_utc}},
            ]
        }
        if date
        else {}
    )

    cursor = (
        clicks_col.find(
            feed_query,
            {
                "_id": 0,
                "click_id": 1,
                "tg_username": 1,
                "tg_first_name": 1,
                "bot_started": 1,
                "joined": 1,
                "capi_sent": 1,
                "created_at": 1,
                "joined_at": 1,
                "updated_at": 1,
            },
        )
        .sort("updated_at", -1)
        .limit(20)
    )

    recent = []
    for item in cursor:
        dt = item.get("joined_at") or item.get("created_at") or item.get("updated_at")
        if isinstance(dt, datetime):
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            item["time_label"] = dt.astimezone(IST).strftime("%d %b • %I:%M %p")
        else:
            item["time_label"] = ""
        item.pop("created_at", None)
        item.pop("joined_at", None)
        item.pop("updated_at", None)
        recent.append(item)

    return JSONResponse(
        content={
            "auto_approve": auto_approve,
            "selected_date": selected_date_str,
            "total_clicks": total_clicks,
            "bot_starts": bot_starts,
            "real_joins": real_joins,
            "capi_sent": capi_sent,
            "join_rate": join_rate,
            "server_ts": int(time.time() * 1000),
            "recent": recent,
        },
        headers=NO_CACHE_HEADERS,
    )


@app.post("/api/auto-approve")
async def api_set_auto_approve(payload: AutoApprovePayload):
    state = set_auto_approve(payload.enabled)
    return JSONResponse(content={"ok": True, "auto_approve": state}, headers=NO_CACHE_HEADERS)


@app.get("/miniapp", response_class=HTMLResponse)
async def serve_miniapp():
    if not MINIAPP_FILE.exists():
        return HTMLResponse(
            "<h3>miniapp.html not found in repository</h3>",
            status_code=404,
            headers=NO_CACHE_HEADERS,
        )
    return HTMLResponse(MINIAPP_FILE.read_text(encoding="utf-8"), headers=NO_CACHE_HEADERS)


@app.get("/")
@app.head("/")
async def root_keepalive():
    return JSONResponse(
        content={"status": "alive", "service": "karan-thakur-vip", "ts": int(time.time() * 1000)},
        headers=NO_CACHE_HEADERS,
    )


@app.get("/health")
@app.head("/health")
async def health():
    return Response(status_code=200, content="OK", media_type="text/plain", headers=NO_CACHE_HEADERS)
