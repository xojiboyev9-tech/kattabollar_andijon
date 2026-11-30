import asyncio
import json
import logging
import os
import sqlite3
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, List, Optional

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

load_dotenv()
logging.basicConfig(level=logging.INFO)

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "katta_bollar.db"
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()
RUN_BOT_WITH_SERVER = os.getenv("RUN_BOT_WITH_SERVER", "0").strip() in ("1", "true", "True", "yes")

USE_POSTGRES = DATABASE_URL.startswith(("postgres://", "postgresql://"))
if USE_POSTGRES:
    try:
        import psycopg
        from psycopg.rows import dict_row
    except ImportError:
        logging.warning("psycopg topilmadi, SQLite rejimga o'tilmoqda.")
        USE_POSTGRES = False


def get_pg_conn():
    conn_url = DATABASE_URL
    if conn_url.startswith("postgres://"):
        conn_url = "postgresql://" + conn_url[len("postgres://"):]
    return psycopg.connect(conn_url, row_factory=dict_row)


def init_db() -> None:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    customer_json TEXT NOT NULL,
                    branch TEXT NOT NULL,
                    payment TEXT NOT NULL,
                    note TEXT,
                    promo TEXT,
                    items_json TEXT NOT NULL,
                    totals_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id SERIAL PRIMARY KEY,
                    sender TEXT NOT NULL,
                    text TEXT NOT NULL,
                    time TEXT NOT NULL
                )
                """
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS orders (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    customer_json TEXT NOT NULL,
                    branch TEXT NOT NULL,
                    payment TEXT NOT NULL,
                    note TEXT,
                    promo TEXT,
                    items_json TEXT NOT NULL,
                    totals_json TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    sender TEXT NOT NULL,
                    text TEXT NOT NULL,
                    time TEXT NOT NULL
                )
                """
            )
            conn.commit()


try:
    init_db()
except Exception as _db_err:
    logging.warning("Initial DB setup warning: %s", _db_err)


class ConnectionManager:
    """Real-time WebSocket ulanishlar menejeri (Mijoz va Admin uchun)."""

    def __init__(self) -> None:
        self.active_connections: list[WebSocket] = []

    async def connect(self, websocket: WebSocket) -> None:
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket) -> None:
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, payload: dict[str, Any]) -> None:
        dead: list[WebSocket] = []
        for ws in list(self.active_connections):
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


ws_manager = ConnectionManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    bot_task: Optional[asyncio.Task] = None
    if RUN_BOT_WITH_SERVER and BOT_TOKEN and not BOT_TOKEN.endswith("AAExampleBotTokenHere"):
        try:
            from bot import bot, dp

            logging.info("Starting aiogram bot polling alongside FastAPI server...")
            bot_task = asyncio.create_task(dp.start_polling(bot, handle_signals=False))
        except Exception as exc:
            logging.warning("Bot pollingni server bilan birga yoqishda xatolik: %s", exc)
    yield
    if bot_task and not bot_task.done():
        bot_task.cancel()


app = FastAPI(
    title="KATTA BOLLAR | ANDIJON Mini App API",
    version="1.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class OrderPayload(BaseModel):
    id: str
    createdAt: str
    status: str = "new"
    customer: dict[str, Any]
    branch: str
    payment: str
    note: Optional[str] = ""
    promo: Optional[str] = None
    items: List[dict[str, Any]]
    totals: dict[str, Any]


class StatusUpdate(BaseModel):
    status: str


class ChatMessage(BaseModel):
    sender: str
    text: str
    time: str
    target_telegram_id: Optional[str | int] = None


async def send_telegram_message(
    chat_id: str | int,
    text: str,
    reply_markup: Optional[dict] = None,
) -> None:
    if not BOT_TOKEN or not chat_id or BOT_TOKEN.endswith("AAExampleBotTokenHere"):
        return
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload: dict[str, Any] = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            await client.post(url, json=payload)
        except Exception as exc:
            logging.warning("Telegram sendMessage xatoligi: %s", exc)


def db_fetch_orders() -> list[dict[str, Any]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT * FROM orders ORDER BY created_at DESC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM orders ORDER BY rowid DESC").fetchall()
    return [
        {
            "id": r["id"],
            "createdAt": r["created_at"],
            "status": r["status"],
            "customer": json.loads(r["customer_json"]),
            "branch": r["branch"],
            "payment": r["payment"],
            "note": r["note"] or "",
            "promo": r["promo"],
            "items": json.loads(r["items_json"]),
            "totals": json.loads(r["totals_json"]),
        }
        for r in rows
    ]


def db_insert_chat(sender: str, text: str, time_str: str) -> None:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                "INSERT INTO chat_messages (sender, text, time) VALUES (%s, %s, %s)",
                (sender, text, time_str),
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "INSERT INTO chat_messages (sender, text, time) VALUES (?, ?, ?)",
                (sender, text, time_str),
            )
            conn.commit()


def db_get_latest_customer_tg_id() -> Optional[int | str]:
    """Oxirgi zakaz bergan mijozning Telegram ID sini topadi (admin javob yozganda yuborish uchun)."""
    orders = db_fetch_orders()
    for o in orders:
        tg_id = (o.get("customer") or {}).get("telegram_id")
        if tg_id:
            return tg_id
    return None


@app.get("/")
async def serve_miniapp() -> FileResponse:
    return FileResponse(BASE_DIR / "index.html")


@app.get("/api/health")
async def health() -> dict[str, str]:
    return {
        "status": "ok",
        "brand": "KATTA BOLLAR | ANDIJON",
        "database": "postgresql" if USE_POSTGRES else "sqlite",
    }


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await ws_manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(websocket)
    except Exception:
        ws_manager.disconnect(websocket)


@app.get("/api/orders")
async def list_orders() -> list[dict[str, Any]]:
    return db_fetch_orders()


@app.post("/api/orders")
async def create_order(order: OrderPayload) -> dict[str, Any]:
    params = (
        order.id,
        order.createdAt,
        order.status,
        json.dumps(order.customer, ensure_ascii=False),
        order.branch,
        order.payment,
        order.note,
        order.promo,
        json.dumps(order.items, ensure_ascii=False),
        json.dumps(order.totals, ensure_ascii=False),
    )
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                INSERT INTO orders
                (id, created_at, status, customer_json, branch, payment, note, promo, items_json, totals_json)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (id) DO UPDATE SET
                    status = EXCLUDED.status,
                    customer_json = EXCLUDED.customer_json,
                    branch = EXCLUDED.branch,
                    payment = EXCLUDED.payment,
                    note = EXCLUDED.note,
                    promo = EXCLUDED.promo,
                    items_json = EXCLUDED.items_json,
                    totals_json = EXCLUDED.totals_json
                """,
                params,
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO orders
                (id, created_at, status, customer_json, branch, payment, note, promo, items_json, totals_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                params,
            )
            conn.commit()

    total_fmt = f"{int(order.totals.get('total', 0)):,}".replace(",", " ")
    now_time = datetime.now().strftime("%H:%M")
    confirm_msg = f"✅ Buyurtmangiz #{order.id} ({total_fmt} so'm) qabul qilindi! Tez orada operatorimiz bog'lanadi."
    db_insert_chat("admin", confirm_msg, now_time)

    items_lines = "\n".join(
        f"• {i.get('name')} ({i.get('size')}, {i.get('color')}) × {i.get('qty')}"
        for i in order.items
    )
    admin_text = (
        f"🛍️ <b>YANGI ZAKAZ #{order.id}</b>\n\n"
        f"👤 <b>Mijoz:</b> {order.customer.get('name')}\n"
        f"📞 <b>Tel:</b> {order.customer.get('phone')}\n"
        f"📍 <b>Usul:</b> {order.branch}\n"
        f"💳 <b>To'lov:</b> {order.payment}\n"
        f"📝 <b>Izoh:</b> {order.note or '—'}\n\n"
        f"📦 <b>Mahsulotlar:</b>\n{items_lines}\n\n"
        f"💰 <b>Jami:</b> {total_fmt} so'm"
    )
    inline_kb = {
        "inline_keyboard": [
            [
                {"text": "✅ Tasdiqlash", "callback_data": f"status:{order.id}:confirmed"},
                {"text": "🚚 Yo'lga chiqarish", "callback_data": f"status:{order.id}:shipping"},
            ],
            [
                {"text": "📦 Yetkazildi", "callback_data": f"status:{order.id}:delivered"},
                {"text": "❌ Bekor qilish", "callback_data": f"status:{order.id}:cancelled"},
            ],
        ]
    }
    if ADMIN_CHAT_ID:
        await send_telegram_message(ADMIN_CHAT_ID, admin_text, reply_markup=inline_kb)

    tg_user_id = order.customer.get("telegram_id")
    if tg_user_id:
        await send_telegram_message(
            tg_user_id,
            f"✅ <b>Buyurtmangiz #{order.id} qabul qilindi!</b>\nJami: {total_fmt} so'm.\nTez orada operatorimiz bog'lanadi.",
        )

    await ws_manager.broadcast({"event": "order_created", "order_id": order.id})
    return {"ok": True, "order_id": order.id}


@app.patch("/api/orders/{order_id}/status")
async def update_order_status(order_id: str, body: StatusUpdate) -> dict[str, Any]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            row = conn.execute("SELECT customer_json FROM orders WHERE id = %s", (order_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            conn.execute("UPDATE orders SET status = %s WHERE id = %s", (body.status, order_id))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT customer_json FROM orders WHERE id = ?", (order_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            conn.execute("UPDATE orders SET status = ? WHERE id = ?", (body.status, order_id))
            conn.commit()

    labels = {
        "new": "Yangi",
        "confirmed": "Tasdiqlangan ✅",
        "shipping": "Yo'lga chiqarildi 🚚",
        "delivered": "Yetkazildi 📦",
        "cancelled": "Bekor qilindi ❌",
    }
    status_label = labels.get(body.status, body.status)
    now_time = datetime.now().strftime("%H:%M")
    db_insert_chat("admin", f'🔔 Buyurtma #{order_id} holati yangilandi: "{status_label}".', now_time)

    customer = json.loads(row["customer_json"])
    tg_user_id = customer.get("telegram_id")
    if tg_user_id:
        await send_telegram_message(
            tg_user_id,
            f"🔔 <b>KATTA BOLLAR | ANDIJON</b>\nBuyurtma <b>#{order_id}</b> holati: <b>{status_label}</b>",
        )

    await ws_manager.broadcast({"event": "status_updated", "order_id": order_id, "status": body.status})
    return {"ok": True, "order_id": order_id, "status": body.status}


@app.get("/api/chat")
async def get_chat() -> list[dict[str, str]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT sender, text, time FROM chat_messages ORDER BY id ASC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT sender, text, time FROM chat_messages ORDER BY id ASC").fetchall()
    result = [dict(r) for r in rows]
    if not result:
        return [
            {
                "sender": "admin",
                "text": "Assalomu alaykum! KATTA BOLLAR | ANDIJON rasmiy Mini App do'koniga xush kelibsiz. O'lcham yoki yetkazib berish bo'yicha savolingiz bormi?",
                "time": "Hozir",
            }
        ]
    return result


@app.post("/api/chat")
async def post_chat(msg: ChatMessage) -> dict[str, bool]:
    db_insert_chat(msg.sender, msg.text, msg.time)

    if msg.sender == "user" and ADMIN_CHAT_ID:
        await send_telegram_message(ADMIN_CHAT_ID, f"💬 <b>Mijozdan yangi xabar:</b>\n{msg.text}")
    elif msg.sender == "admin":
        target_id = msg.target_telegram_id or db_get_latest_customer_tg_id()
        if target_id:
            await send_telegram_message(
                target_id,
                f"💬 <b>KATTA BOLLAR | Operator javobi:</b>\n{msg.text}",
            )

    await ws_manager.broadcast(
        {"event": "chat_message", "message": {"sender": msg.sender, "text": msg.text, "time": msg.time}}
    )
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    raw_port = os.getenv("PORT", "8000").strip()
    try:
        port = int(raw_port)
    except ValueError:
        port = 8000
    uvicorn.run("server:app", host="0.0.0.0", port=port)

