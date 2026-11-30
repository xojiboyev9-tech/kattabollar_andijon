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
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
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

DEFAULT_PRODUCTS: list[dict[str, Any]] = [
    {
        "id": 1,
        "name": 'Premium Qishki Puxovik "Milan"',
        "category": "Kurtkalar",
        "price": 890000,
        "oldPrice": 1050000,
        "badge": "TOP",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["To'q ko'k", "Qora"],
        "img": "https://images.unsplash.com/photo-1591047139829-d91aecb6caea?auto=format&fit=crop&w=600&q=80",
        "desc": "Suv o'tkazmaydigan mato, -20°C gacha issiqlik saqlovchi zamonaviy kurtka.",
    },
    {
        "id": 2,
        "name": 'Klassik Uchlik Kostyum "Baron"',
        "category": "Klassika",
        "price": 1450000,
        "oldPrice": 1650000,
        "badge": "NEW",
        "sizes": ["48", "50", "52", "54"],
        "colors": ["Qora", "Grafit"],
        "img": "https://images.unsplash.com/photo-1594938298603-c8148c4dae35?auto=format&fit=crop&w=600&q=80",
        "desc": "Slim-fit bichimdagi yuqori sifatli Turkiya junli klassik kostyum.",
    },
    {
        "id": 3,
        "name": 'Tabiiy Charm Loafer "Andijon Gold"',
        "category": "Poyabzal",
        "price": 620000,
        "oldPrice": 720000,
        "badge": "HIT",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora", "Jigarrang"],
        "img": "https://images.unsplash.com/photo-1614252369475-531eba835eb1?auto=format&fit=crop&w=600&q=80",
        "desc": "100% tabiiy teri, yumshoq ortopedik taglik va nafis dizayn.",
    },
    {
        "id": 4,
        "name": "Oversize Casual Ko'ylak-Kurtka",
        "category": "Casual",
        "price": 430000,
        "oldPrice": 490000,
        "badge": "-12%",
        "sizes": ["M", "L", "XL"],
        "colors": ["Qora", "Xaki"],
        "img": "https://images.unsplash.com/photo-1551028719-00167b16eac5?auto=format&fit=crop&w=600&q=80",
        "desc": "Kundalik kiyish uchun qulay, qalin paxtali zamonaviy rubashka-kurtka.",
    },
    {
        "id": 5,
        "name": 'Sport Komplekt "Urban Tech"',
        "category": "Sport",
        "price": 540000,
        "oldPrice": 610000,
        "badge": "TREND",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["Qora", "Kulrang"],
        "img": "https://images.unsplash.com/photo-1515886657613-9f3515b0c78f?auto=format&fit=crop&w=600&q=80",
        "desc": "Nafas oluvchi 3-ipli trikotaj, shaklini yo'qotmaydigan sport kiyimi.",
    },
    {
        "id": 6,
        "name": 'Kashmir Palto "Executive"',
        "category": "Klassika",
        "price": 1290000,
        "oldPrice": 1490000,
        "badge": "LUXE",
        "sizes": ["48", "50", "52", "54"],
        "colors": ["Qora", "Kamel"],
        "img": "https://images.unsplash.com/photo-1539533113208-f6df8cc8b543?auto=format&fit=crop&w=600&q=80",
        "desc": "Yumshoq kashmir va jun aralashmasi, kostyum hamda casual bilan mukammal uyg'unlashadi.",
    },
    {
        "id": 7,
        "name": "Premium Chelsea Botinka",
        "category": "Poyabzal",
        "price": 780000,
        "oldPrice": 890000,
        "badge": "NEW",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora"],
        "img": "https://images.unsplash.com/photo-1638247025967-b4e38f787b76?auto=format&fit=crop&w=600&q=80",
        "desc": "Kuz-qish mavsumi uchun sirpanmaydigan taglikli tabiiy charm botinka.",
    },
    {
        "id": 8,
        "name": "Merinos Junli Vodolazka",
        "category": "Casual",
        "price": 295000,
        "oldPrice": 350000,
        "badge": "HIT",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["Qora", "Sutrang", "To'q yashil"],
        "img": "https://images.unsplash.com/photo-1610652492500-ded49ceeb378?auto=format&fit=crop&w=600&q=80",
        "desc": "Badanga yoqimli, tivitlanmaydigan sifatli Turkiya trikotaji.",
    },
    {
        "id": 9,
        "name": "Premium Selvedge Jinsi Shim",
        "category": "Casual",
        "price": 380000,
        "oldPrice": 440000,
        "badge": "TOP",
        "sizes": ["30", "32", "34", "36"],
        "colors": ["To'q ko'k", "Qora"],
        "img": "https://images.unsplash.com/photo-1542272604-787c3835535d?auto=format&fit=crop&w=600&q=80",
        "desc": "Elastik paxta, qulay o'tirish va mustahkam tikuv.",
    },
    {
        "id": 10,
        "name": 'Qishki Sport Krossovka "Apex"',
        "category": "Sport",
        "price": 590000,
        "oldPrice": 680000,
        "badge": "-13%",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora/Oq", "Kulrang"],
        "img": "https://images.unsplash.com/photo-1542291026-7eec264c27ff?auto=format&fit=crop&w=600&q=80",
        "desc": "Yengil amortizatsiyali taglik va qulay ichki qoplama.",
    },
]


def get_pg_conn():
    conn_url = DATABASE_URL
    if conn_url.startswith("postgres://"):
        conn_url = "postgresql://" + conn_url[len("postgres://"):]
    return psycopg.connect(conn_url, row_factory=dict_row)


def parse_env_admin_ids() -> set[str]:
    if not ADMIN_CHAT_ID:
        return set()
    return {x.strip() for x in ADMIN_CHAT_ID.replace(";", ",").split(",") if x.strip()}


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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS products (
                    id SERIAL PRIMARY KEY,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    price INTEGER NOT NULL,
                    old_price INTEGER NOT NULL,
                    badge TEXT NOT NULL,
                    sizes_json TEXT NOT NULL,
                    colors_json TEXT NOT NULL,
                    img TEXT NOT NULL,
                    description TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS staff (
                    telegram_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    role TEXT NOT NULL,
                    added_at TEXT NOT NULL
                )
                """
            )
            cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
            if not cnt_row or cnt_row["cnt"] == 0:
                for p in DEFAULT_PRODUCTS:
                    conn.execute(
                        """
                        INSERT INTO products
                        (name, category, price, old_price, badge, sizes_json, colors_json, img, description)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            p["name"],
                            p["category"],
                            p["price"],
                            p["oldPrice"],
                            p["badge"],
                            json.dumps(p["sizes"], ensure_ascii=False),
                            json.dumps(p["colors"], ensure_ascii=False),
                            p["img"],
                            p["desc"],
                        ),
                    )
            for adm_id in parse_env_admin_ids():
                conn.execute(
                    """
                    INSERT INTO staff (telegram_id, name, role, added_at)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (telegram_id) DO NOTHING
                    """,
                    (adm_id, "Asosiy Admin", "owner", datetime.now().strftime("%d.%m.%Y")),
                )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS products (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    price INTEGER NOT NULL,
                    old_price INTEGER NOT NULL,
                    badge TEXT NOT NULL,
                    sizes_json TEXT NOT NULL,
                    colors_json TEXT NOT NULL,
                    img TEXT NOT NULL,
                    description TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS staff (
                    telegram_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    role TEXT NOT NULL,
                    added_at TEXT NOT NULL
                )
                """
            )
            cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
            if not cnt_row or cnt_row["cnt"] == 0:
                for p in DEFAULT_PRODUCTS:
                    conn.execute(
                        """
                        INSERT INTO products
                        (name, category, price, old_price, badge, sizes_json, colors_json, img, description)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            p["name"],
                            p["category"],
                            p["price"],
                            p["oldPrice"],
                            p["badge"],
                            json.dumps(p["sizes"], ensure_ascii=False),
                            json.dumps(p["colors"], ensure_ascii=False),
                            p["img"],
                            p["desc"],
                        ),
                    )
            for adm_id in parse_env_admin_ids():
                conn.execute(
                    """
                    INSERT OR IGNORE INTO staff (telegram_id, name, role, added_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (adm_id, "Asosiy Admin", "owner", datetime.now().strftime("%d.%m.%Y")),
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
    version="1.2.0",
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


class ProductCreate(BaseModel):
    name: str
    category: str
    price: int
    oldPrice: Optional[int] = None
    badge: Optional[str] = "NEW"
    sizes: List[str] = ["M", "L", "XL", "2XL"]
    colors: List[str] = ["Qora"]
    img: str
    desc: Optional[str] = ""


class StaffCreate(BaseModel):
    telegram_id: str
    name: str
    role: Optional[str] = "Ishchi / Operator"


def db_fetch_staff() -> list[dict[str, str]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT telegram_id, name, role, added_at FROM staff ORDER BY added_at ASC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT telegram_id, name, role, added_at FROM staff ORDER BY rowid ASC").fetchall()
    staff_list = [dict(r) for r in rows]
    existing_ids = {str(s["telegram_id"]) for s in staff_list}
    for adm_id in parse_env_admin_ids():
        if adm_id not in existing_ids:
            staff_list.insert(
                0,
                {
                    "telegram_id": adm_id,
                    "name": "Asosiy Admin",
                    "role": "owner",
                    "added_at": datetime.now().strftime("%d.%m.%Y"),
                },
            )
    return staff_list


def get_all_staff_chat_ids() -> list[str]:
    ids = set(parse_env_admin_ids())
    for s in db_fetch_staff():
        tid = str(s.get("telegram_id", "")).strip()
        if tid:
            ids.add(tid)
    return list(ids)


def is_authorized_staff(telegram_id: Optional[str]) -> tuple[bool, Optional[str]]:
    if not telegram_id:
        return False, None
    tid = str(telegram_id).strip()
    if not tid:
        return False, None
    if tid in parse_env_admin_ids():
        return True, "owner"
    for s in db_fetch_staff():
        if str(s.get("telegram_id", "")).strip() == tid:
            return True, s.get("role", "staff")
    return False, None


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


async def notify_all_staff(text: str, reply_markup: Optional[dict] = None) -> None:
    targets = get_all_staff_chat_ids()
    for chat_id in targets:
        await send_telegram_message(chat_id, text, reply_markup=reply_markup)


def db_fetch_products() -> list[dict[str, Any]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT * FROM products ORDER BY id DESC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM products ORDER BY id DESC").fetchall()
    return [
        {
            "id": r["id"],
            "name": r["name"],
            "category": r["category"],
            "price": r["price"],
            "oldPrice": r["old_price"],
            "badge": r["badge"],
            "sizes": json.loads(r["sizes_json"]),
            "colors": json.loads(r["colors_json"]),
            "img": r["img"],
            "desc": r["description"],
        }
        for r in rows
    ]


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


@app.get("/api/auth/check")
async def check_auth(telegram_id: Optional[str] = Query(default=None)) -> dict[str, Any]:
    is_admin, role = is_authorized_staff(telegram_id)
    return {
        "is_admin": is_admin,
        "role": role,
        "telegram_id": telegram_id,
    }


@app.get("/api/staff")
async def list_staff() -> list[dict[str, str]]:
    return db_fetch_staff()


@app.post("/api/staff")
async def add_staff(member: StaffCreate) -> dict[str, Any]:
    tid = member.telegram_id.strip()
    if not tid:
        raise HTTPException(status_code=400, detail="Telegram ID bo'sh bo'lishi mumkin emas")
    added_at = datetime.now().strftime("%d.%m.%Y")
    role = (member.role or "Ishchi / Operator").strip()
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                INSERT INTO staff (telegram_id, name, role, added_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (telegram_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    role = EXCLUDED.role
                """,
                (tid, member.name.strip(), role, added_at),
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO staff (telegram_id, name, role, added_at)
                VALUES (?, ?, ?, ?)
                """,
                (tid, member.name.strip(), role, added_at),
            )
            conn.commit()

    await send_telegram_message(
        tid,
        f"🛡️ <b>KATTA BOLLAR | ANDIJON</b>\nSiz do'kon Mini App tizimiga <b>{role}</b> sifatida biriktirildingiz! Endi Mini App ichida Admin panel sizga avtomatik ochiladi.",
    )
    await ws_manager.broadcast({"event": "staff_updated"})
    return {"ok": True, "staff": db_fetch_staff()}


@app.delete("/api/staff/{telegram_id}")
async def remove_staff(telegram_id: str) -> dict[str, Any]:
    tid = telegram_id.strip()
    if tid in parse_env_admin_ids():
        raise HTTPException(status_code=400, detail="Asosiy adminni o'chirib bo'lmaydi")
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute("DELETE FROM staff WHERE telegram_id = %s", (tid,))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute("DELETE FROM staff WHERE telegram_id = ?", (tid,))
            conn.commit()
    await ws_manager.broadcast({"event": "staff_updated"})
    return {"ok": True, "staff": db_fetch_staff()}


@app.get("/api/products")
async def list_products() -> list[dict[str, Any]]:
    return db_fetch_products()


@app.post("/api/products")
async def create_product(prod: ProductCreate) -> dict[str, Any]:
    old_price = prod.oldPrice if (prod.oldPrice and prod.oldPrice > prod.price) else int(prod.price * 1.15)
    badge = (prod.badge or "NEW").strip()
    sizes = [s.strip() for s in prod.sizes if s.strip()] or ["M", "L", "XL", "2XL"]
    colors = [c.strip() for c in prod.colors if c.strip()] or ["Qora"]
    desc = (prod.desc or f"{prod.name} — yuqori sifatli premium mahsulot.").strip()

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            row = conn.execute(
                """
                INSERT INTO products
                (name, category, price, old_price, badge, sizes_json, colors_json, img, description)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    prod.name.strip(),
                    prod.category.strip(),
                    prod.price,
                    old_price,
                    badge,
                    json.dumps(sizes, ensure_ascii=False),
                    json.dumps(colors, ensure_ascii=False),
                    prod.img,
                    desc,
                ),
            ).fetchone()
            new_id = row["id"] if row else 0
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                """
                INSERT INTO products
                (name, category, price, old_price, badge, sizes_json, colors_json, img, description)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    prod.name.strip(),
                    prod.category.strip(),
                    prod.price,
                    old_price,
                    badge,
                    json.dumps(sizes, ensure_ascii=False),
                    json.dumps(colors, ensure_ascii=False),
                    prod.img,
                    desc,
                ),
            )
            new_id = cur.lastrowid
            conn.commit()

    await ws_manager.broadcast({"event": "products_updated"})
    return {"ok": True, "id": new_id, "products": db_fetch_products()}


@app.put("/api/products/{product_id}")
async def update_product(product_id: int, prod: ProductCreate) -> dict[str, Any]:
    old_price = prod.oldPrice if (prod.oldPrice and prod.oldPrice > prod.price) else int(prod.price * 1.15)
    badge = (prod.badge or "NEW").strip()
    sizes = [s.strip() for s in prod.sizes if s.strip()] or ["M", "L", "XL", "2XL"]
    colors = [c.strip() for c in prod.colors if c.strip()] or ["Qora"]
    desc = (prod.desc or f"{prod.name} — yuqori sifatli premium mahsulot.").strip()

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                UPDATE products
                SET name = %s, category = %s, price = %s, old_price = %s,
                    badge = %s, sizes_json = %s, colors_json = %s, img = %s, description = %s
                WHERE id = %s
                """,
                (
                    prod.name.strip(),
                    prod.category.strip(),
                    prod.price,
                    old_price,
                    badge,
                    json.dumps(sizes, ensure_ascii=False),
                    json.dumps(colors, ensure_ascii=False),
                    prod.img,
                    desc,
                    product_id,
                ),
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                """
                UPDATE products
                SET name = ?, category = ?, price = ?, old_price = ?,
                    badge = ?, sizes_json = ?, colors_json = ?, img = ?, description = ?
                WHERE id = ?
                """,
                (
                    prod.name.strip(),
                    prod.category.strip(),
                    prod.price,
                    old_price,
                    badge,
                    json.dumps(sizes, ensure_ascii=False),
                    json.dumps(colors, ensure_ascii=False),
                    prod.img,
                    desc,
                    product_id,
                ),
            )
            conn.commit()

    await ws_manager.broadcast({"event": "products_updated"})
    return {"ok": True, "id": product_id, "products": db_fetch_products()}


@app.delete("/api/products/{product_id}")
async def delete_product(product_id: int) -> dict[str, Any]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute("DELETE FROM products WHERE id = %s", (product_id,))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute("DELETE FROM products WHERE id = ?", (product_id,))
            conn.commit()
    await ws_manager.broadcast({"event": "products_updated"})
    return {"ok": True, "products": db_fetch_products()}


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
    await notify_all_staff(admin_text, reply_markup=inline_kb)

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

    if msg.sender == "user":
        await notify_all_staff(f"💬 <b>Mijozdan yangi xabar:</b>\n{msg.text}")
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
