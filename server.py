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
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://web-production-74c75460.up.railway.app").strip().rstrip("/")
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
        "sku": "KB-101",
        "name": 'Premium Qishki Puxovik "Milan"',
        "category": "Kurtkalar",
        "price": 890000,
        "oldPrice": 1050000,
        "badge": "TOP",
        "stock": 14,
        "material": "Suv o'tkazmaydigan membranali mato, gipoallergen g'oz patli to'ldirgich",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["To'q ko'k", "Qora"],
        "img": "https://images.unsplash.com/photo-1591047139829-d91aecb6caea?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1591047139829-d91aecb6caea?auto=format&fit=crop&w=800&q=85",
            "https://images.unsplash.com/photo-1544923246-77307dd654cb?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Suv va shamol o'tkazmaydigan premium mato, -20°C gacha issiqlik saqlovchi zamonaviy shahar kurtkasi.",
    },
    {
        "id": 2,
        "sku": "KB-102",
        "name": 'Klassik Uchlik Kostyum "Baron"',
        "category": "Klassika",
        "price": 1450000,
        "oldPrice": 1650000,
        "badge": "NEW",
        "stock": 8,
        "material": "70% Turkiya merinos juni, 25% viskoza, 5% elastan",
        "sizes": ["48", "50", "52", "54"],
        "colors": ["Qora", "Grafit"],
        "img": "https://images.unsplash.com/photo-1594938298603-c8148c4dae35?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1594938298603-c8148c4dae35?auto=format&fit=crop&w=800&q=85",
            "https://images.unsplash.com/photo-1507679799987-c73779587ccf?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Slim-fit bichimdagi yuqori sifatli Turkiya junli klassik uchlik kostyum (pidjak, jilet va shim).",
    },
    {
        "id": 3,
        "sku": "KB-103",
        "name": 'Tabiiy Charm Loafer "Andijon Gold"',
        "category": "Poyabzal",
        "price": 620000,
        "oldPrice": 720000,
        "badge": "HIT",
        "stock": 11,
        "material": "100% tabiiy buzoq terisi, ortopedik charmdan ichki qoplama",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora", "Jigarrang"],
        "img": "https://images.unsplash.com/photo-1614252369475-531eba835eb1?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1614252369475-531eba835eb1?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "100% tabiiy teri, yumshoq ortopedik taglik va ham klassika, ham smart-casual uchun nafis dizayn.",
    },
    {
        "id": 4,
        "sku": "KB-104",
        "name": "Oversize Casual Ko'ylak-Kurtka",
        "category": "Casual",
        "price": 430000,
        "oldPrice": 490000,
        "badge": "-12%",
        "stock": 18,
        "material": "100% zich taralgan Turkiya paxtasi (380 gr/m²)",
        "sizes": ["M", "L", "XL"],
        "colors": ["Qora", "Xaki"],
        "img": "https://images.unsplash.com/photo-1551028719-00167b16eac5?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1551028719-00167b16eac5?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Kundalik kiyish uchun qulay, qalin matoli zamonaviy overshirt ko'ylak-kurtka.",
    },
    {
        "id": 5,
        "sku": "KB-105",
        "name": 'Sport Komplekt "Urban Tech"',
        "category": "Sport",
        "price": 540000,
        "oldPrice": 610000,
        "badge": "TREND",
        "stock": 16,
        "material": "85% premium paxta, 15% poliester (3-ipli penye)",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["Qora", "Kulrang"],
        "img": "https://images.unsplash.com/photo-1515886657613-9f3515b0c78f?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1515886657613-9f3515b0c78f?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Nafas oluvchi 3-ipli trikotaj, yuvilganda tivitlanmaydigan va shaklini yo'qotmaydigan sport komplekt.",
    },
    {
        "id": 6,
        "sku": "KB-106",
        "name": 'Kashmir Palto "Executive"',
        "category": "Klassika",
        "price": 1290000,
        "oldPrice": 1490000,
        "badge": "LUXE",
        "stock": 6,
        "material": "65% jun, 25% kashmir, 10% ipak astar",
        "sizes": ["48", "50", "52", "54"],
        "colors": ["Qora", "Kamel"],
        "img": "https://images.unsplash.com/photo-1539533113208-f6df8cc8b543?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1539533113208-f6df8cc8b543?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Yumshoq kashmir va jun aralashmasi, kostyum hamda vodolazka bilan mukammal uyg'unlashadi.",
    },
    {
        "id": 7,
        "sku": "KB-107",
        "name": "Premium Chelsea Botinka",
        "category": "Poyabzal",
        "price": 780000,
        "oldPrice": 890000,
        "badge": "NEW",
        "stock": 9,
        "material": "100% tabiiy silliq charm, sirpanmaydigan TEP taglik",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora"],
        "img": "https://images.unsplash.com/photo-1638247025967-b4e38f787b76?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1638247025967-b4e38f787b76?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Kuz-qish mavsumi uchun issiq astarli va sirpanmaydigan taglikli tabiiy charm Chelsea botinkasi.",
    },
    {
        "id": 8,
        "sku": "KB-108",
        "name": "Merinos Junli Vodolazka",
        "category": "Casual",
        "price": 295000,
        "oldPrice": 350000,
        "badge": "HIT",
        "stock": 24,
        "material": "50% merinos juni, 50% yumshoq akril-paxta",
        "sizes": ["M", "L", "XL", "2XL"],
        "colors": ["Qora", "Sutrang", "To'q yashil"],
        "img": "https://images.unsplash.com/photo-1610652492500-ded49ceeb378?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1610652492500-ded49ceeb378?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Badanga yoqimli, bo'yinni qismaydigan va tivitlanmaydigan sifatli Turkiya trikotaji.",
    },
    {
        "id": 9,
        "sku": "KB-109",
        "name": "Premium Selvedge Jinsi Shim",
        "category": "Casual",
        "price": 380000,
        "oldPrice": 440000,
        "badge": "TOP",
        "stock": 20,
        "material": "98% selvedge denim paxta, 2% likra",
        "sizes": ["30", "32", "34", "36"],
        "colors": ["To'q ko'k", "Qora"],
        "img": "https://images.unsplash.com/photo-1542272604-787c3835535d?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1542272604-787c3835535d?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Elastik selvedge denim, qulay regular-tapered bichim va mustahkam tikuv.",
    },
    {
        "id": 10,
        "sku": "KB-110",
        "name": 'Qishki Sport Krossovka "Apex"',
        "category": "Sport",
        "price": 590000,
        "oldPrice": 680000,
        "badge": "-13%",
        "stock": 12,
        "material": "Kombinatsiyalangan zamsh va suv qaytaruvchi tekstil, EVA taglik",
        "sizes": ["40", "41", "42", "43", "44"],
        "colors": ["Qora/Oq", "Kulrang"],
        "img": "https://images.unsplash.com/photo-1542291026-7eec264c27ff?auto=format&fit=crop&w=800&q=85",
        "images": [
            "https://images.unsplash.com/photo-1542291026-7eec264c27ff?auto=format&fit=crop&w=800&q=85",
        ],
        "desc": "Yengil amortizatsiyali taglik va kun bo'yi oyoqni charchatmaydigan qulay anatomik qoplama.",
    },
]

DEFAULT_PROMOS = [
    {"code": "KATTA10", "percent": 10, "min_amount": 0, "usage_count": 0, "active": 1},
    {"code": "ANDIJON15", "percent": 15, "min_amount": 1000000, "usage_count": 0, "active": 1},
]

DEFAULT_REVIEWS = [
    {"product_id": 1, "author": "Javohir A.", "rating": 5, "comment": "Sifati kutganimdan ham a'lo, juda issiq va yengil ekan. Gumbaz filialidan oldim.", "created_at": "28.11.2026"},
    {"product_id": 2, "author": "Bekzod M.", "rating": 5, "comment": "To'yga oldim, bichimi qomatga quyib qo'ygandek tushdi. Rahmat!", "created_at": "29.11.2026"},
    {"product_id": 3, "author": "Sardor K.", "rating": 5, "comment": "Haqiqiy yumshoq charm ekan, oyoqni umuman urmaydi.", "created_at": "30.11.2026"},
    {"product_id": 6, "author": "Otabek R.", "rating": 5, "comment": "Kashmir palto juda salobatli ko'rinadi, yetkazib berish 1 soatda keldi.", "created_at": "01.12.2026"},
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


def _safe_alter_sqlite(conn: sqlite3.Connection, sql: str) -> None:
    try:
        conn.execute(sql)
    except sqlite3.OperationalError:
        pass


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
                    description TEXT NOT NULL,
                    stock INTEGER NOT NULL DEFAULT 12,
                    images_json TEXT NOT NULL DEFAULT '[]',
                    material TEXT NOT NULL DEFAULT '',
                    sku TEXT NOT NULL DEFAULT '',
                    is_active INTEGER NOT NULL DEFAULT 1
                )
                """
            )
            # Zero-downtime column migrations for existing PostgreSQL tables
            conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS stock INTEGER NOT NULL DEFAULT 12")
            conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS images_json TEXT NOT NULL DEFAULT '[]'")
            conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS material TEXT NOT NULL DEFAULT ''")
            conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS sku TEXT NOT NULL DEFAULT ''")
            conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS is_active INTEGER NOT NULL DEFAULT 1")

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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reviews (
                    id SERIAL PRIMARY KEY,
                    product_id INTEGER NOT NULL,
                    author TEXT NOT NULL,
                    rating INTEGER NOT NULL,
                    comment TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS promo_codes (
                    code TEXT PRIMARY KEY,
                    percent INTEGER NOT NULL,
                    min_amount INTEGER NOT NULL DEFAULT 0,
                    usage_count INTEGER NOT NULL DEFAULT 0,
                    active INTEGER NOT NULL DEFAULT 1
                )
                """
            )

            cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
            if not cnt_row or cnt_row["cnt"] == 0:
                for p in DEFAULT_PRODUCTS:
                    conn.execute(
                        """
                        INSERT INTO products
                        (name, category, price, old_price, badge, sizes_json, colors_json, img, description, stock, images_json, material, sku, is_active)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 1)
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
                            p.get("stock", 12),
                            json.dumps(p.get("images", [p["img"]]), ensure_ascii=False),
                            p.get("material", ""),
                            p.get("sku", ""),
                        ),
                    )

            promo_cnt = conn.execute("SELECT COUNT(*) AS cnt FROM promo_codes").fetchone()
            if not promo_cnt or promo_cnt["cnt"] == 0:
                for pr in DEFAULT_PROMOS:
                    conn.execute(
                        """
                        INSERT INTO promo_codes (code, percent, min_amount, usage_count, active)
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (code) DO NOTHING
                        """,
                        (pr["code"], pr["percent"], pr["min_amount"], pr["usage_count"], pr["active"]),
                    )

            rev_cnt = conn.execute("SELECT COUNT(*) AS cnt FROM reviews").fetchone()
            if not rev_cnt or rev_cnt["cnt"] == 0:
                for rv in DEFAULT_REVIEWS:
                    conn.execute(
                        """
                        INSERT INTO reviews (product_id, author, rating, comment, created_at)
                        VALUES (%s, %s, %s, %s, %s)
                        """,
                        (rv["product_id"], rv["author"], rv["rating"], rv["comment"], rv["created_at"]),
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
                    description TEXT NOT NULL,
                    stock INTEGER NOT NULL DEFAULT 12,
                    images_json TEXT NOT NULL DEFAULT '[]',
                    material TEXT NOT NULL DEFAULT '',
                    sku TEXT NOT NULL DEFAULT '',
                    is_active INTEGER NOT NULL DEFAULT 1
                )
                """
            )
            _safe_alter_sqlite(conn, "ALTER TABLE products ADD COLUMN stock INTEGER NOT NULL DEFAULT 12")
            _safe_alter_sqlite(conn, "ALTER TABLE products ADD COLUMN images_json TEXT NOT NULL DEFAULT '[]'")
            _safe_alter_sqlite(conn, "ALTER TABLE products ADD COLUMN material TEXT NOT NULL DEFAULT ''")
            _safe_alter_sqlite(conn, "ALTER TABLE products ADD COLUMN sku TEXT NOT NULL DEFAULT ''")
            _safe_alter_sqlite(conn, "ALTER TABLE products ADD COLUMN is_active INTEGER NOT NULL DEFAULT 1")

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
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS reviews (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    product_id INTEGER NOT NULL,
                    author TEXT NOT NULL,
                    rating INTEGER NOT NULL,
                    comment TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS promo_codes (
                    code TEXT PRIMARY KEY,
                    percent INTEGER NOT NULL,
                    min_amount INTEGER NOT NULL DEFAULT 0,
                    usage_count INTEGER NOT NULL DEFAULT 0,
                    active INTEGER NOT NULL DEFAULT 1
                )
                """
            )

            cnt_row = conn.execute("SELECT COUNT(*) AS cnt FROM products").fetchone()
            if not cnt_row or cnt_row["cnt"] == 0:
                for p in DEFAULT_PRODUCTS:
                    conn.execute(
                        """
                        INSERT INTO products
                        (name, category, price, old_price, badge, sizes_json, colors_json, img, description, stock, images_json, material, sku, is_active)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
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
                            p.get("stock", 12),
                            json.dumps(p.get("images", [p["img"]]), ensure_ascii=False),
                            p.get("material", ""),
                            p.get("sku", ""),
                        ),
                    )

            promo_cnt = conn.execute("SELECT COUNT(*) AS cnt FROM promo_codes").fetchone()
            if not promo_cnt or promo_cnt["cnt"] == 0:
                for pr in DEFAULT_PROMOS:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO promo_codes (code, percent, min_amount, usage_count, active)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (pr["code"], pr["percent"], pr["min_amount"], pr["usage_count"], pr["active"]),
                    )

            rev_cnt = conn.execute("SELECT COUNT(*) AS cnt FROM reviews").fetchone()
            if not rev_cnt or rev_cnt["cnt"] == 0:
                for rv in DEFAULT_REVIEWS:
                    conn.execute(
                        """
                        INSERT INTO reviews (product_id, author, rating, comment, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (rv["product_id"], rv["author"], rv["rating"], rv["comment"], rv["created_at"]),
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
    title="KATTA BOLLAR | ANDIJON Universal Marketplace API",
    version="2.0.0",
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
    images: Optional[List[str]] = None
    desc: Optional[str] = ""
    stock: Optional[int] = 12
    material: Optional[str] = ""
    sku: Optional[str] = ""
    is_active: Optional[bool] = True


class ProductStockPatch(BaseModel):
    stock: Optional[int] = None
    is_active: Optional[bool] = None


class ReviewCreate(BaseModel):
    author: str
    rating: int = 5
    comment: str


class PromoCreate(BaseModel):
    code: str
    percent: int
    min_amount: int = 0
    active: bool = True


class BroadcastPayload(BaseModel):
    text: str


class StaffCreate(BaseModel):
    telegram_id: str
    name: str
    role: Optional[str] = "Sotuvchi / Operator"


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
) -> bool:
    if not BOT_TOKEN or not chat_id or BOT_TOKEN.endswith("AAExampleBotTokenHere"):
        return False
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload: dict[str, Any] = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            resp = await client.post(url, json=payload)
            return resp.status_code == 200
        except Exception as exc:
            logging.warning("Telegram sendMessage xatoligi: %s", exc)
            return False


async def notify_all_staff(text: str, reply_markup: Optional[dict] = None) -> None:
    targets = get_all_staff_chat_ids()
    for chat_id in targets:
        await send_telegram_message(chat_id, text, reply_markup=reply_markup)


def db_fetch_reviews(product_id: Optional[int] = None) -> list[dict[str, Any]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            if product_id is not None:
                rows = conn.execute(
                    "SELECT id, product_id, author, rating, comment, created_at FROM reviews WHERE product_id = %s ORDER BY id DESC",
                    (product_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, product_id, author, rating, comment, created_at FROM reviews ORDER BY id DESC"
                ).fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            if product_id is not None:
                rows = conn.execute(
                    "SELECT id, product_id, author, rating, comment, created_at FROM reviews WHERE product_id = ? ORDER BY id DESC",
                    (product_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, product_id, author, rating, comment, created_at FROM reviews ORDER BY id DESC"
                ).fetchall()
    return [dict(r) for r in rows]


def db_fetch_promos() -> list[dict[str, Any]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT code, percent, min_amount, usage_count, active FROM promo_codes ORDER BY percent DESC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT code, percent, min_amount, usage_count, active FROM promo_codes ORDER BY percent DESC").fetchall()
    return [
        {
            "code": r["code"],
            "percent": int(r["percent"]),
            "min_amount": int(r["min_amount"] or 0),
            "usage_count": int(r["usage_count"] or 0),
            "active": bool(r["active"]),
        }
        for r in rows
    ]


def db_fetch_products() -> list[dict[str, Any]]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            rows = conn.execute("SELECT * FROM products ORDER BY id DESC").fetchall()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM products ORDER BY id DESC").fetchall()

    all_reviews = db_fetch_reviews()
    rev_by_prod: dict[int, list[int]] = {}
    for rv in all_reviews:
        pid = int(rv["product_id"])
        rev_by_prod.setdefault(pid, []).append(int(rv["rating"]))

    products: list[dict[str, Any]] = []
    for r in rows:
        rk = dict(r)
        pid = rk["id"]
        ratings = rev_by_prod.get(pid, [])
        avg_rating = round(sum(ratings) / len(ratings), 1) if ratings else 5.0
        raw_images = []
        try:
            raw_images = json.loads(rk.get("images_json") or "[]")
        except Exception:
            raw_images = []
        if not raw_images and rk.get("img"):
            raw_images = [rk["img"]]

        sku = rk.get("sku") or f"KB-{100 + int(pid)}"
        products.append(
            {
                "id": pid,
                "sku": sku,
                "name": rk["name"],
                "category": rk["category"],
                "price": rk["price"],
                "oldPrice": rk["old_price"],
                "badge": rk["badge"],
                "sizes": json.loads(rk["sizes_json"]),
                "colors": json.loads(rk["colors_json"]),
                "img": rk["img"],
                "images": raw_images,
                "desc": rk["description"],
                "stock": int(rk.get("stock") if rk.get("stock") is not None else 12),
                "material": rk.get("material") or "Premium sifatli aralash mato",
                "is_active": bool(rk.get("is_active", 1)),
                "rating": avg_rating,
                "reviewsCount": len(ratings),
            }
        )
    return products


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
        "version": "2.0.0",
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
    role = (member.role or "Sotuvchi / Operator").strip()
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
    images = [im for im in (prod.images or []) if im]
    if prod.img and prod.img not in images:
        images.insert(0, prod.img)
    if not images:
        images = [prod.img]
    stock = max(0, int(prod.stock if prod.stock is not None else 12))
    material = (prod.material or "Premium sifatli mato").strip()
    sku = (prod.sku or "").strip()
    is_active = 1 if (prod.is_active is None or prod.is_active) else 0

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            row = conn.execute(
                """
                INSERT INTO products
                (name, category, price, old_price, badge, sizes_json, colors_json, img, description, stock, images_json, material, sku, is_active)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                    images[0],
                    desc,
                    stock,
                    json.dumps(images, ensure_ascii=False),
                    material,
                    sku,
                    is_active,
                ),
            ).fetchone()
            new_id = row["id"] if row else 0
            if not sku and new_id:
                conn.execute("UPDATE products SET sku = %s WHERE id = %s", (f"KB-{100 + int(new_id)}", new_id))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            cur = conn.execute(
                """
                INSERT INTO products
                (name, category, price, old_price, badge, sizes_json, colors_json, img, description, stock, images_json, material, sku, is_active)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    prod.name.strip(),
                    prod.category.strip(),
                    prod.price,
                    old_price,
                    badge,
                    json.dumps(sizes, ensure_ascii=False),
                    json.dumps(colors, ensure_ascii=False),
                    images[0],
                    desc,
                    stock,
                    json.dumps(images, ensure_ascii=False),
                    material,
                    sku,
                    is_active,
                ),
            )
            new_id = cur.lastrowid
            if not sku and new_id:
                conn.execute("UPDATE products SET sku = ? WHERE id = ?", (f"KB-{100 + int(new_id)}", new_id))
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
    images = [im for im in (prod.images or []) if im]
    if prod.img and prod.img not in images:
        images.insert(0, prod.img)
    if not images:
        images = [prod.img]
    stock = max(0, int(prod.stock if prod.stock is not None else 12))
    material = (prod.material or "Premium sifatli mato").strip()
    sku = (prod.sku or f"KB-{100 + product_id}").strip()
    is_active = 1 if (prod.is_active is None or prod.is_active) else 0

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                UPDATE products
                SET name = %s, category = %s, price = %s, old_price = %s,
                    badge = %s, sizes_json = %s, colors_json = %s, img = %s, description = %s,
                    stock = %s, images_json = %s, material = %s, sku = %s, is_active = %s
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
                    images[0],
                    desc,
                    stock,
                    json.dumps(images, ensure_ascii=False),
                    material,
                    sku,
                    is_active,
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
                    badge = ?, sizes_json = ?, colors_json = ?, img = ?, description = ?,
                    stock = ?, images_json = ?, material = ?, sku = ?, is_active = ?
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
                    images[0],
                    desc,
                    stock,
                    json.dumps(images, ensure_ascii=False),
                    material,
                    sku,
                    is_active,
                    product_id,
                ),
            )
            conn.commit()

    await ws_manager.broadcast({"event": "products_updated"})
    return {"ok": True, "id": product_id, "products": db_fetch_products()}


@app.patch("/api/products/{product_id}/stock")
async def patch_product_stock(product_id: int, body: ProductStockPatch) -> dict[str, Any]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            if body.stock is not None:
                conn.execute("UPDATE products SET stock = %s WHERE id = %s", (max(0, body.stock), product_id))
            if body.is_active is not None:
                conn.execute("UPDATE products SET is_active = %s WHERE id = %s", (1 if body.is_active else 0, product_id))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            if body.stock is not None:
                conn.execute("UPDATE products SET stock = ? WHERE id = ?", (max(0, body.stock), product_id))
            if body.is_active is not None:
                conn.execute("UPDATE products SET is_active = ? WHERE id = ?", (1 if body.is_active else 0, product_id))
            conn.commit()
    await ws_manager.broadcast({"event": "products_updated"})
    return {"ok": True, "products": db_fetch_products()}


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


@app.get("/api/reviews")
async def list_reviews(product_id: Optional[int] = Query(default=None)) -> list[dict[str, Any]]:
    return db_fetch_reviews(product_id)


@app.post("/api/products/{product_id}/reviews")
async def create_review(product_id: int, rev: ReviewCreate) -> dict[str, Any]:
    author = (rev.author or "Mijoz").strip()[:48]
    rating = max(1, min(5, int(rev.rating)))
    comment = rev.comment.strip()[:500]
    if not comment:
        raise HTTPException(status_code=400, detail="Sharh matni bo'sh")
    created_at = datetime.now().strftime("%d.%m.%Y")

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                "INSERT INTO reviews (product_id, author, rating, comment, created_at) VALUES (%s, %s, %s, %s, %s)",
                (product_id, author, rating, comment, created_at),
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute(
                "INSERT INTO reviews (product_id, author, rating, comment, created_at) VALUES (?, ?, ?, ?, ?)",
                (product_id, author, rating, comment, created_at),
            )
            conn.commit()

    await ws_manager.broadcast({"event": "reviews_updated", "product_id": product_id})
    return {
        "ok": True,
        "reviews": db_fetch_reviews(product_id),
        "products": db_fetch_products(),
    }


@app.delete("/api/reviews/{review_id}")
async def delete_review(review_id: int) -> dict[str, Any]:
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute("DELETE FROM reviews WHERE id = %s", (review_id,))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute("DELETE FROM reviews WHERE id = ?", (review_id,))
            conn.commit()
    await ws_manager.broadcast({"event": "reviews_updated"})
    return {"ok": True, "reviews": db_fetch_reviews(), "products": db_fetch_products()}


@app.get("/api/promos")
async def list_promos() -> list[dict[str, Any]]:
    return db_fetch_promos()


@app.post("/api/promos")
async def upsert_promo(promo: PromoCreate) -> dict[str, Any]:
    code = promo.code.strip().upper()
    if not code:
        raise HTTPException(status_code=400, detail="Promokod kiritilmadi")
    percent = max(1, min(90, int(promo.percent)))
    min_amount = max(0, int(promo.min_amount))
    active = 1 if promo.active else 0

    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute(
                """
                INSERT INTO promo_codes (code, percent, min_amount, usage_count, active)
                VALUES (%s, %s, %s, 0, %s)
                ON CONFLICT (code) DO UPDATE SET
                    percent = EXCLUDED.percent,
                    min_amount = EXCLUDED.min_amount,
                    active = EXCLUDED.active
                """,
                (code, percent, min_amount, active),
            )
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            existing = conn.execute("SELECT usage_count FROM promo_codes WHERE code = ?", (code,)).fetchone()
            usage_cnt = int(existing[0]) if existing else 0
            conn.execute(
                """
                INSERT OR REPLACE INTO promo_codes (code, percent, min_amount, usage_count, active)
                VALUES (?, ?, ?, ?, ?)
                """,
                (code, percent, min_amount, usage_cnt, active),
            )
            conn.commit()
    await ws_manager.broadcast({"event": "promos_updated"})
    return {"ok": True, "promos": db_fetch_promos()}


@app.delete("/api/promos/{code}")
async def delete_promo(code: str) -> dict[str, Any]:
    clean = code.strip().upper()
    if USE_POSTGRES:
        with get_pg_conn() as conn:
            conn.execute("DELETE FROM promo_codes WHERE code = %s", (clean,))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.execute("DELETE FROM promo_codes WHERE code = ?", (clean,))
            conn.commit()
    await ws_manager.broadcast({"event": "promos_updated"})
    return {"ok": True, "promos": db_fetch_promos()}


@app.get("/api/customers")
async def list_customers() -> list[dict[str, Any]]:
    orders = db_fetch_orders()
    cmap: dict[str, dict[str, Any]] = {}
    for o in orders:
        cust = o.get("customer") or {}
        key = str(cust.get("telegram_id") or cust.get("phone") or cust.get("name") or o["id"])
        if key not in cmap:
            cmap[key] = {
                "name": cust.get("name") or "Mijoz",
                "phone": cust.get("phone") or "",
                "telegram_id": cust.get("telegram_id"),
                "username": cust.get("username"),
                "orders_count": 0,
                "total_spent": 0,
                "last_order_at": o.get("createdAt") or "",
            }
        if o.get("status") != "cancelled":
            cmap[key]["orders_count"] += 1
            cmap[key]["total_spent"] += int((o.get("totals") or {}).get("total", 0))
    customers = list(cmap.values())
    for c in customers:
        if c["total_spent"] >= 2000000 or c["orders_count"] >= 3:
            c["segment"] = "VIP"
        elif c["orders_count"] >= 2:
            c["segment"] = "Doimiy"
        else:
            c["segment"] = "Yangi"
    customers.sort(key=lambda x: x["total_spent"], reverse=True)
    return customers


@app.post("/api/broadcast")
async def send_broadcast(body: BroadcastPayload) -> dict[str, Any]:
    text = body.text.strip()
    if not text:
        raise HTTPException(status_code=400, detail="Xabar matni bo'sh")
    customers = await list_customers()
    tg_ids = {str(c["telegram_id"]) for c in customers if c.get("telegram_id")}
    markup = {
        "inline_keyboard": [
            [{"text": "🛍️ Do'konni ochish", "web_app": {"url": WEBAPP_URL}}]
        ]
    }
    sent = 0
    formatted = f"✨ <b>KATTA BOLLAR | ANDIJON</b>\n\n{text}"
    for tid in tg_ids:
        ok = await send_telegram_message(tid, formatted, reply_markup=markup)
        if ok:
            sent += 1
    return {"ok": True, "sent_count": sent, "total_targets": len(tg_ids)}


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
            # Decrement product stock & increment promo usage
            for it in order.items:
                pid = it.get("id")
                qty = int(it.get("qty", 1))
                if pid:
                    conn.execute("UPDATE products SET stock = GREATEST(0, stock - %s) WHERE id = %s", (qty, pid))
            if order.promo:
                conn.execute("UPDATE promo_codes SET usage_count = usage_count + 1 WHERE code = %s", (order.promo.upper(),))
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
            for it in order.items:
                pid = it.get("id")
                qty = int(it.get("qty", 1))
                if pid:
                    conn.execute("UPDATE products SET stock = MAX(0, stock - ?) WHERE id = ?", (qty, pid))
            if order.promo:
                conn.execute("UPDATE promo_codes SET usage_count = usage_count + 1 WHERE code = ?", (order.promo.upper(),))
            conn.commit()

    total_fmt = f"{int(order.totals.get('total', 0)):,}".replace(",", " ")
    now_time = datetime.now().strftime("%H:%M")
    confirm_msg = f"✅ Buyurtmangiz #{order.id} ({total_fmt} so'm) qabul qilindi! Tez orada operatorimiz bog'lanadi."
    db_insert_chat("admin", confirm_msg, now_time)

    items_lines = "\n".join(
        f"• {i.get('name')} ({i.get('size')}, {i.get('color')}) × {i.get('qty')}"
        for i in order.items
    )
    username = order.customer.get("username")
    user_handle = f" (@{username})" if username else ""
    admin_text = (
        f"🛍️ <b>YANGI ZAKAZ #{order.id}</b>\n\n"
        f"👤 <b>Mijoz:</b> {order.customer.get('name')}{user_handle}\n"
        f"📞 <b>Tel:</b> {order.customer.get('phone')}\n"
        f"📍 <b>Usul:</b> {order.branch}\n"
        f"💳 <b>To'lov:</b> {order.payment}\n"
        f"🎟️ <b>Promokod:</b> {order.promo or '—'}\n"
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
            row = conn.execute("SELECT status, customer_json, items_json FROM orders WHERE id = %s", (order_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            prev_status = row["status"]
            conn.execute("UPDATE orders SET status = %s WHERE id = %s", (body.status, order_id))
            # Restore stock if transitioning to cancelled
            if body.status == "cancelled" and prev_status != "cancelled":
                for it in json.loads(row["items_json"]):
                    if it.get("id"):
                        conn.execute("UPDATE products SET stock = stock + %s WHERE id = %s", (int(it.get("qty", 1)), it["id"]))
            conn.commit()
    else:
        with sqlite3.connect(DB_PATH) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT status, customer_json, items_json FROM orders WHERE id = ?", (order_id,)).fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Order not found")
            prev_status = row["status"]
            conn.execute("UPDATE orders SET status = ? WHERE id = ?", (body.status, order_id))
            if body.status == "cancelled" and prev_status != "cancelled":
                for it in json.loads(row["items_json"]):
                    if it.get("id"):
                        conn.execute("UPDATE products SET stock = stock + ? WHERE id = ?", (int(it.get("qty", 1)), it["id"]))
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
