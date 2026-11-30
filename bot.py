import asyncio
import json
import logging
import os
from datetime import datetime
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx
from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    Message,
    ReplyKeyboardMarkup,
    WebAppInfo,
)
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID", "").strip()
WEBAPP_URL = os.getenv("WEBAPP_URL", "https://web-production-74c75460.up.railway.app").strip().rstrip("/")
PORT = os.getenv("PORT", "8000").strip()
_default_api = WEBAPP_URL if WEBAPP_URL and not WEBAPP_URL.endswith("your-domain.up.railway.app") else f"http://127.0.0.1:{PORT}"
API_BASE_URL = os.getenv("API_BASE_URL", _default_api).strip().rstrip("/")

bot = Bot(token=BOT_TOKEN) if (BOT_TOKEN and not BOT_TOKEN.endswith("AAExampleBotTokenHere")) else None
dp = Dispatcher()


def build_user_webapp_url(user_id: int | str | None, user_name: str = "") -> str:
    """Attach uid & uname query params so ReplyKeyboard WebApp buttons always know the user ID."""
    if not user_id:
        return WEBAPP_URL
    parsed = urlparse(WEBAPP_URL)
    q = dict(parse_qsl(parsed.query))
    q["uid"] = str(user_id)
    if user_name:
        q["uname"] = user_name
    return urlunparse(parsed._replace(query=urlencode(q)))


@dp.message(CommandStart())
async def cmd_start(message: Message) -> None:
    uid = message.from_user.id if message.from_user else None
    uname = (message.from_user.full_name or "") if message.from_user else ""
    personal_url = build_user_webapp_url(uid, uname)

    inline_kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [
                InlineKeyboardButton(
                    text="🛍️ KATTA BOLLAR Do'konini ochish",
                    web_app=WebAppInfo(url=personal_url),
                )
            ],
            [
                InlineKeyboardButton(text="📍 Filiallar", callback_data="branches"),
                InlineKeyboardButton(text="📞 Aloqa", callback_data="contact"),
            ],
        ]
    )
    reply_kb = ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="🧥 Do'konni ochish", web_app=WebAppInfo(url=personal_url))]
        ],
        resize_keyboard=True,
    )
    await message.answer(
        "Assalomu alaykum! <b>KATTA BOLLAR | ANDIJON</b> rasmiy do'koniga xush kelibsiz.\n\n"
        "🔥 Klassika • Casual • Sport\n"
        "🎟️ <b>KATTA10</b> promokodi bilan 10% chegirma!\n\n"
        "Quyidagi tugma orqali Mini App katalogini oching:",
        parse_mode="HTML",
        reply_markup=inline_kb,
    )
    await message.answer("Tezkor menyu faollashtirildi 👇", reply_markup=reply_kb)


@dp.callback_query(F.data == "branches")
async def cb_branches(callback: CallbackQuery) -> None:
    await callback.message.answer(
        "📍 <b>Filiallarimiz (Andijon):</b>\n"
        "1️⃣ Gumbaz filiali\n"
        "2️⃣ 1-mikrorayon filiali\n"
        "⏳ Ish vaqti: Har kuni 09:00 — 21:00",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.callback_query(F.data == "contact")
async def cb_contact(callback: CallbackQuery) -> None:
    await callback.message.answer(
        "📞 <b>Aloqa:</b> +998 91 615-07-70\n"
        "📲 Telegram: @kattabollar_uz\n"
        "📸 Instagram: @kattabollarandijon",
        parse_mode="HTML",
    )
    await callback.answer()


@dp.message(Command("javob"))
async def cmd_admin_reply(message: Message) -> None:
    """Admin Telegram botdan '/javob Matn' yozib mijozga Mini App chatga real vaqtda xabar yuborishi."""
    if ADMIN_CHAT_ID and str(message.chat.id) != str(ADMIN_CHAT_ID):
        return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or not parts[1].strip():
        await message.answer("ℹ️ Foydalanish: <code>/javob Xabar matni</code>", parse_mode="HTML")
        return
    reply_text = parts[1].strip()
    now_time = datetime.now().strftime("%H:%M")
    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            await client.post(
                f"{API_BASE_URL}/api/chat",
                json={"sender": "admin", "text": reply_text, "time": now_time},
            )
            await message.answer("✅ Javob Mini App chatga va mijozga yuborildi.")
        except Exception as exc:
            logging.warning("Chat API xatoligi: %s", exc)
            await message.answer("❌ Serverga ulanishda xatolik.")


@dp.message(F.web_app_data)
async def handle_webapp_data(message: Message) -> None:
    """ReplyKeyboard WebApp tugmasi orqali yuborilgan zakazlarni qabul qiladi."""
    try:
        payload = json.loads(message.web_app_data.data)
    except json.JSONDecodeError:
        await message.answer("Buyurtma ma'lumotlarini o'qishda xatolik yuz berdi.")
        return

    order = payload.get("order", payload)
    if isinstance(order.get("customer"), dict) and not order["customer"].get("telegram_id"):
        order["customer"]["telegram_id"] = message.from_user.id if message.from_user else None

    async with httpx.AsyncClient(timeout=10.0) as client:
        try:
            await client.post(f"{API_BASE_URL}/api/orders", json=order)
        except Exception as exc:
            logging.warning("Backend API ga yuborishda xatolik: %s", exc)

    await message.answer(
        f"✅ Rahmat! Buyurtmangiz <b>#{order.get('id', 'NEW')}</b> qabul qilindi.",
        parse_mode="HTML",
    )


@dp.callback_query(F.data.startswith("status:"))
async def handle_status_callback(callback: CallbackQuery) -> None:
    """Admin Telegram ichidan 1 bosishda buyurtma holatini o'zgartirishi."""
    _, order_id, new_status = callback.data.split(":")
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.patch(
            f"{API_BASE_URL}/api/orders/{order_id}/status",
            json={"status": new_status},
        )
    if resp.status_code == 200:
        await callback.answer(f"Buyurtma #{order_id} -> {new_status}", show_alert=False)
        if callback.message:
            await callback.message.reply(
                f"🔄 Buyurtma <b>#{order_id}</b> holati: <b>{new_status}</b>",
                parse_mode="HTML",
            )
    else:
        await callback.answer("Server bilan ulanishda xatolik", show_alert=True)


async def main() -> None:
    if not bot:
        raise RuntimeError("BOT_TOKEN .env faylida ko'rsatilmagan!")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
