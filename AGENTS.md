# AGENTS.md — KATTA BOLLAR | ANDIJON Telegram Mini App

## Loyiha maqsadi
Andijondagi **KATTA BOLLAR | ANDIJON** (`@kattabollarandijon`) erkaklar kiyim do'koni uchun **Telegram Mini App (WebApp)** + **FastAPI Backend** + **aiogram 3 Bot** tizimi.

## Fayllar tuzilmasi
- `index.html` — iOS 26 / YouTube **"Liquid Glass"** (shisha / prozrachniy) dizaynidagi to'liq frontend (Mijoz do'koni + Admin paneli + Telegram WebApp SDK).
- `server.py` — FastAPI server (`/` orqali `index.html` ni uzatadi, `/api/orders`, `/api/orders/{id}/status`, `/api/chat` endpointlari, SQLite baza va Telegram Bot API bildirishnomalari).
- `bot.py` — `aiogram 3` Telegram bot (`/start` WebApp tugmasi, zakaz statusini inline tugma orqali boshqarish).
- `requirements.txt` — Python kutubxonalari.
- `.env.example` — Muhit o'zgaruvchilari shabloni.

## Muhim dizayn qoidalari (Buzilmasin!)
1. `index.html` dagi **Liquid Glass** dizayn tizimini (`backdrop-filter: blur(28px)`, ambient orbs, `.liquid-btn` yaltirash va `scale(0.95)` press animatsiyasi, suzuvchi top bar va bottom capsule nav) saqlab qol.
2. Asosiy brend ranglari: Qora fon (`#07080d`) + Tillarang (`#d4af6a` / `#f2d59b`).
3. Barcha UI matnlari o'zbek tilida bo'lsin.

## Keyingi rivojlantirish vazifalari (Antigravity uchun)
1. **PostgreSQL integratsiyasi:** Production (masalan, Railway) uchun `sqlite3` o'rniga `DATABASE_URL` orqali PostgreSQL (SQLAlchemy/asyncpg) ulash.
2. **Admin autentifikatsiya:** Telegram `initData` HMAC-SHA256 tekshiruvi orqali faqat `ADMIN_CHAT_ID` egasiga Admin panelini ko'rsatish.
3. **Katalog boshqaruvi (CRUD):** Admin panelga yangi mahsulot qo'shish, narx/o'lcham tahrirlash va rasm yuklash funksiyalarini qo'shish.
4. **Click / Payme to'lov integratsiyasi:** Real to'lov havolalari yoki Telegram Payments ulash.
5. **Deploy:** `Procfile` / `Dockerfile` tayyorlab, FastAPI + botni birga HTTPS serverda ishga tushirish.
