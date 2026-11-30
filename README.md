# KATTA BOLLAR | ANDIJON — Telegram Mini App

iOS 26 / YouTube **Liquid Glass** dizaynida qurilgan erkaklar kiyim do'koni uchun Telegram Mini App, FastAPI backend va `aiogram 3` bot loyihasi.

## Ishga tushirish (Antigravity / Lokal)

1. Kutubxonalarni o'rnating:
   ```bash
   pip install -r requirements.txt
   ```
2. `.env.example` faylidan nusxa olib `.env` yarating va `@BotFather` tokeni hamda `ADMIN_CHAT_ID` ni kiriting:
   ```bash
   cp .env.example .env
   ```
3. Backend va Mini App serverini yoqing:
   ```bash
   uvicorn server:app --reload --port 8000
   ```
4. Yangi terminalda Telegram botni ishga tushiring:
   ```bash
   python bot.py
   ```
5. Brauzerda tekshirish uchun: `http://localhost:8000`
