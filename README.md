# Voucher Bot - Fixed Version

## ပြောင်းလဲချက်များ (Changes)

### 🔴 Critical Fixes
1. **Async Database** - `sqlite3` (blocking) → `aiosqlite` (async)
2. **Recheck Bug** - Recheck လုပ်ရင် data ပျက်ဆီးတဲ့ bug ပြင်ထား
3. **Deduplication** - တူညီတဲ့ code ထပ်ခါထပ်ခါ မစစ်တော့ဘူး
4. **Message Deleted** - Message ဖျက်ခံရရင် auto recreate လုပ်တယ်
5. **Admin Check Callback** - Resume/New Scan button မှာ admin check ထည့်ထား
6. **Token Regex** - `token=([^&]+)` (better matching)
7. **Relative Redirect** - `urljoin()` သုံးပြီး relative redirect follow လုပ်တယ်
8. **MAC Append** - URL မှာ `mac=` မပါရင် auto append လုပ်တယ်

### 🟡 New Features
- `/id` - Chat ID ကြည့်ရန်
- `/export` - Codes တွေ .txt file အနေနဲ့ download
- `/clear_limited` - Limited codes သပ်သပ်ဖျက်ရန်
- Real-time `/status` - Speed, checked count, ETA စဉ်းစား
- Health Check JSON - Web endpoint မှာ JSON response
- Log Level Fixed - INFO → DEBUG (flood မဖြစ်အောင်)

### 🟢 Commands
```
/start        - Bot စတင်
/help         - အသုံးပြုနည်း
/id           - Chat ID ကြည့်
/setup <url>  - Session URL ထည့်
/brute <mode> <length> [target] - ရှာဖွေ
/stop         - ရပ်တန့်
/resume       - ပြန်စ
/status       - အခြေအနေ
/saved        - ရလဒ်များ
/delete_saved - ရလဒ်ဖျက်
/clear_limited- Limited codes ဖျက်
/recheck      - Success codes ပြန်စစ်
/export       - File download
/notify       - Notification ON/OFF
```

## Installation

```bash
pip install -r requirements.txt
```

## Running

```bash
# Set environment variables
export BOT_TOKEN="your_token"
export ADMIN_ID="your_chat_id"

# Or use .env file
cp .env.example .env
# Edit .env with your values

# Run
python voucher_bot_fixed.py
```

## Docker (Optional)

```dockerfile
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install -r requirements.txt
COPY voucher_bot_fixed.py .
ENV BOT_TOKEN="" ADMIN_ID=""
CMD ["python", "voucher_bot_fixed.py"]
```
