import asyncio
import html
from hmac import compare_digest
import json
import os
import ssl
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException, Query, Request

# ==================== CẤU HÌNH TỪ BIẾN MÔI TRƯỜNG VERCEL ====================
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
CRON_SECRET = os.environ.get("CRON_SECRET", "").strip()

# Tự động nhận biến môi trường từ Upstash Redis / Vercel KV
REDIS_URL = (
    os.environ.get("UPSTASH_REDIS_REST_URL")
    or os.environ.get("KV_REST_API_URL")
    or ""
).strip().rstrip("/")
REDIS_TOKEN = (
    os.environ.get("UPSTASH_REDIS_REST_TOKEN")
    or os.environ.get("KV_REST_API_TOKEN")
    or ""
).strip()

# Telegram User ID của chủ bot. Thiếu cấu hình thì khóa các lệnh.
OWNER_RAW = os.environ.get("OWNER_USER_ID", "").strip()
OWNER_USER_ID = int(OWNER_RAW) if OWNER_RAW.isascii() and OWNER_RAW.isdecimal() else 0

REQUEST_TIMEOUT = 12.0  # Timeout mỗi request (giây)
REDIS_DATA_KEY = "tele_web_monitor_data"
LOCK_KEY = "tele_web_monitor_cron_lock"
VN_TZ = timezone(timedelta(hours=7))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
}

app = FastAPI()

# ==================== LƯU TRỮ DỮ LIỆU (UPSTASH REDIS) ====================
def default_data() -> dict:
    return {
        "chat_id": None,
        "urls": [],
        "proxies": {
            "Viettel": os.environ.get("PROXY_VIETTEL", "").strip(),
            "Mobifone": os.environ.get("PROXY_MOBIFONE", "").strip(),
            "Vinaphone": os.environ.get("PROXY_VINAPHONE", "").strip(),
        },
    }


async def load_data() -> dict:
    if not REDIS_URL or not REDIS_TOKEN:
        return default_data()
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                REDIS_URL,
                headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
                json=["GET", REDIS_DATA_KEY],
            )
            raw = resp.json().get("result")
            if raw:
                data = json.loads(raw)
                data.setdefault("chat_id", None)
                data.setdefault("urls", [])
                data["proxies"] = {
                    **default_data()["proxies"],
                    **data.get("proxies", {}),
                }
                for name, value in default_data()["proxies"].items():
                    if data["proxies"].get(name) == "":
                        data["proxies"][name] = value
                return data
    except Exception as e:
        print(f"[Redis Load Error] {e}")
    return default_data()


async def save_data(data: dict) -> bool:
    if not REDIS_URL or not REDIS_TOKEN:
        return False
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                REDIS_URL,
                headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
                json=["SET", REDIS_DATA_KEY, json.dumps(data, ensure_ascii=False)],
            )
            return resp.status_code == 200
    except Exception as e:
        print(f"[Redis Save Error] {e}")
        return False


async def redis_command(*args: str | int) -> object | None:
    if not REDIS_URL or not REDIS_TOKEN:
        raise RuntimeError("Upstash Redis is not configured")

    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.post(
            REDIS_URL,
            headers={"Authorization": f"Bearer {REDIS_TOKEN}"},
            json=list(args),
        )
        resp.raise_for_status()
        payload = resp.json()
        if not isinstance(payload, dict) or payload.get("error"):
            raise RuntimeError(f"Redis command failed: {payload}")
        return payload.get("result")


def is_authorized(user_id: int) -> bool:
    return OWNER_USER_ID > 0 and compare_digest(str(user_id), str(OWNER_USER_ID))


def mask_proxy(proxy_url: str | None) -> str:
    if not proxy_url:
        return "Chưa cấu hình"
    try:
        parsed = urlparse(proxy_url)
        if parsed.password:
            return proxy_url.replace(f":{parsed.password}@", ":****@")
        return proxy_url
    except Exception:
        return "***"

# ==================== GỬI TIN NHẮN TELEGRAM ====================
async def send_tele(chat_id: int, text: str) -> None:
    if not BOT_TOKEN or not chat_id:
        return
    api_url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(
            api_url,
            json={
                "chat_id": chat_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
        )

# ==================== LOGIC CHECK WEB 3 NHÀ MẠNG ====================
def classify_http_status(code: int) -> tuple[bool, str]:
    if 200 <= code < 400:
        return True, f"Bình thường (HTTP {code})"

    error_map = {
        400: "Lỗi HTTP 400 (Bad Request)",
        401: "Lỗi HTTP 401 (Yêu cầu đăng nhập)",
        403: "Lỗi HTTP 403 (Bị chặn truy cập / Cloudflare Firewall)",
        404: "Lỗi HTTP 404 (Không tìm thấy trang)",
        429: "Lỗi HTTP 429 (Quá nhiều request / Rate Limit)",
        500: "Lỗi Host 500 (Internal Server Error)",
        502: "Lỗi Host 502 (Bad Gateway - Server/Backend sập)",
        503: "Lỗi Host 503 (Service Unavailable - Quá tải/Bảo trì)",
        504: "Lỗi Host 504 (Gateway Timeout - Server phản hồi quá lâu)",
        520: "Lỗi Cloudflare 520 (Host trả lỗi không xác định)",
        521: "Lỗi Cloudflare 521 (Web Server đang tắt / từ chối kết nối)",
        522: "Lỗi Cloudflare 522 (Kết nối tới Host gốc bị Timeout)",
        523: "Lỗi Cloudflare 523 (Không thể tìm thấy Host gốc)",
        524: "Lỗi Cloudflare 524 (Host gốc xử lý quá lâu)",
        525: "Lỗi Cloudflare 525 (Lỗi bắt tay SSL với Host gốc)",
        526: "Lỗi Cloudflare 526 (Chứng chỉ SSL Host gốc không hợp lệ)",
    }
    return False, error_map.get(code, f"Lỗi HTTP {code}")


async def check_one_isp(url: str, isp_name: str, proxy_url: str | None) -> dict:
    start = time.perf_counter()
    try:
        async with httpx.AsyncClient(
            proxy=proxy_url if proxy_url else None,
            timeout=httpx.Timeout(REQUEST_TIMEOUT, connect=9.0),
            follow_redirects=True,
            headers=HEADERS,
            trust_env=False,
        ) as client:
            resp = await client.get(url)
            elapsed_ms = int((time.perf_counter() - start) * 1000)

            ok, desc = classify_http_status(resp.status_code)

            orig_host = urlparse(url).netloc.lower().replace("www.", "")
            final_host = urlparse(str(resp.url)).netloc.lower().replace("www.", "")
            extra_note = ""
            if ok and orig_host and final_host and orig_host != final_host:
                extra_note = f" ⚠️ Chuyển hướng -> {final_host}"

            return {
                "isp": isp_name,
                "ok": ok,
                "detail": f"{desc} ({elapsed_ms}ms){extra_note}",
            }

    except httpx.ProxyError as e:
        return {
            "isp": isp_name,
            "ok": False,
            "detail": f"⚠️ LỖI PROXY (Proxy die hoặc sai user/pass: {str(e)[:80]})",
        }
    except httpx.ConnectTimeout:
        return {
            "isp": isp_name,
            "ok": False,
            "detail": f"Lỗi Connect Timeout (>{int(REQUEST_TIMEOUT)}s - Host chết hoặc nhà mạng chặn drop gói tin)",
        }
    except httpx.ReadTimeout:
        return {
            "isp": isp_name,
            "ok": False,
            "detail": f"Lỗi Read Timeout (>{int(REQUEST_TIMEOUT)}s - Host phản hồi quá chậm)",
        }
    except httpx.RemoteProtocolError:
        return {
            "isp": isp_name,
            "ok": False,
            "detail": "Lỗi ngắt kết nối đột ngột (Dấu hiệu nhà mạng chặn DPI hoặc Host reset)",
        }
    except (httpx.ConnectError, ssl.SSLError) as e:
        err_str = f"{e} {getattr(e, '__cause__', '')}".lower()
        if any(k in err_str for k in ["getaddrinfo", "name or service", "nodename", "dns"]):
            reason = "Lỗi DNS (Không phân giải được tên miền / Nhà mạng chặn DNS)"
        elif any(k in err_str for k in ["ssl", "certificate", "tls", "handshake"]):
            reason = "Lỗi SSL/HTTPS (Chứng chỉ hết hạn, sai SSL hoặc bị chặn HTTPS)"
        elif "reset" in err_str or "eof" in err_str:
            reason = "Lỗi Connection Reset (Dấu hiệu nhà mạng chặn DPI hoặc Firewall Host chặn)"
        elif "refused" in err_str:
            reason = "Lỗi Connection Refused (Host/Port đang đóng hoặc Server sập)"
        else:
            reason = f"Lỗi kết nối Host ({str(e)[:90]})"
        return {"isp": isp_name, "ok": False, "detail": reason}
    except Exception as e:
        return {
            "isp": isp_name,
            "ok": False,
            "detail": f"Lỗi không xác định ({type(e).__name__}: {str(e)[:90]})",
        }


async def _collect_check_report(
    data: dict,
) -> tuple[list[str], dict[str, tuple[str, str]]]:
    urls = data.get("urls", [])
    proxies = data.get("proxies", {})

    active_isps = {k: v for k, v in proxies.items() if v and v.strip()}
    has_configured_proxy = bool(active_isps)
    if not active_isps:
        active_isps = {"Direct (IP Vercel)": None}

    now_str = datetime.now(VN_TZ).strftime("%H:%M:%S %d/%m/%Y")
    report: dict[str, tuple[str, str]] = {}

    # Chạy song song toàn bộ (URL x Nhà mạng) để xong trong vài giây
    async def check_url_all_isps(url: str) -> tuple[str, str, str, str]:
        tasks = [
            check_one_isp(url, isp_name, proxy_url)
            for isp_name, proxy_url in active_isps.items()
        ]
        results = await asyncio.gather(*tasks)

        all_ok = all(r["ok"] for r in results)
        header_icon = "🟢" if all_ok else "🔴"
        header_status = "BÌNH THƯỜNG" if all_ok else "GẶP SỰ CỐ"

        lines = [f"{header_icon} <b>{html.escape(url)}</b> — <b>{header_status}</b>"]
        for r in results:
            icon = "✅" if r["ok"] else "❌"
            lines.append(
                f"   {icon} <b>{html.escape(r['isp'])}:</b> {html.escape(r['detail'])}"
            )
        status = "unknown" if not has_configured_proxy else ("ok" if all_ok else "error")
        detail = "; ".join(r["detail"] for r in results)
        return url, status, "\n".join(lines), detail

    checks = await asyncio.gather(*(check_url_all_isps(u) for u in urls))
    blocks = []
    for url, status, block, detail in checks:
        report[url] = (status, detail)
        blocks.append(block)

    # Chia tin nhắn dưới 3800 ký tự tránh vượt giới hạn Telegram
    messages = []
    current_msg = f"📡 <b>BÁO CÁO GIÁM SÁT WEB</b>\n🕒 <i>{now_str} (VN)</i>\n" + ("─" * 28)
    for block in blocks:
        if len(current_msg) + len(block) + 2 > 3800:
            messages.append(current_msg)
            current_msg = block
        else:
            current_msg += "\n\n" + block
    messages.append(current_msg)
    return messages, report


async def run_full_check(data: dict) -> list[str]:
    messages, _ = await _collect_check_report(data)
    return messages


async def scheduled_check(data: dict) -> dict[str, tuple[str, str]]:
    messages, report = await _collect_check_report(data)
    chat_id = data.get("chat_id")
    for message in messages:
        await send_tele(chat_id, message)
    return report

# ==================== XỬ LÝ LỆNH TELEGRAM ====================
async def handle_command(chat_id: int, user_id: int, text: str) -> None:
    if not is_authorized(user_id):
        await send_tele(chat_id, "⛔ Bạn không có quyền sử dụng bot này.")
        return

    parts = text.strip().split()
    if not parts:
        return

    # Tách lệnh (hỗ trợ cả /add@tenbot trong Group)
    cmd = parts[0].split("@")[0].lower()
    args = parts[1:]

    if cmd in ("/start", "/help"):
        data = await load_data()
        data["chat_id"] = chat_id
        saved = await save_data(data)
        db_warn = "" if saved else "\n⚠️ <b>Lưu ý:</b> Chưa kết nối Upstash Redis trên Vercel nên dữ liệu sẽ không được lưu!"
        msg = (
            f"✅ <b>Đã kích hoạt Bot giám sát web (Vercel)!</b>\n"
            f"📌 Chat ID nhận báo cáo: <code>{chat_id}</code>{db_warn}\n\n"
            f"<b>Danh sách lệnh:</b>\n"
            f"• <code>/add https://example.com</code> — Thêm URL cần check\n"
            f"• <code>/del 1</code> hoặc <code>/del https://...</code> — Xóa URL\n"
            f"• <code>/list</code> — Xem danh sách URL đang theo dõi\n"
            f"• <code>/check</code> — Kiểm tra ngay lập tức\n"
            f"• <code>/setproxy Viettel http://user:pass@ip:port</code> — Gắn Proxy nhà mạng\n"
            f"• <code>/proxies</code> — Xem cấu hình Proxy hiện tại"
        )
        await send_tele(chat_id, msg)

    elif cmd == "/add":
        if not args:
            await send_tele(chat_id, "❗ Vui lòng nhập URL. VD:\n<code>/add https://google.com</code>")
            return

        data = await load_data()
        if not data.get("chat_id"):
            data["chat_id"] = chat_id

        added, skipped = [], []
        for raw_url in args:
            url = raw_url.strip()
            if not url.startswith(("http://", "https://")):
                url = "https://" + url
            parsed = urlparse(url)
            if not parsed.netloc or "." not in parsed.netloc:
                skipped.append(f"{raw_url} (không hợp lệ)")
                continue
            if url in data["urls"]:
                skipped.append(f"{url} (đã tồn tại)")
            else:
                data["urls"].append(url)
                added.append(url)

        await save_data(data)
        reply = []
        if added:
            reply.append("✅ <b>Đã thêm:</b>\n" + "\n".join(f"• {html.escape(u)}" for u in added))
        if skipped:
            reply.append("⚠️ <b>Bỏ qua:</b>\n" + "\n".join(f"• {html.escape(u)}" for u in skipped))
        await send_tele(chat_id, "\n".join(reply))

    elif cmd == "/del":
        if not args:
            await send_tele(chat_id, "❗ Nhập URL hoặc số thứ tự (xem bằng /list). VD: <code>/del 1</code>")
            return

        data = await load_data()
        urls = data.get("urls", [])
        target = args[0].strip()
        removed = None

        if target.isdigit():
            idx = int(target) - 1
            if 0 <= idx < len(urls):
                removed = urls.pop(idx)
        else:
            check_url = target if target.startswith(("http://", "https://")) else "https://" + target
            if target in urls:
                urls.remove(target)
                removed = target
            elif check_url in urls:
                urls.remove(check_url)
                removed = check_url

        if removed:
            await save_data(data)
            await send_tele(chat_id, f"🗑 Đã xóa: <b>{html.escape(removed)}</b>")
        else:
            await send_tele(chat_id, "❌ Không tìm thấy URL hoặc số thứ tự đó.")

    elif cmd == "/list":
        data = await load_data()
        urls = data.get("urls", [])
        if not urls:
            await send_tele(chat_id, "📭 Danh sách trống. Dùng <code>/add https://...</code> để thêm.")
            return
        lines = ["📋 <b>DANH SÁCH URL ĐANG THEO DÕI:</b>\n"]
        for i, url in enumerate(urls, 1):
            lines.append(f"{i}. {html.escape(url)}")
        await send_tele(chat_id, "\n".join(lines))

    elif cmd == "/check":
        data = await load_data()
        if not data.get("urls"):
            await send_tele(chat_id, "📭 Chưa có URL nào để check. Dùng /add trước nhé.")
            return
        await send_tele(chat_id, "⏳ Đang kiểm tra qua các nhà mạng, đợi vài giây...")
        messages = await run_full_check(data)
        for m in messages:
            await send_tele(chat_id, m)

    elif cmd == "/setproxy":
        if len(args) < 2:
            await send_tele(
                chat_id,
                "❗ Cú pháp:\n"
                "<code>/setproxy Viettel http://user:pass@ip:port</code>\n"
                "<code>/setproxy Mobifone socks5://user:pass@ip:port</code>\n"
                "Tắt proxy: <code>/setproxy Viettel off</code>",
            )
            return

        isp_name = args[0].strip()
        proxy_val = args[1].strip()
        data = await load_data()

        if proxy_val.lower() in ("off", "none", "del", "xoa"):
            data["proxies"][isp_name] = None
            await save_data(data)
            await send_tele(chat_id, f"🗑 Đã tắt/xóa proxy của <b>{html.escape(isp_name)}</b>.")
            return

        if not proxy_val.startswith(("http://", "https://", "socks5://", "socks5h://")):
            proxy_val = "http://" + proxy_val

        data["proxies"][isp_name] = proxy_val
        await save_data(data)
        await send_tele(
            chat_id,
            f"✅ Đã cập nhật Proxy cho <b>{html.escape(isp_name)}</b>:\n<code>{html.escape(mask_proxy(proxy_val))}</code>",
        )

    elif cmd == "/proxies":
        data = await load_data()
        proxies = {**default_data()["proxies"], **data.get("proxies", {})}
        for name, value in default_data()["proxies"].items():
            if proxies.get(name) == "":
                proxies[name] = value
        lines = ["🌐 <b>CẤU HÌNH PROXY NHÀ MẠNG:</b>\n"]
        for isp, p in proxies.items():
            status = "🟢" if p else "⚪"
            lines.append(f"{status} <b>{html.escape(isp)}:</b> <code>{html.escape(mask_proxy(p))}</code>")
        lines.append("\n<i>(Cần ít nhất một proxy có IP ra tại Việt Nam để xác minh trạng thái web)</i>")
        await send_tele(chat_id, "\n".join(lines))

# ==================== CÁC ROUTE API TRÊN VERCEL ====================
@app.get("/")
async def home():
    return {
        "status": "running",
        "bot_token_configured": bool(BOT_TOKEN),
        "redis_configured": bool(REDIS_URL and REDIS_TOKEN),
    }


@app.post("/api/webhook")
async def telegram_webhook(request: Request):
    # Xác thực request đúng là từ Telegram gửi tới
    if CRON_SECRET:
        tg_secret = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
        if tg_secret != CRON_SECRET:
            raise HTTPException(status_code=403, detail="Invalid secret token")

    try:
        update = await request.json()
    except Exception:
        return {"ok": True}

    msg = update.get("message") or {}
    text = msg.get("text", "")
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    sender = msg.get("from") or {}
    user_id = sender.get("id")

    if chat_id and isinstance(user_id, int) and not isinstance(user_id, bool) and text.startswith("/"):
        await handle_command(chat_id, user_id, text)

    return {"ok": True}


@app.get("/api/cron")
async def cron_check(request: Request, secret: str = Query(default="")):
    # Hỗ trợ xác thực bằng ?secret=... hoặc Header Authorization: Bearer ...
    auth_header = request.headers.get("Authorization", "")
    bearer = auth_header.replace("Bearer ", "").strip() if auth_header.startswith("Bearer ") else ""

    if CRON_SECRET and secret != CRON_SECRET and bearer != CRON_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")

    data = await load_data()
    chat_id = data.get("chat_id")
    urls = data.get("urls", [])

    if not chat_id or not urls:
        return {"status": "skipped", "reason": "Chưa cấu hình chat_id (/start) hoặc danh sách URL trống"}

    lock_token = uuid4().hex
    if not await redis_command("SET", LOCK_KEY, lock_token, "NX", "EX", 300):
        return {"status": "skipped", "reason": "Một đợt kiểm tra đang chạy"}

    try:
        async with asyncio.timeout(270):
            report = await scheduled_check(data)
        return {
            "status": "ok",
            "checked_urls": len(report),
            "unverified_urls": sum(status == "unknown" for status, _ in report.values()),
        }
    finally:
        await redis_command(
            "EVAL",
            "if redis.call('GET',KEYS[1]) == ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0",
            1, LOCK_KEY, lock_token,
        )


@app.get("/api/set-webhook")
async def setup_webhook(request: Request, secret: str = Query(default="")):
    """Mở link này 1 lần trên trình duyệt sau khi deploy để tự động kết nối Bot Telegram với Vercel."""
    if CRON_SECRET and secret != CRON_SECRET:
        raise HTTPException(status_code=401, detail="Sai secret")
    if not BOT_TOKEN:
        raise HTTPException(status_code=500, detail="Chưa cài biến môi trường BOT_TOKEN")

    host = request.headers.get("x-forwarded-host") or request.headers.get("host")
    webhook_url = f"https://{host}/api/webhook"

    payload = {"url": webhook_url}
    if CRON_SECRET:
        payload["secret_token"] = CRON_SECRET

    async with httpx.AsyncClient(timeout=15.0) as client:
        resp = await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/setWebhook",
            json=payload,
        )
        return {"webhook_url": webhook_url, "telegram_response": resp.json()}