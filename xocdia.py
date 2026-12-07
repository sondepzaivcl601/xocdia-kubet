# xocdia.py
import asyncio
import base64
import hashlib
import inspect
import json
import os
import random
import threading
import time
import urllib.parse
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone

import requests
import websockets
from cryptography.hazmat.primitives import padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from flask import Flask, jsonify, request
from flask_cors import CORS

# ================== CẤU HÌNH ==================
PORTAL_HOST = "portal.qjwqwjhdasjb2ju78.com"
HUB_HOST = "xocdialivestream.qjwqwjhdasjb2ju78.com"
HUB_NAME = "sedieLiveHub"
ORIGIN_URL = "https://play.max789h.vin"

# Khóa mã hóa DeviceCipher trích xuất trực tiếp từ bundle client play.max789h.vin (DevicePayloadCrypto)
DEVICE_PAYLOAD_ENC_KEY = "93038d2004605f7495cd5766566826a208730845bc91b7cbdb02ff7094802d02"

# ===== CẤU HÌNH AUTO REFRESH ACCESS_TOKEN (Tài khoản phụ / acc clone không bật OTP) =====
# Đã gán trực tiếp tài khoản theo yêu cầu
ACCOUNT_USERNAME = os.environ.get("XOCDIA_USER", "dndcc1").strip()
ACCOUNT_PASSWORD = os.environ.get("XOCDIA_PASS", "12345678").strip()

# Giữ cố định 1 DeviceId UUID cho máy để server không coi là thiết bị lạ mỗi lần refresh
DEVICE_ID_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".xocdia_device_id")

# Token dự phòng ban đầu (nếu chưa điền ACCOUNT_USERNAME / ACCOUNT_PASSWORD)
TOKEN_OR_URL = os.environ.get(
    "XOCDIA_TOKEN",
    "05%2F7JlwSPGyptjDpcOerT5wBlVRgIw8UB3UwDAmuWFJZrgPMns1LQOX7sud4BPJw%2Bfo%2B3Hs0tvqOymxCz3mU8Ppq7w9XQJGYqKhMYCRI3se8U0a9fFBqgRMy5o079uHK3DB5YmnSxD%2BnvLnsZVphy%2BZgXyBNXMHQtJVtfygOoX6xhIF1c3mzZAulnVBhyKSNLAp4yOpkaXPOtT8PuCBCbgsm0fSR8DIrTxG5FikLFlLEqz%2Br8LNzqUenkjv20%2F0RmpAB5VBQ3nbnjklFExiNlr%2BNjes4WTWJCoAnEaubqYUr2tAlKyRzmqtodqSdaZN3ngxl1i0nkq%2F9NHrbJR9U18Aq7Pqw%2BA4%2Ftzpid1ZU0rXfoqzzrV35gyASxK9n1JTUcLfkSs0bsbd6YgMjpXz9VI62EV%2B3pCIk6zvmAa95vyg6l271OAUXfEpN9DRrQRKs.f84d50e1f714b73fbec13fd121ec094dcfcd28fc82732b63f82b7b1101af61c9",
)

FLASK_PORT = 4199
MAX_HISTORY = 30
PING_INTERVAL = 5
LOGIN_COOLDOWN_SECONDS = 15
VERBOSE_WS_LOG = False  # Đặt True nếu muốn in toàn bộ raw WS frame

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/135.0.0.0 Safari/537.36"
)

HTTP_HEADERS = {
    "User-Agent": USER_AGENT,
    "Origin": ORIGIN_URL,
    "Referer": f"{ORIGIN_URL}/",
    "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8,en;q=0.7",
    "Cache-Control": "no-cache",
    "Pragma": "no-cache",
}

WS_HEADERS = {
    "User-Agent": USER_AGENT,
    "Origin": ORIGIN_URL,
    "Pragma": "no-cache",
    "Cache-Control": "no-cache",
    "Accept-Language": HTTP_HEADERS["Accept-Language"],
}

# ================== FLASK APP ==================
app = Flask(__name__)
CORS(app)

# ----- State Xóc Đĩa (phiên gần nhất đã mở bát) -----
latest_xocdia = {
    "phien": None,
    "dice_1": None,
    "dice_2": None,
    "dice_3": None,
    "dice_4": None,
    "chips_data": None,
    "tong_do": None,
    "ket_qua": None,
    "cua_thang": [],
    "big_gate": None,
    "small_gate": None,
    "jackpot": None,
    "total_bet": {
        "odd": None,
        "even": None,
        "three_up": None,
        "three_down": None,
        "four_up": None,
        "four_down": None,
        "sap_doi": None,
    },
    "phrase": None,
    "elapsed": None,
    "update_at": None,
}
history_xocdia = deque(maxlen=MAX_HISTORY)

# ----- State phiên đang chạy (realtime mỗi giây) -----
live_status = {
    "connected": False,
    "authenticated": False,
    "auto_refresh_enabled": bool(ACCOUNT_USERNAME and ACCOUNT_PASSWORD),
    "last_token_refresh_at": None,
    "last_auth_error": None,
    "account": None,
    "phien_hien_tai": None,
    "phrase": None,
    "elapsed": None,
    "online_players": None,
    "jackpot": None,
    "total_bet": {
        "odd": None,
        "even": None,
        "three_up": None,
        "three_down": None,
        "four_up": None,
        "four_down": None,
        "sap_doi": None,
    },
    "roadmap_tong_do": [],
    "update_at": None,
}

_last_session = None
_reconnect_event: asyncio.Event | None = None
_token_expired_event: asyncio.Event | None = None
_ws_loop: asyncio.AbstractEventLoop | None = None
_auto_login_blocked_reason: str | None = None
_last_login_attempt_ts: float = 0.0


# ================== UTILS & AUTO-LOGIN ==================
def get_utc7():
    return datetime.now(timezone(timedelta(hours=7))).strftime("%Y-%m-%d %H:%M:%S")


def get_or_create_device_id() -> str:
    try:
        if os.path.exists(DEVICE_ID_FILE):
            saved = open(DEVICE_ID_FILE, encoding="utf-8").read().strip()
            if saved:
                return saved
        new_id = str(uuid.uuid4())
        with open(DEVICE_ID_FILE, "w", encoding="utf-8") as f:
            f.write(new_id)
        return new_id
    except Exception:
        return str(uuid.uuid4())


def build_device_cipher(username: str, device_id: str) -> str:
    """
    Tạo DeviceCipher đúng chuẩn DevicePayloadCrypto của play.max789h.vin:
      - passphrase = DEVICE_PAYLOAD_ENC_KEY + "\\x1e" + username.strip().lower()
      - key = SHA256(passphrase) (32 bytes -> AES-256-CBC, PKCS7)
      - output = Base64(IV_16_bytes + ciphertext)
    """
    device_obj = {
        "DeviceId": device_id,
        "IsEmulator": False,
        "Platform": "web",
        "Model": USER_AGENT,
        "OsVersion": "",
        "AppVersion": "",
        "Locale": "vi-vn",
        "ScreenWidth": "1536",
        "ScreenHeight": "864",
        "Brand": "",
    }
    raw_json = json.dumps(device_obj, separators=(",", ":")).encode("utf-8")
    passphrase = f"{DEVICE_PAYLOAD_ENC_KEY}\x1e{username.strip().lower()}".encode("utf-8")
    aes_key = hashlib.sha256(passphrase).digest()
    iv = os.urandom(16)

    padder = padding.PKCS7(128).padder()
    padded = padder.update(raw_json) + padder.finalize()

    encryptor = Cipher(algorithms.AES(aes_key), modes.CBC(iv)).encryptor()
    ciphertext = encryptor.update(padded) + encryptor.finalize()
    return base64.b64encode(iv + ciphertext).decode("ascii")


def extract_encoded_access_token(token_or_url: str) -> str:
    """Trích xuất access_token từ token raw/encoded hoặc từ URL negotiate/connect."""
    value = (token_or_url or "").strip()
    if not value:
        return ""

    if value.startswith(("ws://", "wss://", "http://", "https://")) or "access_token=" in value:
        parsed = urllib.parse.urlsplit(value)
        qs = urllib.parse.parse_qs(parsed.query)
        if "access_token" in qs and qs["access_token"]:
            raw_token = qs["access_token"][0]
            return urllib.parse.quote(raw_token, safe="._-~!*()")

    raw_token = urllib.parse.unquote(value)
    return urllib.parse.quote(raw_token, safe="._-~!*()")


def is_token_valid_on_portal(token_or_url: str) -> bool:
    """Kiểm tra token hiện tại còn hiệu lực không qua api/Account/GetAccountInfo."""
    encoded = extract_encoded_access_token(token_or_url)
    if not encoded:
        return False
    try:
        url = f"https://{PORTAL_HOST}/api/Account/GetAccountInfo?access_token={encoded}"
        resp = requests.get(
            url,
            headers={**HTTP_HEADERS, "Content-Type": "application/json; charset=UTF-8"},
            timeout=10,
        )
        if resp.status_code != 200:
            return False
        data = resp.json()
        return data.get("ResponseCode") == 1
    except Exception:
        # Nếu mạng chập chờn tạm thời thì chưa vội kết luận hết hạn
        return True


def login_and_refresh_token(force: bool = False) -> str:
    """
    Đăng nhập qua POST https://portal.qjwqwjhdasjb2ju78.com/api/Account/Login để lấy Token mới.
    Dừng tự động gọi lại nếu tài khoản sai mật khẩu, bật OTP (-3), hoặc yêu cầu Captcha (-4).
    """
    global TOKEN_OR_URL, _auto_login_blocked_reason, _last_login_attempt_ts

    if not ACCOUNT_USERNAME or not ACCOUNT_PASSWORD:
        raise RuntimeError(
            "Chưa cấu hình ACCOUNT_USERNAME / ACCOUNT_PASSWORD (hoặc XOCDIA_USER / XOCDIA_PASS) để auto-refresh token."
        )

    if _auto_login_blocked_reason and not force:
        raise RuntimeError(f"Auto-login đang tạm dừng để bảo vệ tài khoản: {_auto_login_blocked_reason}")

    now = time.time()
    wait_left = LOGIN_COOLDOWN_SECONDS - (now - _last_login_attempt_ts)
    if wait_left > 0 and not force:
        time.sleep(wait_left)

    _last_login_attempt_ts = time.time()
    device_id = get_or_create_device_id()
    device_cipher = build_device_cipher(ACCOUNT_USERNAME, device_id)

    payload = {
        "LoginType": 1,
        "UserName": ACCOUNT_USERNAME,
        "Password": ACCOUNT_PASSWORD,
        "DeviceType": 1,
        "DeviceCipher": device_cipher,
    }

    print(f"[AUTH] Đang gọi api/Account/Login để làm mới access_token cho '{ACCOUNT_USERNAME}'...")
    resp = requests.post(
        f"https://{PORTAL_HOST}/api/Account/Login",
        headers={**HTTP_HEADERS, "Content-Type": "application/json; charset=UTF-8"},
        data=json.dumps(payload, separators=(",", ":")),
        timeout=15,
    )
    resp.raise_for_status()
    data = resp.json()

    code = data.get("ResponseCode")
    msg = data.get("Message") or f"ResponseCode={code}"

    if code == 1 and data.get("Token"):
        acc_info = data.get("AccountInfo") or {}
        if acc_info.get("AuthenType") == 1:
            _auto_login_blocked_reason = "Tài khoản đang bật bảo mật OTP (AuthenType=1), hãy dùng acc phụ không bật OTP."
            live_status["last_auth_error"] = _auto_login_blocked_reason
            raise RuntimeError(_auto_login_blocked_reason)

        _auto_login_blocked_reason = None
        TOKEN_OR_URL = data["Token"]
        live_status["last_token_refresh_at"] = get_utc7()
        live_status["last_auth_error"] = None
        print(
            f"[AUTH] Làm mới access_token THÀNH CÔNG! Nickname={acc_info.get('AccountName')} "
            f"(ID={acc_info.get('AccountID')})"
        )
        return TOKEN_OR_URL

    # Nếu yêu cầu OTP (-3), Captcha (-4), hoặc sai tài khoản/mật khẩu -> khóa auto retry để tránh spam
    if code == -3:
        _auto_login_blocked_reason = f"Tài khoản yêu cầu OTP ({msg}). Hãy dùng acc phụ không bật OTP."
    elif code == -4:
        _auto_login_blocked_reason = f"Server yêu cầu Captcha ({msg}). Hãy đăng nhập tay hoặc gửi POST /api/token."
    else:
        _auto_login_blocked_reason = f"Đăng nhập thất bại ({code}): {msg}"

    live_status["last_auth_error"] = _auto_login_blocked_reason
    raise RuntimeError(_auto_login_blocked_reason)


def ensure_valid_token() -> str:
    """Đảm bảo có access_token hợp lệ trước khi negotiate SignalR."""
    has_creds = bool(ACCOUNT_USERNAME and ACCOUNT_PASSWORD)
    live_status["auto_refresh_enabled"] = has_creds

    if TOKEN_OR_URL and is_token_valid_on_portal(TOKEN_OR_URL):
        return TOKEN_OR_URL

    if has_creds:
        return login_and_refresh_token()

    if not TOKEN_OR_URL:
        raise RuntimeError("Không có TOKEN_OR_URL và chưa cấu hình ACCOUNT_USERNAME/ACCOUNT_PASSWORD.")

    print("[AUTH WARN] access_token hiện tại đã hết hạn (-1001) và chưa cấu hình ACCOUNT_USERNAME/ACCOUNT_PASSWORD!")
    live_status["last_auth_error"] = "access_token hết hạn (-1001). Chưa cấu hình tài khoản auto-refresh."
    return TOKEN_OR_URL


def negotiate_ws_url(token_or_url: str) -> str:
    """
    ASP.NET SignalR v1.2 handshake:
      1) GET https://<host>/signalr/negotiate?access_token=... -> lấy ConnectionToken mới
      2) Build wss://<host>/signalr/connect?transport=webSockets&connectionToken=...
    """
    encoded_token = extract_encoded_access_token(token_or_url)
    negotiate_url = f"https://{HUB_HOST}/signalr/negotiate"
    if encoded_token:
        negotiate_url = f"{negotiate_url}?access_token={encoded_token}"

    resp = requests.get(
        negotiate_url,
        headers={**HTTP_HEADERS, "Content-Type": "application/json; charset=UTF-8"},
        timeout=12,
    )
    resp.raise_for_status()
    neg_data = resp.json()

    conn_token = neg_data.get("ConnectionToken")
    if not conn_token:
        raise RuntimeError(f"Negotiate không trả về ConnectionToken: {neg_data}")

    encoded_conn_token = urllib.parse.quote(conn_token, safe="")
    encoded_conn_data = urllib.parse.quote(
        json.dumps([{"name": HUB_NAME}], separators=(",", ":")),
        safe="",
    )
    tid = random.randint(1, 10)

    ws_url = (
        f"wss://{HUB_HOST}/signalr/connect"
        f"?transport=webSockets"
        f"&connectionToken={encoded_conn_token}"
        f"&connectionData={encoded_conn_data}"
        f"&tid={tid}"
    )
    if encoded_token:
        ws_url = f"{ws_url}&access_token={encoded_token}"
    return ws_url


def classify_sedie(d1, d2, d3, d4):
    """Phân loại theo quy ước server: 1 = Đỏ (Sấp), 0 = Trắng (Ngửa)."""
    tong_do = d1 + d2 + d3 + d4
    if tong_do == 4:
        return "4 đỏ"
    elif tong_do == 0:
        return "4 trắng"
    elif tong_do == 3:
        return "3 đỏ 1 trắng"
    elif tong_do == 1:
        return "1 đỏ 3 trắng"
    else:
        return "2 đỏ 2 trắng"


def cua_thang_list(d1, d2, d3, d4):
    """Trả về danh sách cửa thắng."""
    tong_do = d1 + d2 + d3 + d4
    thang = []

    if tong_do == 4:
        thang.append("4 trên")
    elif tong_do == 0:
        thang.append("4 dưới")
    elif tong_do == 3:
        thang.append("3 trên")
    elif tong_do == 1:
        thang.append("3 dưới")

    if tong_do % 2 == 0:
        thang.append("Chẵn")
    else:
        thang.append("Lẻ")

    if tong_do == 2:
        thang.append("Sấp đôi")

    return thang


def add_to_history(history: deque, result: dict):
    if history and history[0].get("phien") == result.get("phien"):
        return
    history.appendleft(result.copy())


# ================== PARSE SIGNALR v1.2 ==================
def parse_signalr_message(raw: str, on_enter_lobby_ack=None, on_auth_expired=None):
    if not raw:
        return

    for chunk in raw.split("\x1e"):
        chunk = chunk.strip()
        if not chunk or chunk == "{}":
            continue

        try:
            data = json.loads(chunk)
        except json.JSONDecodeError:
            print(f"[XOCDIA][WARN] Không parse được JSON: {chunk[:200]}")
            continue

        if not isinstance(data, dict):
            continue

        # Xử lý response của EnterLobby (I="0") và PlayNow (I="2")
        if "I" in data and "M" not in data:
            inv_id = str(data.get("I"))
            res = data.get("R")
            if inv_id == "0":
                if isinstance(res, dict) and res.get("AccountID"):
                    live_status["authenticated"] = True
                    live_status["last_auth_error"] = None
                    live_status["account"] = {
                        "account_id": res.get("AccountID"),
                        "nickname": res.get("NickName"),
                        "balance": res.get("Balance"),
                        "vip": res.get("Vip"),
                    }
                    print(
                        f"[AUTH] Đăng nhập lobby OK: {res.get('NickName')} "
                        f"(ID={res.get('AccountID')})"
                    )
                    if on_enter_lobby_ack is not None:
                        on_enter_lobby_ack()
                else:
                    live_status["authenticated"] = False
                    print("[AUTH WARN] EnterLobby không trả về AccountID -> token hết hạn hoặc bị đăng nhập nơi khác!")
                    if on_auth_expired is not None:
                        on_auth_expired()
            elif inv_id == "2":
                if isinstance(res, int) and res < 0:
                    live_status["authenticated"] = False
                    print(f"[AUTH ERROR] PlayNow trả về {res} -> access_token hết hạn!")
                    if on_auth_expired is not None:
                        on_auth_expired()
                else:
                    print(f"[HUB] PlayNow OK (AccountID={res})")
            continue

        messages = data.get("M")
        if not isinstance(messages, list):
            continue

        for m in messages:
            if not isinstance(m, dict) or m.get("H") != HUB_NAME:
                continue

            method = m.get("M")
            args = m.get("A")
            if not isinstance(args, list) or not args:
                continue

            if method in ("startActionTimer", "sessionInfo"):
                _handle_session_payload(method, args)
            elif method == "gameHistory":
                if isinstance(args[0], list):
                    live_status["roadmap_tong_do"] = args[0]
                    live_status["update_at"] = get_utc7()
            elif method == "summaryPlayer":
                if isinstance(args[0], int):
                    live_status["online_players"] = args[0]


def _handle_session_payload(method: str, args: list):
    """Xử lý startActionTimer và sessionInfo từ sedieLiveHub."""
    global _last_session

    payload = args[0]
    if not isinstance(payload, dict):
        return

    session_id = payload.get("SessionID")
    phrase = payload.get("Phrase")
    elapsed = payload.get("Elapsed")
    jackpot = payload.get("Jackpot")

    total_bet = {
        "odd": payload.get("TotalBetOdd"),
        "even": payload.get("TotalBetEven"),
        "three_up": payload.get("TotalBetThreeUp"),
        "three_down": payload.get("TotalBetThreeDown"),
        "four_up": payload.get("TotalBetFourUp"),
        "four_down": payload.get("TotalBetFourDown"),
        "sap_doi": payload.get("TotalBetSapDoi"),
    }

    prev_phrase = live_status.get("phrase")
    prev_phien = live_status.get("phien_hien_tai")
    live_status["phien_hien_tai"] = session_id
    live_status["phrase"] = phrase
    live_status["elapsed"] = elapsed
    if jackpot:
        live_status["jackpot"] = jackpot
    live_status["total_bet"] = total_bet
    live_status["update_at"] = get_utc7()

    if method == "startActionTimer" and (session_id != prev_phien or phrase != prev_phrase):
        print(f"[PHASE] Phiên {session_id} | Phrase={phrase} | Elapsed={elapsed}s")

    result = payload.get("Result")
    if session_id is None or not isinstance(result, dict):
        return

    d1 = result.get("Dice1")
    d2 = result.get("Dice2")
    d3 = result.get("Dice3")
    d4 = result.get("Dice4")

    if not all(x in (0, 1) for x in (d1, d2, d3, d4)):
        return

    if session_id == _last_session:
        return

    _last_session = session_id
    tong_do = d1 + d2 + d3 + d4
    ket_qua = classify_sedie(d1, d2, d3, d4)

    latest_xocdia.update({
        "phien": session_id,
        "dice_1": d1,
        "dice_2": d2,
        "dice_3": d3,
        "dice_4": d4,
        "chips_data": result.get("ChipsData"),
        "tong_do": tong_do,
        "ket_qua": ket_qua,
        "cua_thang": cua_thang_list(d1, d2, d3, d4),
        "big_gate": result.get("BigGate"),
        "small_gate": result.get("SmallGate"),
        "jackpot": jackpot or live_status.get("jackpot"),
        "total_bet": total_bet,
        "phrase": phrase,
        "elapsed": elapsed,
        "update_at": get_utc7(),
    })
    add_to_history(history_xocdia, latest_xocdia)

    print(
        f"[XOCDIA][UPDATE] Phiên {session_id} | "
        f"{d1}-{d2}-{d3}-{d4} | Tổng đỏ={tong_do} | "
        f"{ket_qua} ({', '.join(latest_xocdia['cua_thang'])}) | {latest_xocdia['update_at']}"
    )


# ================== WEBSOCKET ==================
_WS_CONNECT_PARAMS = inspect.signature(websockets.connect).parameters
_WS_HEADER_ARG = (
    "additional_headers"
    if "additional_headers" in _WS_CONNECT_PARAMS
    else "extra_headers"
)
_INVALID_STATUS_EXCS = tuple(
    exc
    for name in ("InvalidStatus", "InvalidStatusCode")
    if (exc := getattr(websockets.exceptions, name, None)) is not None
)


async def send_hub_call(ws, method: str, inv_id: int, args: list | None = None):
    """Gửi lệnh SignalR 1.2 (JSON thuần, KHÔNG kèm \\x1e)."""
    payload = {"M": method, "H": HUB_NAME, "I": inv_id}
    if args is not None:
        payload["A"] = args
    raw = json.dumps(payload, separators=(",", ":"))
    await ws.send(raw)
    if VERBOSE_WS_LOG or method != "PingPong":
        print(f"[SEND] {raw}")


async def ping_loop(ws, next_id_fn):
    try:
        while True:
            await asyncio.sleep(PING_INTERVAL)
            await send_hub_call(ws, "PingPong", next_id_fn())
    except asyncio.CancelledError:
        pass
    except Exception as e:
        print(f"[PING ERROR] {e}")


async def websocket_client():
    global TOKEN_OR_URL, _reconnect_event, _token_expired_event
    _reconnect_event = asyncio.Event()
    _token_expired_event = asyncio.Event()

    while True:
        _reconnect_event.clear()
        _token_expired_event.clear()
        try:
            active_token = await asyncio.to_thread(ensure_valid_token)
            print("[WS] Đang negotiate lấy ConnectionToken mới...")
            ws_url = await asyncio.to_thread(negotiate_ws_url, active_token)

            kwargs = {
                "ping_interval": None,
                "max_size": 10 * 1024 * 1024,
                "open_timeout": 15,
                _WS_HEADER_ARG: WS_HEADERS,
            }

            print("[WS] Đang kết nối WebSocket SignalR...")
            async with websockets.connect(ws_url, **kwargs) as ws:
                live_status["connected"] = True
                print("[WS] Kết nối thành công!")

                inv_counter = 0

                def next_inv_id():
                    nonlocal inv_counter
                    cur = inv_counter
                    inv_counter += 1
                    return cur

                await send_hub_call(ws, "EnterLobby", next_inv_id(), [1, 1])
                await send_hub_call(ws, "PingPong", next_inv_id())

                play_now_sent = False

                async def trigger_play_now():
                    nonlocal play_now_sent
                    if not play_now_sent:
                        play_now_sent = True
                        await send_hub_call(ws, "PlayNow", next_inv_id())

                def on_lobby_ack():
                    asyncio.create_task(trigger_play_now())

                def on_auth_expired():
                    _token_expired_event.set()

                ping_task = asyncio.create_task(ping_loop(ws, next_inv_id))

                async def read_loop():
                    async for raw in ws:
                        if VERBOSE_WS_LOG:
                            print(f"[RECV] {raw[:400]}")
                        parse_signalr_message(
                            raw,
                            on_enter_lobby_ack=on_lobby_ack,
                            on_auth_expired=on_auth_expired,
                        )

                read_task = asyncio.create_task(read_loop())
                reconnect_wait_task = asyncio.create_task(_reconnect_event.wait())
                expired_wait_task = asyncio.create_task(_token_expired_event.wait())

                try:
                    done, _ = await asyncio.wait(
                        {read_task, reconnect_wait_task, expired_wait_task},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if expired_wait_task in done:
                        await ws.close()
                        if ACCOUNT_USERNAME and ACCOUNT_PASSWORD:
                            print("[AUTH] Phát hiện token hết hạn, đang tự động đăng nhập lấy token mới...")
                            TOKEN_OR_URL = ""
                            await asyncio.to_thread(login_and_refresh_token)
                        else:
                            print(
                                "[AUTH] Token đã hết hạn! Hãy cấu hình ACCOUNT_USERNAME/ACCOUNT_PASSWORD "
                                "hoặc gửi token mới qua POST /api/token (retry sau 30s)."
                            )
                            await asyncio.sleep(30)
                    elif reconnect_wait_task in done:
                        print("[WS] Nhận cấu hình mới, đang kết nối lại...")
                        await ws.close()
                    else:
                        await read_task
                finally:
                    live_status["connected"] = False
                    for task in (ping_task, read_task, reconnect_wait_task, expired_wait_task):
                        task.cancel()
                        try:
                            await task
                        except BaseException:
                            pass

        except _INVALID_STATUS_EXCS as e:
            live_status["connected"] = False
            status_code = getattr(getattr(e, "response", None), "status_code", None) or getattr(e, "status_code", "?")
            print(f"[WS ERROR] HTTP {status_code} - retry 10s")
            if status_code in (401, 403) and ACCOUNT_USERNAME and ACCOUNT_PASSWORD:
                TOKEN_OR_URL = ""
            await asyncio.sleep(10)
        except websockets.exceptions.ConnectionClosed as e:
            live_status["connected"] = False
            print(f"[WS CLOSED] {e} - retry 5s")
            await asyncio.sleep(5)
        except Exception as e:
            live_status["connected"] = False
            print(f"[WS ERROR] {e} - retry 15s")
            await asyncio.sleep(15)


def start_ws_thread():
    global _ws_loop
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _ws_loop = loop
    loop.run_until_complete(websocket_client())


# ================== ROUTES ==================
@app.route("/api/xocdiakubet", methods=["GET"])
def get_xocdia():
    return jsonify(latest_xocdia)


@app.route("/api/xocdiakubet/live", methods=["GET"])
def get_xocdia_live():
    return jsonify(live_status)


@app.route("/api/xocdiakubet/history", methods=["GET"])
@app.route("/api/history", methods=["GET"])
def get_xocdia_history():
    return jsonify({
        "total": len(history_xocdia),
        "max": MAX_HISTORY,
        "history": list(history_xocdia),
        "roadmap_tong_do": live_status["roadmap_tong_do"],
    })


@app.route("/api/token", methods=["POST"])
def update_token():
    """Cập nhật nóng access_token hoặc tài khoản/mật khẩu auto-refresh mà không cần restart Flask."""
    global TOKEN_OR_URL, ACCOUNT_USERNAME, ACCOUNT_PASSWORD, _auto_login_blocked_reason
    body = request.get_json(silent=True) or {}

    new_user = body.get("username")
    new_pass = body.get("password")
    new_token = body.get("token") or body.get("url") or request.args.get("token")

    if new_user and new_pass:
        ACCOUNT_USERNAME = str(new_user).strip()
        ACCOUNT_PASSWORD = str(new_pass).strip()
        _auto_login_blocked_reason = None
        TOKEN_OR_URL = ""
        live_status["auto_refresh_enabled"] = True
    elif new_token:
        TOKEN_OR_URL = str(new_token).strip()
        _auto_login_blocked_reason = None
    else:
        return jsonify({
            "ok": False,
            "error": "Truyền {'token': '...'} hoặc {'username': '...', 'password': '...'}",
        }), 400

    if _ws_loop and _reconnect_event:
        _ws_loop.call_soon_threadsafe(_reconnect_event.set)

    return jsonify({
        "ok": True,
        "auto_refresh_enabled": bool(ACCOUNT_USERNAME and ACCOUNT_PASSWORD),
        "message": "Đã cập nhật thông tin xác thực và yêu cầu kết nối lại SignalR",
        "update_at": get_utc7(),
    })


@app.route("/", methods=["GET"])
def index():
    return jsonify({
        "name": "XocDia Live Hub - SignalR 1.2",
        "version": "1.2",
        "connected": live_status["connected"],
        "authenticated": live_status["authenticated"],
        "auto_refresh_enabled": live_status["auto_refresh_enabled"],
        "last_token_refresh_at": live_status["last_token_refresh_at"],
        "last_auth_error": live_status["last_auth_error"],
        "endpoints": {
            "/api/xocdiakubet": "Xóc Đĩa - phiên mở bát mới nhất",
            "/api/xocdiakubet/live": "Trạng thái realtime (đếm ngược, tiền cược, cầu tổng đỏ)",
            "/api/xocdiakubet/history": f"Xóc Đĩa - {MAX_HISTORY} phiên gần nhất + cầu server",
            "/api/history": "Alias của /api/xocdiakubet/history",
            "POST /api/token": "Cập nhật nóng {'token': '...'} hoặc {'username': '...', 'password': '...'}",
        },
        "update_at": get_utc7(),
    })


def run_flask():
    app.run(host="0.0.0.0", port=FLASK_PORT, debug=False, use_reloader=False)


# ================== MAIN ==================
if __name__ == "__main__":
    t_ws = threading.Thread(target=start_ws_thread, daemon=True)
    t_ws.start()

    print(f"[FLASK] http://127.0.0.1:{FLASK_PORT}/api/xocdiakubet         (phiên mở bát mới nhất)")
    print(f"[FLASK] http://127.0.0.1:{FLASK_PORT}/api/xocdiakubet/live    (realtime đếm ngược & cược)")
    print(f"[FLASK] http://127.0.0.1:{FLASK_PORT}/api/xocdiakubet/history ({MAX_HISTORY} phiên gần nhất)")
    print(f"[FLASK] POST http://127.0.0.1:{FLASK_PORT}/api/token          (cập nhật nóng token hoặc user/pass)")

    run_flask()
