import os
import time
import json
import secrets
import logging
import threading
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests
import vk_api
import libsql
from vk_api.exceptions import ApiError


# ============================================================
# НАСТРОЙКИ
# ============================================================

GROUP_ID = 243628003
OWNER_ID = 1076312001

VK_TOKEN = "vk1.a.fktEs0rFCQShYAGMGtXJIaTIiSXjgbBKqPX4073tL4hRfkYGr-THiFQgndkxzWoigCD5NQAYWqniDwl4dEutUdnjiZIkOgsEaCGD4ufBolFYxtUjpxa9dQh0PPIboDfgiVED_7EsOxcXZ5FlxSYTfs4_qEyHY-FSEmvNahK5mJP2ByWF41keOiTNgdBYuQQ1A8ynUKnu6k58chK3vccyKw"
VK_SECRET = os.environ.get("VK_SECRET", "")  # необязательно: secret_key из Callback API

CONFIRMATION_CODE = "4ab671d1"

DEFAULT_INTERVAL = 180
MIN_INTERVAL = 30

PORT = int(os.environ.get("PORT", 8080))

APP_URL = os.environ.get("APP_URL", "")

SELF_PING_INTERVAL = 25

# Watchdog: если прогресса нет дольше этого — перезапуск процесса
WATCHDOG_TIMEOUT = 300


# ============================================================
# ЛОГИ
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("VK_BOT")


# ============================================================
# ПЕРЕМЕННЫЕ ОКРУЖЕНИЯ
# ============================================================

TURSO_URL = os.environ.get("TURSO_URL")
TURSO_TOKEN = os.environ.get("TURSO_TOKEN")

if not TURSO_URL or not TURSO_TOKEN or not VK_TOKEN:
    raise RuntimeError("Не заданы TURSO_URL, TURSO_TOKEN или VK_TOKEN")


# ============================================================
# VK API (с таймаутом)
# ============================================================

_http_session = requests.Session()

# Таймаут: 5 сек на connect, 15 сек на read
_original_request = _http_session.request


def _request_with_timeout(method, url, **kwargs):
    kwargs.setdefault("timeout", (5, 15))
    return _original_request(method, url, **kwargs)


_http_session.request = _request_with_timeout

vk_session = vk_api.VkApi(
    token=VK_TOKEN,
    api_version="5.199",
    session=_http_session
)
vk = vk_session.get_api()


def send_message(peer_id, message):
    return vk.messages.send(
        peer_id=peer_id,
        message=message,
        random_id=secrets.randbelow(2147483647) + 1
    )


# ============================================================
# WATCHDOG
# ============================================================

LAST_PROGRESS = time.time()
_progress_lock = threading.Lock()


def touch_progress():
    global LAST_PROGRESS
    with _progress_lock:
        LAST_PROGRESS = time.time()


# ============================================================
# TURSO DATABASE (с автопереподключением)
# ============================================================

conn = None
db_lock = threading.RLock()


def connect_db():
    global conn
    with db_lock:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
        conn = libsql.connect(TURSO_URL, auth_token=TURSO_TOKEN)
    logger.info("Turso connection established")


def is_stream_error(exc):
    msg = str(exc)
    return (
        "stream not found" in msg
        or "connection closed" in msg
        or "connection error" in msg
        or "Hrana" in msg
        or "dns error" in msg
    )


def db_retry(operation, *args, **kwargs):
    delays = (0, 1, 3, 6)
    last_exc = None
    for attempt, delay in enumerate(delays):
        if delay:
            time.sleep(delay)
        try:
            return operation(*args, **kwargs)
        except Exception as exc:
            if not is_stream_error(exc):
                raise
            last_exc = exc
            logger.warning(
                f"Turso stream error (attempt {attempt + 1}), "
                f"reconnecting: {exc}"
            )
            try:
                connect_db()
            except Exception:
                logger.exception("Turso reconnect failed")
    raise last_exc


def init_db():
    def _op():
        with db_lock:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS chats (
                    peer_id INTEGER PRIMARY KEY,
                    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    created_at INTEGER
                )
            """)
            conn.execute(
                "INSERT OR IGNORE INTO settings (key, value) VALUES ('interval', ?)",
                [str(DEFAULT_INTERVAL)]
            )
            conn.execute("""
                INSERT OR IGNORE INTO settings (key, value)
                VALUES ('broadcast_text', '')
            """)
            conn.execute("""
                INSERT OR IGNORE INTO settings (key, value)
                VALUES ('broadcast_running', '0')
            """)
            conn.commit()

    db_retry(_op)
    logger.info("Turso database initialized")


connect_db()
init_db()


# ============================================================
# DATABASE HELPERS
# ============================================================

def get_setting(key, default="", strict=False):
    def _op():
        with db_lock:
            cursor = conn.execute(
                "SELECT value FROM settings WHERE key = ?", [key]
            )
            row = cursor.fetchone()
        return row[0] if row else default

    try:
        return db_retry(_op)
    except Exception:
        logger.exception(f"get_setting failed: {key}")
        if strict:
            raise
        return default


def set_setting(key, value):
    def _op():
        with db_lock:
            conn.execute("""
                INSERT INTO settings (key, value)
                VALUES (?, ?)
                ON CONFLICT(key)
                DO UPDATE SET value = excluded.value
            """, [key, str(value)])
            conn.commit()

    db_retry(_op)


def get_interval():
    try:
        return max(MIN_INTERVAL, int(get_setting(
            "interval", str(DEFAULT_INTERVAL)
        )))
    except (ValueError, TypeError):
        return DEFAULT_INTERVAL


def set_interval(seconds):
    set_setting("interval", seconds)


def get_broadcast_state():
    # strict: при сбое БД бросаем исключение, а не "останавливаем" рассылку
    running = get_setting("broadcast_running", "0", strict=True) == "1"
    text = get_setting("broadcast_text", "", strict=True)
    return running, text


def get_broadcast_state_safe(prev_text):
    """Внутри цикла: при сбое БД считаем, что ничего не изменилось."""
    try:
        return get_broadcast_state()
    except Exception:
        logger.warning("[worker] DB unavailable, keeping current broadcast")
        return True, prev_text


def set_broadcast(text, running=True):
    def _op():
        with db_lock:
            conn.execute(
                "UPDATE settings SET value = ? WHERE key = 'broadcast_text'",
                [text]
            )
            conn.execute(
                "UPDATE settings SET value = ? WHERE key = 'broadcast_running'",
                ["1" if running else "0"]
            )
            conn.commit()

    db_retry(_op)


def add_chat(peer_id):
    def _op():
        with db_lock:
            cursor = conn.execute(
                "INSERT OR IGNORE INTO chats (peer_id) VALUES (?)",
                [peer_id]
            )
            added = cursor.rowcount > 0
            conn.commit()
        return added

    try:
        added = db_retry(_op)
    except Exception:
        logger.exception(f"add_chat failed: {peer_id}")
        return False

    if added:
        logger.info(f"New chat added: {peer_id}")
    return added


def remove_chat(peer_id):
    def _op():
        with db_lock:
            conn.execute("DELETE FROM chats WHERE peer_id = ?", [peer_id])
            conn.commit()

    try:
        db_retry(_op)
    except Exception:
        logger.exception(f"remove_chat failed: {peer_id}")


def get_all_chats():
    def _op():
        with db_lock:
            cursor = conn.execute(
                "SELECT peer_id FROM chats ORDER BY added_at"
            )
            rows = cursor.fetchall()
        return [int(row[0]) for row in rows]

    try:
        return db_retry(_op)
    except Exception:
        logger.exception("get_all_chats failed")
        return []


def register_event(event_id):
    if not event_id:
        return True

    def _op():
        with db_lock:
            cursor = conn.execute("""
                INSERT OR IGNORE INTO processed_events
                (event_id, created_at)
                VALUES (?, ?)
            """, [str(event_id), int(time.time())])
            inserted = cursor.rowcount > 0
            conn.commit()
        return inserted

    try:
        return db_retry(_op)
    except Exception:
        logger.exception("register_event failed")
        return True


# ============================================================
# VK ERROR HANDLING
# ============================================================

def handle_vk_error(peer_id, error):
    logger.error(f"VK error for {peer_id}: {error}")
    if error.code in (7, 901, 902, 917, 945):
        logger.warning(f"Removing unavailable chat: {peer_id}")
        remove_chat(peer_id)


# ============================================================
# BROADCAST WORKER
# ============================================================

def broadcast_worker():
    logger.info("Broadcast worker started")
    iteration = 0

    while True:
        iteration += 1
        try:
            touch_progress()

            running, message = get_broadcast_state()

            logger.info(
                f"[worker #{iteration}] running={running}, "
                f"text_len={len(message) if message else 0}"
            )

            if not running or not message:
                time.sleep(3)
                continue

            chats = get_all_chats()

            if not chats:
                logger.info("[worker] No registered chats")
                time.sleep(5)
                continue

            interval = get_interval()

            logger.info(
                f"[worker] Starting broadcast: {len(chats)} chats, "
                f"interval={interval}s"
            )

            stopped_early = False

            for peer_id in chats:
                touch_progress()

                current_running, current_text = get_broadcast_state_safe(message)

                if not current_running or current_text != message:
                    logger.info("[worker] Broadcast stopped or text changed")
                    stopped_early = True
                    break

                try:
                    send_message(peer_id, message)
                    logger.info(f"[worker] Sent OK -> {peer_id}")
                    touch_progress()
                except ApiError as error:
                    handle_vk_error(peer_id, error)
                except requests.exceptions.Timeout:
                    logger.warning(
                        f"[worker] Timeout sending to {peer_id}, skipping"
                    )
                except requests.exceptions.ConnectionError as e:
                    logger.warning(
                        f"[worker] Connection error for {peer_id}: {e}"
                    )
                except Exception:
                    logger.exception(f"[worker] Send error for {peer_id}")

                time.sleep(1)

            if stopped_early:
                continue

            logger.info(
                f"[worker] Broadcast completed. Sleeping {interval}s"
            )

            deadline = time.monotonic() + interval

            while time.monotonic() < deadline:
                touch_progress()

                current_running, current_text = get_broadcast_state_safe(message)

                if not current_running or current_text != message:
                    logger.info("[worker] Stopped during wait")
                    break

                remaining = deadline - time.monotonic()
                time.sleep(min(2, max(0.1, remaining)))

        except Exception:
            logger.exception("[worker] Unexpected error")
            time.sleep(5)


# ============================================================
# WATCHDOG WORKER
# ============================================================

def watchdog_worker():
    logger.info(f"Watchdog started (timeout={WATCHDOG_TIMEOUT}s)")

    while True:
        t0 = time.time()
        time.sleep(60)
        if time.time() - t0 > 150:
            logger.warning(
                f"Process was frozen by host (~{int(time.time() - t0)}s), "
                "resetting watchdog"
            )
            touch_progress()
            continue
        with _progress_lock:
            idle = time.time() - LAST_PROGRESS

        if idle > WATCHDOG_TIMEOUT:
            logger.error(
                f"Worker stuck for {int(idle)}s — hard restart process"
            )
            # Даём логам сброситься
            logging.shutdown()
            os._exit(1)


# ============================================================
# SELF-PING
# ============================================================

def self_ping_worker():
    if not APP_URL:
        logger.info("APP_URL not set, self-ping disabled")
        return

    logger.info(f"Self-ping worker started: {APP_URL}")

    while True:
        try:
            with urllib.request.urlopen(APP_URL, timeout=10) as resp:
                logger.info(f"[ping] {resp.status}")
        except Exception as e:
            logger.warning(f"[ping] failed: {e}")

        time.sleep(SELF_PING_INTERVAL)


# ============================================================
# MESSAGE HANDLER
# ============================================================

def handle_message(msg):
    try:
        text = (msg.get("text") or "").strip()
        peer_id = msg.get("peer_id")
        from_id = msg.get("from_id")

        if peer_id is None or from_id is None:
            return

        peer_id = int(peer_id)
        from_id = int(from_id)

        if peer_id > 2000000000:
            added = add_chat(peer_id)
            action = msg.get("action") or {}
            action_type = action.get("type", "")

            if added and action_type in (
                "chat_invite_user",
                "chat_invite_user_by_link"
            ):
                try:
                    send_message(
                        peer_id,
                        "✅ Чат подключен! Теперь эта беседа участвует в рассылке."
                    )
                except Exception:
                    logger.exception(f"Failed to welcome chat {peer_id}")

        if from_id != OWNER_ID:
            return

        if not text:
            return

        if text.startswith("/текст"):
            content = text[len("/текст"):].strip()
            if not content:
                send_message(peer_id, "Использование: /текст Ваш текст")
                return
            set_broadcast(content, True)
            send_message(
                peer_id,
                "🚀 Рассылка запущена!\n\n"
                f"Текст: {content[:500]}\n\n"
                f"Интервал: {get_interval()} секунд."
            )
            logger.info("Broadcast text updated")
            return

        if text == "/старт":
            saved_text = get_setting("broadcast_text", "")
            if not saved_text:
                send_message(peer_id, "❌ Сначала задай текст командой /текст")
                return
            set_setting("broadcast_running", "1")
            send_message(peer_id, "▶️ Рассылка запущена!")
            return

        if text == "/стоп" or text == "/stop":
            set_setting("broadcast_running", "0")
            send_message(peer_id, "⏹ Рассылка остановлена.")
            return

        if text.startswith("/interval"):
            parts = text.split()
            if len(parts) != 2:
                send_message(peer_id, "Использование: /interval 240")
                return
            try:
                seconds = int(parts[1])
                if seconds < MIN_INTERVAL:
                    send_message(
                        peer_id,
                        f"❌ Минимальный интервал: {MIN_INTERVAL} секунд."
                    )
                    return
                set_interval(seconds)
                send_message(
                    peer_id,
                    f"✅ Интервал установлен: {seconds} секунд."
                )
            except ValueError:
                send_message(peer_id, "❌ Укажи целое число секунд.")
            return

        if text == "/чаты":
            chats = get_all_chats()
            result = (
                "📋 Подключённые беседы:\n\n"
                + "\n".join(str(c) for c in chats)
                if chats else
                "Пока нет подключённых бесед."
            )
            send_message(peer_id, result[:4000])
            return

    except Exception:
        logger.exception("Message handler error")


# ============================================================
# VK CALLBACK API HTTP SERVER
# ============================================================

class CallbackHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain")
        self.end_headers()
        self.wfile.write(b"OK")

    def do_POST(self):
        try:
            content_length = int(self.headers.get("Content-Length", 0))
            if content_length <= 0 or content_length > 1024 * 1024:
                self.send_response(400)
                self.end_headers()
                return
            body = self.rfile.read(content_length).decode("utf-8")
            data = json.loads(body)
        except Exception:
            logger.exception("Invalid callback request")
            self.send_response(400)
            self.end_headers()
            return

        event_type = data.get("type")

        if event_type == "confirmation":
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(CONFIRMATION_CODE.encode("utf-8"))
            return

        if VK_SECRET and data.get("secret") != VK_SECRET:
            logger.warning("Callback with wrong secret ignored")
            self.send_response(403)
            self.end_headers()
            return

        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"ok")

        if event_type == "message_new":
            event_id = data.get("event_id")
            try:
                if not register_event(event_id):
                    logger.info(f"Duplicate event ignored: {event_id}")
                    return
            except Exception:
                logger.exception("Event registration failed")
                return

            msg = data.get("object", {}).get("message", {})
            threading.Thread(
                target=handle_message, args=(msg,), daemon=True
            ).start()

    def log_message(self, format, *args):
        pass


# ============================================================
# START APPLICATION
# ============================================================

def main():
    logger.info("================================")
    logger.info("VK BROADCAST BOT STARTING")
    logger.info(f"Group ID: {GROUP_ID}")
    logger.info(f"Owner ID: {OWNER_ID}")
    logger.info(f"Default interval: {DEFAULT_INTERVAL}s")
    logger.info(f"APP_URL: {APP_URL or '(not set)'}")
    logger.info(f"Watchdog timeout: {WATCHDOG_TIMEOUT}s")
    logger.info("================================")

    worker = threading.Thread(
        target=broadcast_worker,
        name="BroadcastWorker",
        daemon=True
    )
    worker.start()

    pinger = threading.Thread(
        target=self_ping_worker,
        name="SelfPing",
        daemon=True
    )
    pinger.start()

    watchdog = threading.Thread(
        target=watchdog_worker,
        name="Watchdog",
        daemon=True
    )
    watchdog.start()

    server = ThreadingHTTPServer(("0.0.0.0", PORT), CallbackHandler)
    logger.info(f"HTTP server listening on port {PORT}")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Application stopping")
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()