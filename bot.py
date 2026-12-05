import json
import logging
import os
import shutil
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta
from typing import Any, Optional, Tuple

import requests
import telebot
from flask import Flask, request
from telebot import apihelper, types

# ==============================================================================
# 1. ASOSIY SOZLAMALAR (VERCEL + LOKAL MOSLASHUV)
# ==============================================================================

IS_VERCEL = bool(os.environ.get("VERCEL") or os.environ.get("VERCEL_ENV"))
BASE_STORAGE_DIR = "/tmp" if IS_VERCEL else "."

DEFAULT_BOT_TOKEN = os.environ.get("BOT_TOKEN", "9267969658:AAG9288cDw1vAM44dyLdiinerz6RUA1arkE").strip()
DB_FILE = os.path.join(BASE_STORAGE_DIR, "kino_bot_pro_ultimate.db")
BACKUP_DIR = os.path.join(BASE_STORAGE_DIR, "backups")
LOG_FILE = os.path.join(BASE_STORAGE_DIR, "kino_bot_pro.log")

_env_owner = os.environ.get("OWNER_ID", "").strip() or os.environ.get("ADMIN_ID", "").strip()
OWNER_IDS: list[int] = [int(_env_owner)] if _env_owner.isdigit() else [8261542613]

DEFAULT_CARD_NUMBER = "8600 0000 0000 0000"
DEFAULT_CARD_HOLDER = "ADMIN ISM FAMILIYA"

AUTO_BACKUP_INTERVAL_SECONDS = 86400
MAX_AUTO_BACKUPS = 14

# PythonAnywhere Selenium avtomatik uzaytirish oralig'i (25 kun = 2,160,000 soniya)
PA_RENEW_INTERVAL_SECONDS = 25 * 86400

BROADCAST_BASE_DELAY = 0.05
BROADCAST_BATCH_SIZE = 25
BROADCAST_BATCH_SLEEP = 1.0
BROADCAST_MAX_RETRIES = 3

DEFAULT_TARIFFS: list[Tuple[str, str, int, int]] = [
    ("pro_1d", "PRO 1 kunlik", 1, 5000),
    ("pro_7d", "PRO 7 kunlik", 7, 15000),
    ("pro_15d", "PRO 15 kunlik", 15, 25000),
    ("pro_30d", "PRO 30 kunlik", 30, 39000),
    ("pro_90d", "PRO 90 kunlik", 90, 99000),
    ("pro_180d", "PRO 180 kunlik", 180, 179000),
    ("pro_365d", "PRO 365 kunlik", 365, 299000),
]

DEFAULT_CATEGORIES: list[str] = [
    "Jangari",
    "Komediya",
    "Drama",
    "Fantastika",
    "Triller",
    "Qo'rqinchili",
    "Sarguzasht",
    "Multfilm",
]

PAYMENT_PENDING = "Kutilmoqda"
PAYMENT_APPROVED = "Tasdiqlandi"
PAYMENT_REJECTED = "Rad etildi"

CAMP_DRAFT = "draft"
CAMP_RUNNING = "running"
CAMP_PAUSED = "paused"
CAMP_CANCELLED = "cancelled"
CAMP_COMPLETED = "completed"

ROLE_OWNER = "owner"
ROLE_ADMIN = "admin"
ROLE_MODERATOR = "moderator"

ALL_PERMISSIONS = [
    "movies",
    "payments",
    "ads",
    "users",
    "channels",
    "settings",
    "system",
]

ROLE_DEFAULT_PERMISSIONS: dict[str, list[str]] = {
    ROLE_OWNER: list(ALL_PERMISSIONS),
    ROLE_ADMIN: ["movies", "payments", "ads", "users", "channels"],
    ROLE_MODERATOR: ["movies", "users", "channels"],
}

# ==============================================================================
# 2. LOGGING VA BOT OBYEKTI
# ==============================================================================

os.makedirs(BACKUP_DIR, exist_ok=True)

logger = logging.getLogger("KinoBotPro")
logger.setLevel(logging.INFO)
logger.handlers.clear()

_fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
try:
    _fh = logging.FileHandler(LOG_FILE, encoding="utf-8")
    _fh.setFormatter(_fmt)
    logger.addHandler(_fh)
except Exception:
    pass
_sh = logging.StreamHandler()
_sh.setFormatter(_fmt)
logger.addHandler(_sh)

apihelper.ENABLE_MIDDLEWARE = False
bot = telebot.TeleBot(DEFAULT_BOT_TOKEN, parse_mode="HTML", threaded=False)

DB_LOCK = threading.RLock()
STATE_LOCK = threading.Lock()
BROADCAST_CONTROL_LOCK = threading.Lock()
WEBHOOK_LOCK = threading.Lock()

USER_FLOW_STATE: dict[int, dict[str, Any]] = {}
ADMIN_FLOW_STATE: dict[int, dict[str, Any]] = {}
ACTIVE_BROADCAST_THREADS: dict[str, threading.Thread] = {}
_SERVICES_STARTED = False
_LAST_WEBHOOK_URL = ""


def now_dt() -> datetime:
    return datetime.now()


def now_str() -> str:
    return now_dt().strftime("%Y-%m-%d %H:%M:%S")


def parse_dt(val: Optional[str]) -> Optional[datetime]:
    if not val:
        return None
    for f in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f"):
        try:
            return datetime.strptime(val, f)
        except ValueError:
            continue
    return None


def fmt_sum(amount: int) -> str:
    return f"{int(amount):,}".replace(",", " ") + " so'm"


def esc_html(text: Optional[str]) -> str:
    if not text:
        return ""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def fmt_uname(username: Optional[str]) -> str:
    if not username:
        return "Yo'q"
    clean = username.lstrip("@")
    return f"@{clean}"


def gen_uid(prefix: str) -> str:
    return f"{prefix}-{now_dt().strftime('%y%m%d%H%M%S')}-{uuid.uuid4().hex[:6].upper()}"


# ==============================================================================
# 3. DATABASE, SOZLAMALAR, EGANI YASHIRISH VA AUDIT
# ==============================================================================

def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_FILE, check_same_thread=False, timeout=60.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=15000;")
    return conn


def init_database() -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            cur = conn.cursor()
            cur.execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS staff_roles (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    role TEXT NOT NULL,
                    permissions_json TEXT NOT NULL,
                    added_by INTEGER,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id INTEGER PRIMARY KEY,
                    username TEXT,
                    first_name TEXT,
                    last_name TEXT,
                    is_blocked INTEGER NOT NULL DEFAULT 0,
                    block_reason TEXT,
                    pro_until TEXT,
                    joined_at TEXT NOT NULL,
                    last_seen TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE TABLE IF NOT EXISTS user_activity_logs (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, action TEXT NOT NULL, details TEXT, created_at TEXT NOT NULL)")
            cur.execute("CREATE TABLE IF NOT EXISTS categories (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, is_active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS movies (
                    code TEXT PRIMARY KEY,
                    title TEXT NOT NULL,
                    genre TEXT NOT NULL,
                    country TEXT NOT NULL DEFAULT 'Noma''lum',
                    year INTEGER NOT NULL,
                    quality TEXT NOT NULL,
                    description TEXT NOT NULL DEFAULT '',
                    poster_file_id TEXT,
                    file_id TEXT NOT NULL,
                    source_channel_id TEXT,
                    source_message_id INTEGER,
                    is_pro INTEGER NOT NULL DEFAULT 0,
                    is_recommended INTEGER NOT NULL DEFAULT 0,
                    is_active INTEGER NOT NULL DEFAULT 1,
                    views INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            cur.execute("CREATE TABLE IF NOT EXISTS saved_movies (user_id INTEGER NOT NULL, movie_code TEXT NOT NULL, saved_at TEXT NOT NULL, PRIMARY KEY (user_id, movie_code))")
            cur.execute("CREATE TABLE IF NOT EXISTS watch_history (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, movie_code TEXT NOT NULL, watched_at TEXT NOT NULL)")
            cur.execute("CREATE TABLE IF NOT EXISTS tariffs (code TEXT PRIMARY KEY, title TEXT NOT NULL, days INTEGER NOT NULL, price INTEGER NOT NULL, is_active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS payments (
                    payment_id TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    username TEXT,
                    full_name TEXT,
                    tariff_code TEXT NOT NULL,
                    tariff_title TEXT NOT NULL,
                    tariff_days INTEGER NOT NULL,
                    amount INTEGER NOT NULL,
                    card_number TEXT NOT NULL,
                    card_holder TEXT NOT NULL,
                    proof_type TEXT NOT NULL,
                    proof_file_id TEXT NOT NULL,
                    proof_caption TEXT,
                    status TEXT NOT NULL DEFAULT 'Kutilmoqda',
                    reject_reason TEXT,
                    created_at TEXT NOT NULL,
                    reviewed_at TEXT,
                    reviewed_by INTEGER,
                    pro_activated INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            cur.execute("CREATE TABLE IF NOT EXISTS pro_subscriptions (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, payment_id TEXT, tariff_code TEXT NOT NULL, tariff_title TEXT NOT NULL, days_added INTEGER NOT NULL, started_at TEXT NOT NULL, expires_at TEXT NOT NULL, granted_by INTEGER)")
            cur.execute("CREATE TABLE IF NOT EXISTS channels (id INTEGER PRIMARY KEY AUTOINCREMENT, chat_id TEXT NOT NULL UNIQUE, title TEXT NOT NULL, invite_link TEXT NOT NULL, is_active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL)")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS broadcast_campaigns (
                    campaign_id TEXT PRIMARY KEY,
                    created_by INTEGER NOT NULL,
                    audience TEXT NOT NULL,
                    content_type TEXT NOT NULL,
                    text_content TEXT,
                    media_file_id TEXT,
                    buttons_json TEXT,
                    source_chat_id INTEGER,
                    source_message_id INTEGER,
                    status TEXT NOT NULL DEFAULT 'draft',
                    total_targets INTEGER NOT NULL DEFAULT 0,
                    last_processed_user_id INTEGER NOT NULL DEFAULT 0,
                    sent_count INTEGER NOT NULL DEFAULT 0,
                    failed_count INTEGER NOT NULL DEFAULT 0,
                    blocked_count INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    started_at TEXT,
                    finished_at TEXT
                )
                """
            )
            cur.execute("CREATE TABLE IF NOT EXISTS broadcast_deliveries (campaign_id TEXT NOT NULL, user_id INTEGER NOT NULL, result TEXT NOT NULL, error_detail TEXT, sent_at TEXT NOT NULL, PRIMARY KEY (campaign_id, user_id))")
            cur.execute("CREATE TABLE IF NOT EXISTS movie_requests (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, username TEXT, movie_query TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'Kutilmoqda', admin_note TEXT, created_at TEXT NOT NULL, resolved_at TEXT, resolved_by INTEGER)")
            cur.execute("CREATE TABLE IF NOT EXISTS support_tickets (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER NOT NULL, username TEXT, message_text TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'Yangi', reply_text TEXT, created_at TEXT NOT NULL, replied_at TEXT, replied_by INTEGER)")
            cur.execute("CREATE TABLE IF NOT EXISTS audit_logs (id INTEGER PRIMARY KEY AUTOINCREMENT, actor_id INTEGER NOT NULL, actor_role TEXT NOT NULL, category TEXT NOT NULL, action TEXT NOT NULL, target_id TEXT, details TEXT, created_at TEXT NOT NULL)")
            cur.execute("CREATE TABLE IF NOT EXISTS runtime_states (scope TEXT NOT NULL, owner_id INTEGER NOT NULL, state_json TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (scope, owner_id))")

            ts = now_str()
            defaults = {
                "bot_token": DEFAULT_BOT_TOKEN,
                "card_number": DEFAULT_CARD_NUMBER,
                "card_holder": DEFAULT_CARD_HOLDER,
                "force_sub_enabled": "1",
                "maintenance_mode": "0",
                "maintenance_message": "Botda texnik xizmat olib borilmoqda. Tez orada qaytamiz.",
                "last_auto_backup": "",
                "storage_channel_id": "",
                "pa_username": "",
                "pa_password": "",
                "pa_last_renew": "",
            }
            for k, v in defaults.items():
                cur.execute("INSERT OR IGNORE INTO settings (key, value, updated_at) VALUES (?, ?, ?)", (k, v, ts))

            for code, title, days, price in DEFAULT_TARIFFS:
                cur.execute(
                    "INSERT OR IGNORE INTO tariffs (code, title, days, price, is_active, created_at, updated_at) VALUES (?, ?, ?, ?, 1, ?, ?)",
                    (code, title, days, price, ts, ts),
                )

            for cat in DEFAULT_CATEGORIES:
                cur.execute("INSERT OR IGNORE INTO categories (name, is_active, created_at) VALUES (?, 1, ?)", (cat, ts))

            for oid in OWNER_IDS:
                cur.execute(
                    "INSERT OR IGNORE INTO staff_roles (user_id, username, role, permissions_json, added_by, created_at, updated_at) VALUES (?, 'hidden_owner', ?, ?, 0, ?, ?)",
                    (oid, ROLE_OWNER, json.dumps(ALL_PERMISSIONS), ts, ts),
                )

            conn.commit()
        finally:
            conn.close()

    load_persisted_states()
    apply_stored_bot_token()


def get_active_bot_token() -> str:
    stored = get_setting("bot_token", DEFAULT_BOT_TOKEN).strip()
    if stored and stored != "YOUR_BOT_TOKEN_HERE":
        return stored
    return DEFAULT_BOT_TOKEN


def apply_stored_bot_token() -> None:
    global bot
    tok = get_active_bot_token()
    if tok and tok != "YOUR_BOT_TOKEN_HERE":
        bot.token = tok


def ensure_webhook(webhook_url: Optional[str] = None) -> None:
    global _LAST_WEBHOOK_URL
    if not webhook_url:
        return
    tok = get_active_bot_token()
    if not tok or tok == "YOUR_BOT_TOKEN_HERE":
        return
    with WEBHOOK_LOCK:
        if _LAST_WEBHOOK_URL == webhook_url:
            return
        try:
            bot.remove_webhook()
            ok = bot.set_webhook(url=webhook_url)
            if ok:
                _LAST_WEBHOOK_URL = webhook_url
                logger.info("Webhook o'rnatildi: %s", webhook_url)
        except Exception as exc:
            logger.warning("Webhook o'rnatishda xatolik: %s", exc)


def get_setting(key: str, default: str = "") -> str:
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT value FROM settings WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else default
        finally:
            conn.close()


def set_setting(key: str, value: str, actor_id: int = 0) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute(
                "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                (key, str(value), now_str()),
            )
            conn.commit()
        finally:
            conn.close()
    if actor_id:
        safe_val = "***" if key in ("bot_token", "pa_password") else str(value)
        write_audit(actor_id, "settings", "UPDATE_SETTING", key, f"{key}={safe_val}")


def save_state(scope: str, owner_id: int, data: Optional[dict[str, Any]]) -> None:
    with STATE_LOCK:
        target = USER_FLOW_STATE if scope == "user" else ADMIN_FLOW_STATE
        if data:
            target[owner_id] = data
        else:
            target.pop(owner_id, None)
    with DB_LOCK:
        conn = get_db()
        try:
            if data:
                conn.execute(
                    "INSERT INTO runtime_states (scope, owner_id, state_json, updated_at) VALUES (?, ?, ?, ?) ON CONFLICT(scope, owner_id) DO UPDATE SET state_json = excluded.state_json, updated_at = excluded.updated_at",
                    (scope, owner_id, json.dumps(data, ensure_ascii=False), now_str()),
                )
            else:
                conn.execute("DELETE FROM runtime_states WHERE scope = ? AND owner_id = ?", (scope, owner_id))
            conn.commit()
        finally:
            conn.close()


def get_state(scope: str, owner_id: int) -> Optional[dict[str, Any]]:
    with STATE_LOCK:
        target = USER_FLOW_STATE if scope == "user" else ADMIN_FLOW_STATE
        if owner_id in target:
            return dict(target[owner_id])
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT state_json FROM runtime_states WHERE scope = ? AND owner_id = ?", (scope, owner_id)).fetchone()
            if not row:
                return None
            parsed = json.loads(row["state_json"])
            with STATE_LOCK:
                target[owner_id] = parsed
            return dict(parsed)
        except Exception:
            return None
        finally:
            conn.close()


def load_persisted_states() -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT scope, owner_id, state_json FROM runtime_states").fetchall()
        finally:
            conn.close()
    with STATE_LOCK:
        USER_FLOW_STATE.clear()
        ADMIN_FLOW_STATE.clear()
        for r in rows:
            try:
                parsed = json.loads(r["state_json"])
                if r["scope"] == "user":
                    USER_FLOW_STATE[int(r["owner_id"])] = parsed
                elif r["scope"] == "admin":
                    ADMIN_FLOW_STATE[int(r["owner_id"])] = parsed
            except Exception:
                continue


def is_owner(user_id: int) -> bool:
    return user_id in OWNER_IDS


def get_user_role(user_id: int) -> Optional[str]:
    if is_owner(user_id):
        return ROLE_OWNER
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT role FROM staff_roles WHERE user_id = ?", (user_id,)).fetchone()
            return row["role"] if row else None
        finally:
            conn.close()


def is_staff(user_id: int) -> bool:
    return get_user_role(user_id) is not None


def get_user_permissions(user_id: int) -> set[str]:
    role = get_user_role(user_id)
    if not role:
        return set()
    if role == ROLE_OWNER or is_owner(user_id):
        return set(ALL_PERMISSIONS)
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT permissions_json FROM staff_roles WHERE user_id = ?", (user_id,)).fetchone()
            if not row:
                return set()
            return {p for p in json.loads(row["permissions_json"]) if p in ALL_PERMISSIONS}
        except Exception:
            return set(ROLE_DEFAULT_PERMISSIONS.get(role, []))
        finally:
            conn.close()


def has_permission(user_id: int, perm: str) -> bool:
    if perm in ("system", "owner"):
        return is_owner(user_id)
    return perm in get_user_permissions(user_id)


def get_all_staff_ids(required_perm: Optional[str] = None) -> list[int]:
    ids = set(OWNER_IDS)
    with DB_LOCK:
        conn = get_db()
        try:
            for r in conn.execute("SELECT user_id FROM staff_roles").fetchall():
                ids.add(int(r["user_id"]))
        finally:
            conn.close()
    if not required_perm:
        return sorted(ids)
    return [uid for uid in sorted(ids) if has_permission(uid, required_perm)]


def resolve_user_by_identifier(identifier: str) -> Optional[sqlite3.Row]:
    """@username yoki user_id orqali foydalanuvchini topadi."""
    q = identifier.strip()
    if not q:
        return None
    with DB_LOCK:
        conn = get_db()
        try:
            if q.isdigit():
                return conn.execute("SELECT * FROM users WHERE user_id = ?", (int(q),)).fetchone()
            clean = q.lstrip("@").lower()
            return conn.execute("SELECT * FROM users WHERE LOWER(username) = ?", (clean,)).fetchone()
        finally:
            conn.close()


def write_audit(actor_id: int, category: str, action: str, target_id: str = "", details: str = "") -> None:
    if is_owner(actor_id):
        logged_actor = 0
        logged_role = "system"
    else:
        logged_actor = actor_id
        logged_role = get_user_role(actor_id) or "staff"

    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute(
                "INSERT INTO audit_logs (actor_id, actor_role, category, action, target_id, details, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (logged_actor, logged_role, category, action, str(target_id), str(details), now_str()),
            )
            conn.commit()
        finally:
            conn.close()
    logger.info("AUDIT | actor=%s | %s.%s | target=%s | %s", logged_actor, category, action, target_id, details)


def log_user_activity(user_id: int, action: str, details: str = "") -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute(
                "INSERT INTO user_activity_logs (user_id, action, details, created_at) VALUES (?, ?, ?, ?)",
                (user_id, action, details, now_str()),
            )
            conn.commit()
        finally:
            conn.close()


# ==============================================================================
# 4. KUNLIK BACKUP VA PYTHONANYWHERE SELENIUM AVTO-UZAYTIRISH
# ==============================================================================

def create_database_backup(label: str = "manual", actor_id: Optional[int] = None) -> Tuple[bool, str]:
    os.makedirs(BACKUP_DIR, exist_ok=True)
    dest = os.path.join(BACKUP_DIR, f"backup_{label}_{now_dt().strftime('%Y%m%d_%H%M%S')}.db")
    with DB_LOCK:
        src_conn = None
        dst_conn = None
        try:
            src_conn = get_db()
            src_conn.execute("PRAGMA wal_checkpoint(FULL);")
            dst_conn = sqlite3.connect(dest)
            src_conn.backup(dst_conn)
            dst_conn.commit()
        except Exception as exc:
            return False, f"Backup xatosi: {exc}"
        finally:
            if dst_conn:
                dst_conn.close()
            if src_conn:
                src_conn.close()

    if label == "auto":
        set_setting("last_auto_backup", now_str(), 0)
        files = sorted(
            [os.path.join(BACKUP_DIR, f) for f in os.listdir(BACKUP_DIR) if f.startswith("backup_auto_") and f.endswith(".db")]
        )
        for old_f in files[:-MAX_AUTO_BACKUPS]:
            try:
                os.remove(old_f)
            except Exception:
                pass
    if actor_id:
        write_audit(actor_id, "backup", "CREATE_BACKUP", os.path.basename(dest), label)
    return True, dest


def restore_database_backup(filename: str, actor_id: int) -> Tuple[bool, str]:
    safe_name = os.path.basename(filename)
    src = os.path.join(BACKUP_DIR, safe_name)
    if not os.path.exists(src):
        return False, "Backup fayli topilmadi."
    with DB_LOCK:
        try:
            if os.path.exists(DB_FILE):
                shutil.copy2(DB_FILE, os.path.join(BACKUP_DIR, f"pre_restore_{now_dt().strftime('%Y%m%d_%H%M%S')}.db"))
            for ext in ("-wal", "-shm"):
                if os.path.exists(DB_FILE + ext):
                    os.remove(DB_FILE + ext)
            shutil.copy2(src, DB_FILE)
        except Exception as exc:
            return False, f"Tiklashda xatolik: {exc}"
    init_database()
    write_audit(actor_id, "backup", "RESTORE_BACKUP", safe_name, "restored")
    return True, f"Baza <code>{esc_html(safe_name)}</code> faylidan tiklandi."


def renew_pythonanywhere_webapp_selenium() -> Tuple[bool, str]:
    pa_user = get_setting("pa_username", "").strip()
    pa_pass = get_setting("pa_password", "").strip()
    if not pa_user or not pa_pass:
        return False, "PythonAnywhere login yoki parol kiritilmagan."

    try:
        from selenium import webdriver
        from selenium.webdriver.chrome.options import Options
        from selenium.webdriver.common.by import By
        from selenium.webdriver.support import expected_conditions as EC
        from selenium.webdriver.support.ui import WebDriverWait
    except ImportError:
        return False, "Selenium o'rnatilmagan: pip install selenium"

    opts = Options()
    opts.add_argument("--headless=new")
    opts.add_argument("--no-sandbox")
    opts.add_argument("--disable-dev-shm-usage")

    driver = None
    try:
        driver = webdriver.Chrome(options=opts)
        wait = WebDriverWait(driver, 20)

        driver.get("https://www.pythonanywhere.com/login/")
        wait.until(EC.presence_of_element_located((By.ID, "id_username"))).send_keys(pa_user)
        driver.find_element(By.ID, "id_password").send_keys(pa_pass)
        driver.find_element(By.CSS_SELECTOR, "button[type='submit']").click()

        wait.until(EC.url_contains("/user/"))
        driver.get(f"https://www.pythonanywhere.com/user/{pa_user}/webapps/")

        buttons = driver.find_elements(By.TAG_NAME, "button") + driver.find_elements(By.TAG_NAME, "input")
        clicked = False
        for btn in buttons:
            txt = (btn.text or btn.get_attribute("value") or "").lower()
            if "extend" in txt or "run until" in txt or "uzaytir" in txt:
                btn.click()
                clicked = True
                break

        set_setting("pa_last_renew", now_str(), 0)
        if clicked:
            return True, "PythonAnywhere web app muddati muvaffaqiyatli uzaytirildi."
        return True, "PythonAnywhere sahifasiga kirildi (uzaytirish tugmasi hozircha faol emas yoki nomi boshqa)."
    except Exception as exc:
        logger.error("Selenium PA renew xatosi: %s", exc)
        return False, f"Selenium xatosi: {exc}"
    finally:
        if driver:
            try:
                driver.quit()
            except Exception:
                pass


def background_maintenance_worker() -> None:
    while True:
        try:
            time.sleep(60)
            tok = get_active_bot_token()
            if tok == "YOUR_BOT_TOKEN_HERE":
                continue

            last_bkp = parse_dt(get_setting("last_auto_backup", ""))
            if not last_bkp or (now_dt() - last_bkp).total_seconds() >= AUTO_BACKUP_INTERVAL_SECONDS:
                ok, path = create_database_backup("auto", None)
                if ok:
                    logger.info("Avtomatik kunlik backup saqlandi: %s", path)

            if get_setting("pa_username", "").strip() and get_setting("pa_password", "").strip():
                last_rn = parse_dt(get_setting("pa_last_renew", ""))
                if not last_rn or (now_dt() - last_rn).total_seconds() >= PA_RENEW_INTERVAL_SECONDS:
                    ok_rn, msg_rn = renew_pythonanywhere_webapp_selenium()
                    logger.info("PA auto-renew natijasi: %s (%s)", ok_rn, msg_rn)
        except Exception as exc:
            logger.error("Background worker xatosi: %s", exc)


# ==============================================================================
# 5. FOYDALANUVCHILAR, PRO VA CHEK ORQALI TO'LOV TIZIMI
# ==============================================================================

def upsert_user(user: types.User) -> sqlite3.Row:
    with DB_LOCK:
        conn = get_db()
        try:
            ts = now_str()
            conn.execute(
                """
                INSERT INTO users (user_id, username, first_name, last_name, is_blocked, pro_until, joined_at, last_seen)
                VALUES (?, ?, ?, ?, 0, NULL, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    username = excluded.username,
                    first_name = excluded.first_name,
                    last_name = excluded.last_name,
                    last_seen = excluded.last_seen
                """,
                (user.id, user.username, user.first_name, user.last_name, ts, ts),
            )
            conn.commit()
            return conn.execute("SELECT * FROM users WHERE user_id = ?", (user.id,)).fetchone()
        finally:
            conn.close()


def check_and_sync_pro(user_id: int) -> Tuple[bool, Optional[datetime]]:
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT pro_until FROM users WHERE user_id = ?", (user_id,)).fetchone()
            if not row or not row["pro_until"]:
                return False, None
            dt = parse_dt(row["pro_until"])
            if not dt:
                conn.execute("UPDATE users SET pro_until = NULL WHERE user_id = ?", (user_id,))
                conn.commit()
                return False, None
            if dt <= now_dt():
                conn.execute("UPDATE users SET pro_until = NULL WHERE user_id = ?", (user_id,))
                conn.commit()
                return False, dt
            return True, dt
        finally:
            conn.close()


def is_user_blocked(user_id: int) -> Tuple[bool, str]:
    if is_staff(user_id):
        return False, ""
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT is_blocked, block_reason FROM users WHERE user_id = ?", (user_id,)).fetchone()
            if row and row["is_blocked"] == 1:
                return True, row["block_reason"] or "Sabab ko'rsatilmagan."
            return False, ""
        finally:
            conn.close()


def set_user_block_status(target_id: int, blocked: bool, reason: str, actor_id: int) -> Tuple[bool, str]:
    if is_staff(target_id):
        return False, "Admin, moderator yoki boshqaruvchini bloklab bo'lmaydi."
    with DB_LOCK:
        conn = get_db()
        try:
            cur = conn.execute(
                "UPDATE users SET is_blocked = ?, block_reason = ? WHERE user_id = ?",
                (1 if blocked else 0, reason if blocked else None, target_id),
            )
            conn.commit()
            if cur.rowcount == 0:
                return False, "Foydalanuvchi bazada topilmadi."
        finally:
            conn.close()
    write_audit(actor_id, "users", "BLOCK" if blocked else "UNBLOCK", str(target_id), reason)
    return True, f"Foydalanuvchi <code>{target_id}</code> {'bloklandi' if blocked else 'blokdan chiqarildi'}."


def grant_pro_days_manual(target_id: int, days: int, actor_id: int) -> Tuple[bool, str]:
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT pro_until FROM users WHERE user_id = ?", (target_id,)).fetchone()
            if not row:
                return False, "Foydalanuvchi topilmadi."
            base = now_dt()
            if row["pro_until"]:
                cur_dt = parse_dt(row["pro_until"])
                if cur_dt and cur_dt > base:
                    base = cur_dt
            new_dt = base + timedelta(days=days)
            new_s = new_dt.strftime("%Y-%m-%d %H:%M:%S")
            ts = now_str()
            conn.execute("UPDATE users SET pro_until = ? WHERE user_id = ?", (new_s, target_id))
            conn.execute(
                "INSERT INTO pro_subscriptions (user_id, payment_id, tariff_code, tariff_title, days_added, started_at, expires_at, granted_by) VALUES (?, NULL, 'manual', ?, ?, ?, ?, ?)",
                (target_id, f"PRO ({days} kun)", days, ts, new_s, actor_id),
            )
            conn.commit()
        finally:
            conn.close()
    write_audit(actor_id, "pro", "GRANT_PRO", str(target_id), f"+{days}d -> {new_s}")
    return True, f"<code>{target_id}</code> ga <b>{days} kunlik PRO</b> qo'shildi (gacha: <code>{new_s}</code>)."


def create_payment_proof(
    user: types.User,
    tariff: sqlite3.Row,
    proof_type: str,
    proof_file_id: str,
    proof_caption: Optional[str],
) -> str:
    payment_id = gen_uid("PAY")
    card_num = get_setting("card_number", DEFAULT_CARD_NUMBER)
    card_holder = get_setting("card_holder", DEFAULT_CARD_HOLDER)
    full_name = ((user.first_name or "") + (f" {user.last_name}" if user.last_name else "")).strip()
    ts = now_str()
    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute(
                """
                INSERT INTO payments (
                    payment_id, user_id, username, full_name,
                    tariff_code, tariff_title, tariff_days, amount,
                    card_number, card_holder, proof_type, proof_file_id, proof_caption,
                    status, reject_reason, created_at, reviewed_at, reviewed_by, pro_activated
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, NULL, NULL, 0)
                """,
                (
                    payment_id,
                    user.id,
                    user.username,
                    full_name,
                    tariff["code"],
                    tariff["title"],
                    int(tariff["days"]),
                    int(tariff["price"]),
                    card_num,
                    card_holder,
                    proof_type,
                    proof_file_id,
                    proof_caption,
                    PAYMENT_PENDING,
                    ts,
                ),
            )
            conn.commit()
        finally:
            conn.close()
    log_user_activity(user.id, "PAYMENT_SUBMITTED", f"{payment_id} | {tariff['title']} | {tariff['price']}")
    return payment_id


def approve_payment_atomic(payment_id: str, admin_id: int) -> Tuple[bool, str, Optional[datetime]]:
    if not has_permission(admin_id, "payments"):
        return False, "Sizda to'lovlarni tasdiqlash huquqi yo'q.", None

    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute("BEGIN IMMEDIATE")
            pay = conn.execute("SELECT * FROM payments WHERE payment_id = ?", (payment_id,)).fetchone()
            if not pay:
                conn.rollback()
                return False, "To'lov topilmadi.", None
            if pay["status"] == PAYMENT_APPROVED or pay["pro_activated"] == 1:
                conn.rollback()
                return False, "Bu chek allaqachon tasdiqlangan va PRO berilgan.", None
            if pay["status"] == PAYMENT_REJECTED:
                conn.rollback()
                return False, "Rad etilgan to'lov qayta faollashtirilmaydi.", None
            if pay["status"] != PAYMENT_PENDING:
                conn.rollback()
                return False, f"Noto'g'ri holat: {pay['status']}", None

            ts = now_str()
            upd = conn.execute(
                "UPDATE payments SET status = ?, reviewed_at = ?, reviewed_by = ?, pro_activated = 1 WHERE payment_id = ? AND status = ? AND pro_activated = 0",
                (PAYMENT_APPROVED, ts, admin_id, payment_id, PAYMENT_PENDING),
            )
            if upd.rowcount != 1:
                conn.rollback()
                return False, "To'lovni yangilashda ziddiyat yuz berdi.", None

            u_row = conn.execute("SELECT pro_until FROM users WHERE user_id = ?", (pay["user_id"],)).fetchone()
            base_dt = now_dt()
            if u_row and u_row["pro_until"]:
                old_dt = parse_dt(u_row["pro_until"])
                if old_dt and old_dt > base_dt:
                    base_dt = old_dt

            new_dt = base_dt + timedelta(days=int(pay["tariff_days"]))
            new_s = new_dt.strftime("%Y-%m-%d %H:%M:%S")

            conn.execute(
                "INSERT INTO users (user_id, username, first_name, pro_until, joined_at, last_seen) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET pro_until = excluded.pro_until, last_seen = excluded.last_seen",
                (pay["user_id"], pay["username"], pay["full_name"], new_s, ts, ts),
            )
            conn.execute(
                "INSERT INTO pro_subscriptions (user_id, payment_id, tariff_code, tariff_title, days_added, started_at, expires_at, granted_by) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (pay["user_id"], payment_id, pay["tariff_code"], pay["tariff_title"], int(pay["tariff_days"]), ts, new_s, admin_id),
            )
            conn.commit()
        except Exception as exc:
            conn.rollback()
            return False, f"DB xatosi: {exc}", None
        finally:
            conn.close()

    write_audit(admin_id, "payments", "APPROVE_PAYMENT", payment_id, f"user={pay['user_id']}, pro_until={new_s}")
    return True, "PRO obuna faollashtirildi.", new_dt


def reject_payment_atomic(payment_id: str, admin_id: int, reason: str) -> Tuple[bool, str]:
    if not has_permission(admin_id, "payments"):
        return False, "Sizda to'lovlarni rad etish huquqi yo'q."

    clean_reason = reason.strip() or "Sabab ko'rsatilmadi."
    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute("BEGIN IMMEDIATE")
            pay = conn.execute("SELECT * FROM payments WHERE payment_id = ?", (payment_id,)).fetchone()
            if not pay:
                conn.rollback()
                return False, "To'lov topilmadi."
            if pay["status"] == PAYMENT_APPROVED or pay["pro_activated"] == 1:
                conn.rollback()
                return False, "Tasdiqlangan to'lovni rad etib bo'lmaydi."
            if pay["status"] == PAYMENT_REJECTED:
                conn.rollback()
                return False, "Bu to'lov allaqachon rad etilgan."

            ts = now_str()
            upd = conn.execute(
                "UPDATE payments SET status = ?, reject_reason = ?, reviewed_at = ?, reviewed_by = ?, pro_activated = 0 WHERE payment_id = ? AND status = ?",
                (PAYMENT_REJECTED, clean_reason, ts, admin_id, payment_id, PAYMENT_PENDING),
            )
            if upd.rowcount != 1:
                conn.rollback()
                return False, "Rad etishda ziddiyat yuz berdi."
            conn.commit()
        except Exception as exc:
            conn.rollback()
            return False, f"DB xatosi: {exc}"
        finally:
            conn.close()

    write_audit(admin_id, "payments", "REJECT_PAYMENT", payment_id, f"reason={clean_reason}")
    return True, "To'lov rad etildi."


def build_payment_card_text(pay: sqlite3.Row) -> str:
    badge = {PAYMENT_PENDING: "⏳ Kutilmoqda", PAYMENT_APPROVED: "✅ Tasdiqlandi", PAYMENT_REJECTED: "❌ Rad etildi"}.get(pay["status"], pay["status"])
    lines = [
        "🧾 <b>TO'LOV CHEKI MA'LUMOTLARI</b>",
        "",
        f"🆔 To'lov ID: <code>{pay['payment_id']}</code>",
        f"👤 Foydalanuvchi ID: <code>{pay['user_id']}</code>",
        f"🔗 Username: {fmt_uname(pay['username'])}",
        f"💎 Tarif: <b>{esc_html(pay['tariff_title'])}</b> ({pay['tariff_days']} kun)",
        f"💰 Summa: <b>{fmt_sum(int(pay['amount']))}</b>",
        f"🕒 Yuborilgan vaqt: <code>{pay['created_at']}</code>",
        f"📌 Holat: <b>{badge}</b>",
    ]
    if pay["reject_reason"]:
        lines.append(f"📝 Rad etish sababi: <i>{esc_html(pay['reject_reason'])}</i>")
    if pay["reviewed_at"]:
        rev_by = "Boshqaruvchi" if (pay["reviewed_by"] in OWNER_IDS) else f"<code>{pay['reviewed_by']}</code>"
        lines.append(f"👮 Tekshirilgan: <code>{pay['reviewed_at']}</code> ({rev_by})")
    return "\n".join(lines)


def build_payment_review_kb(payment_id: str) -> Optional[types.InlineKeyboardMarkup]:
    with DB_LOCK:
        conn = get_db()
        try:
            row = conn.execute("SELECT status, pro_activated FROM payments WHERE payment_id = ?", (payment_id,)).fetchone()
        finally:
            conn.close()
    if not row or row["status"] != PAYMENT_PENDING or row["pro_activated"] == 1:
        return None
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("✅ Tasdiqlash", callback_data=f"pay_ok:{payment_id}"),
        types.InlineKeyboardButton("❌ Rad etish", callback_data=f"pay_no:{payment_id}"),
    )
    return kb


def dispatch_payment_to_admins(payment_id: str) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            pay = conn.execute("SELECT * FROM payments WHERE payment_id = ?", (payment_id,)).fetchone()
        finally:
            conn.close()
    if not pay:
        return
    caption = build_payment_card_text(pay)
    kb = build_payment_review_kb(payment_id)
    for adm_id in get_all_staff_ids("payments"):
        try:
            if pay["proof_type"] == "photo":
                bot.send_photo(adm_id, pay["proof_file_id"], caption=caption, reply_markup=kb)
            else:
                bot.send_document(adm_id, pay["proof_file_id"], caption=caption, reply_markup=kb)
        except Exception as exc:
            logger.warning("Admin %s ga chek yuborilmadi: %s", adm_id, exc)


# ==============================================================================
# 6. REKLAMA NAVBATI MODULI
# ==============================================================================

def _build_ad_markup(buttons_json: Optional[str]) -> Optional[types.InlineKeyboardMarkup]:
    if not buttons_json:
        return None
    try:
        items = json.loads(buttons_json)
        if not items:
            return None
        kb = types.InlineKeyboardMarkup(row_width=1)
        for btn in items:
            kb.add(types.InlineKeyboardButton(btn["text"], url=btn["url"]))
        return kb
    except Exception:
        return None


def _count_campaign_targets(audience: str) -> int:
    now_s = now_str()
    with DB_LOCK:
        conn = get_db()
        try:
            if audience == "pro":
                row = conn.execute("SELECT COUNT(*) AS c FROM users WHERE is_blocked = 0 AND pro_until IS NOT NULL AND pro_until > ?", (now_s,)).fetchone()
            elif audience == "free":
                row = conn.execute("SELECT COUNT(*) AS c FROM users WHERE is_blocked = 0 AND (pro_until IS NULL OR pro_until <= ?)", (now_s,)).fetchone()
            else:
                row = conn.execute("SELECT COUNT(*) AS c FROM users WHERE is_blocked = 0").fetchone()
            return int(row["c"])
        finally:
            conn.close()


def _fetch_next_campaign_batch(campaign_id: str, audience: str, last_uid: int, limit: int = 100) -> list[int]:
    now_s = now_str()
    with DB_LOCK:
        conn = get_db()
        try:
            if audience == "pro":
                rows = conn.execute(
                    """
                    SELECT u.user_id FROM users u
                    WHERE u.is_blocked = 0 AND u.user_id > ?
                      AND u.pro_until IS NOT NULL AND u.pro_until > ?
                      AND NOT EXISTS (SELECT 1 FROM broadcast_deliveries d WHERE d.campaign_id = ? AND d.user_id = u.user_id)
                    ORDER BY u.user_id ASC LIMIT ?
                    """,
                    (last_uid, now_s, campaign_id, limit),
                ).fetchall()
            elif audience == "free":
                rows = conn.execute(
                    """
                    SELECT u.user_id FROM users u
                    WHERE u.is_blocked = 0 AND u.user_id > ?
                      AND (u.pro_until IS NULL OR u.pro_until <= ?)
                      AND NOT EXISTS (SELECT 1 FROM broadcast_deliveries d WHERE d.campaign_id = ? AND d.user_id = u.user_id)
                    ORDER BY u.user_id ASC LIMIT ?
                    """,
                    (last_uid, now_s, campaign_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT u.user_id FROM users u
                    WHERE u.is_blocked = 0 AND u.user_id > ?
                      AND NOT EXISTS (SELECT 1 FROM broadcast_deliveries d WHERE d.campaign_id = ? AND d.user_id = u.user_id)
                    ORDER BY u.user_id ASC LIMIT ?
                    """,
                    (last_uid, campaign_id, limit),
                ).fetchall()
            return [int(r["user_id"]) for r in rows]
        finally:
            conn.close()


def _send_single_ad_message(camp: sqlite3.Row, target_user_id: int) -> Tuple[str, str]:
    markup = _build_ad_markup(camp["buttons_json"])
    ctype = camp["content_type"]

    for attempt in range(1, BROADCAST_MAX_RETRIES + 1):
        try:
            if ctype == "text":
                bot.send_message(target_user_id, camp["text_content"] or "", reply_markup=markup)
            elif ctype == "photo":
                bot.send_photo(target_user_id, camp["media_file_id"], caption=camp["text_content"] or None, reply_markup=markup)
            elif ctype == "video":
                bot.send_video(target_user_id, camp["media_file_id"], caption=camp["text_content"] or None, reply_markup=markup)
            elif ctype == "forward":
                bot.forward_message(target_user_id, camp["source_chat_id"], camp["source_message_id"])
            return "sent", ""
        except apihelper.ApiTelegramException as exc:
            err_str = str(exc)
            if exc.error_code == 429:
                retry_after = 5
                try:
                    retry_after = int(exc.result_json.get("parameters", {}).get("retry_after", 5))
                except Exception:
                    retry_after = 5
                time.sleep(retry_after + 1)
                continue
            if exc.error_code in (400, 403) and ("blocked" in err_str.lower() or "deactivated" in err_str.lower() or "chat not found" in err_str.lower()):
                return "blocked", err_str[:180]
            if attempt == BROADCAST_MAX_RETRIES:
                return "failed", err_str[:180]
            time.sleep(1.5 * attempt)
        except Exception as exc:
            if attempt == BROADCAST_MAX_RETRIES:
                return "failed", str(exc)[:180]
            time.sleep(1.5 * attempt)

    return "failed", "max_retries_exceeded"


def _broadcast_worker(campaign_id: str) -> None:
    sent_in_window = 0
    while True:
        with DB_LOCK:
            conn = get_db()
            try:
                camp = conn.execute("SELECT * FROM broadcast_campaigns WHERE campaign_id = ?", (campaign_id,)).fetchone()
            finally:
                conn.close()

        if not camp or camp["status"] != CAMP_RUNNING:
            break

        batch = _fetch_next_campaign_batch(campaign_id, camp["audience"], int(camp["last_processed_user_id"]), limit=100)
        if not batch:
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute(
                        "UPDATE broadcast_campaigns SET status = ?, finished_at = ? WHERE campaign_id = ?",
                        (CAMP_COMPLETED, now_str(), campaign_id),
                    )
                    conn.commit()
                    final_c = conn.execute("SELECT * FROM broadcast_campaigns WHERE campaign_id = ?", (campaign_id,)).fetchone()
                finally:
                    conn.close()
            if final_c:
                try:
                    bot.send_message(
                        final_c["created_by"],
                        f"✅ <b>Reklama yuborish yakunlandi!</b>\n\n🆔 <code>{campaign_id}</code>\n📤 Yuborildi: <b>{final_c['sent_count']}</b>\n🚫 Bloklagan: <b>{final_c['blocked_count']}</b>\n⚠️ Xato: <b>{final_c['failed_count']}</b>",
                    )
                except Exception:
                    pass
            break

        for uid in batch:
            with DB_LOCK:
                conn = get_db()
                try:
                    st_row = conn.execute("SELECT status FROM broadcast_campaigns WHERE campaign_id = ?", (campaign_id,)).fetchone()
                finally:
                    conn.close()
            if not st_row or st_row["status"] != CAMP_RUNNING:
                return

            res, detail = _send_single_ad_message(camp, uid)
            ts = now_str()
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute(
                        "INSERT OR IGNORE INTO broadcast_deliveries (campaign_id, user_id, result, error_detail, sent_at) VALUES (?, ?, ?, ?, ?)",
                        (campaign_id, uid, res, detail, ts),
                    )
                    col = {"sent": "sent_count", "blocked": "blocked_count", "failed": "failed_count"}[res]
                    conn.execute(
                        f"UPDATE broadcast_campaigns SET {col} = {col} + 1, last_processed_user_id = ? WHERE campaign_id = ?",
                        (uid, campaign_id),
                    )
                    conn.commit()
                finally:
                    conn.close()

            sent_in_window += 1
            time.sleep(BROADCAST_BASE_DELAY)
            if sent_in_window >= BROADCAST_BATCH_SIZE:
                sent_in_window = 0
                time.sleep(BROADCAST_BATCH_SLEEP)


def start_or_resume_campaign(campaign_id: str, actor_id: int) -> Tuple[bool, str]:
    with DB_LOCK:
        conn = get_db()
        try:
            camp = conn.execute("SELECT * FROM broadcast_campaigns WHERE campaign_id = ?", (campaign_id,)).fetchone()
            if not camp:
                return False, "Kampaniya topilmadi."
            if camp["status"] in (CAMP_COMPLETED, CAMP_CANCELLED):
                return False, f"Kampaniya yakunlangan ({camp['status']})."
            total = int(camp["total_targets"]) or _count_campaign_targets(camp["audience"])
            conn.execute(
                "UPDATE broadcast_campaigns SET status = ?, total_targets = ?, started_at = COALESCE(started_at, ?) WHERE campaign_id = ?",
                (CAMP_RUNNING, total, now_str(), campaign_id),
            )
            conn.commit()
        finally:
            conn.close()

    with BROADCAST_CONTROL_LOCK:
        th = ACTIVE_BROADCAST_THREADS.get(campaign_id)
        if not th or not th.is_alive():
            t = threading.Thread(target=_broadcast_worker, args=(campaign_id,), daemon=True)
            ACTIVE_BROADCAST_THREADS[campaign_id] = t
            t.start()

    if actor_id:
        write_audit(actor_id, "ads", "START_CAMPAIGN", campaign_id, "running")
    return True, f"Kampaniya <code>{campaign_id}</code> ishga tushirildi."


def resume_interrupted_campaigns() -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT campaign_id FROM broadcast_campaigns WHERE status = ?", (CAMP_RUNNING,)).fetchall()
        finally:
            conn.close()
    for r in rows:
        start_or_resume_campaign(r["campaign_id"], 0)


def format_campaign_status_text(camp: sqlite3.Row) -> str:
    total = max(int(camp["total_targets"]), 1)
    processed = int(camp["sent_count"]) + int(camp["blocked_count"]) + int(camp["failed_count"])
    pct = min(100.0, (processed / total) * 100.0)
    aud_map = {"all": "Barcha foydalanuvchilar", "pro": "Faqat PRO", "free": "Faqat oddiy"}
    st_map = {
        CAMP_DRAFT: "📝 Qoralama",
        CAMP_RUNNING: "▶️ Yuborilmoqda",
        CAMP_PAUSED: "⏸ Pauza",
        CAMP_CANCELLED: "🛑 Bekor qilingan",
        CAMP_COMPLETED: "✅ Yakunlangan",
    }
    return (
        f"📣 <b>REKLAMA KAMPANIYASI</b>\n\n"
        f"🆔 ID: <code>{camp['campaign_id']}</code>\n"
        f"👥 Auditoriya: <b>{aud_map.get(camp['audience'], camp['audience'])}</b>\n"
        f"📌 Holat: <b>{st_map.get(camp['status'], camp['status'])}</b>\n"
        f"📈 Jarayon: <b>{pct:.1f}%</b> ({processed}/{camp['total_targets']})\n"
        f"✅ Yuborildi: <b>{camp['sent_count']}</b>\n"
        f"🚫 Bloklagan: <b>{camp['blocked_count']}</b>\n"
        f"⚠️ Xatolik: <b>{camp['failed_count']}</b>"
    )


def build_campaign_control_kb(camp: sqlite3.Row) -> types.InlineKeyboardMarkup:
    cid = camp["campaign_id"]
    st = camp["status"]
    kb = types.InlineKeyboardMarkup(row_width=2)
    if st == CAMP_DRAFT:
        kb.add(
            types.InlineKeyboardButton("👁 Preview", callback_data=f"ad_prev:{cid}"),
            types.InlineKeyboardButton("🚀 Boshlash", callback_data=f"ad_start:{cid}"),
        )
        kb.add(types.InlineKeyboardButton("🛑 Bekor qilish", callback_data=f"ad_cancel:{cid}"))
    elif st == CAMP_RUNNING:
        kb.add(
            types.InlineKeyboardButton("🔄 Yangilash", callback_data=f"ad_stat:{cid}"),
            types.InlineKeyboardButton("⏸ Pauza", callback_data=f"ad_pause:{cid}"),
        )
        kb.add(types.InlineKeyboardButton("🛑 Bekor qilish", callback_data=f"ad_cancel:{cid}"))
    elif st == CAMP_PAUSED:
        kb.add(
            types.InlineKeyboardButton("▶️ Davom ettirish", callback_data=f"ad_start:{cid}"),
            types.InlineKeyboardButton("🛑 Bekor qilish", callback_data=f"ad_cancel:{cid}"),
        )
    else:
        kb.add(types.InlineKeyboardButton("🔄 Statistika", callback_data=f"ad_stat:{cid}"))
    return kb


# ==============================================================================
# 7. KINO BOSHQARUVI, QIDIRUV VA MAJBURIY OBUNA
# ==============================================================================

def generate_unique_movie_code() -> str:
    with DB_LOCK:
        conn = get_db()
        try:
            while True:
                code = f"K{uuid.uuid4().hex[:5].upper()}"
                if not conn.execute("SELECT 1 FROM movies WHERE code = ?", (code,)).fetchone():
                    return code
        finally:
            conn.close()


def send_movie_to_user(chat_id: int, user_id: int, code: str) -> None:
    clean_code = code.strip().upper()
    with DB_LOCK:
        conn = get_db()
        try:
            m = conn.execute("SELECT * FROM movies WHERE UPPER(code) = ?", (clean_code,)).fetchone()
        finally:
            conn.close()

    if not m or (m["is_active"] == 0 and not is_staff(user_id)):
        bot.send_message(chat_id, f"❌ <code>{esc_html(clean_code)}</code> kodli kino topilmadi.")
        return

    if m["is_pro"] == 1 and not is_staff(user_id):
        is_pro, _ = check_and_sync_pro(user_id)
        if not is_pro:
            kb = types.InlineKeyboardMarkup()
            kb.add(types.InlineKeyboardButton("💎 PRO obuna sotib olish", callback_data="user_open_pro"))
            bot.send_message(
                chat_id,
                f"🔒 <b>«{esc_html(m['title'])}»</b> ({m['year']}) faqat <b>PRO</b> obunachilar uchun!",
                reply_markup=kb,
            )
            return

    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute("UPDATE movies SET views = views + 1 WHERE code = ?", (m["code"],))
            conn.execute("INSERT INTO watch_history (user_id, movie_code, watched_at) VALUES (?, ?, ?)", (user_id, m["code"], now_str()))
            conn.commit()
        finally:
            conn.close()

    log_user_activity(user_id, "WATCH_MOVIE", m["code"])
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("⭐ Sevimlilarga", callback_data=f"mv_save:{m['code']}"),
        types.InlineKeyboardButton("📤 Ulashish", switch_inline_query=m["code"]),
    )
    pro_tag = "💎 PRO" if m["is_pro"] == 1 else "🆓 Oddiy"
    caption = (
        f"🎬 <b>{esc_html(m['title'])}</b> ({m['year']})\n"
        f"🎭 Janr: <b>{esc_html(m['genre'])}</b> | 🌍 Davlat: <b>{esc_html(m['country'])}</b>\n"
        f"🎞 Sifat: <b>{esc_html(m['quality'])}</b> | 🏷 Turi: <b>{pro_tag}</b>\n"
        f"🔢 Kod: <code>{m['code']}</code> | 👁 Ko'rilgan: <b>{int(m['views']) + 1}</b>"
    )
    if m["description"]:
        caption += f"\n📝 <i>{esc_html(m['description'][:450])}</i>"

    if m["poster_file_id"]:
        try:
            bot.send_photo(chat_id, m["poster_file_id"], caption=f"🖼 <b>{esc_html(m['title'])}</b>")
        except Exception:
            pass

    try:
        bot.send_video(chat_id, m["file_id"], caption=caption, reply_markup=kb)
    except Exception:
        if m["source_channel_id"] and m["source_message_id"]:
            bot.copy_message(chat_id, m["source_channel_id"], int(m["source_message_id"]), caption=caption, reply_markup=kb)
        else:
            bot.send_message(chat_id, "⚠️ Video faylni yuborishda xatolik yuz berdi.")


def get_missing_channels(user_id: int) -> list[sqlite3.Row]:
    if is_staff(user_id):
        return []
    if get_setting("force_sub_enabled", "1") != "1":
        return []
    with DB_LOCK:
        conn = get_db()
        try:
            channels = conn.execute("SELECT * FROM channels WHERE is_active = 1 ORDER BY id ASC").fetchall()
        finally:
            conn.close()
    missing = []
    for ch in channels:
        try:
            member = bot.get_chat_member(ch["chat_id"], user_id)
            if member.status in ("left", "kicked"):
                missing.append(ch)
        except Exception:
            missing.append(ch)
    return missing


def send_force_sub_prompt(chat_id: int, missing: list[sqlite3.Row]) -> None:
    kb = types.InlineKeyboardMarkup(row_width=1)
    for idx, ch in enumerate(missing, start=1):
        kb.add(types.InlineKeyboardButton(f"📢 {idx}. {ch['title']}", url=ch["invite_link"]))
    kb.add(types.InlineKeyboardButton("✅ Obunani tekshirish", callback_data="user_check_sub"))
    bot.send_message(chat_id, "⚠️ Davom etish uchun quyidagi kanallarga obuna bo'ling:", reply_markup=kb)


# ==============================================================================
# 8. MENYULAR VA EKRANLAR (FOYDALANUVCHI + ADMIN)
# ==============================================================================

USER_MENU_BUTTONS = {
    "🎬 Kino qidirish",
    "💎 PRO obuna",
    "🔥 TOP kinolar",
    "🆕 Yangi kinolar",
    "🎯 Tavsiyalar",
    "🎭 Janrlar",
    "⭐ Sevimlilar",
    "🕒 Ko'rish tarixi",
    "👤 Profilim",
    "📜 To'lovlarim",
    "📩 Kino so'rash",
    "☎️ Murojaat / Yordam",
    "🛠 Admin panel",
}

ADMIN_MENU_BUTTONS = {
    "🏛 Boshqaruv markazi",
    "🎬 Kino boshqaruvi",
    "🆓 Oddiy kinolar",
    "💎 PRO kinolar",
    "🗂 Kategoriyalar",
    "👥 Foydalanuvchilar",
    "📣 Reklama yuborish",
    "📨 Ommaviy xabar",
    "📢 Majburiy obuna",
    "💳 PRO tariflar",
    "✅ To'lovlarni tekshirish",
    "🧾 Cheklar",
    "📊 Statistika",
    "👮 Adminlar",
    "🛡 Moderatorlar",
    "📥 Kino so'rovlari",
    "💬 Murojaatlar",
    "⚙️ Bot sozlamalari",
    "💾 Backup",
    "📜 Loglar",
    "🚧 Texnik xizmat rejimi",
    "🔙 Foydalanuvchi menyusi",
}


def user_main_kb(user_id: int) -> types.ReplyKeyboardMarkup:
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    kb.add(types.KeyboardButton("🎬 Kino qidirish"), types.KeyboardButton("💎 PRO obuna"))
    kb.add(types.KeyboardButton("🔥 TOP kinolar"), types.KeyboardButton("🆕 Yangi kinolar"))
    kb.add(types.KeyboardButton("🎯 Tavsiyalar"), types.KeyboardButton("🎭 Janrlar"))
    kb.add(types.KeyboardButton("⭐ Sevimlilar"), types.KeyboardButton("🕒 Ko'rish tarixi"))
    kb.add(types.KeyboardButton("👤 Profilim"), types.KeyboardButton("📜 To'lovlarim"))
    kb.add(types.KeyboardButton("📩 Kino so'rash"), types.KeyboardButton("☎️ Murojaat / Yordam"))
    if is_staff(user_id):
        kb.add(types.KeyboardButton("🛠 Admin panel"))
    return kb


def admin_main_kb() -> types.ReplyKeyboardMarkup:
    kb = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=3)
    kb.add(types.KeyboardButton("🏛 Boshqaruv markazi"), types.KeyboardButton("🎬 Kino boshqaruvi"), types.KeyboardButton("🆓 Oddiy kinolar"))
    kb.add(types.KeyboardButton("💎 PRO kinolar"), types.KeyboardButton("🗂 Kategoriyalar"), types.KeyboardButton("👥 Foydalanuvchilar"))
    kb.add(types.KeyboardButton("📣 Reklama yuborish"), types.KeyboardButton("📨 Ommaviy xabar"), types.KeyboardButton("📢 Majburiy obuna"))
    kb.add(types.KeyboardButton("💳 PRO tariflar"), types.KeyboardButton("✅ To'lovlarni tekshirish"), types.KeyboardButton("🧾 Cheklar"))
    kb.add(types.KeyboardButton("📊 Statistika"), types.KeyboardButton("👮 Adminlar"), types.KeyboardButton("🛡 Moderatorlar"))
    kb.add(types.KeyboardButton("📥 Kino so'rovlari"), types.KeyboardButton("💬 Murojaatlar"), types.KeyboardButton("⚙️ Bot sozlamalari"))
    kb.add(types.KeyboardButton("💾 Backup"), types.KeyboardButton("📜 Loglar"), types.KeyboardButton("🚧 Texnik xizmat rejimi"))
    kb.add(types.KeyboardButton("🔙 Foydalanuvchi menyusi"))
    return kb


def show_pro_tariffs_user(chat_id: int, user_id: int) -> None:
    is_pro, pro_dt = check_and_sync_pro(user_id)
    with DB_LOCK:
        conn = get_db()
        try:
            tariffs = conn.execute("SELECT * FROM tariffs WHERE is_active = 1 ORDER BY days ASC").fetchall()
        finally:
            conn.close()
    if not tariffs:
        bot.send_message(chat_id, "⚠️ Hozircha faol PRO tariflar yo'q.")
        return
    status_line = f"✅ Faol PRO (gacha: <code>{pro_dt.strftime('%Y-%m-%d %H:%M')}</code>)." if (is_pro and pro_dt) else "❌ Faol PRO obuna yo'q."
    lines = ["💎 <b>PRO OBUNA TARIFLARI</b>", status_line, "", "Tarifni tanlang:"]
    kb = types.InlineKeyboardMarkup(row_width=1)
    for t in tariffs:
        p_str = fmt_sum(int(t["price"]))
        lines.append(f"• <b>{esc_html(t['title'])}</b> ({t['days']} kun) — <b>{p_str}</b>")
        kb.add(types.InlineKeyboardButton(f"💎 {t['title']} — {p_str}", callback_data=f"u_tariff:{t['code']}"))
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_user_profile(chat_id: int, user: types.User) -> None:
    is_pro, pro_dt = check_and_sync_pro(user.id)
    with DB_LOCK:
        conn = get_db()
        try:
            saved_cnt = conn.execute("SELECT COUNT(*) AS c FROM saved_movies WHERE user_id = ?", (user.id,)).fetchone()["c"]
            watch_cnt = conn.execute("SELECT COUNT(*) AS c FROM watch_history WHERE user_id = ?", (user.id,)).fetchone()["c"]
            pay_cnt = conn.execute("SELECT COUNT(*) AS c FROM payments WHERE user_id = ? AND status = ?", (user.id, PAYMENT_APPROVED)).fetchone()["c"]
        finally:
            conn.close()
    pro_status = f"✅ Faol (gacha: <code>{pro_dt.strftime('%Y-%m-%d %H:%M')}</code>)" if (is_pro and pro_dt) else "❌ Oddiy foydalanuvchi"
    bot.send_message(
        chat_id,
        f"👤 <b>PROFILIM</b>\n\n🆔 ID: <code>{user.id}</code>\n🔗 Username: {fmt_uname(user.username)}\n💎 PRO: <b>{pro_status}</b>\n⭐ Sevimlilar: <b>{saved_cnt}</b>\n👁 Ko'rilgan: <b>{watch_cnt}</b>\n🧾 Tasdiqlangan to'lovlar: <b>{pay_cnt}</b>",
    )


def show_user_payment_history(chat_id: int, user_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT * FROM payments WHERE user_id = ? ORDER BY created_at DESC LIMIT 12", (user_id,)).fetchall()
        finally:
            conn.close()
    if not rows:
        bot.send_message(chat_id, "📜 To'lovlar tarixi bo'sh.")
        return
    lines = ["📜 <b>TO'LOVLARIM TARIXI</b>\n"]
    for r in rows:
        ico = {PAYMENT_PENDING: "⏳", PAYMENT_APPROVED: "✅", PAYMENT_REJECTED: "❌"}.get(r["status"], "•")
        line = f"{ico} <code>{r['payment_id']}</code> | <b>{esc_html(r['tariff_title'])}</b> ({fmt_sum(int(r['amount']))}) — <b>{r['status']}</b>"
        if r["status"] == PAYMENT_REJECTED and r["reject_reason"]:
            line += f"\n   └ Sabab: <i>{esc_html(r['reject_reason'])}</i>"
        lines.append(line)
    bot.send_message(chat_id, "\n".join(lines))


def show_movie_list_compact(chat_id: int, title: str, rows: list[sqlite3.Row]) -> None:
    if not rows:
        bot.send_message(chat_id, f"{title}\n\n<i>Kinolar topilmadi.</i>")
        return
    lines = [f"{title}\n"]
    for r in rows:
        tag = "💎 PRO" if r["is_pro"] == 1 else "🆓"
        lines.append(f"{tag} <code>{r['code']}</code> — <b>{esc_html(r['title'])}</b> ({r['year']}, {esc_html(r['genre'])}, 👁 {r['views']})")
    lines.append("\nKo'rish uchun kino kodini yuboring.")
    bot.send_message(chat_id, "\n".join(lines))


def show_admin_control_center(chat_id: int, admin_id: int) -> None:
    now_s = now_str()
    today_prefix = now_dt().strftime("%Y-%m-%d")
    with DB_LOCK:
        conn = get_db()
        try:
            u_total = conn.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"]
            u_pro = conn.execute("SELECT COUNT(*) AS c FROM users WHERE pro_until IS NOT NULL AND pro_until > ?", (now_s,)).fetchone()["c"]
            m_total = conn.execute("SELECT COUNT(*) AS c FROM movies").fetchone()["c"]
            p_wait = conn.execute("SELECT COUNT(*) AS c FROM payments WHERE status = ?", (PAYMENT_PENDING,)).fetchone()["c"]
            rev_tot = conn.execute("SELECT COALESCE(SUM(amount), 0) AS s FROM payments WHERE status = ? AND pro_activated = 1", (PAYMENT_APPROVED,)).fetchone()["s"]
            rev_day = conn.execute("SELECT COALESCE(SUM(amount), 0) AS s FROM payments WHERE status = ? AND pro_activated = 1 AND reviewed_at LIKE ?", (PAYMENT_APPROVED, f"{today_prefix}%")).fetchone()["s"]
            req_wait = conn.execute("SELECT COUNT(*) AS c FROM movie_requests WHERE status = 'Kutilmoqda'").fetchone()["c"]
            sup_wait = conn.execute("SELECT COUNT(*) AS c FROM support_tickets WHERE status = 'Yangi'").fetchone()["c"]
        finally:
            conn.close()

    role_label = "SUPERADMIN" if is_owner(admin_id) else (get_user_role(admin_id) or "staff").upper()
    maint = "🔴 YOQILGAN" if get_setting("maintenance_mode", "0") == "1" else "🟢 O'CHIQ"
    fsub = "🟢 YOQILGAN" if get_setting("force_sub_enabled", "1") == "1" else "🔴 O'CHIQ"
    bot.send_message(
        chat_id,
        f"🏛 <b>BOSHQARUV MARKAZI</b>\n\n👮 Rol: <b>{role_label}</b>\n🚧 Texnik rejim: <b>{maint}</b>\n📢 Majburiy obuna: <b>{fsub}</b>\n\n👥 Foydalanuvchilar: <b>{u_total}</b> (PRO: <b>{u_pro}</b>)\n🎬 Kinolar: <b>{m_total}</b>\n⏳ Kutilayotgan cheklar: <b>{p_wait}</b>\n📥 Kino so'rovlari: <b>{req_wait}</b>\n💬 Murojaatlar: <b>{sup_wait}</b>\n📅 Bugungi tushum: <b>{fmt_sum(int(rev_day))}</b>\n💰 Umumiy tushum: <b>{fmt_sum(int(rev_tot))}</b>",
    )


def show_movie_management_menu(chat_id: int) -> None:
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ Kino qo'shish (7 bosqich)", callback_data="adm_mv_add"),
        types.InlineKeyboardButton("📦 Ko'p kino qo'shish", callback_data="adm_mv_bulk"),
    )
    kb.add(
        types.InlineKeyboardButton("✏️ Kino tahrirlash", callback_data="adm_mv_edit"),
        types.InlineKeyboardButton("🗑 Kino o'chirish", callback_data="adm_mv_del"),
    )
    kb.add(
        types.InlineKeyboardButton("📋 Kino nusxalash", callback_data="adm_mv_copy"),
        types.InlineKeyboardButton("👁 Faollik / Yashirish", callback_data="adm_mv_toggle"),
    )
    kb.add(types.InlineKeyboardButton("⭐ Tavsiya holati", callback_data="adm_mv_rec"))
    bot.send_message(chat_id, "🎬 <b>KINO BOSHQARUVI</b>\n\nAmalni tanlang:", reply_markup=kb)


def show_filtered_movies_admin(chat_id: int, is_pro_filter: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT * FROM movies WHERE is_pro = ? ORDER BY created_at DESC LIMIT 25", (is_pro_filter,)).fetchall()
        finally:
            conn.close()
    label = "💎 PRO KINOLAR" if is_pro_filter == 1 else "🆓 ODDIY KINOLAR"
    if not rows:
        bot.send_message(chat_id, f"{label}\n\n<i>Ro'yxat bo'sh.</i>")
        return
    lines = [f"<b>{label}:</b>\n"]
    for r in rows:
        st = "🟢" if r["is_active"] == 1 else "🙈"
        lines.append(f"{st} <code>{r['code']}</code> | <b>{esc_html(r['title'])}</b> ({r['year']}) | 👁 {r['views']}")
    bot.send_message(chat_id, "\n".join(lines))


def show_categories_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            cats = conn.execute("SELECT * FROM categories ORDER BY id ASC").fetchall()
        finally:
            conn.close()
    lines = ["🗂 <b>KATEGORIYALAR</b>\n"] + [f"• <b>{esc_html(c['name'])}</b>" for c in cats]
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ Janr qo'shish", callback_data="adm_cat_add"),
        types.InlineKeyboardButton("🗑 Janr o'chirish", callback_data="adm_cat_del"),
    )
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_users_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            users = conn.execute("SELECT * FROM users ORDER BY last_seen DESC LIMIT 15").fetchall()
        finally:
            conn.close()
    lines = ["👥 <b>FOYDALANUVCHILAR (oxirgi 15 ta):</b>\n"]
    for u in users:
        blk = "🚫" if u["is_blocked"] == 1 else "✅"
        lines.append(f"{blk} <code>{u['user_id']}</code> | {fmt_uname(u['username'])} | {esc_html(u['first_name'] or '')}")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("🔎 Qidirish (@user/ID)", callback_data="adm_usr_find"),
        types.InlineKeyboardButton("🚫 Bloklash (@user/ID)", callback_data="adm_usr_block"),
    )
    kb.add(
        types.InlineKeyboardButton("✅ Blokdan chiqarish", callback_data="adm_usr_unblock"),
        types.InlineKeyboardButton("✉️ Shaxsiy xabar", callback_data="adm_usr_dm"),
    )
    kb.add(
        types.InlineKeyboardButton("📜 Faoliyat tarixi", callback_data="adm_usr_hist"),
        types.InlineKeyboardButton("💎 PRO kun qo'shish", callback_data="adm_usr_pro"),
    )
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_broadcast_admin_menu(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            camps = conn.execute("SELECT * FROM broadcast_campaigns ORDER BY created_at DESC LIMIT 8").fetchall()
        finally:
            conn.close()
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("➕ Yangi reklama kampaniyasi", callback_data="adm_ad_new"))
    for c in camps:
        kb.add(types.InlineKeyboardButton(f"📣 {c['campaign_id']} [{c['status']}] ({c['sent_count']}/{c['total_targets']})", callback_data=f"ad_stat:{c['campaign_id']}"))
    bot.send_message(chat_id, "📣 <b>REKLAMA VA OMMAVIY XABAR</b>", reply_markup=kb)


def show_force_sub_admin(chat_id: int) -> None:
    enabled = get_setting("force_sub_enabled", "1") == "1"
    with DB_LOCK:
        conn = get_db()
        try:
            chs = conn.execute("SELECT * FROM channels ORDER BY id ASC").fetchall()
        finally:
            conn.close()
    lines = [f"📢 <b>MAJBURIY OBUNA</b>\nHolat: <b>{'🟢 YOQIQ' if enabled else '🔴 OCHIQ'}</b>\n"]
    for ch in chs:
        st = "🟢 Faol" if ch["is_active"] == 1 else "⏸ O'chiq"
        lines.append(f"• #{ch['id']} | <b>{esc_html(ch['title'])}</b> (<code>{ch['chat_id']}</code>) — {st}\n  🔗 {ch['invite_link']}")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ Kanal (@username)", callback_data="adm_ch_add"),
        types.InlineKeyboardButton("🗑 Kanal o'chirish", callback_data="adm_ch_del"),
    )
    kb.add(
        types.InlineKeyboardButton("⏸ Yoqish/O'chirish", callback_data="adm_ch_toggle"),
        types.InlineKeyboardButton("🔗 Havola o'zgartirish", callback_data="adm_ch_link"),
    )
    kb.add(types.InlineKeyboardButton("🔴 O'chirish" if enabled else "🟢 Yoqish", callback_data="adm_ch_global"))
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_tariffs_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            tariffs = conn.execute("SELECT * FROM tariffs ORDER BY days ASC").fetchall()
        finally:
            conn.close()
    lines = ["💳 <b>PRO TARIFLAR</b>\n"]
    for t in tariffs:
        st = "🟢" if t["is_active"] == 1 else "⏸"
        lines.append(f"{st} <code>{t['code']}</code> — <b>{esc_html(t['title'])}</b> ({t['days']} kun) — <b>{fmt_sum(int(t['price']))}</b>")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ Tarif qo'shish", callback_data="adm_tr_add"),
        types.InlineKeyboardButton("💰 Narx o'zgartirish", callback_data="adm_tr_price"),
    )
    kb.add(
        types.InlineKeyboardButton("⏸ Yoqish/O'chirish", callback_data="adm_tr_toggle"),
        types.InlineKeyboardButton("🗑 Tarif o'chirish", callback_data="adm_tr_del"),
    )
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_pending_checks_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT * FROM payments WHERE status = ? ORDER BY created_at ASC LIMIT 10", (PAYMENT_PENDING,)).fetchall()
        finally:
            conn.close()
    if not rows:
        bot.send_message(chat_id, "✅ Kutilayotgan cheklar yo'q.")
        return
    for p in rows:
        cap = build_payment_card_text(p)
        kb = build_payment_review_kb(p["payment_id"])
        try:
            if p["proof_type"] == "photo":
                bot.send_photo(chat_id, p["proof_file_id"], caption=cap, reply_markup=kb)
            else:
                bot.send_document(chat_id, p["proof_file_id"], caption=cap, reply_markup=kb)
        except Exception:
            bot.send_message(chat_id, cap, reply_markup=kb)


def show_all_checks_history_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT * FROM payments ORDER BY created_at DESC LIMIT 20").fetchall()
            tot = conn.execute("SELECT COALESCE(SUM(amount), 0) AS s FROM payments WHERE status = ? AND pro_activated = 1", (PAYMENT_APPROVED,)).fetchone()["s"]
        finally:
            conn.close()
    lines = [f"🧾 <b>CHEKLAR VA TO'LOVLAR TARIXI</b>", f"💰 Umumiy tushum: <b>{fmt_sum(int(tot))}</b>\n"]
    for r in rows:
        ico = {PAYMENT_PENDING: "⏳", PAYMENT_APPROVED: "✅", PAYMENT_REJECTED: "❌"}.get(r["status"], "•")
        lines.append(f"{ico} <code>{r['payment_id']}</code> | {fmt_uname(r['username'])} | <b>{esc_html(r['tariff_title'])}</b> | <b>{fmt_sum(int(r['amount']))}</b> | <b>{r['status']}</b>")
    bot.send_message(chat_id, "\n".join(lines))


def show_full_statistics_admin(chat_id: int) -> None:
    now = now_dt()
    now_s = now.strftime("%Y-%m-%d %H:%M:%S")
    day_prefix = now.strftime("%Y-%m-%d")
    week_ago = (now - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    month_ago = (now - timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
    with DB_LOCK:
        conn = get_db()
        try:
            u_tot = conn.execute("SELECT COUNT(*) AS c FROM users").fetchone()["c"]
            u_day = conn.execute("SELECT COUNT(*) AS c FROM users WHERE joined_at LIKE ?", (f"{day_prefix}%",)).fetchone()["c"]
            u_week = conn.execute("SELECT COUNT(*) AS c FROM users WHERE joined_at >= ?", (week_ago,)).fetchone()["c"]
            u_month = conn.execute("SELECT COUNT(*) AS c FROM users WHERE joined_at >= ?", (month_ago,)).fetchone()["c"]
            u_pro = conn.execute("SELECT COUNT(*) AS c FROM users WHERE pro_until IS NOT NULL AND pro_until > ?", (now_s,)).fetchone()["c"]
            m_tot = conn.execute("SELECT COUNT(*) AS c FROM movies").fetchone()["c"]
            m_views = conn.execute("SELECT COALESCE(SUM(views), 0) AS s FROM movies").fetchone()["s"]
            top10 = conn.execute("SELECT code, title, views FROM movies ORDER BY views DESC LIMIT 10").fetchall()
            rev_day = conn.execute("SELECT COALESCE(SUM(amount), 0) AS s FROM payments WHERE status = ? AND pro_activated = 1 AND reviewed_at LIKE ?", (PAYMENT_APPROVED, f"{day_prefix}%")).fetchone()["s"]
            rev_tot = conn.execute("SELECT COALESCE(SUM(amount), 0) AS s FROM payments WHERE status = ? AND pro_activated = 1", (PAYMENT_APPROVED,)).fetchone()["s"]
        finally:
            conn.close()
    lines = [
        "📊 <b>STATISTIKA</b>\n",
        f"👥 Jami foydalanuvchilar: <b>{u_tot}</b>",
        f"🆕 Bugungi yangi: <b>+{u_day}</b>",
        f"📈 Haftalik o'sish: <b>+{u_week}</b>",
        f"📆 Oylik o'sish: <b>+{u_month}</b>",
        f"💎 Faol PRO: <b>{u_pro}</b>",
        f"🎬 Jami kinolar: <b>{m_tot}</b>",
        f"👁 Jami ko'rishlar: <b>{m_views}</b>",
        f"📅 Bugungi daromad: <b>{fmt_sum(int(rev_day))}</b>",
        f"💰 Umumiy daromad: <b>{fmt_sum(int(rev_tot))}</b>\n",
        "🏆 <b>TOP-10 kino:</b>",
    ]
    for i, m in enumerate(top10, start=1):
        lines.append(f"{i}. <code>{m['code']}</code> — <b>{esc_html(m['title'])}</b> (👁 {m['views']})")
    bot.send_message(chat_id, "\n".join(lines))


def show_staff_management_admin(chat_id: int, role_filter: str) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            rows = conn.execute("SELECT * FROM staff_roles ORDER BY created_at ASC").fetchall()
        finally:
            conn.close()
    title = "👮 <b>ADMINLAR BOSHQARUVI</b>" if role_filter == ROLE_ADMIN else "🛡 <b>MODERATORLAR BOSHQARUVI</b>"
    lines = [title, ""]
    for r in rows:
        if is_owner(int(r["user_id"])):
            continue
        if role_filter == ROLE_MODERATOR and r["role"] != ROLE_MODERATOR:
            continue
        if role_filter == ROLE_ADMIN and r["role"] == ROLE_MODERATOR:
            continue
        lines.append(f"• {fmt_uname(r['username'])} (<code>{r['user_id']}</code>) — <b>{r['role']}</b>")
    if len(lines) == 2:
        lines.append("<i>Hozircha ro'yxat bo'sh.</i>")
    kb = types.InlineKeyboardMarkup(row_width=2)
    kb.add(
        types.InlineKeyboardButton("➕ Qo'shish (@username)", callback_data=f"adm_stf_add:{role_filter}"),
        types.InlineKeyboardButton("🗑 O'chirish (@username)", callback_data="adm_stf_del"),
    )
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_movie_requests_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            reqs = conn.execute("SELECT * FROM movie_requests WHERE status = 'Kutilmoqda' ORDER BY created_at ASC LIMIT 10").fetchall()
        finally:
            conn.close()
    if not reqs:
        bot.send_message(chat_id, "📥 Kutilayotgan kino so'rovlari yo'q.")
        return
    for rq in reqs:
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(
            types.InlineKeyboardButton("✅ Tasdiqlash", callback_data=f"req_ok:{rq['id']}"),
            types.InlineKeyboardButton("❌ Rad etish", callback_data=f"req_no:{rq['id']}"),
        )
        bot.send_message(chat_id, f"📥 <b>So'rov #{rq['id']}</b> | {fmt_uname(rq['username'])}\n🎬 <b>{esc_html(rq['movie_query'])}</b>", reply_markup=kb)


def show_support_tickets_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            tickets = conn.execute("SELECT * FROM support_tickets WHERE status = 'Yangi' ORDER BY created_at ASC LIMIT 10").fetchall()
        finally:
            conn.close()
    if not tickets:
        bot.send_message(chat_id, "💬 Yangi murojaatlar yo'q.")
        return
    for tk in tickets:
        kb = types.InlineKeyboardMarkup()
        kb.add(types.InlineKeyboardButton("✍️ Javob berish", callback_data=f"sup_rep:{tk['id']}"))
        bot.send_message(chat_id, f"💬 <b>Murojaat #{tk['id']}</b> | {fmt_uname(tk['username'])}\n📝 {esc_html(tk['message_text'])}", reply_markup=kb)


def show_bot_settings_admin(chat_id: int, actor_id: int) -> None:
    c_num = get_setting("card_number", DEFAULT_CARD_NUMBER)
    c_hold = get_setting("card_holder", DEFAULT_CARD_HOLDER)
    st_ch = get_setting("storage_channel_id", "") or "Belgilanmagan"
    pa_u = get_setting("pa_username", "") or "Kiritilmagan"
    pa_last = get_setting("pa_last_renew", "") or "Hali uzaytirilmagan"

    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(
        types.InlineKeyboardButton("💳 Karta raqami va egasi", callback_data="adm_set_card"),
        types.InlineKeyboardButton("📦 Kino saqlash kanali (@username)", callback_data="adm_set_storage"),
        types.InlineKeyboardButton("🐍 PythonAnywhere login/parol (Auto-renew)", callback_data="adm_set_pa"),
        types.InlineKeyboardButton("🔄 PA muddatini hozir uzaytirish", callback_data="adm_renew_pa_now"),
        types.InlineKeyboardButton("🩺 Texnik holat", callback_data="adm_sys_health"),
    )
    if is_owner(actor_id):
        kb.add(types.InlineKeyboardButton("🤖 Bot tokenini o'zgartirish (Faqat siz uchun)", callback_data="adm_set_token"))

    bot.send_message(
        chat_id,
        f"⚙️ <b>SOZLAMALAR</b>\n\n🏦 Karta: <code>{esc_html(c_num)}</code> (<b>{esc_html(c_hold)}</b>)\n📦 Kino kanali: <code>{esc_html(st_ch)}</code>\n🐍 PA login: <code>{esc_html(pa_u)}</code> | Oxirgi uzaytirish: <code>{esc_html(pa_last)}</code>",
        reply_markup=kb,
    )


def show_backup_admin(chat_id: int) -> None:
    files = sorted([f for f in os.listdir(BACKUP_DIR) if f.endswith(".db")], reverse=True)[:10]
    last_auto = get_setting("last_auto_backup", "Hali yaratilmagan")
    lines = ["💾 <b>BACKUP VA TIKLASH</b>", f"🕒 Oxirgi avto-backup: <code>{esc_html(last_auto)}</code>\n"]
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(types.InlineKeyboardButton("➕ Hozir Backup yaratish", callback_data="adm_bkp_now"))
    for f in files:
        lines.append(f"• <code>{esc_html(f)}</code>")
        kb.add(types.InlineKeyboardButton(f"♻️ Tiklash: {f}", callback_data=f"adm_bkp_rst:{f}"))
    bot.send_message(chat_id, "\n".join(lines), reply_markup=kb)


def show_audit_logs_admin(chat_id: int) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            logs = conn.execute("SELECT * FROM audit_logs ORDER BY id DESC LIMIT 20").fetchall()
        finally:
            conn.close()
    if not logs:
        bot.send_message(chat_id, "📜 Loglar bo'sh.")
        return
    lines = ["📜 <b>AUDIT LOGLAR (oxirgi 20 ta)</b>\n"]
    for lg in logs:
        actor_txt = "System" if int(lg["actor_id"]) == 0 else f"<code>{lg['actor_id']}</code>"
        lines.append(f"• <code>{lg['created_at']}</code> | {actor_txt} | <b>{lg['category']}.{lg['action']}</b> [{esc_html(lg['target_id'])}] {esc_html(lg['details'][:70])}")
    bot.send_message(chat_id, "\n".join(lines))


def show_maintenance_admin(chat_id: int) -> None:
    is_on = get_setting("maintenance_mode", "0") == "1"
    msg = get_setting("maintenance_message", "")
    kb = types.InlineKeyboardMarkup(row_width=1)
    kb.add(
        types.InlineKeyboardButton("🟢 Texnik rejimni O'CHIRISH" if is_on else "🔴 Texnik rejimni YOQISH", callback_data="adm_maint_toggle"),
        types.InlineKeyboardButton("✏️ Texnik xabar matni", callback_data="adm_maint_msg"),
    )
    bot.send_message(chat_id, f"🚧 <b>TEXNIK XIZMAT REJIMI</b>\n\nHolat: <b>{'🔴 YOQIQ' if is_on else '🟢 OCHIQ'}</b>\nXabar: <i>{esc_html(msg)}</i>", reply_markup=kb)


# ==============================================================================
# 9. CALLBACK VA XABAR HANDLERLARI
# ==============================================================================

def _finalize_ad_campaign_draft(admin_id: int, st: dict[str, Any], buttons_json: Optional[str]) -> str:
    cid = gen_uid("AD")
    total = _count_campaign_targets(st["audience"])
    with DB_LOCK:
        conn = get_db()
        try:
            conn.execute(
                "INSERT INTO broadcast_campaigns (campaign_id, created_by, audience, content_type, text_content, media_file_id, buttons_json, source_chat_id, source_message_id, status, total_targets, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (cid, admin_id, st["audience"], st["content_type"], st.get("text_content"), st.get("media_file_id"), buttons_json, st.get("source_chat_id"), st.get("source_message_id"), CAMP_DRAFT, total, now_str()),
            )
            conn.commit()
        finally:
            conn.close()
    write_audit(admin_id, "ads", "CREATE_CAMPAIGN", cid, f"aud={st['audience']}")
    return cid


def _send_campaign_card(chat_id: int, campaign_id: str) -> None:
    with DB_LOCK:
        conn = get_db()
        try:
            camp = conn.execute("SELECT * FROM broadcast_campaigns WHERE campaign_id = ?", (campaign_id,)).fetchone()
        finally:
            conn.close()
    if not camp:
        bot.send_message(chat_id, "❌ Kampaniya topilmadi.")
        return
    bot.send_message(chat_id, format_campaign_status_text(camp), reply_markup=build_campaign_control_kb(camp))


@bot.callback_query_handler(func=lambda c: True)
def global_callback_handler(call: types.CallbackQuery) -> None:
    user = call.from_user
    upsert_user(user)
    data = call.data or ""
    chat_id = call.message.chat.id if call.message else user.id

    if data == "user_check_sub":
        missing = get_missing_channels(user.id)
        if missing:
            bot.answer_callback_query(call.id, "❌ Hali barcha kanallarga obuna bo'lmadingiz!", show_alert=True)
            return
        bot.answer_callback_query(call.id, "✅ Obuna tasdiqlandi!")
        try:
            bot.delete_message(chat_id, call.message.message_id)
        except Exception:
            pass
        bot.send_message(chat_id, "✅ Obuna tasdiqlandi!", reply_markup=user_main_kb(user.id))
        return

    if data == "user_open_pro":
        bot.answer_callback_query(call.id)
        show_pro_tariffs_user(chat_id, user.id)
        return

    if data.startswith("u_tariff:"):
        t_code = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                t = conn.execute("SELECT * FROM tariffs WHERE code = ? AND is_active = 1", (t_code,)).fetchone()
            finally:
                conn.close()
        if not t:
            bot.answer_callback_query(call.id, "Tarif topilmadi.", show_alert=True)
            return
        c_num = get_setting("card_number", DEFAULT_CARD_NUMBER)
        c_hold = get_setting("card_holder", DEFAULT_CARD_HOLDER)
        save_state("user", user.id, {"step": "awaiting_payment_proof", "tariff_code": t_code})
        bot.answer_callback_query(call.id)
        bot.send_message(
            chat_id,
            f"💳 <b>TO'LOV MA'LUMOTLARI</b>\n\n💎 Tarif: <b>{esc_html(t['title'])}</b> ({t['days']} kun)\n💰 Summa: <b>{fmt_sum(int(t['price']))}</b>\n\n🏦 Karta: <code>{esc_html(c_num)}</code>\n👤 Egasi: <b>{esc_html(c_hold)}</b>\n\n📤 To'lov chekini (rasm yoki fayl) shu yerga yuboring.",
        )
        return

    if data.startswith("mv_save:"):
        m_code = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("INSERT OR IGNORE INTO saved_movies (user_id, movie_code, saved_at) VALUES (?, ?, ?)", (user.id, m_code, now_str()))
                conn.commit()
            finally:
                conn.close()
        bot.answer_callback_query(call.id, "⭐ Sevimlilarga saqlandi!")
        return

    if data.startswith("u_genre:"):
        g_name = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 AND genre = ? ORDER BY created_at DESC LIMIT 20", (g_name,)).fetchall()
            finally:
                conn.close()
        bot.answer_callback_query(call.id)
        show_movie_list_compact(chat_id, f"🎭 <b>{esc_html(g_name)}</b> kinolari:", rows)
        return

    if not is_staff(user.id):
        bot.answer_callback_query(call.id, "⛔ Ruxsat yo'q!", show_alert=True)
        return

    if data.startswith("pay_ok:"):
        pid = data.split(":", 1)[1]
        ok, msg, new_dt = approve_payment_atomic(pid, user.id)
        bot.answer_callback_query(call.id, ("✅ " if ok else "⚠️ ") + msg, show_alert=True)
        with DB_LOCK:
            conn = get_db()
            try:
                pay = conn.execute("SELECT * FROM payments WHERE payment_id = ?", (pid,)).fetchone()
            finally:
                conn.close()
        if pay and call.message:
            try:
                bot.edit_message_caption(chat_id=chat_id, message_id=call.message.message_id, caption=build_payment_card_text(pay), reply_markup=None)
            except Exception:
                pass
        if ok and pay and new_dt:
            try:
                bot.send_message(pay["user_id"], f"🎉 <b>To'lovingiz tasdiqlandi!</b>\n🆔 <code>{pid}</code>\n📅 PRO gacha: <code>{new_dt.strftime('%Y-%m-%d %H:%M')}</code>")
            except Exception:
                pass
        return

    if data.startswith("pay_no:"):
        if not has_permission(user.id, "payments"):
            bot.answer_callback_query(call.id, "⛔ Ruxsat yo'q.", show_alert=True)
            return
        pid = data.split(":", 1)[1]
        save_state("admin", user.id, {"step": "reject_payment_reason", "payment_id": pid, "src_chat": chat_id, "src_msg": call.message.message_id if call.message else None})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, f"❌ <code>{pid}</code> to'lovini rad etish sababini yozing:")
        return

    if data == "adm_ad_new":
        if not has_permission(user.id, "ads"):
            bot.answer_callback_query(call.id, "⛔ Reklama huquqi yo'q.", show_alert=True)
            return
        kb = types.InlineKeyboardMarkup(row_width=1)
        kb.add(
            types.InlineKeyboardButton("👥 Barcha foydalanuvchilar", callback_data="ad_aud:all"),
            types.InlineKeyboardButton("💎 Faqat PRO", callback_data="ad_aud:pro"),
            types.InlineKeyboardButton("🆓 Faqat oddiy", callback_data="ad_aud:free"),
        )
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "📣 Auditoriyani tanlang:", reply_markup=kb)
        return

    if data.startswith("ad_aud:"):
        save_state("admin", user.id, {"step": "ad_await_content", "audience": data.split(":", 1)[1]})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "📤 Reklama xabarini (matn, rasm, video yoki forward) yuboring:")
        return

    if data.startswith("ad_btn:"):
        choice = data.split(":", 1)[1]
        st = get_state("admin", user.id)
        if not st or st.get("step") != "ad_ask_buttons":
            bot.answer_callback_query(call.id, "Holat eskirgan.", show_alert=True)
            return
        if choice == "yes":
            st["step"] = "ad_await_buttons"
            save_state("admin", user.id, st)
            bot.answer_callback_query(call.id)
            bot.send_message(chat_id, "🔗 Tugmalar:\n<code>Tugma matni | https://t.me/link</code>")
            return
        cid = _finalize_ad_campaign_draft(user.id, st, None)
        save_state("admin", user.id, None)
        bot.answer_callback_query(call.id)
        _send_campaign_card(chat_id, cid)
        return

    if data.startswith("ad_prev:"):
        cid = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                camp = conn.execute("SELECT * FROM broadcast_campaigns WHERE campaign_id = ?", (cid,)).fetchone()
            finally:
                conn.close()
        if camp:
            bot.answer_callback_query(call.id, "👁 Preview")
            _send_single_ad_message(camp, chat_id)
        return

    if data.startswith("ad_start:"):
        cid = data.split(":", 1)[1]
        ok, msg = start_or_resume_campaign(cid, user.id)
        bot.answer_callback_query(call.id, msg, show_alert=not ok)
        _send_campaign_card(chat_id, cid)
        return

    if data.startswith("ad_pause:"):
        cid = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("UPDATE broadcast_campaigns SET status = ? WHERE campaign_id = ? AND status = ?", (CAMP_PAUSED, cid, CAMP_RUNNING))
                conn.commit()
            finally:
                conn.close()
        bot.answer_callback_query(call.id, "⏸ Pauza")
        _send_campaign_card(chat_id, cid)
        return

    if data.startswith("ad_cancel:"):
        cid = data.split(":", 1)[1]
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("UPDATE broadcast_campaigns SET status = ?, finished_at = ? WHERE campaign_id = ?", (CAMP_CANCELLED, now_str(), cid))
                conn.commit()
            finally:
                conn.close()
        bot.answer_callback_query(call.id, "🛑 Bekor qilindi")
        _send_campaign_card(chat_id, cid)
        return

    if data.startswith("ad_stat:"):
        bot.answer_callback_query(call.id)
        _send_campaign_card(chat_id, data.split(":", 1)[1])
        return

    if data == "adm_mv_add":
        if not has_permission(user.id, "movies"):
            bot.answer_callback_query(call.id, "⛔ Ruxsat yo'q.", show_alert=True)
            return
        save_state("admin", user.id, {"step": "mv_add_title"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🎬 1/7-qadam: Kino <b>nomini</b> kiriting:")
        return

    if data == "adm_mv_bulk":
        save_state("admin", user.id, {"step": "mv_bulk_mode", "count": 0})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "📦 Videolarni izoh bilan yuboring: <code>Nomi | Janr | Davlat | Yil | Sifat | PRO(0/1)</code>\nTugatish: <code>/done</code>")
        return

    if data in ("adm_mv_edit", "adm_mv_del", "adm_mv_copy", "adm_mv_toggle", "adm_mv_rec"):
        save_state("admin", user.id, {"step": data})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🔢 Kino <b>kodini</b> kiriting:")
        return

    if data in ("adm_cat_add", "adm_cat_del"):
        save_state("admin", user.id, {"step": data})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🗂 Janr nomini kiriting:")
        return

    if data in ("adm_usr_find", "adm_usr_block", "adm_usr_unblock", "adm_usr_dm", "adm_usr_hist", "adm_usr_pro"):
        save_state("admin", user.id, {"step": data})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "👤 Foydalanuvchi <b>@username</b> (yoki ID) ni kiriting:")
        return

    if data in ("adm_ch_add", "adm_ch_del", "adm_ch_toggle", "adm_ch_link"):
        save_state("admin", user.id, {"step": data})
        bot.answer_callback_query(call.id)
        prompts = {
            "adm_ch_add": "📢 Kanal: <code>@kanal_username | Nomi | https://t.me/kanal</code>",
            "adm_ch_del": "🗑 Kanal #id yoki @username kiriting:",
            "adm_ch_toggle": "⏸ Kanal #id yoki @username kiriting:",
            "adm_ch_link": "🔗 <code>@kanal_username | https://t.me/yangi_link</code>",
        }
        bot.send_message(chat_id, prompts[data])
        return

    if data == "adm_ch_global":
        cur_v = get_setting("force_sub_enabled", "1")
        set_setting("force_sub_enabled", "0" if cur_v == "1" else "1", user.id)
        bot.answer_callback_query(call.id, "Yangilandi")
        show_force_sub_admin(chat_id)
        return

    if data in ("adm_tr_add", "adm_tr_price", "adm_tr_toggle", "adm_tr_del"):
        save_state("admin", user.id, {"step": data})
        bot.answer_callback_query(call.id)
        prompts = {
            "adm_tr_add": "➕ <code>kod | Nomi | kun | narx</code>",
            "adm_tr_price": "💰 <code>tarif_kodi | yangi_narx</code>",
            "adm_tr_toggle": "⏸ Tarif kodini kiriting:",
            "adm_tr_del": "🗑 Tarif kodini kiriting:",
        }
        bot.send_message(chat_id, prompts[data])
        return

    if data.startswith("adm_stf_add:"):
        if not has_permission(user.id, "system"):
            bot.answer_callback_query(call.id, "⛔ Faqat Superadmin.", show_alert=True)
            return
        r_type = data.split(":", 1)[1]
        save_state("admin", user.id, {"step": "stf_add_input", "role": r_type})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, f"👮 Yangi <b>{r_type}</b> uchun <b>@username</b> yuboring (ixtiyoriy: <code>@user | movies,payments,ads,users,channels</code>):")
        return

    if data == "adm_stf_del":
        if not has_permission(user.id, "system"):
            bot.answer_callback_query(call.id, "⛔ Faqat Superadmin.", show_alert=True)
            return
        save_state("admin", user.id, {"step": "stf_del_input"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🗑 O'chiriladigan admin/moderatorning <b>@username</b> (yoki ID) ni kiriting:")
        return

    if data.startswith("req_ok:") or data.startswith("req_no:"):
        act, req_id_s = data.split(":", 1)
        req_id = int(req_id_s)
        new_st = "Tasdiqlandi" if act == "req_ok" else "Rad etildi"
        with DB_LOCK:
            conn = get_db()
            try:
                rq = conn.execute("SELECT * FROM movie_requests WHERE id = ?", (req_id,)).fetchone()
                if rq:
                    conn.execute("UPDATE movie_requests SET status = ?, resolved_at = ?, resolved_by = ? WHERE id = ?", (new_st, now_str(), user.id, req_id))
                    conn.commit()
            finally:
                conn.close()
        bot.answer_callback_query(call.id, f"So'rov: {new_st}")
        if rq:
            try:
                bot.send_message(rq["user_id"], f"📥 Kino so'rovingiz (#{req_id}) bo'yicha javob: <b>{new_st}</b>")
            except Exception:
                pass
        return

    if data.startswith("sup_rep:"):
        save_state("admin", user.id, {"step": "sup_reply_text", "ticket_id": int(data.split(":", 1)[1])})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "✍️ Javob matnini yozing:")
        return

    if data == "adm_set_card":
        save_state("admin", user.id, {"step": "set_card_input"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "💳 <code>8600 ... | ISM FAMILIYA</code>")
        return

    if data == "adm_set_storage":
        save_state("admin", user.id, {"step": "set_storage_input"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "📦 Kino kanal <b>@username</b> (yoki ID) ni kiriting:")
        return

    if data == "adm_set_pa":
        if not is_owner(user.id):
            bot.answer_callback_query(call.id, "⛔ Faqat siz uchun.", show_alert=True)
            return
        save_state("admin", user.id, {"step": "set_pa_creds"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🐍 PythonAnywhere login va parolini yuboring:\n<code>pa_username | pa_password</code>")
        return

    if data == "adm_renew_pa_now":
        if not is_owner(user.id):
            bot.answer_callback_query(call.id, "⛔ Faqat siz uchun.", show_alert=True)
            return
        bot.answer_callback_query(call.id, "⏳ Selenium ishga tushmoqda...")
        ok_rn, msg_rn = renew_pythonanywhere_webapp_selenium()
        bot.send_message(chat_id, ("✅ " if ok_rn else "⚠️ ") + esc_html(msg_rn))
        return

    if data == "adm_set_token":
        if not is_owner(user.id):
            bot.answer_callback_query(call.id, "⛔ Bot tokenini faqat siz almashtira olasiz!", show_alert=True)
            return
        save_state("admin", user.id, {"step": "set_bot_token"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "🤖 Yangi <b>Bot Token</b> ni yuboring (bekor qilish: <code>/cancel</code>):")
        return

    if data == "adm_sys_health":
        db_kb = os.path.getsize(DB_FILE) / 1024 if os.path.exists(DB_FILE) else 0
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, f"🩺 <b>HOLAT</b>\n✅ Rejim: Vercel Webhook\n🗄 DB: <b>{db_kb:.1f} KB</b>\n🧵 Threads: <b>{threading.active_count()}</b>")
        return

    if data == "adm_bkp_now":
        ok, res = create_database_backup("manual", user.id)
        bot.answer_callback_query(call.id, "✅ Yaratildi" if ok else "⚠️ Xato", show_alert=True)
        show_backup_admin(chat_id)
        return

    if data.startswith("adm_bkp_rst:"):
        ok, msg = restore_database_backup(data.split(":", 1)[1], user.id)
        bot.answer_callback_query(call.id, "✅ Tiklandi" if ok else "⚠️ Xato", show_alert=True)
        bot.send_message(chat_id, msg)
        return

    if data == "adm_maint_toggle":
        cur_m = get_setting("maintenance_mode", "0")
        set_setting("maintenance_mode", "0" if cur_m == "1" else "1", user.id)
        bot.answer_callback_query(call.id, "Yangilandi")
        show_maintenance_admin(chat_id)
        return

    if data == "adm_maint_msg":
        save_state("admin", user.id, {"step": "set_maint_msg"})
        bot.answer_callback_query(call.id)
        bot.send_message(chat_id, "✏️ Texnik xabar matnini kiriting:")
        return


@bot.message_handler(commands=["start", "admin", "cancel", "done"])
def command_handlers(message: types.Message) -> None:
    user = message.from_user
    if not user:
        return
    upsert_user(user)
    cmd = (message.text or "").split()[0].lower()

    if cmd == "/cancel":
        save_state("user", user.id, None)
        save_state("admin", user.id, None)
        bot.send_message(message.chat.id, "❌ Jarayon bekor qilindi.", reply_markup=user_main_kb(user.id))
        return

    if cmd == "/done":
        st = get_state("admin", user.id)
        if st and st.get("step") == "mv_bulk_mode":
            cnt = st.get("count", 0)
            save_state("admin", user.id, None)
            bot.send_message(message.chat.id, f"✅ Ko'p kino qo'shish tugadi. Qo'shildi: <b>{cnt}</b> ta.")
            return

    if cmd == "/admin" and is_staff(user.id):
        save_state("admin", user.id, None)
        bot.send_message(message.chat.id, "🛠 <b>ADMIN PANEL</b>", reply_markup=admin_main_kb())
        return

    blocked, b_reason = is_user_blocked(user.id)
    if blocked:
        bot.send_message(message.chat.id, f"🚫 Siz bloklangansiz.\nSabab: <i>{esc_html(b_reason)}</i>")
        return

    if get_setting("maintenance_mode", "0") == "1" and not is_staff(user.id):
        bot.send_message(message.chat.id, f"🚧 {esc_html(get_setting('maintenance_message', ''))}")
        return

    missing = get_missing_channels(user.id)
    if missing:
        send_force_sub_prompt(message.chat.id, missing)
        return

    log_user_activity(user.id, "START", "")
    bot.send_message(
        message.chat.id,
        f"👋 Assalomu alaykum, <b>{esc_html(user.first_name or 'Foydalanuvchi')}</b>!\n\nKino kodini yuboring yoki menyudan tanlang:",
        reply_markup=user_main_kb(user.id),
    )


@bot.message_handler(content_types=["photo", "document", "video"])
def media_message_handler(message: types.Message) -> None:
    user = message.from_user
    if not user:
        return
    upsert_user(user)

    adm_st = get_state("admin", user.id)
    if is_staff(user.id) and adm_st:
        step = adm_st.get("step")
        if step == "ad_await_content":
            if message.forward_from_chat or message.forward_from:
                adm_st.update({"step": "ad_ask_buttons", "content_type": "forward", "source_chat_id": message.chat.id, "source_message_id": message.message_id})
            elif message.content_type == "photo" and message.photo:
                adm_st.update({"step": "ad_ask_buttons", "content_type": "photo", "media_file_id": message.photo[-1].file_id, "text_content": message.caption or ""})
            elif message.content_type == "video" and message.video:
                adm_st.update({"step": "ad_ask_buttons", "content_type": "video", "media_file_id": message.video.file_id, "text_content": message.caption or ""})
            else:
                bot.reply_to(message, "⚠️ Qo'llab-quvvatlanmaydigan format.")
                return
            save_state("admin", user.id, adm_st)
            kb = types.InlineKeyboardMarkup(row_width=2)
            kb.add(types.InlineKeyboardButton("➕ Tugma qo'shish", callback_data="ad_btn:yes"), types.InlineKeyboardButton("➡️ Tugmasiz", callback_data="ad_btn:no"))
            bot.reply_to(message, "Inline tugma qo'shasizmi?", reply_markup=kb)
            return

        if step == "mv_add_poster" and message.content_type == "photo" and message.photo:
            adm_st["poster_file_id"] = message.photo[-1].file_id
            adm_st["step"] = "mv_add_video"
            save_state("admin", user.id, adm_st)
            bot.reply_to(message, "✅ Poster saqlandi. Endi 7/7-qadam: kino <b>video faylini</b> yuboring:")
            return

        if step == "mv_add_video" and message.content_type == "video" and message.video:
            code = generate_unique_movie_code()
            ts = now_str()
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute(
                        """
                        INSERT INTO movies (code, title, genre, country, year, quality, description, poster_file_id, file_id, is_pro, is_recommended, is_active, views, created_at, updated_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 1, 0, ?, ?)
                        """,
                        (code, adm_st["title"], adm_st["genre"], adm_st["country"], adm_st["year"], adm_st["quality"], adm_st["description"], adm_st.get("poster_file_id"), message.video.file_id, adm_st["is_pro"], ts, ts),
                    )
                    conn.commit()
                finally:
                    conn.close()
            write_audit(user.id, "movies", "ADD_MOVIE", code, adm_st["title"])
            save_state("admin", user.id, None)
            bot.reply_to(message, f"✅ Kino qo'shildi!\n🔢 Kod: <code>{code}</code>\n🎬 Nomi: <b>{esc_html(adm_st['title'])}</b>")
            return

        if step == "mv_bulk_mode" and message.content_type == "video" and message.video:
            parts = [p.strip() for p in (message.caption or "").split("|")]
            if len(parts) < 6:
                bot.reply_to(message, "⚠️ Izoh: <code>Nomi | Janr | Davlat | Yil | Sifat | PRO(0/1)</code>")
                return
            code = generate_unique_movie_code()
            ts = now_str()
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute(
                        "INSERT INTO movies (code, title, genre, country, year, quality, description, file_id, is_pro, is_active, views, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, '', ?, ?, 1, 0, ?, ?)",
                        (code, parts[0], parts[1], parts[2], int(parts[3]), parts[4], message.video.file_id, 1 if parts[5] == "1" else 0, ts, ts),
                    )
                    conn.commit()
                finally:
                    conn.close()
            adm_st["count"] = adm_st.get("count", 0) + 1
            save_state("admin", user.id, adm_st)
            bot.reply_to(message, f"✅ Qo'shildi: <code>{code}</code> — <b>{esc_html(parts[0])}</b>")
            return

    u_st = get_state("user", user.id)
    if u_st and u_st.get("step") == "awaiting_payment_proof":
        if message.content_type not in ("photo", "document"):
            bot.reply_to(message, "⚠️ Chekni rasm yoki fayl ko'rinishida yuboring.")
            return
        with DB_LOCK:
            conn = get_db()
            try:
                tariff = conn.execute("SELECT * FROM tariffs WHERE code = ?", (u_st["tariff_code"],)).fetchone()
            finally:
                conn.close()
        if not tariff:
            save_state("user", user.id, None)
            bot.reply_to(message, "⚠️ Tarif topilmadi.")
            return
        p_type = "photo" if message.content_type == "photo" else "document"
        p_fid = message.photo[-1].file_id if p_type == "photo" else message.document.file_id
        pid = create_payment_proof(user, tariff, p_type, p_fid, message.caption)
        save_state("user", user.id, None)
        bot.reply_to(message, f"✅ Chek qabul qilindi!\n🆔 <code>{pid}</code>\n⏳ Holat: <b>{PAYMENT_PENDING}</b>")
        dispatch_payment_to_admins(pid)
        return

    bot.reply_to(message, "ℹ️ Chek yuborish uchun avval <b>💎 PRO obuna</b> bo'limidan tarif tanlang.")


@bot.message_handler(content_types=["text"])
def text_message_handler(message: types.Message) -> None:
    user = message.from_user
    if not user:
        return
    upsert_user(user)
    text = (message.text or "").strip()
    chat_id = message.chat.id

    if text in ADMIN_MENU_BUTTONS or text in USER_MENU_BUTTONS:
        save_state("admin", user.id, None)
        save_state("user", user.id, None)

    if is_staff(user.id):
        if text == "🛠 Admin panel":
            bot.send_message(chat_id, "🛠 <b>ADMIN PANEL</b>", reply_markup=admin_main_kb())
            return
        if text == "🔙 Foydalanuvchi menyusi":
            bot.send_message(chat_id, "🏠 Foydalanuvchi menyusi", reply_markup=user_main_kb(user.id))
            return

    adm_st = get_state("admin", user.id)
    if is_staff(user.id) and adm_st and text not in ADMIN_MENU_BUTTONS and text not in USER_MENU_BUTTONS:
        if _process_admin_text_step(message, adm_st):
            return

    if is_staff(user.id) and _route_admin_menu(message):
        return

    blocked, b_reason = is_user_blocked(user.id)
    if blocked:
        bot.send_message(chat_id, f"🚫 Siz bloklangansiz.\nSabab: <i>{esc_html(b_reason)}</i>")
        return

    if get_setting("maintenance_mode", "0") == "1" and not is_staff(user.id):
        bot.send_message(chat_id, f"🚧 {esc_html(get_setting('maintenance_message', ''))}")
        return

    missing = get_missing_channels(user.id)
    if missing:
        send_force_sub_prompt(chat_id, missing)
        return

    u_st = get_state("user", user.id)
    if u_st and text not in USER_MENU_BUTTONS:
        step = u_st.get("step")
        if step == "await_movie_request":
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute("INSERT INTO movie_requests (user_id, username, movie_query, status, created_at) VALUES (?, ?, ?, 'Kutilmoqda', ?)", (user.id, user.username, text, now_str()))
                    conn.commit()
                finally:
                    conn.close()
            save_state("user", user.id, None)
            bot.reply_to(message, "✅ Kino so'rovingiz yuborildi!")
            return
        if step == "await_support_ticket":
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute("INSERT INTO support_tickets (user_id, username, message_text, status, created_at) VALUES (?, ?, ?, 'Yangi', ?)", (user.id, user.username, text, now_str()))
                    conn.commit()
                finally:
                    conn.close()
            save_state("user", user.id, None)
            bot.reply_to(message, "✅ Murojaatingiz yuborildi!")
            return

    if text == "💎 PRO obuna":
        show_pro_tariffs_user(chat_id, user.id)
        return
    if text == "👤 Profilim":
        show_user_profile(chat_id, user)
        return
    if text == "📜 To'lovlarim":
        show_user_payment_history(chat_id, user.id)
        return
    if text == "🎬 Kino qidirish":
        bot.send_message(chat_id, "🔎 Kino <b>kodini</b>, <b>nomini</b>, <code>yil:2024</code> yoki <code>davlat:AQSH</code> yuboring:")
        return
    if text == "🔥 TOP kinolar":
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 ORDER BY views DESC LIMIT 15").fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, "🔥 <b>TOP KINOLAR</b>", rows)
        return
    if text == "🆕 Yangi kinolar":
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 ORDER BY created_at DESC LIMIT 15").fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, "🆕 <b>YANGI KINOLAR</b>", rows)
        return
    if text == "🎯 Tavsiyalar":
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 AND is_recommended = 1 ORDER BY views DESC LIMIT 15").fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, "🎯 <b>TAVSIYALAR</b>", rows)
        return
    if text == "🎭 Janrlar":
        with DB_LOCK:
            conn = get_db()
            try:
                cats = conn.execute("SELECT name FROM categories WHERE is_active = 1 ORDER BY name ASC").fetchall()
            finally:
                conn.close()
        kb = types.InlineKeyboardMarkup(row_width=2)
        for c in cats:
            kb.add(types.InlineKeyboardButton(f"🎭 {c['name']}", callback_data=f"u_genre:{c['name']}"))
        bot.send_message(chat_id, "🎭 Janrni tanlang:", reply_markup=kb)
        return
    if text == "⭐ Sevimlilar":
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT m.* FROM saved_movies s JOIN movies m ON m.code = s.movie_code WHERE s.user_id = ? ORDER BY s.saved_at DESC LIMIT 20", (user.id,)).fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, "⭐ <b>SEVIMLILAR</b>", rows)
        return
    if text == "🕒 Ko'rish tarixi":
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT DISTINCT m.* FROM watch_history h JOIN movies m ON m.code = h.movie_code WHERE h.user_id = ? ORDER BY h.id DESC LIMIT 15", (user.id,)).fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, "🕒 <b>KO'RISH TARIXI</b>", rows)
        return
    if text == "📩 Kino so'rash":
        save_state("user", user.id, {"step": "await_movie_request"})
        bot.send_message(chat_id, "📩 Qaysi kinoni qo'shishni xohlaysiz? Nomini yozing:")
        return
    if text == "☎️ Murojaat / Yordam":
        save_state("user", user.id, {"step": "await_support_ticket"})
        bot.send_message(chat_id, "☎️ Murojaatingizni yozing (bekor qilish: <code>/cancel</code>):")
        return

    lower_t = text.lower()
    if lower_t.startswith("yil:") and text.split(":", 1)[1].strip().isdigit():
        y_val = int(text.split(":", 1)[1].strip())
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 AND year = ? LIMIT 15", (y_val,)).fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, f"📅 <b>{y_val}-yil kinolari:</b>", rows)
        return

    if lower_t.startswith("davlat:"):
        c_val = text.split(":", 1)[1].strip()
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute("SELECT * FROM movies WHERE is_active = 1 AND country LIKE ? LIMIT 15", (f"%{c_val}%",)).fetchall()
            finally:
                conn.close()
        show_movie_list_compact(chat_id, f"🌍 <b>{esc_html(c_val)} kinolari:</b>", rows)
        return

    with DB_LOCK:
        conn = get_db()
        try:
            exact = conn.execute("SELECT code FROM movies WHERE UPPER(code) = ?", (text.upper(),)).fetchone()
            by_name = [] if exact else conn.execute("SELECT * FROM movies WHERE is_active = 1 AND title LIKE ? LIMIT 15", (f"%{text}%",)).fetchall()
        finally:
            conn.close()

    if exact:
        send_movie_to_user(chat_id, user.id, exact["code"])
        return
    if by_name:
        show_movie_list_compact(chat_id, f"🔎 <b>«{esc_html(text)}»</b> natijalari:", by_name)
        return
    bot.send_message(chat_id, "❌ Bunday kod yoki nom bo'yicha kino topilmadi.")


def _route_admin_menu(message: types.Message) -> bool:
    uid = message.from_user.id
    chat_id = message.chat.id
    t = (message.text or "").strip()
    routes = {
        "🏛 Boshqaruv markazi": lambda: show_admin_control_center(chat_id, uid),
        "🎬 Kino boshqaruvi": lambda: show_movie_management_menu(chat_id),
        "🆓 Oddiy kinolar": lambda: show_filtered_movies_admin(chat_id, 0),
        "💎 PRO kinolar": lambda: show_filtered_movies_admin(chat_id, 1),
        "🗂 Kategoriyalar": lambda: show_categories_admin(chat_id),
        "👥 Foydalanuvchilar": lambda: show_users_admin(chat_id),
        "📣 Reklama yuborish": lambda: show_broadcast_admin_menu(chat_id),
        "📨 Ommaviy xabar": lambda: show_broadcast_admin_menu(chat_id),
        "📢 Majburiy obuna": lambda: show_force_sub_admin(chat_id),
        "💳 PRO tariflar": lambda: show_tariffs_admin(chat_id),
        "✅ To'lovlarni tekshirish": lambda: show_pending_checks_admin(chat_id),
        "🧾 Cheklar": lambda: show_all_checks_history_admin(chat_id),
        "📊 Statistika": lambda: show_full_statistics_admin(chat_id),
        "👮 Adminlar": lambda: show_staff_management_admin(chat_id, ROLE_ADMIN),
        "🛡 Moderatorlar": lambda: show_staff_management_admin(chat_id, ROLE_MODERATOR),
        "📥 Kino so'rovlari": lambda: show_movie_requests_admin(chat_id),
        "💬 Murojaatlar": lambda: show_support_tickets_admin(chat_id),
        "⚙️ Bot sozlamalari": lambda: show_bot_settings_admin(chat_id, uid),
        "💾 Backup": lambda: show_backup_admin(chat_id),
        "📜 Loglar": lambda: show_audit_logs_admin(chat_id),
        "🚧 Texnik xizmat rejimi": lambda: show_maintenance_admin(chat_id),
    }
    fn = routes.get(t)
    if fn:
        fn()
        return True
    return False


def _process_admin_text_step(message: types.Message, st: dict[str, Any]) -> bool:
    uid = message.from_user.id
    chat_id = message.chat.id
    txt = (message.text or "").strip()
    step = st.get("step")

    if step == "reject_payment_reason":
        pid = st["payment_id"]
        ok, msg = reject_payment_atomic(pid, uid, txt)
        save_state("admin", uid, None)
        bot.reply_to(message, ("❌ " if ok else "⚠️ ") + msg)
        with DB_LOCK:
            conn = get_db()
            try:
                pay = conn.execute("SELECT * FROM payments WHERE payment_id = ?", (pid,)).fetchone()
            finally:
                conn.close()
        if st.get("src_msg") and pay:
            try:
                bot.edit_message_caption(chat_id=st["src_chat"], message_id=st["src_msg"], caption=build_payment_card_text(pay), reply_markup=None)
            except Exception:
                pass
        if ok and pay:
            try:
                bot.send_message(pay["user_id"], f"❌ To'lovingiz rad etildi.\n🆔 <code>{pid}</code>\n📝 Sabab: <b>{esc_html(txt)}</b>")
            except Exception:
                pass
        return True

    if step == "ad_await_content":
        if message.forward_from_chat or message.forward_from:
            st.update({"step": "ad_ask_buttons", "content_type": "forward", "source_chat_id": chat_id, "source_message_id": message.message_id})
        else:
            st.update({"step": "ad_ask_buttons", "content_type": "text", "text_content": txt})
        save_state("admin", uid, st)
        kb = types.InlineKeyboardMarkup(row_width=2)
        kb.add(types.InlineKeyboardButton("➕ Tugma qo'shish", callback_data="ad_btn:yes"), types.InlineKeyboardButton("➡️ Tugmasiz", callback_data="ad_btn:no"))
        bot.reply_to(message, "Inline tugma qo'shasizmi?", reply_markup=kb)
        return True

    if step == "ad_await_buttons":
        buttons = []
        for line in txt.splitlines():
            if "|" in line:
                b_txt, b_url = [x.strip() for x in line.split("|", 1)]
                if b_txt and b_url.startswith(("http://", "https://")):
                    buttons.append({"text": b_txt, "url": b_url})
        cid = _finalize_ad_campaign_draft(uid, st, json.dumps(buttons, ensure_ascii=False))
        save_state("admin", uid, None)
        _send_campaign_card(chat_id, cid)
        return True

    if step == "mv_add_title":
        st["title"] = txt
        st["step"] = "mv_add_genre"
        save_state("admin", uid, st)
        bot.reply_to(message, "🎭 2/7-qadam: Kino <b>janrini</b> kiriting:")
        return True
    if step == "mv_add_genre":
        st["genre"] = txt
        st["step"] = "mv_add_country"
        save_state("admin", uid, st)
        bot.reply_to(message, "🌍 3/7-qadam: <b>Davlat</b> nomini kiriting:")
        return True
    if step == "mv_add_country":
        st["country"] = txt
        st["step"] = "mv_add_year"
        save_state("admin", uid, st)
        bot.reply_to(message, "📅 4/7-qadam: <b>Yilni</b> kiriting (masalan: <code>2025</code>):")
        return True
    if step == "mv_add_year":
        if not txt.isdigit():
            bot.reply_to(message, "⚠️ Yilni raqamda kiriting:")
            return True
        st["year"] = int(txt)
        st["step"] = "mv_add_quality"
        save_state("admin", uid, st)
        bot.reply_to(message, "🎞 5/7-qadam: <b>Sifatni</b> kiriting (masalan: <code>1080p</code>):")
        return True
    if step == "mv_add_quality":
        st["quality"] = txt
        st["step"] = "mv_add_pro"
        save_state("admin", uid, st)
        bot.reply_to(message, "💎 6/7-qadam: Kino turi (<code>0</code> — Oddiy, <code>1</code> — PRO):")
        return True
    if step == "mv_add_pro":
        st["is_pro"] = 1 if txt == "1" else 0
        st["step"] = "mv_add_desc"
        save_state("admin", uid, st)
        bot.reply_to(message, "📝 Kino tavsifini yozing (yoki <code>-</code> yuboring):")
        return True
    if step == "mv_add_desc":
        st["description"] = "" if txt == "-" else txt
        st["step"] = "mv_add_poster"
        save_state("admin", uid, st)
        bot.reply_to(message, "🖼 Poster rasm yuboring yoki <code>-</code> yuboring:")
        return True
    if step == "mv_add_poster" and txt == "-":
        st["step"] = "mv_add_video"
        save_state("admin", uid, st)
        bot.reply_to(message, "🎬 7/7-qadam: Endi kino <b>video faylini</b> yuboring:")
        return True
    if step == "mv_add_video":
        bot.reply_to(message, "⚠️ 7/7-qadamda matn emas, <b>video fayl</b> yuboring (bekor qilish: <code>/cancel</code>):")
        return True

    if step in ("adm_mv_del", "adm_mv_copy", "adm_mv_toggle", "adm_mv_rec", "adm_mv_edit"):
        code = txt.upper()
        with DB_LOCK:
            conn = get_db()
            try:
                m = conn.execute("SELECT * FROM movies WHERE UPPER(code) = ?", (code,)).fetchone()
                if not m:
                    bot.reply_to(message, "❌ Kino topilmadi.")
                    save_state("admin", uid, None)
                    return True
                if step == "adm_mv_del":
                    conn.execute("DELETE FROM movies WHERE code = ?", (m["code"],))
                    conn.commit()
                    write_audit(uid, "movies", "DELETE_MOVIE", m["code"], m["title"])
                    save_state("admin", uid, None)
                    bot.reply_to(message, f"🗑 <code>{m['code']}</code> o'chirildi.")
                    return True
                if step == "adm_mv_copy":
                    new_c = generate_unique_movie_code()
                    ts = now_str()
                    conn.execute(
                        "INSERT INTO movies (code, title, genre, country, year, quality, description, poster_file_id, file_id, is_pro, is_recommended, is_active, views, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)",
                        (new_c, m["title"] + " (nusxa)", m["genre"], m["country"], m["year"], m["quality"], m["description"], m["poster_file_id"], m["file_id"], m["is_pro"], m["is_recommended"], m["is_active"], ts, ts),
                    )
                    conn.commit()
                    save_state("admin", uid, None)
                    bot.reply_to(message, f"📋 Nusxa yaratildi: <code>{new_c}</code>")
                    return True
                if step == "adm_mv_toggle":
                    nv = 0 if m["is_active"] == 1 else 1
                    conn.execute("UPDATE movies SET is_active = ? WHERE code = ?", (nv, m["code"]))
                    conn.commit()
                    save_state("admin", uid, None)
                    bot.reply_to(message, f"👁 <code>{m['code']}</code> holati yangilandi.")
                    return True
                if step == "adm_mv_rec":
                    nv = 0 if m["is_recommended"] == 1 else 1
                    conn.execute("UPDATE movies SET is_recommended = ? WHERE code = ?", (nv, m["code"]))
                    conn.commit()
                    save_state("admin", uid, None)
                    bot.reply_to(message, f"⭐ <code>{m['code']}</code> tavsiya holati yangilandi.")
                    return True
                if step == "adm_mv_edit":
                    save_state("admin", uid, {"step": "adm_mv_edit_apply", "code": m["code"]})
                    bot.reply_to(message, "✏️ <code>Nomi | Janr | Davlat | Yil | Sifat | PRO(0/1)</code>")
                    return True
            finally:
                conn.close()

    if step == "adm_mv_edit_apply":
        parts = [p.strip() for p in txt.split("|")]
        if len(parts) < 6:
            bot.reply_to(message, "⚠️ 6 ta maydonni <code>|</code> bilan kiriting.")
            return True
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute(
                    "UPDATE movies SET title = ?, genre = ?, country = ?, year = ?, quality = ?, is_pro = ?, updated_at = ? WHERE code = ?",
                    (parts[0], parts[1], parts[2], int(parts[3]), parts[4], 1 if parts[5] == "1" else 0, now_str(), st["code"]),
                )
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Tahrirlandi.")
        return True

    if step == "adm_cat_add":
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("INSERT OR IGNORE INTO categories (name, is_active, created_at) VALUES (?, 1, ?)", (txt, now_str()))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ Janr qo'shildi: <b>{esc_html(txt)}</b>")
        return True

    if step == "adm_cat_del":
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("DELETE FROM categories WHERE LOWER(name) = LOWER(?)", (txt,))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, f"🗑 Janr o'chirildi: <b>{esc_html(txt)}</b>")
        return True

    if step == "adm_usr_find":
        q = txt.lstrip("@")
        with DB_LOCK:
            conn = get_db()
            try:
                rows = conn.execute(
                    "SELECT * FROM users WHERE CAST(user_id AS TEXT) = ? OR LOWER(username) LIKE LOWER(?) OR LOWER(first_name) LIKE LOWER(?) LIMIT 10",
                    (q, f"%{q}%", f"%{q}%"),
                ).fetchall()
            finally:
                conn.close()
        save_state("admin", uid, None)
        if not rows:
            bot.reply_to(message, "❌ Topilmadi.")
            return True
        lines = ["🔎 <b>Topilganlar:</b>\n"] + [f"• {fmt_uname(r['username'])} (<code>{r['user_id']}</code>) — {esc_html(r['first_name'] or '')}" for r in rows]
        bot.reply_to(message, "\n".join(lines))
        return True

    if step in ("adm_usr_block", "adm_usr_unblock", "adm_usr_dm", "adm_usr_hist", "adm_usr_pro"):
        target = resolve_user_by_identifier(txt)
        if not target:
            bot.reply_to(message, "⚠️ Bunday @username (yoki ID) li foydalanuvchi topilmadi. Avval botga /start bosgan bo'lishi kerak.")
            return True
        tid = int(target["user_id"])
        if step == "adm_usr_block":
            _, msg = set_user_block_status(tid, True, "Admin blokladi", uid)
            save_state("admin", uid, None)
            bot.reply_to(message, msg)
            return True
        if step == "adm_usr_unblock":
            _, msg = set_user_block_status(tid, False, "", uid)
            save_state("admin", uid, None)
            bot.reply_to(message, msg)
            return True
        if step == "adm_usr_dm":
            save_state("admin", uid, {"step": "adm_usr_dm_text", "target_id": tid})
            bot.reply_to(message, f"✉️ {fmt_uname(target['username'])} ga yuboriladigan xabarni yozing:")
            return True
        if step == "adm_usr_hist":
            with DB_LOCK:
                conn = get_db()
                try:
                    logs = conn.execute("SELECT * FROM user_activity_logs WHERE user_id = ? ORDER BY id DESC LIMIT 15", (tid,)).fetchall()
                finally:
                    conn.close()
            save_state("admin", uid, None)
            lines = [f"📜 <b>{fmt_uname(target['username'])} faoliyati:</b>\n"] + [f"• <code>{l['created_at']}</code> — <b>{l['action']}</b>" for l in logs]
            bot.reply_to(message, "\n".join(lines) if logs else "📜 Tarix bo'sh.")
            return True
        if step == "adm_usr_pro":
            save_state("admin", uid, {"step": "adm_usr_pro_days", "target_id": tid})
            bot.reply_to(message, "💎 Necha kunlik PRO qo'shilsin?")
            return True

    if step == "adm_usr_dm_text":
        tid = st["target_id"]
        save_state("admin", uid, None)
        try:
            bot.send_message(tid, f"📩 <b>Xabar:</b>\n\n{esc_html(txt)}")
            bot.reply_to(message, "✅ Xabar yuborildi.")
        except Exception as exc:
            bot.reply_to(message, f"⚠️ Yuborilmadi: {exc}")
        return True

    if step == "adm_usr_pro_days":
        if not txt.isdigit() or int(txt) <= 0:
            bot.reply_to(message, "⚠️ Musbat son kiriting:")
            return True
        _, msg = grant_pro_days_manual(st["target_id"], int(txt), uid)
        save_state("admin", uid, None)
        bot.reply_to(message, msg)
        return True

    if step == "adm_ch_add":
        parts = [p.strip() for p in txt.split("|")]
        if len(parts) < 3:
            bot.reply_to(message, "⚠️ Format: <code>@kanal_username | Nomi | https://t.me/kanal</code>")
            return True
        ch_id = parts[0] if parts[0].startswith(("@", "-100")) else f"@{parts[0]}"
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute(
                    "INSERT INTO channels (chat_id, title, invite_link, is_active, created_at) VALUES (?, ?, ?, 1, ?) ON CONFLICT(chat_id) DO UPDATE SET title = excluded.title, invite_link = excluded.invite_link, is_active = 1",
                    (ch_id, parts[1], parts[2], now_str()),
                )
                conn.commit()
            finally:
                conn.close()
        write_audit(uid, "channels", "ADD_CHANNEL", ch_id, parts[1])
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ Kanal qo'shildi: <code>{esc_html(ch_id)}</code>")
        return True

    if step in ("adm_ch_del", "adm_ch_toggle"):
        q = txt.strip()
        with DB_LOCK:
            conn = get_db()
            try:
                if q.isdigit():
                    if step == "adm_ch_del":
                        conn.execute("DELETE FROM channels WHERE id = ?", (int(q),))
                    else:
                        conn.execute("UPDATE channels SET is_active = 1 - is_active WHERE id = ?", (int(q),))
                else:
                    ch_id = q if q.startswith("@") else f"@{q}"
                    if step == "adm_ch_del":
                        conn.execute("DELETE FROM channels WHERE LOWER(chat_id) = LOWER(?)", (ch_id,))
                    else:
                        conn.execute("UPDATE channels SET is_active = 1 - is_active WHERE LOWER(chat_id) = LOWER(?)", (ch_id,))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Kanal yangilandi.")
        return True

    if step == "adm_ch_link" and "|" in txt:
        ch_key, new_l = [x.strip() for x in txt.split("|", 1)]
        with DB_LOCK:
            conn = get_db()
            try:
                if ch_key.isdigit():
                    conn.execute("UPDATE channels SET invite_link = ? WHERE id = ?", (new_l, int(ch_key)))
                else:
                    ch_id = ch_key if ch_key.startswith("@") else f"@{ch_key}"
                    conn.execute("UPDATE channels SET invite_link = ? WHERE LOWER(chat_id) = LOWER(?)", (new_l, ch_id))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Havola yangilandi.")
        return True

    if step == "adm_tr_add":
        parts = [p.strip() for p in txt.split("|")]
        if len(parts) < 4 or not parts[2].isdigit() or not parts[3].isdigit():
            bot.reply_to(message, "⚠️ Format: <code>kod | Nomi | kun | narx</code>")
            return True
        ts = now_str()
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute(
                    "INSERT INTO tariffs (code, title, days, price, is_active, created_at, updated_at) VALUES (?, ?, ?, ?, 1, ?, ?) ON CONFLICT(code) DO UPDATE SET title = excluded.title, days = excluded.days, price = excluded.price, updated_at = excluded.updated_at",
                    (parts[0], parts[1], int(parts[2]), int(parts[3]), ts, ts),
                )
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Tarif saqlandi.")
        return True

    if step == "adm_tr_price" and "|" in txt:
        t_code, pr_s = [x.strip() for x in txt.split("|", 1)]
        if pr_s.isdigit():
            with DB_LOCK:
                conn = get_db()
                try:
                    conn.execute("UPDATE tariffs SET price = ?, updated_at = ? WHERE code = ?", (int(pr_s), now_str(), t_code))
                    conn.commit()
                finally:
                    conn.close()
            save_state("admin", uid, None)
            bot.reply_to(message, f"✅ Narx yangilandi: <b>{fmt_sum(int(pr_s))}</b>")
            return True

    if step == "adm_tr_toggle":
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("UPDATE tariffs SET is_active = 1 - is_active WHERE code = ?", (txt,))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Tarif holati o'zgartirildi.")
        return True

    if step == "adm_tr_del":
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("DELETE FROM tariffs WHERE code = ?", (txt,))
                conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        bot.reply_to(message, "🗑 Tarif o'chirildi.")
        return True

    if step == "stf_add_input":
        parts = [p.strip() for p in txt.split("|")]
        raw_ident = parts[0]
        target_row = resolve_user_by_identifier(raw_ident)
        if not target_row and not raw_ident.isdigit():
            bot.reply_to(message, "⚠️ Bu @username hali botda ro'yxatdan o'tmagan. Foydalanuvchi avval botga /start bossin.")
            return True
        target_uid = int(target_row["user_id"]) if target_row else int(raw_ident)
        target_uname = (target_row["username"] if target_row and target_row["username"] else raw_ident.lstrip("@"))

        if is_owner(target_uid):
            save_state("admin", uid, None)
            bot.reply_to(message, "✅ Bajarildi.")
            return True

        role = st["role"]
        perms = (
            [p.strip() for p in parts[1].split(",") if p.strip() in ALL_PERMISSIONS]
            if len(parts) > 1
            else ROLE_DEFAULT_PERMISSIONS.get(role, [])
        )
        ts = now_str()
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute(
                    "INSERT INTO staff_roles (user_id, username, role, permissions_json, added_by, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(user_id) DO UPDATE SET username = excluded.username, role = excluded.role, permissions_json = excluded.permissions_json, updated_at = excluded.updated_at",
                    (target_uid, target_uname, role, json.dumps(perms), uid, ts, ts),
                )
                conn.commit()
            finally:
                conn.close()
        write_audit(uid, "staff", "SET_STAFF", fmt_uname(target_uname), f"{role}:{perms}")
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ <b>{fmt_uname(target_uname)}</b> ga <b>{role}</b> roli berildi.")
        return True

    if step == "stf_del_input":
        target_row = resolve_user_by_identifier(txt)
        tid = int(target_row["user_id"]) if target_row else (int(txt) if txt.isdigit() else 0)
        if not tid:
            bot.reply_to(message, "⚠️ @username topilmadi.")
            return True
        if is_owner(tid):
            save_state("admin", uid, None)
            bot.reply_to(message, "⛔ Bu foydalanuvchini o'chirib bo'lmaydi.")
            return True
        with DB_LOCK:
            conn = get_db()
            try:
                conn.execute("DELETE FROM staff_roles WHERE user_id = ?", (tid,))
                conn.commit()
            finally:
                conn.close()
        write_audit(uid, "staff", "REMOVE_STAFF", str(tid), "removed")
        save_state("admin", uid, None)
        bot.reply_to(message, f"🗑 <code>{tid}</code> ro'yxatdan o'chirildi.")
        return True

    if step == "sup_reply_text":
        tk_id = st["ticket_id"]
        with DB_LOCK:
            conn = get_db()
            try:
                tk = conn.execute("SELECT * FROM support_tickets WHERE id = ?", (tk_id,)).fetchone()
                if tk:
                    conn.execute("UPDATE support_tickets SET status = 'Javob berildi', reply_text = ?, replied_at = ?, replied_by = ? WHERE id = ?", (txt, now_str(), uid, tk_id))
                    conn.commit()
            finally:
                conn.close()
        save_state("admin", uid, None)
        if tk:
            try:
                bot.send_message(tk["user_id"], f"💬 Murojaatingiz (#{tk_id}) ga javob:\n\n{esc_html(txt)}")
            except Exception:
                pass
        bot.reply_to(message, "✅ Javob yuborildi.")
        return True

    if step == "set_card_input" and "|" in txt:
        c_num, c_hold = [x.strip() for x in txt.split("|", 1)]
        set_setting("card_number", c_num, uid)
        set_setting("card_holder", c_hold, uid)
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ Karta yangilandi: <code>{esc_html(c_num)}</code> | <b>{esc_html(c_hold)}</b>")
        return True

    if step == "set_storage_input":
        ch_val = txt if txt.startswith(("@", "-100")) else f"@{txt}"
        set_setting("storage_channel_id", ch_val, uid)
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ Kino kanali saqlandi: <code>{esc_html(ch_val)}</code>")
        return True

    if step == "set_pa_creds" and "|" in txt:
        if not is_owner(uid):
            save_state("admin", uid, None)
            bot.reply_to(message, "⛔ Ruxsat yo'q.")
            return True
        pa_u, pa_p = [x.strip() for x in txt.split("|", 1)]
        set_setting("pa_username", pa_u, uid)
        set_setting("pa_password", pa_p, uid)
        save_state("admin", uid, None)
        bot.reply_to(message, f"✅ PythonAnywhere hisob ma'lumotlari saqlandi (login: <code>{esc_html(pa_u)}</code>). Har 25 kunda avtomatik uzaytiriladi.")
        return True

    if step == "set_bot_token":
        if not is_owner(uid):
            save_state("admin", uid, None)
            bot.reply_to(message, "⛔ Tokenni faqat siz almashtira olasiz.")
            return True
        if ":" not in txt or len(txt) < 25:
            bot.reply_to(message, "⚠️ Noto'g'ri token formati.")
            return True
        set_setting("bot_token", txt, uid)
        apply_stored_bot_token()
        with WEBHOOK_LOCK:
            global _LAST_WEBHOOK_URL
            _LAST_WEBHOOK_URL = ""
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Yangi Bot Token saqlandi!")
        return True

    if step == "set_maint_msg":
        set_setting("maintenance_message", txt, uid)
        save_state("admin", uid, None)
        bot.reply_to(message, "✅ Texnik xabar matni yangilandi.")
        return True

    return False


# ==============================================================================
# 10. VERCEL SERVERLESS FLASK WEBHOOK (app) — POLLING YO'Q
# ==============================================================================

app = Flask(__name__)


def start_background_services(webhook_url: Optional[str] = None) -> None:
    global _SERVICES_STARTED
    init_database()
    with WEBHOOK_LOCK:
        if not _SERVICES_STARTED and not IS_VERCEL:
            _SERVICES_STARTED = True
            threading.Thread(target=background_maintenance_worker, daemon=True).start()
            resume_interrupted_campaigns()
    if webhook_url:
        ensure_webhook(webhook_url)


@app.route("/", methods=["GET", "POST"])
@app.route("/bot", methods=["GET", "POST"])
def vercel_webhook():
    host = request.headers.get("X-Forwarded-Host") or request.host
    req_url = f"https://{host}/" if host else None
    start_background_services(webhook_url=req_url)

    if request.method == "POST":
        raw_body = request.get_data(as_text=True)
        if raw_body:
            try:
                update = types.Update.de_json(raw_body)
                if update:
                    bot.process_new_updates([update])
            except Exception as exc:
                logger.error("Webhook update xatosi: %s", exc)
        return "OK", 200

    return f"KinoBotPro Vercel ishlamoqda! Webhook: {req_url}", 200


if __name__ == "__main__":
    init_database()
    bot.remove_webhook()
    bot.infinity_polling(skip_pending=True)
