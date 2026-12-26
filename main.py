import base64
import json
import logging
import os
import random
import re
import subprocess
import sys
import threading
import time
import urllib.request
import warnings
import sqlite3
from pathlib import Path

from discord_bot import BlockBrainBot
import config
from runtime_log import event

# ── Silence noisy third-party DEBUG output ──────────────────────────────────
# twikit emits DEBUG: lines via print() in transaction.py — patch_twikit.py removes them.
# These logging lines cover anything routed through Python logging.
logging.getLogger("twikit").setLevel(logging.WARNING)
logging.getLogger("discord.http").setLevel(logging.WARNING)
logging.getLogger("twikit.client.client").setLevel(logging.WARNING)
logging.getLogger("twikit.utils").setLevel(logging.WARNING)

# Suppress twikit's "Quality Filter" UserWarning (informational, not actionable)
warnings.filterwarnings("ignore", category=UserWarning, module="twikit")


def _materialize_cookies_from_env() -> None:
    """
    If cookies.json is missing but TWIKIT_COOKIES_B64 or TWIKIT_COOKIES_JSON is set,
    write DATA_DIR/cookies.json once. For Render: put JSON in a Secret (env), not in git.
    Never logs cookie contents.
    """
    from app_paths import DATA_DIR, ensure_dirs

    ensure_dirs()
    dest = Path(DATA_DIR) / "cookies.json"
    if dest.is_file():
        return
    raw = ""
    b64 = (os.getenv("TWIKIT_COOKIES_B64") or "").strip()
    if b64:
        try:
            raw = base64.b64decode(b64).decode("utf-8")
        except Exception as e:
            print(f"[Velcor3] TWIKIT_COOKIES_B64 set but decode failed: {e}", flush=True)
            return
    if not raw:
        raw = (os.getenv("TWIKIT_COOKIES_JSON") or "").strip()
    if not raw:
        return
    try:
        json.loads(raw)
    except json.JSONDecodeError as e:
        print(f"[Velcor3] Cookie env payload is not valid JSON: {e}", flush=True)
        return
    try:
        dest.write_text(raw, encoding="utf-8")
        print(
            f"[Velcor3] Wrote {dest} from environment (TWIKIT_COOKIES_B64 / TWIKIT_COOKIES_JSON).",
            flush=True,
        )
    except OSError as e:
        print(f"[Velcor3] Could not write cookies.json: {e}", flush=True)


def _print_startup_paths() -> None:
    from app_paths import BASE_DIR, DATA_DIR, ensure_dirs

    ensure_dirs()
    db_bb = Path(DATA_DIR) / "block_brain.db"
    event(
        "BOOT",
        "STORAGE",
        status="ready",
        data_dir=DATA_DIR,
        database="existing" if db_bb.is_file() else "new",
    )
    if getattr(config, "VELCOR3_VERBOSE_LOGS", False):
        print(f"[Velcor3] BASE_DIR={BASE_DIR} | CWD={os.getcwd()}", flush=True)
        print(
            f"[Velcor3] brain_scan_interval_s={getattr(config, 'CHECK_INTERVAL_SECONDS', '?')} "
            f"| DISCORD_CHANNEL_ID={getattr(config, 'DISCORD_CHANNEL_ID', 0)}",
            flush=True,
        )
        logging.getLogger("discord").setLevel(logging.INFO)
        logging.getLogger("discord.gateway").setLevel(logging.INFO)


def _start_website_server() -> None:
    """
    Minimal health endpoint so Render's web-service port check stays green.

    The nerdsalpha.xyz site (FastAPI in website_server.py) was decoupled from
    the bot — points now reach the staking website via staking_sync's signed
    HTTP push, and the public site, if kept, is hosted separately. Render web
    services still require SOMETHING bound to $PORT, so this serves a stdlib
    HTTP server that returns 200 on every path. It pulls in no FastAPI /
    uvicorn / Supabase weight — the bot process stays lean.
    """
    try:
        port = int(os.getenv("PORT", "8000") or 8000)
    except Exception:
        port = 8000

    try:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        class _Health(BaseHTTPRequestHandler):
            def _ok(self):
                body = b"Velcor3 bot online"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self._ok()

            def do_POST(self):
                from trackers import twittrapi
                if self.path != "/hooks/twittrapi":
                    self.send_error(404)
                    return
                try:
                    size = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    size = 0
                if not 0 < size <= 1024 * 1024 or self.headers.get("Transfer-Encoding"):
                    self.send_error(413)
                    return
                self.connection.settimeout(4)
                status = twittrapi.receive(self.headers, self.rfile.read(size))
                self.send_response(status)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def do_HEAD(self):
                self.send_response(200)
                self.end_headers()

            def log_message(self, *args):
                pass  # silence per-request access logging

        event("HTTP", "HEALTH_SERVER", status="listening", port=port)
        ThreadingHTTPServer(("0.0.0.0", port), _Health).serve_forever()
    except Exception as e:
        print(f"[Velcor3] Health server failed to start: {e}", flush=True)


def _probe_discord_login_window(token: str) -> tuple[bool, float, str]:
    """
    Lightweight check before starting discord.py:
    - True => safe to attempt bot login
    - False + wait seconds => hold off and retry later
    """
    req = urllib.request.Request(
        "https://discord.com/api/v10/users/@me",
        headers={
            "Authorization": f"Bot {token}",
            "User-Agent": "Velcor3/1.0 (+render)",
        },
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as resp:
            code = int(getattr(resp, "status", 0) or 0)
            if code == 200:
                return True, 0.0, "ok"
            return False, 120.0, f"HTTP {code}"
    except urllib.error.HTTPError as he:  # type: ignore[attr-defined]
        code = int(getattr(he, "code", 0) or 0)
        body = ""
        try:
            raw = he.read()
            body = raw.decode("utf-8", errors="ignore") if raw else ""
        except Exception:
            body = ""
        if code == 401:
            return False, -1.0, "Unauthorized bot token (401)"
        if code == 429:
            retry_after = 0.0
            try:
                data = json.loads(body or "{}")
                retry_after = float(data.get("retry_after") or 0.0)
            except Exception:
                retry_after = 0.0
            return False, max(30.0, retry_after), "Discord API 429"
        return False, 120.0, f"Discord probe HTTP {code}"
    except Exception as ex:
        return False, 120.0, f"Discord probe error: {ex}"


def _hard_reset_token_alerts_once() -> None:
    """
    One-time hard reset for coin/token alert history on the current DATA_DIR.
    This is intentionally one-shot (marker file) to avoid wiping data every restart.
    """
    from app_paths import DATA_DIR, ensure_dirs
    import feed_events

    ensure_dirs()
    marker = Path(DATA_DIR) / ".token_alert_hard_reset_v1.done"
    if marker.is_file():
        return

    # Reset event-history source used by website alert panels.
    deleted_events = 0
    try:
        deleted_events = int(feed_events.delete_events_by_kind("token_alert"))
    except Exception as e:
        print(f"[Velcor3] Hard reset warning (feed_events): {e}", flush=True)

    # Reset local Kolfi state files used for alert tracking/history.
    removed_files: list[str] = []
    for name in (
        "kolfi_alert_watchlist.json",
        "kolfi_first_calls.json",
        "kolfi_feed_state.json",
    ):
        p = Path(DATA_DIR) / name
        try:
            if p.exists():
                p.unlink()
                removed_files.append(name)
        except Exception as e:
            print(f"[Velcor3] Hard reset warning (unlink {name}): {e}", flush=True)

    # Best-effort clear token_alert rows from SQLite directly (if DB exists on this node).
    try:
        db_file = Path(DATA_DIR) / "feed_events.db"
        if db_file.is_file():
            conn = sqlite3.connect(str(db_file))
            cur = conn.cursor()
            cur.execute("DELETE FROM feed_events WHERE kind = ?", ("token_alert",))
            conn.commit()
            conn.close()
    except Exception:
        pass

    try:
        marker.write_text("done\n", encoding="utf-8")
    except Exception:
        pass
    print(
        f"[Velcor3] HARD RESET complete: token_alert events deleted={deleted_events}, "
        f"files_removed={removed_files or 'none'}",
        flush=True,
    )


def main():
    project_root = Path(__file__).resolve().parent
    # ── Purge stale Python bytecode so updates always take effect ────────────
    try:
        for pyc_dir in project_root.rglob("__pycache__"):
            if pyc_dir.is_dir():
                for f in list(pyc_dir.iterdir()):
                    try:
                        f.unlink()
                    except Exception:
                        pass
    except Exception:
        pass

    # ── Print exact git commit so you know what code is running ──────────────
    try:
        commit = (
            subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=project_root)
            .decode("utf-8")
            .strip()
        )
        event("BOOT", "START", status="initializing", commit=commit, profile="community+x-watcher")
    except Exception:
        event("BOOT", "START", status="initializing", commit="unknown", profile="community+x-watcher")

    # Windows consoles often default to cp1252, which crashes on emoji logs.
    # Force UTF-8 with replacement to keep the bot running.
    try:
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
            # Render/containers: default full buffering hides prints until buffer fills; line-buffer for logs.
            try:
                sys.stdout.reconfigure(line_buffering=True)
            except Exception:
                pass
        if hasattr(sys.stderr, "reconfigure"):
            sys.stderr.reconfigure(encoding="utf-8", errors="replace")
            try:
                sys.stderr.reconfigure(line_buffering=True)
            except Exception:
                pass
    except Exception:
        pass

    if not config.DISCORD_TOKEN:
        print("Error: DISCORD_TOKEN not found in environment variables.", flush=True)
        sys.exit(1)

    if getattr(config, "ENABLE_BRAIN_SCAN_FEATURE", False) and config.DISCORD_CHANNEL_ID == 0:
        print(
            "Warning: DISCORD_CHANNEL_ID is not set. The bot will not be able to send alerts.",
            flush=True,
        )

    if config.ENABLE_BRAIN_SCAN_FEATURE:
        _materialize_cookies_from_env()
    _print_startup_paths()
    if getattr(config, "ENABLE_AUXILIARY_ALERT_FEEDS", False):
        _hard_reset_token_alerts_once()

    # Start the website server in a background thread (shares same process = same DB)
    web_thread = threading.Thread(target=_start_website_server, daemon=True, name="website-server")
    web_thread.start()

    # Keep Render's health endpoint online while the bot's staking ledgers are
    # reset for launch. Discord remains disconnected, so no new local scores
    # can be written or pushed to the staking site during the maintenance window.
    if (os.getenv("STAKING_LAUNCH_MAINTENANCE") or "").strip() == "1":
        event("BOOT", "LAUNCH_MAINTENANCE", status="active")
        while True:
            time.sleep(60)

    # Login can be temporarily blocked by Discord global limits (HTTP 429).
    # Avoid crash-looping the process: back off and retry with jitter.
    login_backoff = max(30.0, float(os.getenv("DISCORD_LOGIN_BACKOFF_SEC", "120") or 120))
    login_backoff_max = max(login_backoff, float(os.getenv("DISCORD_LOGIN_BACKOFF_MAX_SEC", "900") or 900))
    attempt = 0

    while True:
        attempt += 1
        ok_probe, probe_wait, probe_reason = _probe_discord_login_window(config.DISCORD_TOKEN)
        if not ok_probe:
            if probe_wait < 0:
                print(f"Fatal error running bot: {probe_reason}", flush=True)
                sys.exit(1)
            probe_wait = min(login_backoff_max, max(15.0, probe_wait))
            jitter = random.uniform(0.1 * probe_wait, 0.25 * probe_wait)
            total_wait = probe_wait + jitter
            print(
                f"[Velcor3] Discord login probe blocked ({probe_reason}). "
                f"Waiting {total_wait:.1f}s before starting discord.py login.",
                flush=True,
            )
            time.sleep(total_wait)
            login_backoff = min(login_backoff_max, max(login_backoff, probe_wait) * 1.25)
            continue

        bot = BlockBrainBot()
        try:
            event("DISCORD", "CONNECT", status="starting", attempt=attempt)
            bot.run(config.DISCORD_TOKEN, log_level=logging.WARNING)
            # Normal/clean shutdown: stop restarting.
            break
        except Exception as e:
            msg = str(e or "")
            low = msg.lower()
            is_login_429 = "429" in low and "too many requests" in low
            if not is_login_429:
                print(f"Fatal error running bot: {e}", flush=True)
                sys.exit(1)

            # If retry_after appears in the exception string, honor it; else fallback to backoff.
            retry_after = 0.0
            m = re.search(r"retry[_ -]?after[^0-9]*([0-9]+(?:\\.[0-9]+)?)", low)
            if m:
                try:
                    retry_after = float(m.group(1))
                except Exception:
                    retry_after = 0.0
            wait = retry_after if retry_after > 0 else login_backoff
            wait = min(login_backoff_max, max(10.0, wait))
            jitter = random.uniform(0.1 * wait, 0.25 * wait)
            total_wait = wait + jitter
            print(
                f"[Velcor3] Discord login is rate-limited (429). "
                f"Backing off for {total_wait:.1f}s before retry.",
                flush=True,
            )
            time.sleep(total_wait)
            login_backoff = min(login_backoff_max, login_backoff * 1.5)


if __name__ == "__main__":
    main()
