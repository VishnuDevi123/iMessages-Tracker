"""
iMessage → Email Forwarder (macOS bridge)

Reads new messages from the macOS Messages database and forwards each as an
email (via SMTP). Uses a local JSON state file to avoid duplicates.

Setup:
  1) Ensure Messages on iCloud is ON and this Mac receives your iPhone texts.
  2) Grant Full Disk Access to your terminal/VS Code AND this venv python.
  3) Copy .env.example → .env and fill SMTP + DEST_EMAIL.
  4) Test: python3 forwarder.py --oneshot
"""

import os
import re
import sys
import time
import json
import sqlite3
import smtplib
import socket
from dataclasses import dataclass
from datetime import datetime, timezone, timedelta
from email.message import EmailMessage
from email.utils import formatdate, make_msgid
from typing import List, Dict, Optional
import threading

try:
    from dotenv import load_dotenv
except ImportError:
    print("python-dotenv not installed. Run: pip install python-dotenv")
    load_dotenv = lambda: None

# ----------------------- Constants -----------------------

APPLE_EPOCH = datetime(2001, 1, 1, tzinfo=timezone.utc)
DEFAULT_POLL_SECONDS = 45
#MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024  # 10 MB default cap

# ----------------------- Config -----------------------

@dataclass
class Config:
    db_path: str
    temp_db_path: str
    state_path: str
    include_outgoing: bool
    include_groups: bool
    whitelist: List[str]
    blacklist: List[str]
    dest_email: str
    smtp_host: str
    smtp_port: int
    smtp_user: str
    smtp_pass: str
    smtp_use_tls: bool
    poll_seconds: int
    #attach_limit_bytes: int


def getenv_bool(name: str, default: str = "false") -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def load_config() -> Config:
    load_dotenv()
    home = os.path.expanduser("~")

    db_path = os.path.expanduser(os.getenv("CHAT_DB_PATH", os.path.join(home, "Library", "Messages", "chat.db")))
    temp_db_path = os.path.expanduser(os.getenv("TEMP_DB_PATH", "/tmp/chat_copy.db"))
    state_path = os.path.expanduser(os.getenv("STATE_PATH", os.path.join(home, ".imessage2mail_state.json")))

    return Config(
        db_path=db_path,
        temp_db_path=temp_db_path,
        state_path=state_path,
        include_outgoing=getenv_bool("INCLUDE_OUTGOING", "false"),
        include_groups=getenv_bool("INCLUDE_GROUPS", "true"),
        whitelist=[s.strip() for s in os.getenv("WHITELIST", "").split(",") if s.strip()],
        blacklist=[s.strip() for s in os.getenv("BLACKLIST", "").split(",") if s.strip()],
        dest_email=os.getenv("DEST_EMAIL", ""),
        smtp_host=os.getenv("SMTP_HOST", "smtp.gmail.com"),
        smtp_port=int(os.getenv("SMTP_PORT", "587")),
        smtp_user=os.getenv("SMTP_USER", ""),
        smtp_pass=os.getenv("SMTP_PASS", ""),
        smtp_use_tls=getenv_bool("SMTP_USE_TLS", "true"),
        poll_seconds=int(os.getenv("POLL_SECONDS", str(DEFAULT_POLL_SECONDS))),
        #attach_limit_bytes=int(os.getenv("ATTACH_LIMIT_BYTES", str(MAX_ATTACHMENT_BYTES))),
    )

# ----------------------- Helpers -----------------------

def ensure_temp_copy(src: str, dst: str) -> None:
    """
    Create a consistent snapshot of the Messages database.

    Uses SQLite's backup API (WAL-safe) to copy the live DB at `src`
    into `dst`. This ensures queries run against a stable snapshot
    even while Messages is writing.
    """
    if not os.path.exists(src):
        raise FileNotFoundError(f"Messages DB not found at {src}")
    if os.path.exists(dst):
        try: os.remove(dst)
        except Exception: pass
    src_conn = dst_conn = None
    try:
        src_conn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        dst_conn = sqlite3.connect(dst)
        with dst_conn:
            src_conn.backup(dst_conn)
    finally:
        try: src_conn and src_conn.close()
        except Exception: pass
        try: dst_conn and dst_conn.close()
        except Exception: pass


def apple_timestamp_to_dt(apple_ts: Optional[int]) -> Optional[datetime]:
    """
    Convert Apple epoch timestamp to a timezone-aware datetime.

    Apple stores message dates as seconds or nanoseconds since
    2001-01-01 00:00:00 UTC. Returns a UTC datetime or None if invalid.
    """
    if apple_ts is None:
        return None
    try:
        ts = int(apple_ts)
        if ts == 0:
            return None
        delta = timedelta(microseconds=ts / 1000.0) if abs(ts) > 10**12 else timedelta(seconds=ts)
        return (APPLE_EPOCH + delta).astimezone(timezone.utc)
    except Exception:
        return None

# --------------------------- Debug -----------------------
def print_tail(db_file: str, n: int = 10) -> None:
    """
    Print the last N messages from the snapshot for debugging.
    Shows ROWID, IN/OUT, timestamp, sender, and a short text preview.
    """
    conn = sqlite3.connect(db_file)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("""
        SELECT m.ROWID AS message_id, m.text AS body, m.is_from_me, m.date AS apple_date,
               IFNULL(h.id, '') AS sender, c.ROWID AS chat_id
        FROM message m
        LEFT JOIN handle h ON h.ROWID = m.handle_id
        LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
        LEFT JOIN chat c ON c.ROWID = cmj.chat_id
        ORDER BY m.ROWID DESC
        LIMIT ?
    """, (n,))
    rows = cur.fetchall()
    conn.close()

    print(f"Last {len(rows)} messages (most recent first):")
    for r in rows:
        mid = int(r["message_id"])
        me = "OUT" if int(r["is_from_me"] or 0) == 1 else "IN"
        txt = (r["body"] or "").replace("\n", " ")
        if len(txt) > 80:
            txt = txt[:77] + "..."
        dt = apple_timestamp_to_dt(r["apple_date"])
        ts = dt.astimezone().strftime("%Y-%m-%d %H:%M:%S") if dt else "?"
        print(f"ROWID={mid:>8}  {me}  {ts}  From:{r['sender']}  Text:\"{txt}\"")

def load_state(path: str) -> Dict[str, int]:
    try:
        with open(path, "r") as f:
            return json.load(f)
    except FileNotFoundError:
        return {"last_seen_rowid": 0}


def save_state(path: str, state: Dict[str, int]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(state, f, indent=2)


def sanitize(s: Optional[str]) -> str:
    if not s:
        return ""
    return re.sub(r"[\x00-\x08\x0B\x0C\x0E-\x1F]", "", s)


def get_max_rowid(db_file: str) -> int:
    conn = sqlite3.connect(db_file)
    cur = conn.cursor()
    cur.execute("SELECT MAX(ROWID) FROM message;")
    row = cur.fetchone()
    conn.close()
    return int(row[0] or 0)


def get_rowid_of_nth_from_end(db_file: str, n: int) -> int:
    """Return ROWID threshold so that only the last N messages are >= threshold."""
    conn = sqlite3.connect(db_file)
    cur = conn.cursor()
    cur.execute("""
        SELECT ROWID
        FROM message
        ORDER BY ROWID DESC
        LIMIT 1 OFFSET ?
    """, (max(0, n - 1),))
    row = cur.fetchone()
    conn.close()
    return int(row[0]) if row and row[0] else 0


def get_participant_count(db_file: str, chat_id: Optional[int]) -> int:
    if chat_id is None:
        return 0
    conn = sqlite3.connect(db_file)
    cur = conn.cursor()
    cur.execute("""
        SELECT COUNT(*)
        FROM chat_handle_join
        WHERE chat_id = ?
    """, (chat_id,))
    n = cur.fetchone()[0] or 0
    conn.close()
    return int(n)

# ----------------------- DB Query -----------------------

def query_new_messages(db_file: str, last_seen_rowid: int, include_outgoing: bool) -> List[Dict]:
    """
    Query messages newer than a given ROWID.

    Parameters:
        db_file: path to SQLite snapshot of chat.db
        last_seen_rowid: watermark; only messages with ROWID > this are returned
        include_outgoing: include or skip messages sent by self

    Returns:
        List of dicts with message fields (id, body, sender, etc.).
    """
    conn = sqlite3.connect(db_file)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()

    where = ["m.ROWID > ?"]
    params = [last_seen_rowid]
    if not include_outgoing:
        where.append("m.is_from_me = 0")

    cur.execute(f"""
        SELECT
          m.ROWID           AS message_id,
          m.text            AS body,
          m.handle_id       AS handle_id,
          m.date            AS apple_date,
          m.is_from_me      AS is_from_me,
          h.id              AS sender_handle,
          c.ROWID           AS chat_id
        FROM message m
        LEFT JOIN handle h ON h.ROWID = m.handle_id
        LEFT JOIN chat_message_join cmj ON cmj.message_id = m.ROWID
        LEFT JOIN chat c ON c.ROWID = cmj.chat_id
        WHERE {' AND '.join(where)}
        ORDER BY m.ROWID ASC;
    """, params)

    rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return rows
# -------------------------- Watchdog -----------------------
def watch_loop(cfg):
    """
    Watch the Messages DB directory and run process_once() after changes,
    with a small debounce to coalesce bursty events.
    """
    from watchdog.observers import Observer
    from watchdog.events import FileSystemEventHandler

    class DebouncedHandler(FileSystemEventHandler):
        def __init__(self, cfg, debounce=0.5):
            self.cfg = cfg
            self.debounce = debounce
            self._lock = threading.Lock()
            self._timer = None

        def _schedule(self):
            with self._lock:
                if self._timer:
                    self._timer.cancel()
                self._timer = threading.Timer(self.debounce, process_once, args=(self.cfg,))
                self._timer.start()

        # Trigger on any write to chat.db / chat.db-wal / chat.db-shm
        def on_any_event(self, event):
            if event.is_directory:
                return
            name = os.path.basename(event.src_path)
            if name.startswith("chat.db"):
                self._schedule()

    db_dir = os.path.dirname(cfg.db_path) or "."
    handler = DebouncedHandler(cfg, debounce=0.5)
    observer = Observer()
    observer.schedule(handler, db_dir, recursive=False)
    observer.start()
    print(f"Watching {db_dir} for Messages DB changes... Ctrl+C to stop.")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
# ----------------------- Email -----------------------

def build_email_subject(sender_handle: str, body: str, is_group: bool) -> str:
    preview = (body or "").strip().replace("\n", " ")
    if len(preview) > 60:
        preview = preview[:57] + "..."
    return f"[iMessage] {'Group' if is_group else 'From'} {sender_handle or 'Unknown'} — \"{preview}\""


def send_via_smtp(cfg: Config, subject: str, body_text: str) -> None:
    if not cfg.dest_email:
        print("DEST_EMAIL not set; skipping send.")
        return
    msg = EmailMessage()
    msg["Subject"] = subject
    msg["To"] = cfg.dest_email
    msg["From"] = cfg.smtp_user or cfg.dest_email
    msg["Date"] = formatdate(localtime=True)
    msg["Message-ID"] = make_msgid(domain=socket.getfqdn())
    msg.set_content(body_text or "")
    with smtplib.SMTP(cfg.smtp_host, cfg.smtp_port, timeout=30) as server:
        if cfg.smtp_use_tls:
            server.starttls()
        if cfg.smtp_user:
            server.login(cfg.smtp_user, cfg.smtp_pass)
        server.send_message(msg)

# ----------------------- Core -----------------------

def process_once(cfg: Config) -> int:
    """
    Process one polling cycle.

    - Copies the Messages DB to a temp snapshot.
    - Loads last_seen_rowid from state.
    - Queries new messages since that point.
    - Sends each via SMTP and updates the watermark.

    Returns:
        Number of messages successfully forwarded.
    """
    
    ensure_temp_copy(cfg.db_path, cfg.temp_db_path)

    state = load_state(cfg.state_path)
    last_seen = int(state.get("last_seen_rowid", 0))

    # First run: start at "now" (don't replay history)
    if last_seen == 0 and not os.path.exists(cfg.state_path):
        last_seen = get_max_rowid(cfg.temp_db_path)

    rows = query_new_messages(cfg.temp_db_path, last_seen, cfg.include_outgoing)
    forwarded = 0

    for r in rows:
        message_id = int(r["message_id"])
        body = sanitize(r.get("body") or "")
        sender_handle = r.get("sender_handle") or ""
        chat_id = r.get("chat_id")
        is_group = get_participant_count(cfg.temp_db_path, chat_id) > 1

        # Optional group filter
        if is_group and not cfg.include_groups:
            last_seen = max(last_seen, message_id)
            continue

        # Whitelist/blacklist
        if cfg.blacklist and sender_handle in cfg.blacklist:
            last_seen = max(last_seen, message_id)
            continue
        if cfg.whitelist and sender_handle not in cfg.whitelist:
            last_seen = max(last_seen, message_id)
            continue

        subject = build_email_subject(sender_handle, body, is_group=is_group)
        ts = apple_timestamp_to_dt(r.get("apple_date"))
        local_ts = ts.astimezone().strftime("%Y-%m-%d %H:%M:%S %Z") if ts else "?"
        body_text = f"Chat ID: {chat_id if chat_id is not None else 'N/A'}\n" \
                    f"Sender: {sender_handle or 'Unknown'}\n" \
                    f"Time:   {local_ts}\n\n" \
                    f"{body or '(no text body)'}"

        try:
            send_via_smtp(cfg, subject, body_text)
            forwarded += 1
            print(f"Forwarded message {message_id} from {sender_handle or 'Unknown'}")
        except Exception as e:
            print(f"Error sending email for message {message_id}: {e}")

        last_seen = max(last_seen, message_id)

    state["last_seen_rowid"] = last_seen
    save_state(cfg.state_path, state)
    return forwarded

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Forward new iMessages/SMS to email.")
    parser.add_argument("--oneshot", action="store_true", help="Run once and exit")
    parser.add_argument("--bootstrap-last", type=int, default=0,
                        help="First run only: forward the last N messages (instead of none)")
    parser.add_argument("--print-tail", type=int, default=0,
                        help="Debug: print last N messages from the DB snapshot and exit")
    parser.add_argument("--watch", action="store_true",
                        help="Watch chat.db for changes and process immediately (requires watchdog)")
    parser.add_argument("--poll-seconds", type=int,
                        help="Override POLL_SECONDS from .env (used for non-watch loop)")

    args = parser.parse_args()
    cfg = load_config()

    if args.poll_seconds:
        cfg.poll_seconds = max(1, args.poll_seconds)

    if not cfg.dest_email:
        print("ERROR: DEST_EMAIL not set in .env. Exiting.")
        sys.exit(2)

    # First-run small replay window (optional)
    if args.bootstrap_last and not os.path.exists(cfg.state_path):
        ensure_temp_copy(cfg.db_path, cfg.temp_db_path)
        threshold = get_rowid_of_nth_from_end(cfg.temp_db_path, args.bootstrap_last)
        save_state(cfg.state_path, {"last_seen_rowid": threshold})

    # Debug tail view
    if args.print_tail:
        ensure_temp_copy(cfg.db_path, cfg.temp_db_path)
        print_tail(cfg.temp_db_path, args.print_tail)
        return

    # Watch mode: do one pass, then watch for near-instant updates
    if args.watch:
        process_once(cfg)
        watch_loop(cfg)
        return

    # Non-watch modes
    if args.oneshot:
        count = process_once(cfg)
        print(f"Done. Forwarded {count} message(s).")
        return

    # Simple poller loop
    print(f"Starting forwarder loop. Poll every {cfg.poll_seconds}s. Ctrl+C to stop.")
    while True:
        try:
            forwarded = process_once(cfg)
        except KeyboardInterrupt:
            print("Interrupted by user.")
            break
        except Exception as e:
            print(f"Top-level error: {e}")
            forwarded = 0
        # Optional: re-check immediately when we just forwarded something
        time.sleep(0 if forwarded > 0 else max(1, cfg.poll_seconds))

if __name__ == "__main__":
    main()