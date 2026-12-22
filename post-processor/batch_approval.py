"""Allocate one persistent HaLow upload lease from Class A queue reports."""

import sqlite3
import struct
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

PORT = 7
QUEUE_STATUS = 1
BATCH_RESULT = 2
BATCH_GRANT = 3
LEASE_SECONDS = 320
WAKE_SECONDS = 300
CLOCK_MARGIN = 5
REPORT_TTL = 1200
EVENT_TTL = 20
FRAME_REUSE_WINDOW_SECONDS = 100
SUMMARY = struct.Struct("<BBHQI")
RESULT = struct.Struct("<QB")
GRANT = struct.Struct("<BQII")


@dataclass(frozen=True)
class Grant:
    grant_id: int
    issued_at: int
    power_off_by: int

    @property
    def delivery_deadline(self):
        return self.power_off_by - WAKE_SECONDS - CLOCK_MARGIN

    @property
    def payload(self):
        return GRANT.pack(BATCH_GRANT, self.grant_id, self.issued_at, self.power_off_by)


def parse_uplink(payload):
    if not payload:
        return None
    kind = payload[0]
    if kind == QUEUE_STATUS:
        length = SUMMARY.size
    elif kind == BATCH_RESULT:
        length = SUMMARY.size + RESULT.size
    else:
        return None
    if len(payload) != length:
        return None
    _, known, count, pending_bytes, age = SUMMARY.unpack_from(payload)
    if known not in (0, 1) or (not known and count) or bool(count) != bool(pending_bytes):
        return None
    if (not count and age) or (count and pending_bytes < count):
        return None
    if kind == QUEUE_STATUS:
        return kind, pending_bytes, age
    grant_id, result = RESULT.unpack_from(payload, SUMMARY.size)
    if not 0 < grant_id < 2**63 or result > 5:
        return None
    return kind, grant_id, result


class BatchApproval:
    def __init__(self, path, profiles):
        self.path = Path(path)
        self.profiles = tuple(profiles)

    def process(self, app_id, dev_eui, profile, event_id, event_time, frame_count,
                priority, payload, now):
        message = parse_uplink(payload)
        if not message or profile not in self.profiles or not isinstance(event_id, str) or not 0 < len(event_id) <= 80:
            return None
        try:
            observed = datetime.fromisoformat(event_time)
            if observed.tzinfo is None:
                return None
            event_at = observed.timestamp()
        except (OSError, OverflowError, TypeError, ValueError):
            return None
        if not now - EVENT_TTL <= event_at <= now + CLOCK_MARGIN:
            return None
        if type(frame_count) is not int or not 0 <= frame_count <= 0xFFFFFFFF:
            return None

        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=2, isolation_level=None)) as db:
            db.executescript("""
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS seen (
                    app TEXT, eui TEXT, event TEXT, received REAL,
                    PRIMARY KEY(app, eui, event)
                );
                CREATE TABLE IF NOT EXISTS queue (
                    app TEXT, eui TEXT, profile TEXT, received REAL, fcnt INTEGER,
                    pending BLOB, priority INTEGER, oldest REAL,
                    PRIMARY KEY(app, eui)
                );
                CREATE TABLE IF NOT EXISTS lease (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                    app TEXT, eui TEXT, grant_id INTEGER, issued INTEGER, expires INTEGER
                );
            """)
            db.execute("BEGIN IMMEDIATE")
            with db:
                db.execute("DELETE FROM seen WHERE received < ?", (now - REPORT_TTL,))
                db.execute("DELETE FROM queue WHERE received < ?", (now - REPORT_TTL,))
                if not db.execute("INSERT OR IGNORE INTO seen VALUES (?, ?, ?, ?)",
                                  (app_id, dev_eui, event_id, now)).rowcount:
                    return None
                kind, value, detail = message
                if kind == BATCH_RESULT:
                    self._complete(db, app_id, dev_eui, value, event_at)
                    return None
                return self._report(db, app_id, dev_eui, profile, frame_count, priority,
                                    value, detail, event_at, now)

    @staticmethod
    def _complete(db, app_id, dev_eui, grant_id, event_at):
        lease = db.execute("SELECT issued FROM lease WHERE app=? AND eui=? AND grant_id=?",
                           (app_id, dev_eui, grant_id)).fetchone()
        if lease and lease[0] and event_at >= lease[0] - CLOCK_MARGIN:
            # Preserve the last ID across process restarts and clock corrections.
            db.execute("UPDATE lease SET issued=0, expires=0 WHERE singleton=1")

    def _report(self, db, app_id, dev_eui, profile, frame_count, priority,
                pending_bytes, age, event_at, now):
        previous = db.execute("SELECT received, fcnt FROM queue WHERE app=? AND eui=?",
                              (app_id, dev_eui)).fetchone()
        if previous and (previous[0] >= event_at or
                         (previous[1] == frame_count and event_at - previous[0] < FRAME_REUSE_WINDOW_SECONDS)):
            return None
        oldest = event_at - age if age != 0xFFFFFFFF else event_at
        # Big-endian bytes preserve unsigned uint64 order in SQLite.
        pending = pending_bytes.to_bytes(8, "big")
        db.execute("""
            INSERT OR REPLACE INTO queue VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, (app_id, dev_eui, profile, event_at, frame_count, pending, priority, oldest))
        if not pending_bytes:
            return None
        lease = db.execute("SELECT grant_id, expires FROM lease WHERE singleton=1").fetchone()
        if lease and lease[1] and now < lease[1] + CLOCK_MARGIN:
            return None
        profiles = ",".join("?" for _ in self.profiles)
        first = db.execute(f"""
            SELECT app, eui FROM queue
            WHERE pending > ? AND received >= ? AND profile IN ({profiles})
            ORDER BY pending DESC, priority DESC, oldest, app, eui LIMIT 1
        """, (bytes(8), now - REPORT_TTL, *self.profiles)).fetchone()
        if first != (app_id, dev_eui):
            return None
        grant_id = max(int(now * 1000), (lease[0] + 1) if lease else 1)
        issued = int(now)
        grant = Grant(grant_id, issued, issued + LEASE_SECONDS)
        db.execute("INSERT OR REPLACE INTO lease VALUES (1, ?, ?, ?, ?, ?)",
                   (app_id, dev_eui, grant_id, issued, grant.power_off_by))
        # An attempted approval needs a fresh report before it competes again.
        # Keep the report's time and counter so retries cannot re-enter the queue.
        db.execute("UPDATE queue SET pending=? WHERE app=? AND eui=?", (bytes(8), app_id, dev_eui))
        return grant
