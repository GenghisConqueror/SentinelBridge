import os
import json
import time
import uuid
import secrets
import sqlite3

import psycopg
import certifi

from psycopg.rows import dict_row
from pathlib import Path
from contextlib import closing, contextmanager

from dotenv import load_dotenv
from fastapi import HTTPException

load_dotenv()

# Database configuration
BUFFER_BACKEND = os.getenv("BUFFER_BACKEND", "sqlite").strip().lower()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

DB_PATH = Path(os.getenv("BUFFER_DB", "data/delivery_buffer.db"))
LEASE_SECONDS = int(os.getenv("PROCESSING_LEASE_SECONDS", "60"))
MAX_ATTEMPTS = int(os.getenv("MAX_DELIVERY_ATTEMPTS", "5"))
MAX_MESSAGES = int(os.getenv("MAX_BUFFER_MESSAGES", "1000"))

if BUFFER_BACKEND not in ("sqlite", "postgresql"):
    raise RuntimeError("Unsupported database backend")

if BUFFER_BACKEND == "postgresql" and not DATABASE_URL:
    raise RuntimeError("DATABASE_URL is required")

if min(LEASE_SECONDS, MAX_ATTEMPTS, MAX_MESSAGES) < 1:
    raise RuntimeError("Invalid buffer configuration")


def clock():
    return int(time.time())


def postgres_connection():
    return psycopg.connect(
        DATABASE_URL,
        connect_timeout=10,
        sslmode="verify-full",
        sslrootcert=certifi.where(),
        row_factory=dict_row,
        prepare_threshold=None
    )


class PostgresAdapter:
    """Adapter for the fixed, internal parameterized SQL statements."""

    def __init__(self, connection):
        self.connection = connection

    def execute(self, query, params=()):
        # Values are passed separately, never interpolated into SQL.
        return self.connection.execute(query.replace("?", "%s"), params)


def initialize_postgresql():
    with postgres_connection() as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                rowid BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
                message_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_json TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                created_at BIGINT NOT NULL,
                lease_token TEXT,
                lease_until BIGINT,
                acknowledged_at BIGINT,
                UNIQUE(source, event_id)
            )
        """)

        db.execute("""
            CREATE INDEX IF NOT EXISTS idx_message_status
            ON messages(status, created_at)
        """)


def initialize_database():
    if BUFFER_BACKEND == "postgresql":
        initialize_postgresql()
        return

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    with closing(sqlite3.connect(DB_PATH)) as db:
        db.execute("PRAGMA journal_mode=WAL")

        db.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                message_id TEXT PRIMARY KEY,
                source TEXT NOT NULL,
                event_id TEXT NOT NULL,
                event_json TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                created_at INTEGER NOT NULL,
                lease_token TEXT,
                lease_until INTEGER,
                acknowledged_at INTEGER,
                UNIQUE(source, event_id)
            )
        """)

        db.execute("""
            CREATE INDEX IF NOT EXISTS idx_message_status
            ON messages(status, created_at)
        """)

        db.commit()


@contextmanager
def transaction():
    if BUFFER_BACKEND == "postgresql":
        with postgres_connection() as db:
            db.execute("""
                SET TRANSACTION ISOLATION LEVEL
                READ COMMITTED
            """)
            db.execute("SET LOCAL lock_timeout = '5s'")
            db.execute("SET LOCAL statement_timeout = '10s'")

            # Serialize writers to preserve SQLite's BEGIN IMMEDIATE
            # behaviour for this single-instance MVP.
            db.execute("""
                LOCK TABLE messages IN SHARE ROW EXCLUSIVE MODE
            """)

            yield PostgresAdapter(db)
        return

    with closing(sqlite3.connect(DB_PATH, timeout=5)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")

        with db:
            db.execute("BEGIN IMMEDIATE")
            yield db


def expire_leases(db, now):
    db.execute("""
        UPDATE messages
        SET status = CASE
                WHEN attempts >= ? THEN 'FAILED'
                ELSE 'PENDING'
            END,
            lease_token = NULL,
            lease_until = NULL
        WHERE status = 'PROCESSING'
            AND lease_until <= ?
    """, (MAX_ATTEMPTS, now))


def publish_event(event):
    try:
        event_json = json.dumps(
            event,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False
        )
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=422,
            detail="Invalid event data"
        )

    with transaction() as db:
        expire_leases(db, clock())

        existing = db.execute("""
            SELECT message_id, event_json, status
            FROM messages
            WHERE source = ?
                AND event_id = ?
        """, (event["source"], event["event_id"])).fetchone()

        if existing:
            if existing["event_json"] != event_json:
                raise HTTPException(
                    status_code=409,
                    detail="Event ID already used with different data"
                )

            return {
                "message_id": existing["message_id"],
                "status": existing["status"],
                "duplicate": True
            }

        count = db.execute("""
            SELECT COUNT(*) AS total FROM messages
        """).fetchone()["total"]

        if count >= MAX_MESSAGES:
            raise HTTPException(
                status_code=503,
                detail="Message buffer is full"
            )

        message_id = str(uuid.uuid4())

        db.execute("""
            INSERT INTO messages (
                message_id,
                source,
                event_id,
                event_json,
                status,
                created_at
            )
            VALUES (?, ?, ?, ?, 'PENDING', ?)
        """, (
            message_id,
            event["source"],
            event["event_id"],
            event_json,
            clock()
        ))

        return {
            "message_id": message_id,
            "status": "PENDING",
            "duplicate": False
        }


def claim_event():
    with transaction() as db:
        now = clock()
        expire_leases(db, now)

        row = db.execute("""
            SELECT *
            FROM messages
            WHERE status = 'PENDING'
                AND attempts < ?
            ORDER BY created_at, rowid
            LIMIT 1
        """, (MAX_ATTEMPTS,)).fetchone()

        if row is None:
            return None

        lease_token = secrets.token_hex(32)
        lease_until = now + LEASE_SECONDS

        db.execute("""
            UPDATE messages
            SET status = 'PROCESSING',
                attempts = attempts + 1,
                lease_token = ?,
                lease_until = ?
            WHERE message_id = ?
        """, (lease_token, lease_until, row["message_id"]))

        return {
            "message_id": row["message_id"],
            "event": json.loads(row["event_json"]),
            "attempt": row["attempts"] + 1,
            "lease_token": lease_token,
            "lease_until": lease_until
        }


def settle_event(message_id, lease_token, acknowledged):
    with transaction() as db:
        row = db.execute("""
            SELECT *
            FROM messages
            WHERE message_id = ?
        """, (message_id,)).fetchone()

        if row is None:
            raise HTTPException(
                status_code=404,
                detail="Message not found"
            )

        stored_token = row["lease_token"] or ""

        valid_token = secrets.compare_digest(
            stored_token.encode("utf-8"),
            lease_token.encode("utf-8")
        )

        if (
            acknowledged
            and row["status"] == "ACKNOWLEDGED"
            and valid_token
        ):
            return {
                "message_id": message_id,
                "status": "ACKNOWLEDGED",
                "duplicate": True
            }

        if (
            row["status"] != "PROCESSING"
            or not valid_token
            or row["lease_until"] is None
            or row["lease_until"] <= clock()
        ):
            raise HTTPException(
                status_code=409,
                detail="Invalid or expired processing lease"
            )

        if acknowledged:
            db.execute("""
                UPDATE messages
                SET status = 'ACKNOWLEDGED',
                    acknowledged_at = ?,
                    lease_until = NULL
                WHERE message_id = ?
            """, (clock(), message_id))

            return {
                "message_id": message_id,
                "status": "ACKNOWLEDGED",
                "duplicate": False
            }

        next_status = (
            "FAILED"
            if row["attempts"] >= MAX_ATTEMPTS
            else "PENDING"
        )

        db.execute("""
            UPDATE messages
            SET status = ?,
                lease_token = NULL,
                lease_until = NULL
            WHERE message_id = ?
        """, (next_status, message_id))

        return {
            "message_id": message_id,
            "status": next_status
        }
