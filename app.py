#!/usr/bin/env python3
from __future__ import annotations

import cgi
import html
import json
import mimetypes
import os
import re
import shutil
import sys
import urllib.parse
from datetime import datetime, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

try:
    import psycopg2
    from psycopg2 import sql as pgsql
    from psycopg2.extras import RealDictCursor
    HAS_DB = True
except ImportError:
    HAS_DB = False
    print("Warning: psycopg2 not installed.", file=sys.stderr)


BASE_DIR         = Path(__file__).resolve().parent
UPLOAD_DIR       = BASE_DIR / "uploads"
BROWSE_ROOT      = Path("/home/waheed")
HOST             = "127.0.0.1"
PORT             = 8787
MAX_UPLOAD_BYTES = 250 * 1024 * 1024
MAX_FORM_BYTES   = 64 * 1024          # 64 KB ceiling for non-upload POST bodies

DB_NAME     = os.environ.get("PGDATABASE", "Shazana")
DB_USER     = os.environ.get("PGUSER", "")
DB_PASSWORD = os.environ.get("PGPASSWORD", "")

_VALID_PRIORITIES = {"low", "medium", "high"}
_VALID_STATUSES   = {"pending", "in_progress", "done"}

# FX rates → AED (all amounts stored in AED)
FX_TO_AED = {"AED": 1.0, "USD": 3.6725, "INR": 0.0435}
_VALID_CURRENCIES = set(FX_TO_AED.keys())

_CRM_STAGES      = ["contact", "lead", "qualified", "converted"]
_CRM_STAGE_NEXT  = {"contact": "lead", "lead": "qualified", "qualified": "converted"}
_CRM_STAGE_LABEL = {
    "contact":   "Contact",
    "lead":      "Lead",
    "qualified": "Qualified",
    "converted": "Project",
}


# ── Database bootstrap ─────────────────────────────────────────────────────────

def _db_params(dbname: str) -> dict:
    p: dict[str, Any] = {"dbname": dbname}
    if DB_USER:     p["user"]     = DB_USER
    if DB_PASSWORD: p["password"] = DB_PASSWORD
    return p


def get_db() -> "psycopg2.connection":
    return psycopg2.connect(**_db_params(DB_NAME))


def ensure_db() -> None:
    if not HAS_DB:
        return
    # Create database if it does not exist yet
    try:
        get_db().close()
    except psycopg2.OperationalError:
        for fb in ("postgres", "HRSanadTestDB", "template1"):
            try:
                conn = psycopg2.connect(**_db_params(fb))
                conn.autocommit = True
                with conn.cursor() as cur:           # FIX: cursor properly closed
                    cur.execute(pgsql.SQL("CREATE DATABASE {}").format(pgsql.Identifier(DB_NAME)))
                conn.close()
                break
            except Exception:
                continue

    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                # ── Core tables ───────────────────────────────────────────────
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS projects (
                        id          SERIAL PRIMARY KEY,
                        name        TEXT NOT NULL,
                        description TEXT NOT NULL DEFAULT '',
                        folder_path TEXT NOT NULL DEFAULT '',
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE IF NOT EXISTS todos (
                        id          SERIAL PRIMARY KEY,
                        project_id  INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                        title       TEXT NOT NULL,
                        notes       TEXT NOT NULL DEFAULT '',
                        status      TEXT NOT NULL DEFAULT 'pending',
                        priority    TEXT NOT NULL DEFAULT 'medium',
                        due_date    DATE,
                        created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE IF NOT EXISTS links (
                        id         SERIAL PRIMARY KEY,
                        title      TEXT NOT NULL,
                        url        TEXT NOT NULL,
                        purpose    TEXT NOT NULL DEFAULT '',
                        username   TEXT NOT NULL DEFAULT '',
                        password   TEXT NOT NULL DEFAULT '',
                        hidden     BOOLEAN NOT NULL DEFAULT FALSE,
                        -- ON DELETE CASCADE: deleting a project removes its links
                        project_id INTEGER REFERENCES projects(id) ON DELETE CASCADE,
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                """)

                # ── CRM table
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS crm_leads (
                        id           SERIAL PRIMARY KEY,
                        name         TEXT NOT NULL,
                        email        TEXT NOT NULL DEFAULT '',
                        phone        TEXT NOT NULL DEFAULT '',
                        company      TEXT NOT NULL DEFAULT '',
                        source       TEXT NOT NULL DEFAULT '',
                        interest     TEXT NOT NULL DEFAULT '',
                        budget       DECIMAL(14,2),
                        requirements TEXT NOT NULL DEFAULT '',
                        next_action  TEXT NOT NULL DEFAULT '',
                        notes        TEXT NOT NULL DEFAULT '',
                        stage        TEXT NOT NULL DEFAULT 'contact',
                        project_id   INTEGER REFERENCES projects(id) ON DELETE SET NULL,
                        created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                """)

                # ── New tables: stakeholders & transactions
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS stakeholders (
                        id         SERIAL PRIMARY KEY,
                        project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                        name       TEXT NOT NULL,
                        email      TEXT NOT NULL DEFAULT '',
                        role       TEXT NOT NULL DEFAULT '',
                        notes      TEXT NOT NULL DEFAULT '',
                        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                    CREATE TABLE IF NOT EXISTS transactions (
                        id             SERIAL PRIMARY KEY,
                        project_id     INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
                        stakeholder_id INTEGER REFERENCES stakeholders(id) ON DELETE SET NULL,
                        direction      TEXT NOT NULL,
                        amount         DECIMAL(14,2) NOT NULL,
                        description    TEXT NOT NULL DEFAULT '',
                        txn_date       DATE NOT NULL DEFAULT CURRENT_DATE,
                        is_common      BOOLEAN NOT NULL DEFAULT FALSE,
                        project_type   TEXT NOT NULL DEFAULT 'Software',
                        created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                        updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
                    );
                """)

                # ── Migration: add type column to projects
                cur.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_name='projects' AND column_name='type'
                        ) THEN
                            ALTER TABLE projects ADD COLUMN type TEXT NOT NULL DEFAULT 'Software';
                        END IF;
                    END $$;
                """)

                # ── Migration: add project_id column to pre-existing links table
                cur.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_name='links' AND column_name='project_id'
                        ) THEN
                            ALTER TABLE links
                            ADD COLUMN project_id INTEGER REFERENCES projects(id) ON DELETE CASCADE;
                        END IF;
                    END $$;
                """)

                # ── Migration: add orig_amount/orig_currency to transactions
                cur.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_name='transactions' AND column_name='orig_currency'
                        ) THEN
                            ALTER TABLE transactions
                                ADD COLUMN orig_amount   DECIMAL(14,2),
                                ADD COLUMN orig_currency TEXT;
                        END IF;
                    END $$;
                """)

                # ── Migration: add time_slot column to pre-existing todos table
                cur.execute("""
                    DO $$
                    BEGIN
                        IF NOT EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_name='todos' AND column_name='time_slot'
                        ) THEN
                            ALTER TABLE todos ADD COLUMN time_slot TIME;
                        END IF;
                    END $$;
                """)

                # ── Migration: upgrade FK from SET NULL → CASCADE on existing DBs
                cur.execute("""
                    DO $$
                    BEGIN
                        IF EXISTS (
                            SELECT 1 FROM pg_constraint
                            WHERE conrelid = 'links'::regclass
                              AND conname  = 'links_project_id_fkey'
                              AND confdeltype = 'n'   -- 'n' = SET NULL
                        ) THEN
                            ALTER TABLE links DROP CONSTRAINT links_project_id_fkey;
                            ALTER TABLE links ADD CONSTRAINT links_project_id_fkey
                                FOREIGN KEY (project_id) REFERENCES projects(id) ON DELETE CASCADE;
                        END IF;
                    END $$;
                """)
            conn.commit()
    except Exception as exc:
        print(f"DB init error: {exc}", file=sys.stderr)


# ── Project DB ─────────────────────────────────────────────────────────────────

def db_list_projects() -> list[dict]:
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT p.*,
                        COUNT(DISTINCT t.id) FILTER (WHERE t.status != 'done') AS open_todos,
                        COUNT(DISTINCT t.id) FILTER (WHERE t.status  = 'done') AS done_todos,
                        COUNT(DISTINCT l.id) AS link_count
                    FROM projects p
                    LEFT JOIN todos t ON t.project_id = p.id
                    LEFT JOIN links l ON l.project_id = p.id
                    GROUP BY p.id
                    ORDER BY p.created_at DESC
                """)
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_get_project(pid: int) -> dict | None:
    if not HAS_DB:
        return None
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM projects WHERE id=%s", (pid,))
                row = cur.fetchone()
                return dict(row) if row else None
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return None


_VALID_PROJECT_TYPES = {"Software", "Hardware", "Consulting", "Personal", "Other"}

def _safe_project_type(raw: str) -> str:
    return raw if raw in _VALID_PROJECT_TYPES else "Software"


def db_add_project(name: str, description: str, folder_path: str, ptype: str) -> tuple[bool, str, int]:
    if not HAS_DB:
        return False, "Database unavailable.", 0
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO projects (name, description, folder_path, type) VALUES (%s,%s,%s,%s) RETURNING id",
                    (name, description, folder_path, ptype),
                )
                new_id = cur.fetchone()[0]
            conn.commit()
        return True, "Project created.", new_id
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to create project.", 0


def db_edit_project(pid: int, name: str, description: str, folder_path: str, ptype: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE projects SET name=%s, description=%s, folder_path=%s, type=%s, updated_at=NOW() WHERE id=%s",
                    (name, description, folder_path, ptype, pid),
                )
            conn.commit()
        return True, "Project updated."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update project."


def db_delete_project(pid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM projects WHERE id=%s", (pid,))
            conn.commit()
        return True, "Project deleted."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to delete project."


# ── Todo DB ────────────────────────────────────────────────────────────────────

def db_list_todos(project_id: int) -> list[dict]:
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM todos WHERE project_id=%s ORDER BY "
                    "CASE status WHEN 'in_progress' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END, "
                    "CASE priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, created_at",
                    (project_id,),
                )
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_list_all_todos(project_id: int = 0, priority: str = "", status: str = "") -> list[dict]:
    """Fetch all todos across all projects, joined with project name. Optional filters."""
    if not HAS_DB:
        return []
    try:
        conditions = []
        params: list = []
        if project_id:
            conditions.append("t.project_id = %s")
            params.append(project_id)
        if priority and priority in _VALID_PRIORITIES:
            conditions.append("t.priority = %s")
            params.append(priority)
        if status and status in _VALID_STATUSES:
            conditions.append("t.status = %s")
            params.append(status)
        where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(f"""
                    SELECT t.*, p.name AS project_name, p.id AS project_id
                    FROM todos t
                    JOIN projects p ON p.id = t.project_id
                    {where}
                    ORDER BY
                        CASE t.status WHEN 'in_progress' THEN 0 WHEN 'pending' THEN 1 ELSE 2 END,
                        CASE t.priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,
                        t.due_date NULLS LAST,
                        t.created_at
                """, params)
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_add_todo(project_id: int, title: str, notes: str, priority: str,
                due_date: str, time_slot: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO todos (project_id, title, notes, priority, due_date, time_slot)"
                    " VALUES (%s,%s,%s,%s,%s,%s)",
                    (project_id, title, notes, priority, due_date or None, time_slot or None),
                )
            conn.commit()
        return True, "To-do added."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to add to-do."


def db_edit_todo(tid: int, title: str, notes: str, priority: str,
                 due_date: str, time_slot: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE todos SET title=%s, notes=%s, priority=%s, due_date=%s,"
                    " time_slot=%s, updated_at=NOW() WHERE id=%s",
                    (title, notes, priority, due_date or None, time_slot or None, tid),
                )
            conn.commit()
        return True, "To-do updated."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update to-do."


def db_set_todo_status(tid: int, status: str) -> tuple[bool, str]:
    """Set todo status to a specific value and return the new status."""
    if status not in _VALID_STATUSES:
        return False, "Invalid status."
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE todos SET status=%s, updated_at=NOW() WHERE id=%s",
                    (status, tid),
                )
            conn.commit()
        return True, status
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update status."



def db_delete_todo(tid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM todos WHERE id=%s", (tid,))
            conn.commit()
        return True, "Task deleted."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to delete task."


# ── Links DB ───────────────────────────────────────────────────────────────────

def db_list_links(project_id: int | None = None) -> list[dict]:
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if project_id is None:
                    cur.execute("""
                        SELECT l.*, p.name AS project_name
                        FROM links l
                        LEFT JOIN projects p ON p.id = l.project_id
                        ORDER BY l.created_at DESC
                    """)
                else:
                    cur.execute("""
                        SELECT l.*, p.name AS project_name
                        FROM links l
                        LEFT JOIN projects p ON p.id = l.project_id
                        WHERE l.project_id = %s
                        ORDER BY l.created_at DESC
                    """, (project_id,))
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_add_link(title: str, url: str, purpose: str, username: str, password: str,
                project_id: int | None = None) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO links (title,url,purpose,username,password,project_id) VALUES (%s,%s,%s,%s,%s,%s)",
                    (title, url, purpose, username, password, project_id),
                )
            conn.commit()
        return True, "Link added."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to add link."


def db_edit_link(lid: int, title: str, url: str, purpose: str,
                 username: str, password: str) -> tuple[bool, str]:
    """Edit a link's content. project_id is intentionally excluded — association is set at creation only."""
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE links SET title=%s, url=%s, purpose=%s, username=%s, password=%s,"
                    " updated_at=NOW() WHERE id=%s",
                    (title, url, purpose, username, password, lid),
                )
            conn.commit()
        return True, "Link updated."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update link."


def db_toggle_link(lid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE links SET hidden = NOT hidden, updated_at=NOW() WHERE id=%s RETURNING hidden",
                    (lid,),
                )
                row = cur.fetchone()
            conn.commit()
        if row:
            return True, f"Link is now {'hidden' if row[0] else 'visible'}."
        return False, "Link not found."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to toggle link."


def db_delete_link(lid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM links WHERE id=%s", (lid,))
            conn.commit()
        return True, "Link deleted."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to delete link."


def db_link_belongs_to_project(lid: int) -> bool:
    """Returns True if the link is associated with a project (and therefore not standalone-deleteable)."""
    if not HAS_DB:
        return False
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT project_id FROM links WHERE id=%s", (lid,))
                row = cur.fetchone()
                return bool(row and row[0] is not None)
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False


# ── Stakeholder DB ────────────────────────────────────────────────────────────

def db_list_stakeholders(project_id: int) -> list[dict]:
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT * FROM stakeholders WHERE project_id=%s ORDER BY name",
                    (project_id,),
                )
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_add_stakeholder(project_id: int, name: str, email: str, role: str, notes: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO stakeholders (project_id, name, email, role, notes) VALUES (%s,%s,%s,%s,%s)",
                    (project_id, name, email, role, notes),
                )
            conn.commit()
        return True, "Stakeholder added."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to add stakeholder."


def db_edit_stakeholder(sid: int, name: str, email: str, role: str, notes: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE stakeholders SET name=%s, email=%s, role=%s, notes=%s, updated_at=NOW() WHERE id=%s",
                    (name, email, role, notes, sid),
                )
            conn.commit()
        return True, "Stakeholder updated."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update stakeholder."


def db_delete_stakeholder(sid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM stakeholders WHERE id=%s", (sid,))
            conn.commit()
        return True, "Stakeholder removed."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to remove stakeholder."


# ── Transaction DB ─────────────────────────────────────────────────────────────

def db_list_transactions(project_id: int, project_type: str) -> list[dict]:
    """Return own transactions + common transactions for the same project type."""
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("""
                    SELECT t.*, s.name AS stakeholder_name
                    FROM transactions t
                    LEFT JOIN stakeholders s ON s.id = t.stakeholder_id
                    WHERE t.project_id = %s
                       OR (t.is_common = TRUE AND t.project_type = %s)
                    ORDER BY t.txn_date DESC, t.created_at DESC
                """, (project_id, project_type))
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_transaction_summary(rows: list[dict]) -> dict:
    income  = sum(float(r["amount"]) for r in rows if r["direction"] == "income")
    expense = sum(float(r["amount"]) for r in rows if r["direction"] == "expense")
    return {"income": income, "expense": expense, "balance": income - expense}


def db_add_transaction(project_id: int, stakeholder_id: int, direction: str,
                       amount_aed: float, description: str, txn_date: str,
                       is_common: bool, project_type: str,
                       orig_amount: float | None = None,
                       orig_currency: str | None = None) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO transactions (project_id, stakeholder_id, direction, amount,"
                    " description, txn_date, is_common, project_type, orig_amount, orig_currency)"
                    " VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    (project_id, stakeholder_id or None, direction, amount_aed,
                     description, txn_date or None, is_common, project_type,
                     orig_amount, orig_currency),
                )
            conn.commit()
        return True, "Transaction saved."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to save transaction."


def db_delete_transaction(tid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM transactions WHERE id=%s", (tid,))
            conn.commit()
        return True, "Transaction deleted."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to delete transaction."


# ── CRM DB ────────────────────────────────────────────────────────────────────

def db_list_crm(stage: str = "") -> list[dict]:
    if not HAS_DB:
        return []
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                if stage:
                    cur.execute(
                        "SELECT c.*, p.name AS project_name FROM crm_leads c"
                        " LEFT JOIN projects p ON p.id = c.project_id"
                        " WHERE c.stage=%s ORDER BY c.updated_at DESC", (stage,))
                else:
                    cur.execute(
                        "SELECT c.*, p.name AS project_name FROM crm_leads c"
                        " LEFT JOIN projects p ON p.id = c.project_id"
                        " ORDER BY c.updated_at DESC")
                return [dict(r) for r in cur.fetchall()]
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return []


def db_add_crm(name: str, email: str, phone: str, company: str, source: str,
               interest: str, budget: float | None, requirements: str,
               next_action: str, notes: str) -> tuple[bool, str, int]:
    if not HAS_DB:
        return False, "Database unavailable.", 0
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO crm_leads (name,email,phone,company,source,interest,"
                    "budget,requirements,next_action,notes) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
                    " RETURNING id",
                    (name, email, phone, company, source, interest,
                     budget, requirements, next_action, notes),
                )
                new_id = cur.fetchone()[0]
            conn.commit()
        return True, "Contact added.", new_id
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to add contact.", 0


def db_edit_crm(cid: int, name: str, email: str, phone: str, company: str, source: str,
                interest: str, budget: float | None, requirements: str,
                next_action: str, notes: str) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE crm_leads SET name=%s,email=%s,phone=%s,company=%s,source=%s,"
                    "interest=%s,budget=%s,requirements=%s,next_action=%s,notes=%s,"
                    "updated_at=NOW() WHERE id=%s",
                    (name, email, phone, company, source, interest,
                     budget, requirements, next_action, notes, cid),
                )
            conn.commit()
        return True, "Contact updated."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to update contact."


def db_delete_crm(cid: int) -> tuple[bool, str]:
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM crm_leads WHERE id=%s", (cid,))
            conn.commit()
        return True, "Deleted."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to delete."


def db_promote_crm(cid: int) -> tuple[bool, str]:
    """Advance stage one step: contact→lead→qualified. Returns new stage."""
    if not HAS_DB:
        return False, "Database unavailable."
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT stage FROM crm_leads WHERE id=%s", (cid,))
                row = cur.fetchone()
                if not row:
                    return False, "Not found."
                cur_stage = row["stage"]
                next_stage = _CRM_STAGE_NEXT.get(cur_stage)
                if not next_stage or cur_stage == "qualified":
                    return False, "Already at final stage. Use Convert to Project."
                cur.execute(
                    "UPDATE crm_leads SET stage=%s, updated_at=NOW() WHERE id=%s",
                    (next_stage, cid),
                )
            conn.commit()
        return True, f"Moved to {_CRM_STAGE_LABEL[next_stage]}."
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to promote."


def db_convert_crm_to_project(cid: int) -> tuple[bool, str, int]:
    """Convert a qualified lead into a Project. Returns (ok, msg, project_id)."""
    if not HAS_DB:
        return False, "Database unavailable.", 0
    try:
        with get_db() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute("SELECT * FROM crm_leads WHERE id=%s", (cid,))
                lead = cur.fetchone()
                if not lead:
                    return False, "Lead not found.", 0
                if lead["stage"] != "qualified":
                    return False, "Only qualified leads can be converted.", 0
                proj_name = lead["company"] or lead["name"]
                proj_desc = "\n".join(filter(None, [
                    lead.get("interest"), lead.get("requirements")
                ]))
                cur.execute(
                    "INSERT INTO projects (name, description, folder_path, type)"
                    " VALUES (%s,%s,%s,%s) RETURNING id",
                    (proj_name, proj_desc, "", "Software"),
                )
                new_pid = cur.fetchone()["id"]
                cur.execute(
                    "UPDATE crm_leads SET stage='converted', project_id=%s, updated_at=NOW() WHERE id=%s",
                    (new_pid, cid),
                )
            conn.commit()
        return True, f"Project '{proj_name}' created.", new_pid
    except Exception as exc:
        print(f"DB error: {exc}", file=sys.stderr)
        return False, "Failed to convert.", 0


# ── Folder browsing ────────────────────────────────────────────────────────────

def safe_browse(raw: str) -> Path | None:
    try:
        p = Path(raw).resolve()
        p.relative_to(BROWSE_ROOT)   # raises ValueError if outside root
        return p if p.is_dir() else None
    except Exception:
        return None


def list_subfolders(path: Path) -> list[str]:
    try:
        return sorted(d.name for d in path.iterdir() if d.is_dir() and not d.name.startswith("."))
    except OSError:
        return []


# ── File utilities ─────────────────────────────────────────────────────────────

def ensure_upload_dir() -> None:
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)


def sanitize_filename(filename: str) -> str:
    cleaned = Path(filename).name.strip().replace("\x00", "")
    cleaned = re.sub(r"[^A-Za-z0-9._ -]", "_", cleaned)
    cleaned = cleaned.strip(" .")
    return cleaned or "upload.bin"


def unique_destination(filename: str) -> Path:
    candidate = sanitize_filename(filename)
    target = UPLOAD_DIR / candidate
    if not target.exists():
        return target
    stem, suffix, counter = target.stem, target.suffix, 1
    while True:
        t = UPLOAD_DIR / f"{stem}-{counter}{suffix}"
        if not t.exists():
            return t
        counter += 1


def human_size(size: int) -> str:
    units = ["B", "KB", "MB", "GB", "TB"]
    v = float(size)
    for u in units:
        if v < 1024 or u == units[-1]:
            return f"{int(v)} {u}" if u == "B" else f"{v:.1f} {u}"
        v /= 1024
    return f"{size} B"


def list_uploads() -> list[dict[str, Any]]:
    ensure_upload_dir()
    files: list[dict[str, Any]] = []
    for path in sorted(UPLOAD_DIR.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if not path.is_file():
            continue
        s = path.stat()
        files.append({
            "name": path.name,
            "size": s.st_size,
            "sizeLabel": human_size(s.st_size),
            "updatedAt": datetime.fromtimestamp(s.st_mtime, tz=timezone.utc).isoformat(),
            "url": f"/uploads/{urllib.parse.quote(path.name)}",
            "absolutePath": str(path.resolve()),
        })
    return files


# ── Input validation helpers ───────────────────────────────────────────────────

def _valid_url(url: str) -> bool:
    return url.startswith(("http://", "https://"))


def _attr(v: str) -> str:
    """Escape a string for use in an HTML attribute value, preserving newlines as &#10;."""
    return html.escape(v, quote=True).replace('\r', '').replace('\n', '&#10;')


def _safe_priority(raw: str) -> str:
    return raw if raw in _VALID_PRIORITIES else "medium"


def _safe_ref(headers: Any, fallback: str) -> str:
    """Extract a safe same-origin redirect path from the Referer header."""
    ref = headers.get("Referer", "")
    path = urllib.parse.urlparse(ref).path
    return path if path.startswith("/") else fallback


# ── Shared HTML helpers ────────────────────────────────────────────────────────

COMMON_CSS = """
    :root {
      color-scheme: light;
      --bg: #f4efe6;
      --panel: rgba(255,255,255,0.78);
      --text: #1a1814;
      --muted: #665f56;
      --line: rgba(26,24,20,0.12);
      --accent: #b35c2e;
      --accent-dark: #7f3714;
      --success: #1f7a43;
      --error: #b42318;
      --blue: #1d6fa4;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: Georgia, "Times New Roman", serif;
      color: var(--text);
      background:
        radial-gradient(circle at top left, rgba(179,92,46,0.18), transparent 28%),
        radial-gradient(circle at bottom right, rgba(80,110,88,0.18), transparent 24%),
        linear-gradient(135deg, #f8f3ea, var(--bg));
      min-height: 100vh;
    }
    .navbar {
      display: flex; align-items: center; gap: 6px;
      padding: 11px 28px;
      background: rgba(255,255,255,0.90); backdrop-filter: blur(14px);
      border-bottom: 1px solid var(--line); position: sticky; top: 0; z-index: 200;
      box-shadow: 0 1px 12px rgba(46,31,18,0.07);
    }
    .nav-brand { font-size: 1.2rem; font-weight: 700; color: var(--accent); text-decoration: none; letter-spacing: -0.03em; margin-right: 12px; }
    .nav-links { display: flex; gap: 3px; }
    .nav-item { padding: 6px 16px; border-radius: 999px; text-decoration: none; color: var(--muted); font-size: 0.88rem; font-weight: 600; transition: background 0.15s, color 0.15s; }
    .nav-item:hover { background: rgba(179,92,46,0.09); color: var(--accent); }
    .nav-item.active { background: rgba(179,92,46,0.14); color: var(--accent); }
    .wrap { max-width: 1040px; margin: 0 auto; padding: 36px 20px 64px; }
    .hero { display: grid; gap: 10px; margin-bottom: 24px; }
    h1 { margin: 0; font-size: clamp(1.8rem, 4vw, 3.4rem); line-height: 1; letter-spacing: -0.04em; }
    h2 { margin: 0 0 14px; font-size: 1.1rem; }
    .lead { max-width: 720px; color: var(--muted); font-size: 1rem; line-height: 1.6; margin: 0; }
    .panel { backdrop-filter: blur(10px); background: var(--panel); border: 1px solid var(--line); border-radius: 22px; padding: 22px; box-shadow: 0 18px 50px rgba(46,31,18,0.09); }
    .status { padding: 11px 14px; border-radius: 12px; font-size: 0.93rem; margin-bottom: 14px; }
    .status.success { background: rgba(31,122,67,0.10); color: var(--success); }
    .status.error   { background: rgba(180,35,24,0.10);  color: var(--error); }
    button, .btn {
      appearance: none; border: 0; border-radius: 999px;
      padding: 10px 20px; font: inherit; font-size: 0.9rem; font-weight: 700;
      cursor: pointer; color: #fff;
      background: linear-gradient(135deg, var(--accent), var(--accent-dark));
      text-decoration: none; display: inline-flex; align-items: center; gap: 6px;
      transition: opacity 0.15s;
    }
    button:hover, .btn:hover { opacity: 0.87; }
    .btn-secondary { color: var(--text); background: rgba(26,24,20,0.08); }
    .btn-sm { padding: 5px 13px; font-size: 0.82rem; }
    .btn-danger { background: linear-gradient(135deg, #b42318, #7a1610); }
    .btn-blue { background: linear-gradient(135deg, #1d6fa4, #135278); }
    input[type="text"], input[type="url"], input[type="password"], input[type="date"], input[type="number"], input[type="time"], input[type="email"], textarea, select {
      width: 100%; padding: 10px 14px;
      border: 1px solid var(--line); border-radius: 12px;
      background: rgba(255,255,255,0.92); font: inherit; color: var(--text);
    }
    textarea { resize: vertical; min-height: 68px; }
    label { font-size: 0.88rem; font-weight: 700; display: block; margin-bottom: 4px; }
    .field { display: grid; gap: 5px; }
    .hint { color: var(--muted); font-size: 0.85rem; line-height: 1.5; }
    .row2 { display: grid; grid-template-columns: 1fr 1fr; gap: 14px; }
    .row3 { display: grid; grid-template-columns: 1fr 1fr 1fr; gap: 14px; }
    /* Modal */
    .modal-overlay { display: none; position: fixed; inset: 0; z-index: 500; background: rgba(26,24,20,0.48); backdrop-filter: blur(5px); align-items: center; justify-content: center; }
    .modal-overlay.open { display: flex; }
    .modal { background: #faf7f2; border-radius: 22px; padding: 28px; width: min(580px, calc(100vw - 32px)); max-height: calc(100vh - 60px); overflow-y: auto; box-shadow: 0 36px 90px rgba(46,31,18,0.24); display: grid; gap: 16px; }
    .modal-title { font-size: 1.2rem; font-weight: 700; margin: 0; }
    .modal-fields { display: grid; gap: 13px; }
    .modal-footer { display: flex; gap: 10px; justify-content: flex-end; flex-wrap: wrap; margin-top: 4px; }
    .pw-wrap { position: relative; }
    .pw-wrap input { padding-right: 68px; }
    .pw-toggle { position: absolute; right: 10px; top: 50%; transform: translateY(-50%); background: none; color: var(--muted); padding: 3px 8px; font-size: 0.78rem; border-radius: 6px; border: 1px solid var(--line); }
    /* Tables */
    .data-table { width: 100%; border-collapse: collapse; }
    .data-table th { text-align: left; padding: 9px 14px; font-size: 0.82rem; color: var(--muted); border-bottom: 2px solid var(--line); white-space: nowrap; }
    .data-table td { padding: 11px 14px; border-bottom: 1px solid var(--line); vertical-align: middle; }
    .data-table tr:last-child td { border-bottom: 0; }
    .actions-cell { white-space: nowrap; }
    .actions-cell > * { margin-right: 5px; }
    /* Badges */
    .badge { display: inline-block; font-size: 0.7rem; font-weight: 700; padding: 2px 9px; border-radius: 999px; vertical-align: middle; margin-left: 5px; }
    .badge-hidden { background: rgba(180,35,24,0.1); color: var(--error); }
    .badge-project { background: rgba(29,111,164,0.12); color: var(--blue); }
    .badge-high   { background: rgba(180,35,24,0.12); color: var(--error); }
    .badge-medium { background: rgba(179,92,46,0.12); color: var(--accent); }
    .badge-low    { background: rgba(31,122,67,0.10); color: var(--success); }
    .badge-pending     { background: rgba(26,24,20,0.08); color: var(--muted); }
    .badge-in_progress { background: rgba(179,92,46,0.12); color: var(--accent); }
    .badge-done        { background: rgba(31,122,67,0.10); color: var(--success); }
    .row-done td { opacity: 0.55; }
    .row-done td .actions-cell { opacity: 1; }
    .row-hidden { opacity: 0.5; }
    .url-cell { font-family: "Courier New", monospace; font-size: 0.76rem; color: var(--muted); max-width: 200px; word-break: break-all; }
    .empty-row td { color: var(--muted); font-style: italic; text-align: center; padding: 32px; }
    .locked-cell { color: var(--muted); font-size: 0.78rem; font-style: italic; white-space: nowrap; }
    /* Section header */
    .sec-header { display: flex; align-items: center; justify-content: space-between; margin-bottom: 16px; flex-wrap: wrap; gap: 10px; }
    /* Back link */
    .back-link { color: var(--muted); font-size: 0.88rem; text-decoration: none; display: inline-flex; align-items: center; gap: 5px; margin-bottom: 18px; }
    .back-link:hover { color: var(--accent); }
    /* Project cards */
    .project-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(300px, 1fr)); gap: 18px; }
    .project-card { display: grid; gap: 10px; padding: 20px; border-radius: 18px; background: rgba(255,255,255,0.8); border: 1px solid var(--line); text-decoration: none; color: var(--text); transition: box-shadow 0.2s, transform 0.15s; }
    .project-card:hover { box-shadow: 0 10px 30px rgba(46,31,18,0.13); transform: translateY(-2px); }
    .project-card-name { font-weight: 700; font-size: 1.05rem; color: var(--accent); }
    .project-card-desc { color: var(--muted); font-size: 0.88rem; line-height: 1.5; }
    .project-card-folder { font-family: "Courier New", monospace; font-size: 0.76rem; color: var(--muted); }
    .project-card-stats { display: flex; gap: 12px; flex-wrap: wrap; }
    .stat-pill { font-size: 0.78rem; font-weight: 700; padding: 3px 11px; border-radius: 999px; }
    /* Stats bar */
    .stats-bar { display: flex; gap: 20px; padding: 14px 18px; background: rgba(255,255,255,0.68); border: 1px solid var(--line); border-radius: 14px; margin-bottom: 24px; flex-wrap: wrap; }
    .stat-item { display: flex; flex-direction: column; align-items: center; gap: 2px; }
    .stat-num { font-size: 1.5rem; font-weight: 700; line-height: 1; }
    .stat-lbl { font-size: 0.75rem; color: var(--muted); }
    /* Folder browser */
    .folder-input-wrap { display: flex; gap: 8px; }
    .folder-input-wrap input { flex: 1; }
    .folder-breadcrumb { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; padding: 8px 12px; background: rgba(26,24,20,0.04); border-radius: 10px; font-size: 0.82rem; margin-bottom: 10px; min-height: 36px; }
    .breadcrumb-sep { color: var(--muted); }
    .breadcrumb-part { cursor: pointer; color: var(--accent); text-decoration: underline; }
    .folder-list { max-height: 260px; overflow-y: auto; display: grid; gap: 4px; }
    .folder-item { padding: 8px 12px; border-radius: 10px; cursor: pointer; font-size: 0.9rem; display: flex; align-items: center; gap: 8px; border: 1px solid transparent; transition: background 0.12s; }
    .folder-item:hover { background: rgba(179,92,46,0.08); border-color: rgba(179,92,46,0.18); }
    .folder-item .fi-name { flex: 1; }
    .folder-item .fi-arrow { color: var(--muted); font-size: 0.8rem; }
    .folder-empty { color: var(--muted); font-size: 0.88rem; font-style: italic; padding: 16px; text-align: center; }
    /* CRM board */
    .crm-board { display: grid; grid-template-columns: repeat(4,1fr); gap: 16px; align-items: start; }
    .crm-col { border-radius: 18px; border: 1px solid var(--line); overflow: hidden; background: rgba(255,255,255,0.55); }
    .crm-col-hd { padding: 12px 16px; font-weight: 700; font-size: .82rem; display: flex; justify-content: space-between; align-items: center; letter-spacing: .04em; text-transform: uppercase; }
    .crm-col-hd-contact   { background: rgba(26,24,20,0.07);  color: var(--muted); }
    .crm-col-hd-lead      { background: rgba(179,92,46,0.14); color: var(--accent); }
    .crm-col-hd-qualified { background: rgba(29,111,164,0.14);color: var(--blue); }
    .crm-col-hd-converted { background: rgba(31,122,67,0.14); color: var(--success); }
    .crm-col-body { padding: 8px; display: grid; gap: 8px; min-height: 80px; }
    .crm-card { background: #fff; border-radius: 12px; padding: 14px 16px; border: 1px solid var(--line); box-shadow: 0 2px 8px rgba(46,31,18,0.06); display: grid; gap: 5px; }
    .crm-card-name { font-weight: 700; font-size: .95rem; color: var(--text); }
    .crm-card-co   { font-size: .8rem; color: var(--accent); font-weight: 600; }
    .crm-card-meta { font-size: .78rem; color: var(--muted); display: grid; gap: 2px; }
    .crm-card-acts { display: flex; gap: 6px; flex-wrap: wrap; margin-top: 6px; }
    .crm-empty { color: var(--muted); font-size: .82rem; font-style: italic; padding: 16px; text-align: center; }
    @media (max-width: 900px) { .crm-board { grid-template-columns: 1fr 1fr; } }
    @media (max-width: 540px) { .crm-board { grid-template-columns: 1fr; } }
    /* Status tags (To-Do) */
    .status-tags { display: flex; gap: 5px; margin-top: 7px; flex-wrap: wrap; }
    .stag { font-size: 0.71rem; font-weight: 700; padding: 2px 9px; border-radius: 999px; cursor: pointer; border: 1.5px solid transparent; opacity: 0.38; transition: opacity 0.15s, background 0.15s; user-select: none; }
    .stag:hover { opacity: 0.7; }
    .stag.stag-active { opacity: 1; }
    .stag-pending  { background: rgba(26,24,20,0.06);   color: var(--muted);   border-color: var(--muted); }
    .stag-pending.stag-active  { background: rgba(26,24,20,0.12); }
    .stag-in_progress { background: rgba(179,92,46,0.10); color: var(--accent);  border-color: var(--accent); }
    .stag-in_progress.stag-active { background: rgba(179,92,46,0.22); }
    .stag-done     { background: rgba(31,122,67,0.08);  color: var(--success); border-color: var(--success); }
    .stag-done.stag-active     { background: rgba(31,122,67,0.18); }
    /* Links table simplified */
    .link-cred { font-family: "Courier New", monospace; font-size: 0.78rem; color: var(--muted); display: inline-block; }
    .link-cred-pw { letter-spacing: 0.12em; }
    @media (max-width: 700px) { .row2, .row3 { grid-template-columns: 1fr; } .data-table thead { display: none; } .data-table tr { display: block; padding: 10px 0; border-bottom: 1px solid var(--line); } .data-table td { display: block; padding: 3px 14px; border: 0; } }
"""


def _navbar(active: str) -> str:
    def cls(name: str) -> str:
        return ' class="nav-item active"' if active == name else ' class="nav-item"'
    return f"""
  <nav class="navbar">
    <a href="/" class="nav-brand">Shazana</a>
    <div class="nav-links">
      <a href="/"        {cls('upload')}>Upload</a>
      <a href="/crm"     {cls('crm')}>CRM</a>
      <a href="/projects"{cls('projects')}>Projects</a>
      <a href="/todos"   {cls('todos')}>To-Do</a>
      <a href="/links"   {cls('links')}>Manage Links</a>
    </div>
  </nav>"""


def _head(title: str) -> str:
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{html.escape(title)}</title>
  <style>{COMMON_CSS}</style>
</head>
<body>"""


def _status_markup(message: str, is_error: bool) -> str:
    if not message:
        return ""
    tone = "error" if is_error else "success"
    return f'<div class="status {tone}">{html.escape(message)}</div>'


# ── Link table (shared by Manage Links + Project detail) ───────────────────────

def _links_table_html(links: list[dict], show_project: bool = False) -> str:
    """
    show_project=True  → Manage Links: project-linked rows locked (no delete).
    show_project=False → Project detail: all rows deleteable.
    """
    if not links:
        return '<table class="data-table"><tbody><tr class="empty-row"><td colspan="4">No links yet.</td></tr></tbody></table>'

    rows = []
    for lnk in links:
        lid            = lnk["id"]
        is_project_lnk = lnk.get("project_id") is not None
        hidden_badge   = '<span class="badge badge-hidden">Hidden</span>' if lnk["hidden"] else ""
        project_badge  = (
            f'<span class="badge badge-project">{html.escape(lnk.get("project_name") or "")}</span>'
            if show_project and lnk.get("project_name") else ""
        )
        vis_label = "Show" if lnk["hidden"] else "Hide"

        # Credentials display
        uname = lnk.get("username") or ""
        pw    = lnk.get("password") or ""
        cred_html = ""
        if uname or pw:
            cred_html = '<div style="margin-top:5px;display:flex;flex-direction:column;gap:2px">'
            if uname:
                cred_html += f'<span class="link-cred">&#128100; {html.escape(uname)}</span>'
            if pw:
                cred_html += (
                    f'<span class="link-cred">'
                    f'<span class="link-cred-pw" id="pw-{lid}">••••••••</span>'
                    f' <button type="button" data-shown="0" onclick="toggleLinkPw({lid},this)" '
                    f'style="background:none;border:1px solid var(--line);color:var(--muted);'
                    f'padding:1px 7px;font-size:0.7rem;border-radius:5px;cursor:pointer">Show</button>'
                    f'<span style="display:none" id="pw-val-{lid}">{html.escape(pw)}</span>'
                    f'</span>'
                )
            cred_html += '</div>'

        # Delete control
        if show_project and is_project_lnk:
            delete_cell = (
                f'<span class="locked-cell" title="Delete from the project page">'
                f'&#128274; {html.escape(lnk.get("project_name") or "project")}</span>'
            )
        else:
            delete_cell = f"""<form method="post" action="/links/delete" style="display:inline"
                onsubmit="return confirm('Delete this link?')">
                <input type="hidden" name="id" value="{lid}">
                <button type="submit" class="btn btn-sm btn-danger">Delete</button>
              </form>"""

        rows.append(f"""
          <tr class="{'row-hidden' if lnk['hidden'] else ''}">
            <td>
              <a href="{html.escape(lnk['url'], quote=True)}" target="_blank" rel="noreferrer"
                 style="color:var(--accent);font-weight:700;text-decoration:none">{html.escape(lnk['title'])}</a>
              {hidden_badge}{project_badge}
              {cred_html}
            </td>
            <td class="actions-cell">
              <button type="button" class="btn btn-sm btn-secondary edit-link-btn"
                data-id="{lid}"
                data-title="{_attr(lnk['title'])}"
                data-url="{_attr(lnk['url'])}"
                data-purpose="{_attr(lnk.get('purpose') or '')}"
                data-username="{_attr(uname)}"
                data-password="{_attr(pw)}"
              >Edit</button>
              <form method="post" action="/links/toggle" style="display:inline">
                <input type="hidden" name="id" value="{lid}">
                <button type="submit" class="btn btn-sm btn-secondary">{vis_label}</button>
              </form>
              {delete_cell}
            </td>
          </tr>""")

    return f"""
      <table class="data-table">
        <thead><tr><th>Link</th><th>Actions</th></tr></thead>
        <tbody>{''.join(rows)}</tbody>
      </table>
      <script>
        function toggleLinkPw(lid, btn) {{
          var dot   = document.getElementById('pw-' + lid);
          var val   = document.getElementById('pw-val-' + lid);
          var shown = btn.getAttribute('data-shown') === '1';
          dot.textContent  = shown ? '••••••••' : val.textContent;
          btn.textContent  = shown ? 'Show' : 'Hide';
          btn.setAttribute('data-shown', shown ? '0' : '1');
        }}
      </script>"""


def _link_modal_html(form_action: str) -> str:
    return f"""
  <div class="modal-overlay" id="link-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title" id="lm-title">Add Link</p>
      <form method="post" action="{form_action}" id="link-form">
        <input type="hidden" name="id" id="lm-id">
        <div class="modal-fields">
          <div class="row2">
            <div class="field"><label>Title *</label><input type="text" name="title" id="lm-title-f" required placeholder="e.g. Admin Panel"></div>
            <div class="field"><label>URL *</label><input type="url" name="url" id="lm-url" required placeholder="https://…"></div>
          </div>
          <div class="field"><label>Purpose</label><textarea name="purpose" id="lm-purpose" placeholder="What this link is for…"></textarea></div>
          <div class="row2">
            <div class="field"><label>Username (optional)</label><input type="text" name="username" id="lm-username" autocomplete="off" placeholder="user@example.com"></div>
            <div class="field"><label>Password (optional)</label>
              <div class="pw-wrap">
                <input type="password" name="password" id="lm-password" autocomplete="off" placeholder="••••••••">
                <button type="button" class="pw-toggle" onclick="togglePw(this)">Show</button>
              </div>
            </div>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeLinkModal()">Cancel</button>
          <button type="submit" id="lm-submit">Add Link</button>
        </div>
      </form>
    </div>
  </div>
  <script>
    function closeLinkModal() {{ document.getElementById('link-modal').classList.remove('open'); }}
    function openLinkModal(mode, data) {{
      const isEdit = mode === 'edit';
      document.getElementById('lm-title').textContent  = isEdit ? 'Edit Link' : 'Add Link';
      document.getElementById('lm-submit').textContent = isEdit ? 'Save Changes' : 'Add Link';
      document.getElementById('link-form').action      = isEdit ? '/links/edit' : '{form_action}';
      document.getElementById('lm-id').value       = (data && data.id)       || '';
      document.getElementById('lm-title-f').value  = (data && data.title)    || '';
      document.getElementById('lm-url').value       = (data && data.url)      || '';
      document.getElementById('lm-purpose').value   = (data && data.purpose)  || '';
      document.getElementById('lm-username').value  = (data && data.username) || '';
      document.getElementById('lm-password').value  = (data && data.password) || '';
      document.getElementById('link-modal').classList.add('open');
      document.getElementById('lm-title-f').focus();
    }}
    function togglePw(btn) {{
      const inp = btn.previousElementSibling;
      const show = inp.type === 'password';
      inp.type = show ? 'text' : 'password';
      btn.textContent = show ? 'Hide' : 'Show';
    }}
    document.getElementById('link-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('link-modal')) closeLinkModal();
    }});
    document.addEventListener('keydown', e => {{ if (e.key === 'Escape') closeLinkModal(); }});
    document.querySelectorAll('.edit-link-btn').forEach(btn => {{
      btn.addEventListener('click', () => openLinkModal('edit', btn.dataset));
    }});
  </script>"""


# ── Folder browser modal ───────────────────────────────────────────────────────

def _folder_browser_modal_script() -> str:
    # Not an f-string — regular {} braces are safe here
    return r"""
  <style>
    #folder-browser-modal .modal { max-width: 480px; }
    #folder-browser-modal { z-index: 600; }
  </style>
  <div class="modal-overlay" id="folder-browser-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title">Select Folder</p>
      <div class="folder-breadcrumb" id="fb-breadcrumb"></div>
      <div class="folder-list" id="fb-list"><div class="folder-empty">Loading…</div></div>
      <div class="modal-footer" style="margin-top:12px">
        <button type="button" class="btn btn-secondary" onclick="closeFolderBrowser()">Cancel</button>
        <button type="button" class="btn" onclick="selectCurrentFolder()">Select This Folder</button>
      </div>
    </div>
  </div>
  <script>
    var fbCurrentPath = '/home/waheed';

    function openFolderBrowser() {
      document.getElementById('folder-browser-modal').classList.add('open');
      fbNavigate('/home/waheed');
    }
    function closeFolderBrowser() {
      document.getElementById('folder-browser-modal').classList.remove('open');
    }
    function selectCurrentFolder() {
      var inp = document.getElementById('pm-folder');
      if (inp) inp.value = fbCurrentPath;
      closeFolderBrowser();
    }

    function fbSetMessage(container, text) {
      // FIX: use textContent to prevent XSS from server-supplied strings
      container.innerHTML = '';
      var div = document.createElement('div');
      div.className = 'folder-empty';
      div.textContent = text;
      container.appendChild(div);
    }

    function fbNavigate(path) {
      fbCurrentPath = path;
      renderBreadcrumb(path);
      var list = document.getElementById('fb-list');
      fbSetMessage(list, 'Loading…');

      fetch('/api/folders?path=' + encodeURIComponent(path))
        .then(function(r) { return r.json(); })
        .then(function(data) {
          list.innerHTML = '';
          if (data.error) { fbSetMessage(list, data.error); return; }
          var folders = data.folders || [];
          if (!folders.length) { fbSetMessage(list, 'No subdirectories here.'); return; }
          folders.forEach(function(f) {
            var fullPath = path.replace(/\/+$/, '') + '/' + f;
            var row = document.createElement('div');
            row.className = 'folder-item';
            row.onclick = function() { fbNavigate(fullPath); };

            var icon = document.createElement('span');
            icon.textContent = '📁'; // 📁
            icon.style.fontSize = '1.1rem';

            var nameSpan = document.createElement('span');
            nameSpan.className = 'fi-name';
            nameSpan.textContent = f;           // textContent — no XSS

            var arrow = document.createElement('span');
            arrow.className = 'fi-arrow';
            arrow.textContent = '›';

            row.appendChild(icon);
            row.appendChild(nameSpan);
            row.appendChild(arrow);
            list.appendChild(row);
          });
        })
        .catch(function() { fbSetMessage(list, 'Failed to load folders.'); });
    }

    function renderBreadcrumb(path) {
      var bc = document.getElementById('fb-breadcrumb');
      bc.innerHTML = '';
      var root = '/home/waheed';

      function addPart(label, target) {
        var span = document.createElement('span');
        span.className = 'breadcrumb-part';
        span.textContent = label;              // textContent — no XSS
        span.onclick = function() { fbNavigate(target); };
        bc.appendChild(span);
      }
      function addSep() {
        var sep = document.createElement('span');
        sep.className = 'breadcrumb-sep';
        sep.textContent = '/';
        bc.appendChild(sep);
      }

      addPart('waheed', root);
      var rel = path.startsWith(root) ? path.slice(root.length) : '';
      var parts = rel.split('/').filter(Boolean);
      var cur = root;
      parts.forEach(function(part) {
        cur += '/' + part;
        addSep();
        addPart(part, cur);
      });
    }
  </script>"""


# ── Upload page ────────────────────────────────────────────────────────────────

def render_upload_page(message: str = "", is_error: bool = False) -> bytes:
    files = list_uploads()
    cards = []
    for item in files:
        cards.append(f"""
            <li class="file-card">
              <form method="post" action="/delete" class="inline-form delete-form" onsubmit="return confirm('Delete {html.escape(item['name'], quote=True)}?');">
                <input type="hidden" name="filename" value="{html.escape(item['name'], quote=True)}">
                <button type="submit" class="delete-x" title="Delete">x</button>
              </form>
              <a href="{html.escape(item['url'])}" target="_blank" rel="noreferrer">{html.escape(item['name'])}</a>
              <span>{html.escape(item['sizeLabel'])}</span>
              <span>{html.escape(item['updatedAt'])}</span>
              <div class="path-row">
                <span class="path-text">{html.escape(item['absolutePath'])}</span>
                <button type="button" class="copy-btn" data-path="{html.escape(item['absolutePath'], quote=True)}">Copy</button>
              </div>
            </li>""")

    body = _head("Shazana Uploads") + _navbar("upload") + f"""
  <style>
    .upload-grid {{ display: grid; grid-template-columns: minmax(0,1.1fr) minmax(280px,0.9fr); gap: 22px; }}
    form {{ display: grid; gap: 16px; }}
    .inline-form {{ display: block; }}
    .drop {{ border: 2px dashed rgba(179,92,46,0.35); border-radius: 18px; padding: 28px 18px; background: rgba(255,255,255,0.68); text-align: center; transition: border-color 0.2s, background 0.2s; }}
    .drop.paste-ready {{ border-color: var(--accent); background: rgba(255,255,255,0.92); }}
    .preview {{ display: none; gap: 12px; padding: 14px; border: 1px solid var(--line); border-radius: 18px; background: rgba(255,255,255,0.76); }}
    .preview.visible {{ display: grid; }}
    .preview-stage {{ position: relative; width: fit-content; max-width: 100%; margin: 0 auto; cursor: crosshair; }}
    .preview img {{ display: block; width: auto; max-width: 100%; max-height: 320px; border-radius: 12px; background: #f3eee5; }}
    .crop-box {{ position: absolute; border: 2px solid var(--accent); background: rgba(179,92,46,0.18); display: none; pointer-events: none; }}
    .crop-box.visible {{ display: block; }}
    .actions {{ display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }}
    input[type="file"] {{ width: 100%; font: inherit; color: var(--muted); }}
    .secondary {{ color: var(--text); background: rgba(26,24,20,0.08); }}
    .delete-form {{ position: absolute; top: 10px; right: 12px; margin: 0; }}
    .delete-x {{ padding: 0; border: 0; background: transparent; color: var(--muted); font: inherit; font-size: 1.1rem; font-weight: 700; line-height: 1; }}
    .delete-x:hover {{ color: var(--error); }}
    .files {{ list-style: none; padding: 0; margin: 0; display: grid; gap: 12px; }}
    .file-card {{ display: grid; gap: 4px; padding: 14px 16px; border-radius: 16px; background: rgba(255,255,255,0.76); border: 1px solid var(--line); position: relative; }}
    .file-card a {{ color: var(--text); font-weight: 700; text-decoration: none; word-break: break-word; }}
    .file-card span {{ color: var(--muted); font-size: 0.9rem; }}
    .path-row {{ display: flex; align-items: center; gap: 8px; margin-top: 2px; }}
    .path-text {{ font-family: "Courier New",monospace; font-size: 0.79rem; color: var(--muted); word-break: break-all; flex: 1; }}
    .copy-btn {{ flex-shrink: 0; padding: 4px 12px; border-radius: 999px; font-size: 0.79rem; font-weight: 700; background: rgba(26,24,20,0.08); color: var(--text); cursor: pointer; border: 0; }}
    .copy-btn:hover {{ background: rgba(26,24,20,0.15); }}
    .copy-btn.copied {{ background: rgba(31,122,67,0.15); color: var(--success); }}
    @media (max-width: 820px) {{ .upload-grid {{ grid-template-columns: 1fr; }} }}
  </style>
  <main class="wrap">
    <section class="hero">
      <h1>Upload Anything</h1>
      <p class="lead">Drop a file here, store it on this server, and access it later from the uploads list.</p>
    </section>
    <section class="upload-grid">
      <div class="panel">
        {_status_markup(message, is_error)}
        <form method="post" action="/upload" enctype="multipart/form-data">
          <div class="drop" id="drop-zone" tabindex="0" title="Click and paste a screenshot">
            <input type="file" id="file-input" name="file" required>
            <div class="hint">Choose a file, or click here and press <kbd>Ctrl</kbd>+<kbd>V</kbd> to paste a screenshot.</div>
          </div>
          <div class="field">
            <label for="filename-input">Save as</label>
            <input type="text" id="filename-input" name="filename" placeholder="Enter a filename">
          </div>
          <div class="preview" id="image-preview">
            <div class="preview-stage" id="preview-stage">
              <img id="preview-image" alt="Preview">
              <div class="crop-box" id="crop-box"></div>
            </div>
            <span id="preview-caption"></span>
          </div>
          <div class="actions">
            <button type="submit">Upload File</button>
            <button type="button" id="edit-image" class="secondary">Edit</button>
            <button type="button" id="apply-crop" class="secondary">Apply Crop</button>
            <button type="button" id="cancel-upload" class="secondary">Cancel</button>
          </div>
          <div class="hint">Maximum: {human_size(MAX_UPLOAD_BYTES)}.</div>
        </form>
      </div>
      <div class="panel">
        <h2>Uploaded Files</h2>
        <ul class="files">{''.join(cards) or '<li class="file-card"><span>No uploads yet.</span></li>'}</ul>
      </div>
    </section>
  </main>
  <script>
    const dropZone=document.getElementById("drop-zone"),fileInput=document.getElementById("file-input"),
    filenameInput=document.getElementById("filename-input"),previewBox=document.getElementById("image-preview"),
    previewStage=document.getElementById("preview-stage"),previewImage=document.getElementById("preview-image"),
    cropBox=document.getElementById("crop-box"),previewCaption=document.getElementById("preview-caption"),
    editImageButton=document.getElementById("edit-image"),applyCropButton=document.getElementById("apply-crop"),
    cancelUploadButton=document.getElementById("cancel-upload"),previewTypes=new Set(["image/png","image/jpeg","image/gif"]);
    let currentUploadFile=null,cropMode=false,isDraggingCrop=false,cropSelection=null;
    const setActionVisibility=()=>{{const e=currentUploadFile&&previewTypes.has(currentUploadFile.type);if(editImageButton)editImageButton.hidden=!e;if(applyCropButton)applyCropButton.hidden=!e||!cropMode;}};
    const clearCropSelection=()=>{{isDraggingCrop=false;cropSelection=null;if(cropBox){{cropBox.classList.remove("visible");cropBox.style.cssText="left:0;top:0;width:0;height:0";}}}};
    const setCropMode=(e)=>{{cropMode=e;if(previewStage)previewStage.style.cursor=e?"crosshair":"default";if(!e)clearCropSelection();if(editImageButton)editImageButton.textContent=e?"Editing":"Edit";setActionVisibility();}};
    const clearPreview=()=>{{if(!previewBox||!previewImage)return;previewBox.classList.remove("visible");previewImage.removeAttribute("src");if(previewCaption)previewCaption.textContent="";currentUploadFile=null;setCropMode(false);setActionVisibility();}};
    const resetUploadSelection=()=>{{if(fileInput)fileInput.value="";if(filenameInput)filenameInput.value="";clearPreview();}};
    const syncFileInput=(f)=>{{if(!fileInput)return;const dt=new DataTransfer();dt.items.add(f);fileInput.files=dt.files;currentUploadFile=f;setActionVisibility();}};
    const updatePreview=(f)=>{{if(!previewBox||!f){{clearPreview();return;}}currentUploadFile=f;if(!previewTypes.has(f.type)){{setCropMode(false);setActionVisibility();clearPreview();return;}}const r=new FileReader();r.addEventListener("load",()=>{{previewImage.src=typeof r.result==="string"?r.result:"";if(previewCaption)previewCaption.textContent=`Preview: ${{f.name}}`;previewBox.classList.add("visible");setCropMode(false);setActionVisibility();}});r.readAsDataURL(f);}};
    const randomToken=()=>Math.random().toString(36).slice(2,10);
    const deriveExt=(f)=>{{if(f.name&&f.name.includes("."))return f.name.split(".").pop().toLowerCase();if(f.type&&f.type.includes("/")){{const s=f.type.split("/").pop().toLowerCase();return s==="jpeg"?"jpg":s;}}return "bin";}};
    const buildFilename=(f)=>`upload-${{randomToken()}}.${{deriveExt(f)}}`;
    const replaceExt=(n,e)=>`${{(n.replace(/[.][^.]+$/,""))||"upload"}}.${{e}}`;
    const clampCrop=()=>{{if(!previewImage.clientWidth)return null;const l=parseFloat(cropBox?.style.left||"0"),t=parseFloat(cropBox?.style.top||"0"),w=parseFloat(cropBox?.style.width||"0"),h=parseFloat(cropBox?.style.height||"0");const x=Math.max(0,Math.min(l,previewImage.clientWidth)),y=Math.max(0,Math.min(t,previewImage.clientHeight)),cw=Math.max(0,Math.min(w,previewImage.clientWidth-x)),ch=Math.max(0,Math.min(h,previewImage.clientHeight-y));return(cw<4||ch<4)?null:{{x,y,width:cw,height:ch}};}};
    const updateCropBox=(s)=>{{cropSelection=s;if(!cropBox)return;cropBox.classList.add("visible");cropBox.style.left=`${{s.x}}px`;cropBox.style.top=`${{s.y}}px`;cropBox.style.width=`${{s.width}}px`;cropBox.style.height=`${{s.height}}px`;}};
    const setFilename=(f)=>{{if(filenameInput&&!filenameInput.value.trim())filenameInput.value=buildFilename(f);}};
    if(fileInput)fileInput.addEventListener("change",()=>{{const f=fileInput.files&&fileInput.files[0];if(!f){{clearPreview();return;}}currentUploadFile=f;setFilename(f);updatePreview(f);}});
    if(dropZone){{dropZone.addEventListener("click",()=>dropZone.focus());dropZone.addEventListener("focus",()=>dropZone.classList.add("paste-ready"));dropZone.addEventListener("blur",()=>dropZone.classList.remove("paste-ready"));dropZone.addEventListener("paste",e=>{{const items=e.clipboardData&&e.clipboardData.items;if(!items)return;for(const i of items){{if(i.kind!=="file"||!i.type.startsWith("image/"))continue;const b=i.getAsFile();if(!b)continue;const ext=b.type.split("/")[1]||"png";const cf=new File([b],`pasted-image.${{ext}}`,{{type:b.type}});syncFileInput(cf);setFilename(cf);updatePreview(cf);e.preventDefault();break;}}}});}}
    if(editImageButton)editImageButton.addEventListener("click",()=>{{if(!currentUploadFile||!previewTypes.has(currentUploadFile.type))return;setCropMode(!cropMode);}});
    if(previewStage)previewStage.addEventListener("pointerdown",e=>{{if(!cropMode||!previewImage.src)return;const r=previewImage.getBoundingClientRect();const x=Math.max(0,Math.min(e.clientX-r.left,r.width)),y=Math.max(0,Math.min(e.clientY-r.top,r.height));isDraggingCrop=true;previewStage.dataset.cropStartX=x;previewStage.dataset.cropStartY=y;updateCropBox({{x,y,width:0,height:0}});}});
    window.addEventListener("pointermove",e=>{{if(!cropMode||!isDraggingCrop||!previewStage)return;const r=previewImage.getBoundingClientRect();const sx=Number(previewStage.dataset.cropStartX||0),sy=Number(previewStage.dataset.cropStartY||0);const cx=Math.max(0,Math.min(e.clientX-r.left,r.width)),cy=Math.max(0,Math.min(e.clientY-r.top,r.height));updateCropBox({{x:Math.min(sx,cx),y:Math.min(sy,cy),width:Math.abs(cx-sx),height:Math.abs(cy-sy)}});}});
    window.addEventListener("pointerup",()=>{{isDraggingCrop=false;}});
    if(applyCropButton)applyCropButton.addEventListener("click",async()=>{{const sel=clampCrop();if(!currentUploadFile||!sel){{if(previewCaption)previewCaption.textContent="Draw a crop area first.";return;}}if(!previewImage.complete||!previewImage.naturalWidth){{if(previewCaption)previewCaption.textContent="Still loading…";return;}}const src=currentUploadFile.type||"image/png",out=src==="image/gif"?"image/png":src,ext=out==="image/jpeg"?"jpg":out.split("/").pop();const sx=previewImage.naturalWidth/previewImage.clientWidth,sy=previewImage.naturalHeight/previewImage.clientHeight;const cv=document.createElement("canvas");cv.width=Math.max(1,Math.round(sel.width*sx));cv.height=Math.max(1,Math.round(sel.height*sy));const ctx=cv.getContext("2d");if(!ctx){{if(previewCaption)previewCaption.textContent="Crop unavailable.";return;}}ctx.drawImage(previewImage,Math.round(sel.x*sx),Math.round(sel.y*sy),Math.round(sel.width*sx),Math.round(sel.height*sy),0,0,cv.width,cv.height);let url="";try{{url=cv.toDataURL(out);}}catch{{url=cv.toDataURL("image/png");}}if(!url)return;const blob=await(await fetch(url)).blob();const cf=new File([blob],replaceExt(currentUploadFile.name,ext||"png"),{{type:out}});syncFileInput(cf);if(filenameInput&&filenameInput.value.trim())filenameInput.value=replaceExt(filenameInput.value.trim(),ext||"png");previewImage.src=url;previewBox.classList.add("visible");currentUploadFile=cf;setCropMode(false);setActionVisibility();if(previewCaption)previewCaption.textContent=`Cropped: ${{cf.name}}`;}});
    if(cancelUploadButton)cancelUploadButton.addEventListener("click",()=>resetUploadSelection());
    setActionVisibility();
    document.querySelectorAll(".copy-btn").forEach(btn=>{{btn.addEventListener("click",async()=>{{const p=btn.dataset.path||"";try{{await navigator.clipboard.writeText(p);}}catch{{const ta=document.createElement("textarea");ta.value=p;ta.style.cssText="position:fixed;opacity:0";document.body.appendChild(ta);ta.select();document.execCommand("copy");document.body.removeChild(ta);}}btn.textContent="Copied!";btn.classList.add("copied");setTimeout(()=>{{btn.textContent="Copy";btn.classList.remove("copied");}},1800);}});}});
  </script>
</body></html>"""
    return body.encode("utf-8")


# ── CRM page ──────────────────────────────────────────────────────────────────

def render_crm_page(message: str = "", is_error: bool = False) -> bytes:
    all_leads = db_list_crm()

    def _budget_str(b) -> str:
        return f"AED {_fmt_money(float(b))}" if b else ""

    def _card(c: dict, stage: str) -> str:
        cid      = c["id"]
        bstr     = _budget_str(c.get("budget"))
        na       = c.get("next_action") or ""
        proj_lnk = ""
        if c.get("project_id") and c.get("project_name"):
            proj_lnk = (f'<a href="/projects/{c["project_id"]}" '
                        f'style="font-size:.78rem;color:var(--success);font-weight:700;text-decoration:none">'
                        f'&#128193; {html.escape(c["project_name"])}</a>')

        # Action buttons per stage
        acts = [f"""<button type="button" class="btn btn-sm btn-secondary edit-crm-btn"
              data-id="{cid}"
              data-name="{_attr(c['name'])}"
              data-email="{_attr(c.get('email') or '')}"
              data-phone="{_attr(c.get('phone') or '')}"
              data-company="{_attr(c.get('company') or '')}"
              data-source="{_attr(c.get('source') or '')}"
              data-interest="{_attr(c.get('interest') or '')}"
              data-budget="{_attr(str(c['budget']) if c.get('budget') else '')}"
              data-requirements="{_attr(c.get('requirements') or '')}"
              data-next="{_attr(c.get('next_action') or '')}"
              data-notes="{_attr(c.get('notes') or '')}"
            >Edit</button>"""]

        if stage in _CRM_STAGE_NEXT and stage not in ("converted", "qualified"):
            nxt_label = _CRM_STAGE_LABEL[_CRM_STAGE_NEXT[stage]]
            acts.append(f"""<form method="post" action="/crm/promote" style="display:inline">
              <input type="hidden" name="id" value="{cid}">
              <button type="submit" class="btn btn-sm btn-blue">→ {html.escape(nxt_label)}</button>
            </form>""")

        if stage == "qualified":
            acts.append(f"""<form method="post" action="/crm/convert" style="display:inline"
              onsubmit="return confirm('Convert to Project?')">
              <input type="hidden" name="id" value="{cid}">
              <button type="submit" class="btn btn-sm" style="background:linear-gradient(135deg,var(--success),#145a2e)">&#9654; Create Project</button>
            </form>""")

        acts.append(f"""<form method="post" action="/crm/delete" style="display:inline"
          onsubmit="return confirm('Delete this entry?')">
          <input type="hidden" name="id" value="{cid}">
          <button type="submit" class="btn btn-sm btn-danger">Del</button>
        </form>""")

        meta_parts = []
        if c.get("email"):    meta_parts.append(f'&#9993; {html.escape(c["email"])}')
        if c.get("phone"):    meta_parts.append(f'&#128222; {html.escape(c["phone"])}')
        if bstr:              meta_parts.append(f'&#128181; {html.escape(bstr)}')
        if na:                meta_parts.append(f'&#9654; {html.escape(na[:60])}')

        return f"""
          <div class="crm-card">
            <div class="crm-card-name">{html.escape(c['name'])}</div>
            {f'<div class="crm-card-co">{html.escape(c["company"])}</div>' if c.get("company") else ''}
            <div class="crm-card-meta">{''.join(f"<span>{p}</span>" for p in meta_parts)}</div>
            {proj_lnk}
            <div class="crm-card-acts">{''.join(acts)}</div>
          </div>"""

    cols = []
    for stage in _CRM_STAGES:
        entries = [c for c in all_leads if c["stage"] == stage]
        label   = _CRM_STAGE_LABEL[stage]
        cards_html = "".join(_card(c, stage) for c in entries) if entries else f'<div class="crm-empty">No {label.lower()}s yet.</div>'
        add_btn = "" if stage == "converted" else f"""
          <button type="button" class="btn btn-sm btn-secondary"
            onclick="openCrmModal('add', null, '{stage}')"
            style="border-radius:8px;font-size:.75rem">+ Add</button>"""
        cols.append(f"""
          <div class="crm-col">
            <div class="crm-col-hd crm-col-hd-{stage}">
              <span>{label} ({len(entries)})</span>{add_btn}
            </div>
            <div class="crm-col-body">{cards_html}</div>
          </div>""")

    body = _head("CRM — Shazana") + _navbar("crm") + f"""
  <main class="wrap">
    <section class="hero">
      <h1>CRM Pipeline</h1>
      <p class="lead">Track contacts from first touch to live project.</p>
    </section>
    {_status_markup(message, is_error)}
    <div class="crm-board">{''.join(cols)}</div>
  </main>

  <!-- CRM Add/Edit Modal -->
  <div class="modal-overlay" id="crm-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title" id="crm-modal-title">Add Contact</p>
      <form method="post" id="crm-form" action="/crm/add">
        <input type="hidden" name="id"    id="crm-id">
        <input type="hidden" name="stage" id="crm-stage" value="contact">
        <div class="modal-fields">
          <div class="row2">
            <div class="field"><label>Name *</label><input type="text" name="name" id="crm-name" required placeholder="Full name"></div>
            <div class="field"><label>Company</label><input type="text" name="company" id="crm-company" placeholder="Company / Organisation"></div>
          </div>
          <div class="row2">
            <div class="field"><label>Email</label><input type="email" name="email" id="crm-email" placeholder="name@example.com"></div>
            <div class="field"><label>Phone</label><input type="text" name="phone" id="crm-phone" placeholder="+971 50 …"></div>
          </div>
          <div class="row2">
            <div class="field"><label>Source</label>
              <select name="source" id="crm-source">
                <option value="">— Select —</option>
                <option value="Referral">Referral</option>
                <option value="Website">Website</option>
                <option value="LinkedIn">LinkedIn</option>
                <option value="Event">Event</option>
                <option value="Cold Outreach">Cold Outreach</option>
                <option value="Other">Other</option>
              </select>
            </div>
            <div class="field"><label>Budget (AED)</label><input type="number" name="budget" id="crm-budget" min="0" step="0.01" placeholder="0.00"></div>
          </div>
          <div class="field"><label>Interest / Product</label><input type="text" name="interest" id="crm-interest" placeholder="What are they interested in?"></div>
          <div class="field"><label>Requirements</label><textarea name="requirements" id="crm-requirements" placeholder="Key requirements, pain points…"></textarea></div>
          <div class="field"><label>Next Action</label><input type="text" name="next_action" id="crm-next" placeholder="e.g. Send proposal by Friday"></div>
          <div class="field"><label>Notes</label><textarea name="notes" id="crm-notes" placeholder="Any other notes…"></textarea></div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeCrmModal()">Cancel</button>
          <button type="submit" id="crm-submit">Add Contact</button>
        </div>
      </form>
    </div>
  </div>

  <script>
    var CRM_LABELS = {{"contact":"Add Contact","lead":"Add Lead","qualified":"Add Qualified","converted":""}};
    function openCrmModal(mode, data, stageHint) {{
      var isEdit = mode === 'edit';
      var stage  = (data && data.stage) || stageHint || 'contact';
      document.getElementById('crm-modal-title').textContent = isEdit ? 'Edit Entry' : (CRM_LABELS[stage] || 'Add');
      document.getElementById('crm-submit').textContent      = isEdit ? 'Save Changes' : 'Add';
      document.getElementById('crm-form').action = isEdit ? '/crm/edit' : '/crm/add';
      document.getElementById('crm-id').value           = (data && data.id)           || '';
      document.getElementById('crm-stage').value        = stage;
      document.getElementById('crm-name').value         = (data && data.name)         || '';
      document.getElementById('crm-company').value      = (data && data.company)      || '';
      document.getElementById('crm-email').value        = (data && data.email)        || '';
      document.getElementById('crm-phone').value        = (data && data.phone)        || '';
      document.getElementById('crm-source').value       = (data && data.source)       || '';
      document.getElementById('crm-budget').value       = (data && data.budget)       || '';
      document.getElementById('crm-interest').value     = (data && data.interest)     || '';
      document.getElementById('crm-requirements').value = (data && data.requirements) || '';
      document.getElementById('crm-next').value         = (data && data.next)         || '';
      document.getElementById('crm-notes').value        = (data && data.notes)        || '';
      document.getElementById('crm-modal').classList.add('open');
      document.getElementById('crm-name').focus();
    }}
    function closeCrmModal() {{ document.getElementById('crm-modal').classList.remove('open'); }}
    document.querySelectorAll('.edit-crm-btn').forEach(function(btn) {{
      btn.addEventListener('click', function() {{ openCrmModal('edit', btn.dataset, btn.dataset.stage); }});
    }});
    document.getElementById('crm-modal').addEventListener('click', function(e) {{
      if (e.target === document.getElementById('crm-modal')) closeCrmModal();
    }});
    document.addEventListener('keydown', function(e) {{
      if (e.key === 'Escape') closeCrmModal();
    }});
  </script>
</body></html>"""
    return body.encode("utf-8")


# ── Global To-Do page (read-only) ──────────────────────────────────────────────

def render_todos_global_page(project_id: int = 0, priority: str = "", status: str = "") -> bytes:
    todos    = db_list_all_todos(project_id, priority, status)
    projects = db_list_projects()

    # Build project filter options
    proj_opts = ['<option value="">All Projects</option>']
    for p in projects:
        sel = ' selected' if p["id"] == project_id else ""
        proj_opts.append(f'<option value="{p["id"]}"{sel}>{html.escape(p["name"])}</option>')

    pri_opts = ""
    for val, label in [("", "All Priorities"), ("high", "High"), ("medium", "Medium"), ("low", "Low")]:
        sel = " selected" if priority == val else ""
        pri_opts += f'<option value="{val}"{sel}>{label}</option>'

    stat_opts = ""
    for val, label in [("", "All Statuses"), ("pending", "Pending"), ("in_progress", "In Progress"), ("done", "Done")]:
        sel = " selected" if status == val else ""
        stat_opts += f'<option value="{val}"{sel}>{label}</option>'

    # Stats
    total    = len(todos)
    pending  = sum(1 for t in todos if t["status"] == "pending")
    in_prog  = sum(1 for t in todos if t["status"] == "in_progress")
    done     = sum(1 for t in todos if t["status"] == "done")

    # Build rows
    rows = []
    for t in todos:
        tid      = t["id"]
        status   = t["status"]
        pri      = t["priority"]
        due      = t.get("due_date")
        ts       = t.get("time_slot")
        due_str  = due.strftime("%b %d, %Y") if hasattr(due, "strftime") else (str(due) if due else "—")
        time_str = str(ts)[:5] if ts else ""
        row_cls  = "row-done" if status == "done" else ""
        notes_html = (
            f'<br><span style="font-size:.82rem;color:var(--muted);font-weight:400">'
            f'{html.escape(t["notes"][:100])}</span>'
        ) if t.get("notes") else ""
        due_cell = html.escape(due_str)
        if time_str:
            due_cell += f'<br><span style="font-size:.78rem;color:var(--accent)">&#128336; {html.escape(time_str)}</span>'

        def _gtag(s: str, label: str, icon: str) -> str:
            active = " stag-active" if status == s else ""
            return (
                f'<span class="stag stag-{s}{active}" '
                f'data-tid="{tid}" data-status="{s}" '
                f'onclick="setTodoStatus(this)">{icon} {label}</span>'
            )

        status_tags = (
            _gtag("pending",     "Pending",     "○") +
            _gtag("in_progress", "In Progress", "▶") +
            _gtag("done",        "Done",        "✓")
        )

        rows.append(f"""
          <tr class="{row_cls}" id="todo-row-{tid}">
            <td>
              <a href="/projects/{t['project_id']}" style="color:var(--accent);font-weight:600;text-decoration:none">
                {html.escape(t['project_name'])}
              </a>
            </td>
            <td>
              <span style="font-weight:600">{html.escape(t['title'])}</span>{notes_html}
              <div class="status-tags">{status_tags}</div>
            </td>
            <td><span class="badge badge-{pri}">{pri}</span></td>
            <td style="color:var(--muted);font-size:.85rem;white-space:nowrap">{due_cell}</td>
          </tr>""")

    table_body = "".join(rows) if rows else (
        '<tr class="empty-row"><td colspan="4">No to-dos match the current filters.</td></tr>'
    )

    body = _head("To-Do — Shazana") + _navbar("todos") + f"""
  <main class="wrap">
    <section class="hero">
      <h1>To-Do List</h1>
      <p class="lead">All tasks across every project — read-only view. Go to a project to add or edit.</p>
    </section>

    <!-- Filters -->
    <form method="get" action="/todos" style="display:flex;gap:12px;flex-wrap:wrap;margin-bottom:22px;align-items:flex-end">
      <div class="field" style="margin:0;min-width:180px">
        <label style="font-size:.82rem;margin-bottom:4px;display:block">Project</label>
        <select name="project" onchange="this.form.submit()" style="width:100%">
          {"".join(proj_opts)}
        </select>
      </div>
      <div class="field" style="margin:0;min-width:150px">
        <label style="font-size:.82rem;margin-bottom:4px;display:block">Priority</label>
        <select name="priority" onchange="this.form.submit()" style="width:100%">
          {pri_opts}
        </select>
      </div>
      <div class="field" style="margin:0;min-width:150px">
        <label style="font-size:.82rem;margin-bottom:4px;display:block">Status</label>
        <select name="status" onchange="this.form.submit()" style="width:100%">
          {stat_opts}
        </select>
      </div>
      <button type="submit" class="btn btn-secondary" style="height:38px">Filter</button>
      <a href="/todos" class="btn btn-secondary" style="height:38px;line-height:38px;padding:0 16px;text-decoration:none">Clear</a>
    </form>

    <!-- Stats bar -->
    <div class="stats-bar" style="margin-bottom:22px">
      <div class="stat-item"><span class="stat-num">{total}</span><span class="stat-lbl">Total</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--accent)">{in_prog}</span><span class="stat-lbl">In Progress</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--muted)">{pending}</span><span class="stat-lbl">Pending</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--success)">{done}</span><span class="stat-lbl">Done</span></div>
    </div>

    <!-- Table -->
    <div class="panel" style="overflow-x:auto">
      <table class="data-table">
        <thead>
          <tr>
            <th>Project</th>
            <th>To-Do</th>
            <th>Priority</th>
            <th>Due</th>
          </tr>
        </thead>
        <tbody>{table_body}</tbody>
      </table>
    </div>
  </main>
  <script>
    function setTodoStatus(tag) {{
      var tid    = tag.dataset.tid;
      var status = tag.dataset.status;
      var row    = document.getElementById('todo-row-' + tid);
      fetch('/api/todos/status', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/x-www-form-urlencoded'}},
        body: 'id=' + tid + '&status=' + encodeURIComponent(status)
      }})
      .then(function(r) {{ return r.json(); }})
      .then(function(data) {{
        if (!data.ok) return;
        row.querySelectorAll('.stag').forEach(function(t) {{
          t.classList.toggle('stag-active', t.dataset.status === data.status);
        }});
        row.classList.toggle('row-done', data.status === 'done');
      }})
      .catch(function(e) {{ console.error('Status update failed', e); }});
    }}
  </script>
</body></html>"""
    return body.encode("utf-8")


# ── Projects list page ─────────────────────────────────────────────────────────

def render_projects_page(message: str = "", is_error: bool = False) -> bytes:
    projects = db_list_projects()

    cards = []
    for p in projects:
        open_t  = p.get("open_todos") or 0
        done_t  = p.get("done_todos") or 0
        links_c = p.get("link_count") or 0
        folder  = p.get("folder_path") or ""
        desc    = p.get("description") or ""
        ptype   = p.get("type") or "Software"
        cards.append(f"""
          <a href="/projects/{p['id']}" class="project-card">
            <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:8px">
              <div class="project-card-name">{html.escape(p['name'])}</div>
              <span class="badge badge-project" style="white-space:nowrap;flex-shrink:0">{html.escape(ptype)}</span>
            </div>
            {f'<div class="project-card-desc">{html.escape(desc[:120])}</div>' if desc else ''}
            {f'<div class="project-card-folder">&#128193; {html.escape(folder)}</div>' if folder else ''}
            <div class="project-card-stats">
              <span class="stat-pill badge-in_progress">{open_t} to-dos open</span>
              <span class="stat-pill badge-done">{done_t} done</span>
              <span class="stat-pill badge-project">{links_c} links</span>
            </div>
          </a>""")

    grid_html = (
        f'<div class="project-grid">{"".join(cards)}</div>'
        if cards else
        '<p style="color:var(--muted);font-style:italic">No projects yet. Create your first one.</p>'
    )

    body = _head("Projects — Shazana") + _navbar("projects") + _folder_browser_modal_script() + f"""
  <main class="wrap">
    <section class="hero">
      <h1>Projects</h1>
      <p class="lead">Organise your work into projects, each with a folder, links, and a to-do list.</p>
    </section>
    {_status_markup(message, is_error)}
    <div style="margin-bottom:20px">
      <button type="button" class="btn" onclick="openProjectModal('add')">+ New Project</button>
    </div>
    {grid_html}
  </main>

  <!-- Project Add Modal -->
  <div class="modal-overlay" id="project-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title" id="pm-title">New Project</p>
      <form method="post" id="project-form" action="/projects/add">
        <input type="hidden" name="id" id="pm-id">
        <div class="modal-fields">
          <div class="field"><label>Project Name *</label><input type="text" name="name" id="pm-name" required placeholder="e.g. HRSanad Mobile"></div>
          <div class="field"><label>Description</label><textarea name="description" id="pm-desc" placeholder="Brief description of this project…"></textarea></div>
          <div class="field">
            <label>Project Type</label>
            <select name="type" id="pm-type">
              {"".join(f'<option value="{t}"{" selected" if t == "Software" else ""}>{t}</option>' for t in sorted(_VALID_PROJECT_TYPES))}
            </select>
          </div>
          <div class="field">
            <label>Folder Path</label>
            <div class="folder-input-wrap">
              <input type="text" name="folder_path" id="pm-folder" placeholder="/home/waheed/…" readonly>
              <button type="button" class="btn btn-secondary" onclick="openFolderBrowser()">Browse</button>
            </div>
            <span class="hint">Starting from /home/waheed — click Browse to navigate and select.</span>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeProjectModal()">Cancel</button>
          <button type="submit" id="pm-submit">Create Project</button>
        </div>
      </form>
    </div>
  </div>

  <script>
    function openProjectModal(mode, data) {{
      const isEdit = mode === 'edit';
      document.getElementById('pm-title').textContent  = isEdit ? 'Edit Project' : 'New Project';
      document.getElementById('pm-submit').textContent = isEdit ? 'Save Changes' : 'Create Project';
      document.getElementById('project-form').action   = isEdit ? '/projects/edit' : '/projects/add';
      document.getElementById('pm-id').value     = (data && data.id)     || '';
      document.getElementById('pm-name').value   = (data && data.name)   || '';
      document.getElementById('pm-desc').value   = (data && data.desc)   || '';
      document.getElementById('pm-folder').value = (data && data.folder) || '';
      document.getElementById('project-modal').classList.add('open');
      document.getElementById('pm-name').focus();
    }}
    function closeProjectModal() {{ document.getElementById('project-modal').classList.remove('open'); }}
    document.getElementById('project-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('project-modal')) closeProjectModal();
    }});
    document.addEventListener('keydown', e => {{
      if (e.key === 'Escape') {{ closeProjectModal(); closeFolderBrowser(); }}
    }});
  </script>
</body></html>"""
    return body.encode("utf-8")


# ── Project detail page ────────────────────────────────────────────────────────

def _fmt_money(amount: float) -> str:
    return f"{amount:,.2f}"


def render_project_page(project: dict, message: str = "", is_error: bool = False) -> bytes:
    pid          = project["id"]
    ptype        = project.get("type") or "Software"
    todos        = db_list_todos(pid)
    links        = db_list_links(project_id=pid)
    stakeholders = db_list_stakeholders(pid)
    transactions = db_list_transactions(pid, ptype)
    fin          = db_transaction_summary(transactions)

    total     = len(todos)
    done_c    = sum(1 for t in todos if t["status"] == "done")
    in_prog_c = sum(1 for t in todos if t["status"] == "in_progress")
    pending_c = sum(1 for t in todos if t["status"] == "pending")

    todo_rows = []
    for t in todos:
        tid      = t["id"]
        status   = t["status"]
        pri      = t["priority"]
        due      = t.get("due_date")
        ts       = t.get("time_slot")
        due_str  = due.strftime("%b %d, %Y") if hasattr(due, "strftime") else (str(due) if due else "")
        time_str = str(ts)[:5] if ts else ""
        due_cell = html.escape(due_str)
        if time_str:
            due_cell += f'<br><span style="font-size:.78rem;color:var(--accent)">&#128336; {html.escape(time_str)}</span>'
        row_cls = "row-done" if status == "done" else ""

        def _stag(s: str, label: str, icon: str) -> str:
            active = " stag-active" if status == s else ""
            return (
                f'<span class="stag stag-{s}{active}" '
                f'data-tid="{tid}" data-status="{s}" '
                f'onclick="setTodoStatus(this)">{icon} {label}</span>'
            )

        status_tags = (
            _stag("pending",     "Pending",     "○") +
            _stag("in_progress", "In Progress", "▶") +
            _stag("done",        "Done",        "✓")
        )

        todo_rows.append(f"""
          <tr class="{row_cls}" id="todo-row-{tid}">
            <td>
              <span style="font-weight:600">{html.escape(t['title'])}</span>
              {f'<br><span style="font-size:.82rem;color:var(--muted)">{html.escape(t["notes"][:80])}</span>' if t.get('notes') else ''}
              <div class="status-tags">{status_tags}</div>
            </td>
            <td><span class="badge badge-{pri}">{pri}</span></td>
            <td style="color:var(--muted);font-size:.85rem">{due_cell}</td>
            <td class="actions-cell">
              <button type="button" class="btn btn-sm btn-secondary edit-todo-btn"
                data-id="{tid}"
                data-title="{_attr(t['title'])}"
                data-notes="{_attr(t.get('notes') or '')}"
                data-priority="{_attr(pri)}"
                data-due="{_attr(str(due) if due else '')}"
                data-timeslot="{_attr(time_str)}"
              >Edit</button>
              <form method="post" action="/todos/delete" style="display:inline"
                onsubmit="return confirm('Delete this to-do?')">
                <input type="hidden" name="id" value="{tid}">
                <input type="hidden" name="project_id" value="{pid}">
                <button type="submit" class="btn btn-sm btn-danger">Del</button>
              </form>
            </td>
          </tr>""")

    todo_table = f"""
      <table class="data-table">
        <thead><tr><th>To-Do</th><th>Priority</th><th>Due</th><th>Actions</th></tr></thead>
        <tbody>{''.join(todo_rows) if todo_rows else '<tr class="empty-row"><td colspan="4">No to-dos yet. Add your first one.</td></tr>'}</tbody>
      </table>"""

    folder_display = ""
    if project.get("folder_path"):
        folder_display = f'<div style="font-family:Courier New,monospace;font-size:.82rem;color:var(--muted);margin-top:6px">&#128193; {html.escape(project["folder_path"])}</div>'

    # ── Stakeholders table ────────────────────────────────────────────────────
    sh_rows = []
    for s in stakeholders:
        sh_rows.append(f"""
          <tr>
            <td style="font-weight:600">{html.escape(s['name'])}</td>
            <td><span class="badge badge-project">{html.escape(s['role'] or '—')}</span></td>
            <td style="color:var(--muted);font-size:.88rem">{html.escape(s['email'] or '—')}</td>
            <td style="color:var(--muted);font-size:.85rem">{html.escape(s['notes'][:60] if s.get('notes') else '—')}</td>
            <td class="actions-cell">
              <button type="button" class="btn btn-sm btn-secondary edit-sh-btn"
                data-id="{s['id']}"
                data-name="{_attr(s['name'])}"
                data-email="{_attr(s['email'] or '')}"
                data-role="{_attr(s['role'] or '')}"
                data-notes="{_attr(s['notes'] or '')}"
              >Edit</button>
              <form method="post" action="/stakeholders/delete" style="display:inline"
                onsubmit="return confirm('Remove this stakeholder?')">
                <input type="hidden" name="id" value="{s['id']}">
                <input type="hidden" name="project_id" value="{pid}">
                <button type="submit" class="btn btn-sm btn-danger">Remove</button>
              </form>
            </td>
          </tr>""")
    sh_table = f"""
      <table class="data-table">
        <thead><tr><th>Name</th><th>Role</th><th>Email</th><th>Notes</th><th>Actions</th></tr></thead>
        <tbody>{"".join(sh_rows) if sh_rows else '<tr class="empty-row"><td colspan="5">No stakeholders yet.</td></tr>'}</tbody>
      </table>"""

    # ── Stakeholder options for transaction dropdown ───────────────────────
    sh_options = '<option value="">— None —</option>' + "".join(
        f'<option value="{s["id"]}">{html.escape(s["name"])}</option>' for s in stakeholders
    )

    # ── Transactions table ────────────────────────────────────────────────────
    txn_rows = []
    for t in transactions:
        is_common = t.get("is_common")
        direction = t["direction"]
        aed_val   = float(t["amount"])
        color     = "var(--success)" if direction == "income" else "#e74c3c"
        sign      = "+" if direction == "income" else "−"
        date_val  = t.get("txn_date")
        date_str  = date_val.strftime("%b %d, %Y") if hasattr(date_val, "strftime") else (str(date_val) if date_val else "—")
        common_badge = '<span class="badge badge-project" title="Shared across all projects of this type">Common</span> ' if is_common else ""
        own_project  = t.get("project_id") == pid
        # Amount cell: always show AED; if entered in another currency, show original below
        orig_c = t.get("orig_currency")
        orig_a = t.get("orig_amount")
        amt_cell = f'<span style="font-weight:700;color:{color}">{sign} AED {_fmt_money(aed_val)}</span>'
        if orig_c and orig_a:
            sym = {"USD": "$", "INR": "₹"}.get(orig_c, html.escape(orig_c))
            amt_cell += f'<br><span style="font-size:.76rem;color:var(--muted)">{sym}{_fmt_money(float(orig_a))} {html.escape(orig_c)}</span>'
        delete_ctrl = f"""<form method="post" action="/transactions/delete" style="display:inline"
              onsubmit="return confirm('Delete this transaction?')">
              <input type="hidden" name="id" value="{t['id']}">
              <input type="hidden" name="project_id" value="{pid}">
              <button type="submit" class="btn btn-sm btn-danger">Del</button>
            </form>""" if own_project else '<span style="color:var(--muted);font-size:.78rem">shared</span>'
        txn_rows.append(f"""
          <tr>
            <td style="color:var(--muted);font-size:.85rem;white-space:nowrap">{html.escape(date_str)}</td>
            <td>{amt_cell}</td>
            <td>{common_badge}{html.escape(t.get('description') or '—')}</td>
            <td style="color:var(--muted);font-size:.85rem">{html.escape(t.get('stakeholder_name') or '—')}</td>
            <td class="actions-cell">{delete_ctrl}</td>
          </tr>""")
    txn_table = f"""
      <table class="data-table">
        <thead><tr><th>Date</th><th>Amount</th><th>Description</th><th>Stakeholder</th><th>Actions</th></tr></thead>
        <tbody>{"".join(txn_rows) if txn_rows else '<tr class="empty-row"><td colspan="5">No transactions yet.</td></tr>'}</tbody>
      </table>"""

    bal_color = "var(--success)" if fin["balance"] >= 0 else "#e74c3c"

    body = _head(f"{project['name']} — Shazana") + _navbar("projects") + _folder_browser_modal_script() + f"""
  <main class="wrap">
    <a href="/projects" class="back-link">&#8592; All Projects</a>

    <div style="display:flex;align-items:flex-start;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:20px">
      <div>
        <h1 style="margin-bottom:6px">{html.escape(project['name'])}</h1>
        <span class="badge badge-project" style="margin-bottom:6px;display:inline-block">{html.escape(ptype)}</span>
        {f'<p class="lead" style="margin:0 0 6px">{html.escape(project["description"])}</p>' if project.get("description") else ''}
        {folder_display}
      </div>
      <div style="display:flex;gap:8px;flex-wrap:wrap;flex-shrink:0">
        <button type="button" class="btn btn-secondary" onclick="openEditProject()">Edit Project</button>
        <form method="post" action="/projects/delete" onsubmit="return confirm('Delete project and ALL its tasks, links and transactions?')">
          <input type="hidden" name="id" value="{pid}">
          <button type="submit" class="btn btn-danger">Delete Project</button>
        </form>
      </div>
    </div>

    {_status_markup(message, is_error)}

    <div class="stats-bar">
      <div class="stat-item"><span class="stat-num">{total}</span><span class="stat-lbl">Total To-Dos</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--accent)">{in_prog_c}</span><span class="stat-lbl">In Progress</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--muted)">{pending_c}</span><span class="stat-lbl">Pending</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--success)">{done_c}</span><span class="stat-lbl">Done</span></div>
      <div class="stat-item"><span class="stat-num" style="color:var(--blue)">{len(links)}</span><span class="stat-lbl">Links</span></div>
      <div class="stat-item" style="border-left:1px solid var(--line);padding-left:20px"><span class="stat-num" style="color:var(--success)">+{_fmt_money(fin['income'])}</span><span class="stat-lbl">Income</span></div>
      <div class="stat-item"><span class="stat-num" style="color:#e74c3c">−{_fmt_money(fin['expense'])}</span><span class="stat-lbl">Expenses</span></div>
      <div class="stat-item"><span class="stat-num" style="color:{bal_color}">{_fmt_money(fin['balance'])}</span><span class="stat-lbl">Balance</span></div>
    </div>

    <!-- Tasks -->
    <div class="panel" style="margin-bottom:22px">
      <div class="sec-header">
        <h2 style="margin:0">To-Do List</h2>
        <button type="button" class="btn" onclick="openTodoModal('add')">+ Add To-Do</button>
      </div>
      <div style="overflow-x:auto">{todo_table}</div>
    </div>

    <!-- Links (deleteable from project context) -->
    <div class="panel" style="margin-bottom:22px">
      <div class="sec-header">
        <h2 style="margin:0">Links</h2>
        <button type="button" class="btn" onclick="openLinkModal('add')">+ Add Link</button>
      </div>
      <div style="overflow-x:auto">
        {_links_table_html(links, show_project=False)}
      </div>
    </div>

    <!-- Accounts -->
    <div class="panel" id="accounts">
      <div class="sec-header" style="margin-bottom:18px">
        <h2 style="margin:0">Accounts</h2>
      </div>

      <!-- Financial summary mini-bar -->
      <div style="display:flex;gap:24px;flex-wrap:wrap;background:rgba(255,255,255,0.5);border:1px solid var(--line);border-radius:12px;padding:14px 20px;margin-bottom:20px">
        <div><span style="font-size:1.2rem;font-weight:800;color:var(--success)">+{_fmt_money(fin['income'])}</span><br><span style="font-size:.78rem;color:var(--muted)">Total Received</span></div>
        <div><span style="font-size:1.2rem;font-weight:800;color:#e74c3c">−{_fmt_money(fin['expense'])}</span><br><span style="font-size:.78rem;color:var(--muted)">Total Sent</span></div>
        <div style="border-left:1px solid var(--line);padding-left:24px"><span style="font-size:1.2rem;font-weight:800;color:{bal_color}">{_fmt_money(fin['balance'])}</span><br><span style="font-size:.78rem;color:var(--muted)">Balance</span></div>
      </div>

      <!-- Stakeholders -->
      <div class="sec-header" style="margin-bottom:10px">
        <h3 style="margin:0;font-size:1rem">Stakeholders</h3>
        <button type="button" class="btn btn-secondary" onclick="openShModal('add')">+ Add Stakeholder</button>
      </div>
      <div style="overflow-x:auto;margin-bottom:24px">{sh_table}</div>

      <!-- Transactions -->
      <div class="sec-header" style="margin-bottom:10px">
        <h3 style="margin:0;font-size:1rem">Transactions</h3>
        <button type="button" class="btn" onclick="openTxnModal()">+ Add Transaction</button>
      </div>
      <div style="overflow-x:auto">{txn_table}</div>
    </div>
  </main>

  <!-- Project Edit Modal -->
  <div class="modal-overlay" id="project-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title">Edit Project</p>
      <form method="post" action="/projects/edit">
        <input type="hidden" name="id" value="{pid}">
        <div class="modal-fields">
          <div class="field"><label>Project Name *</label><input type="text" name="name" id="ep-name" required value="{html.escape(project['name'], quote=True)}"></div>
          <div class="field"><label>Description</label><textarea name="description" id="ep-desc">{html.escape(project.get('description') or '')}</textarea></div>
          <div class="field">
            <label>Project Type</label>
            <select name="type" id="ep-type">
              {"".join(f'<option value="{t}"{" selected" if t == ptype else ""}>{t}</option>' for t in sorted(_VALID_PROJECT_TYPES))}
            </select>
          </div>
          <div class="field">
            <label>Folder Path</label>
            <div class="folder-input-wrap">
              <input type="text" name="folder_path" id="pm-folder" value="{html.escape(project.get('folder_path') or '', quote=True)}" readonly>
              <button type="button" class="btn btn-secondary" onclick="openFolderBrowser()">Browse</button>
            </div>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeProjectModal()">Cancel</button>
          <button type="submit">Save Changes</button>
        </div>
      </form>
    </div>
  </div>

  <!-- Stakeholder Add/Edit Modal -->
  <div class="modal-overlay" id="sh-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title" id="sh-modal-title">Add Stakeholder</p>
      <form method="post" id="sh-form" action="/stakeholders/add">
        <input type="hidden" name="id" id="sh-id">
        <input type="hidden" name="project_id" value="{pid}">
        <div class="modal-fields">
          <div class="field"><label>Name *</label><input type="text" name="name" id="sh-name" required placeholder="e.g. Acme Corp or John Doe"></div>
          <div class="row2">
            <div class="field">
              <label>Role</label>
              <select name="role" id="sh-role">
                <option value="">— Select —</option>
                <option value="Customer">Customer</option>
                <option value="Vendor">Vendor</option>
                <option value="Partner">Partner</option>
                <option value="Employee">Employee</option>
                <option value="Contractor">Contractor</option>
                <option value="Other">Other</option>
              </select>
            </div>
            <div class="field"><label>Email (optional)</label><input type="email" name="email" id="sh-email" placeholder="name@example.com"></div>
          </div>
          <div class="field"><label>Notes (optional)</label><textarea name="notes" id="sh-notes" placeholder="Any relevant details…"></textarea></div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeShModal()">Cancel</button>
          <button type="submit" id="sh-submit">Add Stakeholder</button>
        </div>
      </form>
    </div>
  </div>

  <!-- Transaction Add Modal -->
  <div class="modal-overlay" id="txn-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title">Add Transaction</p>
      <form method="post" action="/transactions/add">
        <input type="hidden" name="project_id" value="{pid}">
        <div class="modal-fields">
          <div class="field">
            <label>Direction *</label>
            <select name="direction" id="txn-dir" required>
              <option value="income">&#43; Received (Income)</option>
              <option value="expense">&#8722; Sent (Expense)</option>
            </select>
          </div>
          <div class="row2">
            <div class="field">
              <label>Currency</label>
              <select name="currency" id="txn-currency" onchange="txnConvert()">
                <option value="AED">AED — Dirham</option>
                <option value="USD">USD — US Dollar ($)</option>
                <option value="INR">INR — Indian Rupee (₹)</option>
              </select>
            </div>
            <div class="field">
              <label>Amount *</label>
              <input type="number" name="orig_amount" id="txn-orig-amount" required min="0.01" step="0.01" placeholder="0.00" oninput="txnConvert()">
            </div>
          </div>
          <div id="txn-aed-preview" style="font-size:.88rem;color:var(--success);font-weight:700;background:rgba(31,122,67,0.08);border-radius:10px;padding:8px 14px;display:none"></div>
          <div class="field"><label>Description</label><input type="text" name="description" id="txn-desc" placeholder="e.g. Domain renewal, Client payment Q1…"></div>
          <div class="row2">
            <div class="field">
              <label>Stakeholder (optional)</label>
              <select name="stakeholder_id" id="txn-sh">{sh_options}</select>
            </div>
            <div class="field"><label>Date</label><input type="date" name="txn_date" id="txn-date"></div>
          </div>
          <div class="field" style="display:flex;align-items:center;gap:10px;flex-direction:row;padding:10px 0">
            <input type="checkbox" name="is_common" id="txn-common" value="1" style="width:auto;margin:0">
            <label for="txn-common" style="margin:0;cursor:pointer">
              Common expense — share across all <strong>{html.escape(ptype)}</strong> projects
            </label>
          </div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeTxnModal()">Cancel</button>
          <button type="submit">Save Transaction</button>
        </div>
      </form>
    </div>
  </div>

  <!-- Todo Add/Edit Modal -->
  <div class="modal-overlay" id="todo-modal">
    <div class="modal" role="dialog" aria-modal="true">
      <p class="modal-title" id="tm-title">Add To-Do</p>
      <form method="post" id="todo-form" action="/todos/add">
        <input type="hidden" name="id" id="tm-id">
        <input type="hidden" name="project_id" value="{pid}">
        <div class="modal-fields">
          <div class="field"><label>To-Do Title *</label><input type="text" name="title" id="tm-title-f" required placeholder="e.g. Fix login bug"></div>
          <div class="field"><label>Notes</label><textarea name="notes" id="tm-notes" placeholder="Details, acceptance criteria…"></textarea></div>
          <div class="row2">
            <div class="field">
              <label>Priority</label>
              <select name="priority" id="tm-priority">
                <option value="low">Low</option>
                <option value="medium" selected>Medium</option>
                <option value="high">High</option>
              </select>
            </div>
            <div class="field"><label>Due Date (optional)</label><input type="date" name="due_date" id="tm-due"></div>
          </div>
          <div class="field"><label>Time Slot (optional)</label><input type="time" name="time_slot" id="tm-time" placeholder="e.g. 09:30"><span class="hint">For meetings, calls, or time-bound tasks.</span></div>
        </div>
        <div class="modal-footer">
          <button type="button" class="btn btn-secondary" onclick="closeTodoModal()">Cancel</button>
          <button type="submit" id="tm-submit">Add To-Do</button>
        </div>
      </form>
    </div>
  </div>

  {_link_modal_html(f'/projects/{pid}/links/add')}

  <script>
    function setTodoStatus(tag) {{
      var tid    = tag.dataset.tid;
      var status = tag.dataset.status;
      var row    = document.getElementById('todo-row-' + tid);
      fetch('/api/todos/status', {{
        method: 'POST',
        headers: {{'Content-Type': 'application/x-www-form-urlencoded'}},
        body: 'id=' + tid + '&status=' + encodeURIComponent(status)
      }})
      .then(function(r) {{ return r.json(); }})
      .then(function(data) {{
        if (!data.ok) return;
        row.querySelectorAll('.stag').forEach(function(t) {{
          t.classList.toggle('stag-active', t.dataset.status === data.status);
        }});
        row.classList.toggle('row-done', data.status === 'done');
      }})
      .catch(function(e) {{ console.error('Status update failed', e); }});
    }}

    function openEditProject() {{ document.getElementById('project-modal').classList.add('open'); }}
    function closeProjectModal() {{ document.getElementById('project-modal').classList.remove('open'); }}

    function openTodoModal(mode, data) {{
      const isEdit = mode === 'edit';
      document.getElementById('tm-title').textContent  = isEdit ? 'Edit To-Do' : 'Add To-Do';
      document.getElementById('tm-submit').textContent = isEdit ? 'Save Changes' : 'Add To-Do';
      document.getElementById('todo-form').action      = isEdit ? '/todos/edit' : '/todos/add';
      document.getElementById('tm-id').value        = (data && data.id)       || '';
      document.getElementById('tm-title-f').value   = (data && data.title)    || '';
      document.getElementById('tm-notes').value     = (data && data.notes)    || '';
      document.getElementById('tm-priority').value  = (data && data.priority) || 'medium';
      document.getElementById('tm-due').value       = (data && data.due)      || '';
      document.getElementById('tm-time').value      = (data && data.timeslot) || '';
      document.getElementById('todo-modal').classList.add('open');
      document.getElementById('tm-title-f').focus();
    }}
    function closeTodoModal() {{ document.getElementById('todo-modal').classList.remove('open'); }}

    document.querySelectorAll('.edit-todo-btn').forEach(btn => {{
      btn.addEventListener('click', () => openTodoModal('edit', btn.dataset));
    }});
    document.getElementById('todo-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('todo-modal')) closeTodoModal();
    }});
    document.getElementById('project-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('project-modal')) closeProjectModal();
    }});
    document.addEventListener('keydown', e => {{
      if (e.key === 'Escape') {{ closeTodoModal(); closeProjectModal(); closeLinkModal(); closeFolderBrowser(); closeShModal(); closeTxnModal(); }}
    }});

    // Stakeholder modal
    function openShModal(mode, data) {{
      const isEdit = mode === 'edit';
      document.getElementById('sh-modal-title').textContent = isEdit ? 'Edit Stakeholder' : 'Add Stakeholder';
      document.getElementById('sh-submit').textContent      = isEdit ? 'Save Changes'      : 'Add Stakeholder';
      document.getElementById('sh-form').action = isEdit ? '/stakeholders/edit' : '/stakeholders/add';
      document.getElementById('sh-id').value    = (data && data.id)    || '';
      document.getElementById('sh-name').value  = (data && data.name)  || '';
      document.getElementById('sh-email').value = (data && data.email) || '';
      document.getElementById('sh-role').value  = (data && data.role)  || '';
      document.getElementById('sh-notes').value = (data && data.notes) || '';
      document.getElementById('sh-modal').classList.add('open');
      document.getElementById('sh-name').focus();
    }}
    function closeShModal() {{ document.getElementById('sh-modal').classList.remove('open'); }}
    document.querySelectorAll('.edit-sh-btn').forEach(btn => {{
      btn.addEventListener('click', () => openShModal('edit', btn.dataset));
    }});
    document.getElementById('sh-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('sh-modal')) closeShModal();
    }});

    // FX rates (AED base)
    var FX = {{"AED": 1.0, "USD": 3.6725, "INR": 0.0435}};
    var CUR_SYM = {{"AED": "AED", "USD": "$", "INR": "₹"}};

    function txnConvert() {{
      var curr  = document.getElementById('txn-currency').value;
      var raw   = parseFloat(document.getElementById('txn-orig-amount').value) || 0;
      var aed   = raw * FX[curr];
      var prev  = document.getElementById('txn-aed-preview');
      if (raw > 0 && curr !== 'AED') {{
        prev.style.display = 'block';
        prev.textContent   = CUR_SYM[curr] + raw.toFixed(2) + ' ' + curr
          + '  →  AED ' + aed.toFixed(2)
          + '  (rate: 1 ' + curr + ' = ' + FX[curr] + ' AED)';
      }} else {{
        prev.style.display = 'none';
      }}
    }}

    // Transaction modal
    function openTxnModal() {{
      var today = new Date().toISOString().split('T')[0];
      document.getElementById('txn-date').value         = today;
      document.getElementById('txn-orig-amount').value  = '';
      document.getElementById('txn-currency').value     = 'AED';
      document.getElementById('txn-desc').value         = '';
      document.getElementById('txn-sh').value           = '';
      document.getElementById('txn-common').checked     = false;
      document.getElementById('txn-aed-preview').style.display = 'none';
      document.getElementById('txn-modal').classList.add('open');
      document.getElementById('txn-orig-amount').focus();
    }}
    function closeTxnModal() {{ document.getElementById('txn-modal').classList.remove('open'); }}
    document.getElementById('txn-modal').addEventListener('click', e => {{
      if (e.target === document.getElementById('txn-modal')) closeTxnModal();
    }});
  </script>
</body></html>"""
    return body.encode("utf-8")


# ── Manage Links page ──────────────────────────────────────────────────────────

def render_links_page(message: str = "", is_error: bool = False) -> bytes:
    links = db_list_links()
    body = _head("Manage Links — Shazana") + _navbar("links") + f"""
  <main class="wrap">
    <section class="hero">
      <h1>Manage Links</h1>
      <p class="lead">All links in one place. Links belonging to a project can only be deleted from that project's page.</p>
    </section>
    {_status_markup(message, is_error)}
    <div class="panel">
      <div class="sec-header">
        <h2 style="margin:0">All Links</h2>
        <button type="button" class="btn" onclick="openLinkModal('add')">+ Add Link</button>
      </div>
      <div style="overflow-x:auto">
        {_links_table_html(links, show_project=True)}
      </div>
    </div>
  </main>
  {_link_modal_html('/links/add')}
</body></html>"""
    return body.encode("utf-8")


# ── HTTP handler ───────────────────────────────────────────────────────────────

_PROJECT_RE   = re.compile(r"^/projects/(\d+)$")
_PROJ_LINK_RE = re.compile(r"^/projects/(\d+)/links/add$")


class UploadHandler(BaseHTTPRequestHandler):
    server_version = "ShazanaUpload/1.0"

    # ── Routing ──────────────────────────────────────────────────────────────

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        qs  = urllib.parse.parse_qs(parsed.query)
        msg = qs.get("message", [""])[0]
        err = qs.get("error",   ["0"])[0] == "1"

        if parsed.path == "/":
            self._html(render_upload_page(msg, err))
        elif parsed.path == "/crm":
            self._html(render_crm_page(msg, err))
        elif parsed.path == "/todos":
            try:
                pid_f = int(qs.get("project", ["0"])[0] or "0")
            except ValueError:
                pid_f = 0
            pri_f  = qs.get("priority", [""])[0]
            stat_f = qs.get("status",   [""])[0]
            self._html(render_todos_global_page(pid_f, pri_f, stat_f))
        elif parsed.path == "/projects":
            self._html(render_projects_page(msg, err))
        elif m := _PROJECT_RE.match(parsed.path):
            pid  = int(m.group(1))
            proj = db_get_project(pid)
            if not proj:
                self.send_error(HTTPStatus.NOT_FOUND, "Project not found")
                return
            self._html(render_project_page(proj, msg, err))
        elif parsed.path == "/links":
            self._html(render_links_page(msg, err))
        elif parsed.path == "/api/files":
            self._json(json.dumps({"files": list_uploads()}).encode())
        elif parsed.path == "/api/links":
            self._json(json.dumps({"links": db_list_links()}, default=str).encode())
        elif parsed.path == "/api/folders":
            raw  = qs.get("path", [str(BROWSE_ROOT)])[0]
            path = safe_browse(raw)
            if path is None:
                payload = json.dumps({"error": "Invalid or inaccessible path."}).encode()
            else:
                payload = json.dumps({"path": str(path), "folders": list_subfolders(path)}).encode()
            self._json(payload)
        elif parsed.path.startswith("/uploads/"):
            self._serve_upload(parsed.path)
        else:
            self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    def do_POST(self) -> None:
        path = self.path
        if path == "/crm/add":         self._handle_crm_add();       return
        if path == "/crm/edit":        self._handle_crm_edit();      return
        if path == "/crm/delete":      self._handle_crm_delete();    return
        if path == "/crm/promote":     self._handle_crm_promote();   return
        if path == "/crm/convert":     self._handle_crm_convert();   return
        if path == "/upload":          self._handle_upload();        return
        if path == "/delete":          self._handle_file_delete();   return
        if path == "/projects/add":    self._handle_project_add();   return
        if path == "/projects/edit":   self._handle_project_edit();  return
        if path == "/projects/delete": self._handle_project_del();   return
        if path == "/todos/add":        self._handle_todo_add();      return
        if path == "/todos/edit":       self._handle_todo_edit();     return
        if path == "/api/todos/status": self._api_todo_status();     return
        if path == "/todos/delete":     self._handle_todo_delete();  return
        if path == "/links/add":              self._handle_link_add();              return
        if path == "/links/edit":             self._handle_link_edit();             return
        if path == "/links/toggle":           self._handle_link_toggle();           return
        if path == "/links/delete":           self._handle_link_delete();           return
        if path == "/stakeholders/add":       self._handle_stakeholder_add();       return
        if path == "/stakeholders/edit":      self._handle_stakeholder_edit();      return
        if path == "/stakeholders/delete":    self._handle_stakeholder_delete();    return
        if path == "/transactions/add":       self._handle_transaction_add();       return
        if path == "/transactions/delete":    self._handle_transaction_delete();    return
        if m := _PROJ_LINK_RE.match(path):
            self._handle_project_link_add(int(m.group(1))); return
        self.send_error(HTTPStatus.NOT_FOUND, "Not found")

    # ── Upload handlers ──────────────────────────────────────────────────────

    def _handle_upload(self) -> None:
        cl = int(self.headers.get("Content-Length", "0") or "0")
        if cl <= 0:
            self._redir("/", "No file received.", True); return
        if cl > MAX_UPLOAD_BYTES:
            self._redir("/", f"Upload rejected. Limit is {human_size(MAX_UPLOAD_BYTES)}.", True); return
        form = self._form(max_bytes=MAX_UPLOAD_BYTES)
        if form is None:
            return
        file_item = form["file"] if "file" in form else None
        if file_item is None or not getattr(file_item, "file", None):
            self._redir("/", "Choose a file before uploading.", True); return
        original_name  = getattr(file_item, "filename", "") or "upload.bin"
        requested_name = form.getfirst("filename", "").strip() if "filename" in form else ""
        destination = unique_destination(requested_name or original_name)
        ensure_upload_dir()
        try:
            with destination.open("wb") as out:
                shutil.copyfileobj(file_item.file, out)
        except OSError:
            self._redir("/", "File could not be saved.", True); return
        self._redir("/", f"Uploaded {destination.name} successfully.")

    def _handle_file_delete(self) -> None:
        form = self._form()
        if form is None:
            return
        requested = form.getfirst("filename", "").strip()
        safe      = sanitize_filename(requested)
        target    = UPLOAD_DIR / safe
        if not requested or not target.exists() or not target.is_file():
            self._redir("/", "File not found.", True); return
        try:
            target.unlink()
        except OSError:
            self._redir("/", "Could not delete file.", True); return
        self._redir("/", f"Deleted {safe}.")

    # ── Project handlers ─────────────────────────────────────────────────────

    def _handle_project_add(self) -> None:
        form = self._form()
        if form is None:
            return
        name = form.getfirst("name", "").strip()
        if not name:
            self._redir("/projects", "Project name is required.", True); return
        desc   = form.getfirst("description", "").strip()
        folder = form.getfirst("folder_path", "").strip()
        ptype  = _safe_project_type(form.getfirst("type", "Software").strip())
        ok, msg, new_id = db_add_project(name, desc, folder, ptype)
        self._redir(f"/projects/{new_id}" if ok and new_id else "/projects", msg, not ok)

    def _handle_project_edit(self) -> None:
        form = self._form()
        if form is None:
            return
        pid  = self._int(form.getfirst("id"))
        name = form.getfirst("name", "").strip()
        if not pid or not name:
            self._redir("/projects", "Invalid data.", True); return
        ptype = _safe_project_type(form.getfirst("type", "Software").strip())
        ok, msg = db_edit_project(pid, name, form.getfirst("description", "").strip(),
                                  form.getfirst("folder_path", "").strip(), ptype)
        self._redir(f"/projects/{pid}", msg, not ok)

    def _handle_project_del(self) -> None:
        form = self._form()
        if form is None:
            return
        pid = self._int(form.getfirst("id"))
        if not pid:
            self._redir("/projects", "Invalid ID.", True); return
        ok, msg = db_delete_project(pid)
        self._redir("/projects", msg, not ok)

    # ── Todo handlers ────────────────────────────────────────────────────────

    def _todo_form(self) -> tuple["cgi.FieldStorage | None", int]:
        form = self._form()
        if form is None:
            return None, 0
        return form, self._int(form.getfirst("project_id"))

    def _handle_todo_add(self) -> None:
        form, pid = self._todo_form()
        if form is None:
            return
        title = form.getfirst("title", "").strip()
        if not pid or not title:
            self._redir(f"/projects/{pid}" if pid else "/projects", "To-do title required.", True); return
        priority = _safe_priority(form.getfirst("priority", "medium").strip())
        ok, msg  = db_add_todo(pid, title, form.getfirst("notes", "").strip(),
                               priority, form.getfirst("due_date", "").strip(),
                               form.getfirst("time_slot", "").strip())
        self._redir(f"/projects/{pid}", msg, not ok)

    def _handle_todo_edit(self) -> None:
        form, pid = self._todo_form()
        if form is None:
            return
        tid   = self._int(form.getfirst("id"))
        title = form.getfirst("title", "").strip()
        if not tid or not title:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Invalid to-do data.", True); return
        priority = _safe_priority(form.getfirst("priority", "medium").strip())
        ok, msg  = db_edit_todo(tid, title, form.getfirst("notes", "").strip(),
                                priority, form.getfirst("due_date", "").strip(),
                                form.getfirst("time_slot", "").strip())
        self._redir(f"/projects/{pid}", msg, not ok)

    def _api_todo_status(self) -> None:
        """AJAX endpoint: POST id=&status= → JSON {ok, status}"""
        form = self._form()
        if form is None:
            return
        tid    = self._int(form.getfirst("id"))
        status = (form.getfirst("status") or "").strip()
        if not tid or status not in _VALID_STATUSES:
            self._json(json.dumps({"ok": False, "error": "Invalid input."}).encode())
            return
        ok, result = db_set_todo_status(tid, status)
        self._json(json.dumps({"ok": ok, "status": result if ok else ""}).encode())

    def _handle_todo_delete(self) -> None:
        form, pid = self._todo_form()
        if form is None:
            return
        tid = self._int(form.getfirst("id"))
        if not tid:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Invalid task ID.", True); return
        ok, msg = db_delete_todo(tid)
        self._redir(f"/projects/{pid}", msg, not ok)

    # ── Link handlers ────────────────────────────────────────────────────────

    def _link_fields(self, form: "cgi.FieldStorage") -> tuple[str, str, str, str, str]:
        return (
            form.getfirst("title",    "").strip(),
            form.getfirst("url",      "").strip(),
            form.getfirst("purpose",  "").strip(),
            form.getfirst("username", "").strip(),
            form.getfirst("password", "").strip(),
        )

    def _handle_link_add(self) -> None:
        form = self._form()
        if form is None:
            return
        title, url, purpose, username, password = self._link_fields(form)
        if not title or not url:
            self._redir("/links", "Title and URL are required.", True); return
        if not _valid_url(url):
            self._redir("/links", "URL must start with http:// or https://", True); return
        ok, msg = db_add_link(title, url, purpose, username, password)
        self._redir("/links", msg, not ok)

    def _handle_project_link_add(self, pid: int) -> None:
        form = self._form()
        if form is None:
            return
        title, url, purpose, username, password = self._link_fields(form)
        if not title or not url:
            self._redir(f"/projects/{pid}", "Title and URL are required.", True); return
        if not _valid_url(url):
            self._redir(f"/projects/{pid}", "URL must start with http:// or https://", True); return
        ok, msg = db_add_link(title, url, purpose, username, password, project_id=pid)
        self._redir(f"/projects/{pid}", msg, not ok)

    def _handle_link_edit(self) -> None:
        form = self._form()
        if form is None:
            return
        lid   = self._int(form.getfirst("id"))
        title, url, purpose, username, password = self._link_fields(form)
        if not lid or not title or not url:
            self._redir("/links", "Invalid link data.", True); return
        if not _valid_url(url):
            self._redir("/links", "URL must start with http:// or https://", True); return
        ok, msg = db_edit_link(lid, title, url, purpose, username, password)
        self._redir(_safe_ref(self.headers, "/links"), msg, not ok)

    def _handle_link_toggle(self) -> None:
        form = self._form()
        if form is None:
            return
        lid = self._int(form.getfirst("id"))
        if not lid:
            self._redir("/links", "Invalid ID.", True); return
        ok, msg = db_toggle_link(lid)
        self._redir(_safe_ref(self.headers, "/links"), msg, not ok)

    def _handle_link_delete(self) -> None:
        form = self._form()
        if form is None:
            return
        lid = self._int(form.getfirst("id"))
        if not lid:
            self._redir("/links", "Invalid ID.", True); return
        # Enforce: project-linked links cannot be deleted from the global view
        if db_link_belongs_to_project(lid):
            self._redir("/links", "This link belongs to a project. Delete it from the project page.", True)
            return
        ok, msg = db_delete_link(lid)
        self._redir(_safe_ref(self.headers, "/links"), msg, not ok)

    # ── Static file serving ──────────────────────────────────────────────────

    def _serve_upload(self, raw_path: str) -> None:
        safe_name = Path(urllib.parse.unquote(raw_path.removeprefix("/uploads/"))).name
        target    = UPLOAD_DIR / safe_name
        if not target.exists() or not target.is_file():
            self.send_error(HTTPStatus.NOT_FOUND, "File not found"); return
        ctype = mimetypes.guess_type(target.name)[0] or "application/octet-stream"
        stat  = target.stat()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(stat.st_size))
        self.send_header("Content-Disposition", f'inline; filename="{target.name}"')
        self.end_headers()
        with target.open("rb") as fh:
            shutil.copyfileobj(fh, self.wfile)

    # ── Response helpers ─────────────────────────────────────────────────────

    def _html(self, payload: bytes) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _json(self, payload: bytes) -> None:
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _form(self, max_bytes: int = MAX_FORM_BYTES) -> "cgi.FieldStorage | None":
        cl = int(self.headers.get("Content-Length", "0") or "0")
        if cl > max_bytes:
            self._redir("/", "Request body too large.", True)
            return None
        environ = {
            "REQUEST_METHOD": "POST",
            "CONTENT_TYPE":   self.headers.get("Content-Type", ""),
            "CONTENT_LENGTH": str(cl),
        }
        try:
            return cgi.FieldStorage(fp=self.rfile, headers=self.headers,
                                    environ=environ, keep_blank_values=False)
        except Exception:
            self._redir("/", "Could not parse request.", True)
            return None

    def _redir(self, location: str, message: str = "", is_error: bool = False) -> None:
        if message:
            sep = "&" if "?" in location else "?"
            location += sep + urllib.parse.urlencode(
                {"message": message, "error": "1" if is_error else "0"}
            )
        self.send_response(HTTPStatus.SEE_OTHER)
        self.send_header("Location", location)
        self.end_headers()

    @staticmethod
    def _int(raw: str | None) -> int:
        try:
            return int(raw or "0")
        except (ValueError, TypeError):
            return 0

    # ── Stakeholder handlers ─────────────────────────────────────────────────

    def _sh_form(self) -> tuple["cgi.FieldStorage | None", int]:
        form = self._form()
        if form is None:
            return None, 0
        pid = self._int(form.getfirst("project_id"))
        return form, pid

    def _handle_stakeholder_add(self) -> None:
        form, pid = self._sh_form()
        if form is None:
            return
        name = form.getfirst("name", "").strip()
        if not pid or not name:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Name is required.", True); return
        ok, msg = db_add_stakeholder(pid, name,
                                     form.getfirst("email", "").strip(),
                                     form.getfirst("role", "").strip(),
                                     form.getfirst("notes", "").strip())
        self._redir(f"/projects/{pid}#accounts", msg, not ok)

    def _handle_stakeholder_edit(self) -> None:
        form, pid = self._sh_form()
        if form is None:
            return
        sid  = self._int(form.getfirst("id"))
        name = form.getfirst("name", "").strip()
        if not sid or not name:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Invalid data.", True); return
        ok, msg = db_edit_stakeholder(sid, name,
                                      form.getfirst("email", "").strip(),
                                      form.getfirst("role", "").strip(),
                                      form.getfirst("notes", "").strip())
        self._redir(f"/projects/{pid}#accounts", msg, not ok)

    def _handle_stakeholder_delete(self) -> None:
        form, pid = self._sh_form()
        if form is None:
            return
        sid = self._int(form.getfirst("id"))
        if not sid:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Invalid ID.", True); return
        ok, msg = db_delete_stakeholder(sid)
        self._redir(f"/projects/{pid}#accounts", msg, not ok)

    # ── CRM handlers ─────────────────────────────────────────────────────────

    def _crm_fields(self, form: "cgi.FieldStorage") -> dict:
        raw_budget = form.getfirst("budget", "").strip()
        try:
            budget = round(float(raw_budget), 2) if raw_budget else None
        except ValueError:
            budget = None
        return {
            "name":         form.getfirst("name",         "").strip(),
            "email":        form.getfirst("email",        "").strip(),
            "phone":        form.getfirst("phone",        "").strip(),
            "company":      form.getfirst("company",      "").strip(),
            "source":       form.getfirst("source",       "").strip(),
            "interest":     form.getfirst("interest",     "").strip(),
            "budget":       budget,
            "requirements": form.getfirst("requirements", "").strip(),
            "next_action":  form.getfirst("next_action",  "").strip(),
            "notes":        form.getfirst("notes",        "").strip(),
        }

    def _handle_crm_add(self) -> None:
        form = self._form()
        if form is None:
            return
        f = self._crm_fields(form)
        if not f["name"]:
            self._redir("/crm", "Name is required.", True); return
        stage = form.getfirst("stage", "contact").strip()
        if stage not in _CRM_STAGES:
            stage = "contact"
        ok, msg, new_id = db_add_crm(**f)
        if ok and stage != "contact":
            for _ in range(_CRM_STAGES.index(stage)):
                db_promote_crm(new_id)
        self._redir("/crm", msg, not ok)

    def _handle_crm_edit(self) -> None:
        form = self._form()
        if form is None:
            return
        cid = self._int(form.getfirst("id"))
        f   = self._crm_fields(form)
        if not cid or not f["name"]:
            self._redir("/crm", "Invalid data.", True); return
        ok, msg = db_edit_crm(cid, **f)
        self._redir("/crm", msg, not ok)

    def _handle_crm_delete(self) -> None:
        form = self._form()
        if form is None:
            return
        cid = self._int(form.getfirst("id"))
        if not cid:
            self._redir("/crm", "Invalid ID.", True); return
        ok, msg = db_delete_crm(cid)
        self._redir("/crm", msg, not ok)

    def _handle_crm_promote(self) -> None:
        form = self._form()
        if form is None:
            return
        cid = self._int(form.getfirst("id"))
        if not cid:
            self._redir("/crm", "Invalid ID.", True); return
        ok, msg = db_promote_crm(cid)
        self._redir("/crm", msg, not ok)

    def _handle_crm_convert(self) -> None:
        form = self._form()
        if form is None:
            return
        cid = self._int(form.getfirst("id"))
        if not cid:
            self._redir("/crm", "Invalid ID.", True); return
        ok, msg, new_pid = db_convert_crm_to_project(cid)
        if ok:
            self._redir(f"/projects/{new_pid}", msg, False)
        else:
            self._redir("/crm", msg, True)

    # ── Transaction handlers ─────────────────────────────────────────────────

    def _txn_form(self) -> tuple["cgi.FieldStorage | None", int]:
        form = self._form()
        if form is None:
            return None, 0
        pid = self._int(form.getfirst("project_id"))
        return form, pid

    def _handle_transaction_add(self) -> None:
        form, pid = self._txn_form()
        if form is None:
            return
        fallback = f"/projects/{pid}" if pid else "/projects"
        direction = form.getfirst("direction", "").strip()
        if direction not in ("income", "expense"):
            self._redir(fallback, "Invalid direction.", True); return
        currency = (form.getfirst("currency", "AED") or "AED").strip().upper()
        if currency not in _VALID_CURRENCIES:
            currency = "AED"
        try:
            orig_amount = round(float(form.getfirst("orig_amount", "0") or "0"), 2)
        except ValueError:
            self._redir(fallback, "Invalid amount.", True); return
        if orig_amount <= 0:
            self._redir(fallback, "Amount must be greater than zero.", True); return
        amount_aed = round(orig_amount * FX_TO_AED[currency], 2)
        sid       = self._int(form.getfirst("stakeholder_id"))
        desc      = form.getfirst("description", "").strip()
        txn_date  = form.getfirst("txn_date", "").strip()
        is_common = form.getfirst("is_common", "") == "1"
        proj      = db_get_project(pid)
        ptype     = proj.get("type", "Software") if proj else "Software"
        orig_curr = currency if currency != "AED" else None
        orig_amt  = orig_amount if currency != "AED" else None
        ok, msg = db_add_transaction(pid, sid, direction, amount_aed, desc, txn_date,
                                     is_common, ptype, orig_amt, orig_curr)
        self._redir(f"/projects/{pid}#accounts", msg, not ok)

    def _handle_transaction_delete(self) -> None:
        form, pid = self._txn_form()
        if form is None:
            return
        tid = self._int(form.getfirst("id"))
        if not tid:
            self._redir(f"/projects/{pid}" if pid else "/projects", "Invalid ID.", True); return
        ok, msg = db_delete_transaction(tid)
        self._redir(f"/projects/{pid}#accounts", msg, not ok)

    def log_message(self, fmt: str, *args: Any) -> None:
        sys.stderr.write("%s - - [%s] %s\n" % (
            self.address_string(), self.log_date_time_string(), fmt % args))


# ── Entry point ────────────────────────────────────────────────────────────────

def main() -> None:
    ensure_upload_dir()
    ensure_db()
    server = ThreadingHTTPServer((HOST, PORT), UploadHandler)
    print(f"Shazana listening on http://{HOST}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
