#!/usr/bin/env python3
"""
Oracle -> PostgreSQL one-time migration tool.

Features
--------
- --dryrun        : verify both connections, list tables, report row counts and
                    type-mapping warnings. Writes NOTHING to the target.
- verbose progress: per-table and per-batch logging of rows migrated, tables done.
- resumable       : a checkpoint/state file records each table's status. A failed
                    or interrupted run can be resumed with --resume and picks up
                    from the last incomplete table.
- rollback        : --rollback truncates the tables this tool loaded (tracked in
                    the state file) and resets the run, so you can start clean.

Design notes
------------
- Read-only on Oracle (SELECT only). Schema is assumed to already exist on the
  PostgreSQL target (create it ahead of time via SCT or your own DDL). This tool
  moves DATA, not DDL or PL/SQL.
- Loads with the client-side COPY protocol (psycopg) so it works on RDS/Aurora
  without server file access.
- Loads per table inside a single transaction; a per-table failure rolls back
  that table only, leaving the checkpoint intact so --resume is safe.

Dependencies
------------
    pip install oracledb psycopg[binary]

Credentials are read from environment variables (never hardcode):
    ORA_HOST ORA_PORT ORA_SERVICE ORA_USER ORA_PASSWORD
    PG_HOST  PG_PORT  PG_DB      PG_USER PG_PASSWORD
    PG_SSLMODE (optional, default 'require')
"""

import argparse
import json
import os
import socket
import sys
import time
from datetime import datetime, timezone

try:
    import oracledb
except ImportError:
    oracledb = None
try:
    import psycopg
except ImportError:
    psycopg = None


# --------------------------------------------------------------------------- #
# Logging
# --------------------------------------------------------------------------- #
class Log:
    def __init__(self, verbose=True):
        self.verbose = verbose

    def _stamp(self):
        return datetime.now().strftime("%H:%M:%S")

    def info(self, msg):
        print(f"[{self._stamp()}] {msg}", flush=True)

    def vinfo(self, msg):
        if self.verbose:
            print(f"[{self._stamp()}]   {msg}", flush=True)

    def warn(self, msg):
        print(f"[{self._stamp()}] WARN  {msg}", flush=True)

    def error(self, msg):
        print(f"[{self._stamp()}] ERROR {msg}", file=sys.stderr, flush=True)

    def ok(self, msg):
        print(f"[{self._stamp()}] OK    {msg}", flush=True)


# --------------------------------------------------------------------------- #
# State / checkpoint file  (enables resume + rollback)
# --------------------------------------------------------------------------- #
class State:
    """
    Persists progress to a JSON file so a run can resume or be rolled back.

    Per-table status is one of:
        pending     - not started
        in_progress - started, not confirmed complete (treated as incomplete)
        done        - committed successfully on the target
    """

    def __init__(self, path):
        self.path = path
        self.data = {
            "started_at": None,
            "run_id": None,
            "tables": {},  # name -> {status, source_rows, loaded_rows, updated_at}
        }

    def load(self):
        if os.path.exists(self.path):
            with open(self.path) as f:
                self.data = json.load(f)
            return True
        return False

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.data, f, indent=2)
        os.replace(tmp, self.path)  # atomic write

    def init_run(self, tables):
        self.data["started_at"] = datetime.now(timezone.utc).isoformat()
        self.data["run_id"] = str(int(time.time()))
        for t in tables:
            self.data["tables"].setdefault(
                t, {"status": "pending", "source_rows": None,
                     "loaded_rows": 0, "updated_at": None}
            )
        self.save()

    def set(self, table, **kw):
        rec = self.data["tables"].setdefault(
            table, {"status": "pending", "source_rows": None,
                    "loaded_rows": 0, "updated_at": None}
        )
        rec.update(kw)
        rec["updated_at"] = datetime.now(timezone.utc).isoformat()
        self.save()

    def status(self, table):
        return self.data["tables"].get(table, {}).get("status", "pending")

    def loaded_tables(self):
        return [t for t, r in self.data["tables"].items()
                if r["status"] in ("done", "in_progress")]


# --------------------------------------------------------------------------- #
# Connections
# --------------------------------------------------------------------------- #
def env(name, required=True, default=None):
    val = os.environ.get(name, default)
    if required and not val:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return val


def check_reachable(host, port, label, log, timeout=5.0):
    """Pre-flight TCP reachability check, run before attempting a DB connection.

    Opening the socket here separates a *network* problem (port unreachable:
    VPN/routing/security-group) from an *auth/config* problem (port reachable
    but the database rejects the login or service/db name). Raises RuntimeError
    with a network-specific message if the socket cannot be opened in time.
    """
    port = int(port)
    log.vinfo(f"Checking {label} reachability at {host}:{port} ...")
    try:
        with socket.create_connection((host, port), timeout=timeout):
            pass
    except OSError as e:
        raise RuntimeError(
            f"{label} is not reachable at {host}:{port} ({e}). "
            f"This is a network/connectivity problem, not credentials — verify "
            f"VPN tunnel/routing and firewall/security-group rules, then retry."
        ) from e
    log.vinfo(f"{label} reachable at {host}:{port}.")


def connect_oracle(log):
    if oracledb is None:
        raise RuntimeError("oracledb not installed. Run: pip install oracledb")
    host = env("ORA_HOST")
    port = env("ORA_PORT", default="1521", required=False)
    service = env("ORA_SERVICE")
    user = env("ORA_USER")
    pwd = env("ORA_PASSWORD")
    check_reachable(host, port, "Oracle", log)
    dsn = oracledb.makedsn(host, int(port), service_name=service)
    log.vinfo(f"Connecting to Oracle {user}@{host}:{port}/{service} ...")
    conn = oracledb.connect(user=user, password=pwd, dsn=dsn)
    return conn


def connect_pg(log):
    if psycopg is None:
        raise RuntimeError("psycopg not installed. Run: pip install 'psycopg[binary]'")
    host = env("PG_HOST")
    port = env("PG_PORT", default="5432", required=False)
    db = env("PG_DB")
    user = env("PG_USER")
    pwd = env("PG_PASSWORD")
    sslmode = env("PG_SSLMODE", default="require", required=False)
    check_reachable(host, port, "PostgreSQL", log)
    log.vinfo(f"Connecting to PostgreSQL {user}@{host}:{port}/{db} (sslmode={sslmode}) ...")
    conn = psycopg.connect(
        host=host, port=port, dbname=db, user=user, password=pwd, sslmode=sslmode
    )
    return conn


# --------------------------------------------------------------------------- #
# Schema introspection + type-mapping checks
# --------------------------------------------------------------------------- #
# Oracle types that map cleanly to PostgreSQL without surprises.
SAFE_TYPES = {
    "VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "CLOB", "NCLOB",
    "DATE", "TIMESTAMP", "FLOAT", "BINARY_FLOAT", "BINARY_DOUBLE",
    "RAW", "BLOB",
}
# Types worth flagging — they convert, but watch the edge cases.
WARN_TYPES = {
    "NUMBER": "NUMBER without precision -> use numeric; check integer vs decimal intent",
    "LONG": "deprecated Oracle type; verify it fits target column (text/bytea)",
    "ROWID": "Oracle physical row id has no PostgreSQL equivalent; usually drop it",
    "UROWID": "no PostgreSQL equivalent; usually drop it",
    "BFILE": "external file pointer; cannot migrate as data",
    "INTERVAL": "verify interval mapping",
    "XMLTYPE": "maps to xml/text; verify",
}


def get_source_tables(ora_conn, schema, only=None):
    """Return list of table names in the given Oracle schema."""
    cur = ora_conn.cursor()
    cur.execute(
        "SELECT table_name FROM all_tables WHERE owner = :o ORDER BY table_name",
        o=schema.upper(),
    )
    tables = [r[0] for r in cur.fetchall()]
    cur.close()
    if only:
        wanted = {t.upper() for t in only}
        tables = [t for t in tables if t.upper() in wanted]
    return tables


def get_columns(ora_conn, schema, table):
    """Return [(col_name, data_type)] for an Oracle table, in column order."""
    cur = ora_conn.cursor()
    cur.execute(
        """SELECT column_name, data_type
             FROM all_tab_columns
            WHERE owner = :o AND table_name = :t
            ORDER BY column_id""",
        o=schema.upper(), t=table.upper(),
    )
    cols = cur.fetchall()
    cur.close()
    return cols


def count_rows(ora_conn, schema, table):
    cur = ora_conn.cursor()
    cur.execute(f'SELECT COUNT(*) FROM "{schema.upper()}"."{table.upper()}"')
    n = cur.fetchone()[0]
    cur.close()
    return n


def check_types(columns):
    """Return (warnings, blockers) for a table's columns."""
    warnings, blockers = [], []
    for name, dtype in columns:
        base = dtype.split("(")[0].strip().upper()
        if base in WARN_TYPES:
            msg = f"{name} ({dtype}): {WARN_TYPES[base]}"
            if base == "BFILE":
                blockers.append(msg)
            else:
                warnings.append(msg)
        elif base not in SAFE_TYPES and not base.startswith("TIMESTAMP"):
            warnings.append(f"{name} ({dtype}): unrecognized type, verify mapping")
    return warnings, blockers


# --------------------------------------------------------------------------- #
# Dry run
# --------------------------------------------------------------------------- #
def do_dryrun(log, schema, only=None):
    log.info("=== DRY RUN (no data will be written) ===")

    # Connectivity
    try:
        ora = connect_oracle(log)
        log.ok("Oracle connection established.")
    except Exception as e:
        log.error(f"Oracle connection FAILED: {e}")
        return 1
    try:
        pg = connect_pg(log)
        log.ok("PostgreSQL connection established.")
    except Exception as e:
        log.error(f"PostgreSQL connection FAILED: {e}")
        ora.close()
        return 1

    # Table inventory + checks
    tables = get_source_tables(ora, schema, only)
    if not tables:
        log.warn(f"No tables found in schema '{schema}'"
                 + (f" matching {only}" if only else ""))
        ora.close(); pg.close()
        return 1

    log.info(f"Found {len(tables)} table(s) in schema '{schema}'.")
    total_rows = 0
    any_blocker = False
    pgcur = pg.cursor()

    for t in tables:
        cols = get_columns(ora, schema, t)
        rows = count_rows(ora, schema, t)
        total_rows += rows
        warnings, blockers = check_types(cols)

        # Does the target table exist?
        pgcur.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_name = %s",
            (t.lower(),),
        )
        target_exists = pgcur.fetchone() is not None
        target_flag = "target OK" if target_exists else "TARGET MISSING"
        if not target_exists:
            any_blocker = True

        status = "OK" if (target_exists and not blockers) else "ATTENTION"
        log.info(f"  [{status}] {t}: {rows:,} rows, {len(cols)} cols, {target_flag}")
        for w in warnings:
            log.warn(f"      type-warning: {w}")
        for b in blockers:
            any_blocker = True
            log.error(f"      BLOCKER: {b}")

    log.info(f"Total rows across all tables: {total_rows:,}")
    pgcur.close()
    ora.close()
    pg.close()

    if any_blocker:
        log.error("Dry run finished with BLOCKERS. Resolve them before migrating.")
        return 1
    log.ok("Dry run finished. All tables look migratable.")
    return 0


# --------------------------------------------------------------------------- #
# Migration
# --------------------------------------------------------------------------- #
def migrate_table(log, ora, pg, schema, table, batch_size, state):
    """Migrate one table inside a single PG transaction. Returns rows loaded."""
    cols = get_columns(ora, schema, table)
    col_names = [c[0] for c in cols]
    src_rows = count_rows(ora, schema, table)
    state.set(table, status="in_progress", source_rows=src_rows, loaded_rows=0)

    quoted_src_cols = ", ".join(f'"{c}"' for c in col_names)
    select_sql = f'SELECT {quoted_src_cols} FROM "{schema.upper()}"."{table.upper()}"'

    target = table.lower()
    quoted_tgt_cols = ", ".join(f'"{c.lower()}"' for c in col_names)
    copy_sql = f'COPY "{target}" ({quoted_tgt_cols}) FROM STDIN'

    ocur = ora.cursor()
    ocur.arraysize = batch_size
    ocur.execute(select_sql)

    loaded = 0
    t0 = time.time()
    with pg.transaction():  # all-or-nothing for THIS table
        with pg.cursor().copy(copy_sql) as cp:
            while True:
                rows = ocur.fetchmany(batch_size)
                if not rows:
                    break
                for row in rows:
                    cp.write_row(row)
                loaded += len(rows)
                pct = (loaded / src_rows * 100) if src_rows else 100
                rate = loaded / max(time.time() - t0, 0.001)
                log.vinfo(
                    f"{table}: {loaded:,}/{src_rows:,} rows "
                    f"({pct:5.1f}%)  {rate:,.0f} rows/s"
                )
                state.set(table, loaded_rows=loaded)
    ocur.close()

    state.set(table, status="done", loaded_rows=loaded)
    elapsed = time.time() - t0
    log.ok(f"{table}: committed {loaded:,} rows in {elapsed:,.1f}s")
    return loaded


def do_migrate(log, schema, statefile, batch_size, resume, only=None):
    state = State(statefile)
    resuming = state.load() if resume else False

    try:
        ora = connect_oracle(log)
        log.ok("Oracle connection established.")
        pg = connect_pg(log)
        pg.autocommit = False
        log.ok("PostgreSQL connection established.")
    except Exception as e:
        log.error(f"Connection failed: {e}")
        return 1

    tables = get_source_tables(ora, schema, only)
    if not resuming:
        state.init_run(tables)
        log.info(f"New migration run {state.data['run_id']} "
                 f"with {len(tables)} table(s).")
    else:
        log.info(f"Resuming run {state.data['run_id']}.")

    grand_total = 0
    done_count = 0
    for i, t in enumerate(tables, 1):
        st = state.status(t)
        if st == "done":
            log.info(f"({i}/{len(tables)}) SKIP {t} (already done)")
            done_count += 1
            continue
        if st == "in_progress" and resuming:
            # Partial load from a prior crash: truncate and redo cleanly.
            log.warn(f"({i}/{len(tables)}) {t} was in-progress; "
                     f"truncating target and reloading from scratch.")
            try:
                with pg.transaction():
                    pg.execute(f'TRUNCATE TABLE "{t.lower()}"')
            except Exception as e:
                log.error(f"Could not truncate {t} for clean resume: {e}")
                ora.close(); pg.close()
                return 1

        log.info(f"({i}/{len(tables)}) Migrating {t} ...")
        try:
            n = migrate_table(log, ora, pg, schema, t, batch_size, state)
            grand_total += n
            done_count += 1
        except Exception as e:
            log.error(f"{t} FAILED: {e}")
            log.error("This table was rolled back. Fix the issue and rerun with "
                      "--resume to continue from here.")
            ora.close(); pg.close()
            return 1

    ora.close()
    pg.close()
    log.ok(f"Migration complete: {done_count}/{len(tables)} tables, "
           f"{grand_total:,} rows loaded this run.")
    log.info("Reminder: sequences, indexes/constraints, and PL/SQL are NOT handled "
             "by this tool. Build indexes/constraints and reset sequences now, then "
             "validate row counts before cutover.")
    return 0


# --------------------------------------------------------------------------- #
# Rollback
# --------------------------------------------------------------------------- #
def do_rollback(log, statefile):
    state = State(statefile)
    if not state.load():
        log.error(f"No state file at {statefile}; nothing to roll back.")
        return 1

    targets = state.loaded_tables()
    if not targets:
        log.info("State file shows no tables were loaded. Nothing to roll back.")
        return 0

    log.warn(f"Rollback will TRUNCATE {len(targets)} target table(s): "
             f"{', '.join(targets)}")
    confirm = input("Type 'ROLLBACK' to confirm: ").strip()
    if confirm != "ROLLBACK":
        log.info("Rollback aborted.")
        return 1

    try:
        pg = connect_pg(log)
    except Exception as e:
        log.error(f"PostgreSQL connection failed: {e}")
        return 1

    for t in targets:
        try:
            with pg.transaction():
                pg.execute(f'TRUNCATE TABLE "{t.lower()}"')
            log.ok(f"Truncated {t}")
        except Exception as e:
            log.error(f"Could not truncate {t}: {e}")
    pg.close()

    # Reset state so a fresh run starts clean.
    os.remove(statefile)
    log.ok(f"Rollback complete. State file removed; next run starts fresh.")
    return 0


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def main():
    p = argparse.ArgumentParser(
        description="One-time Oracle -> PostgreSQL data migration "
                    "(dryrun, verbose, resumable, rollback)."
    )
    p.add_argument("--schema", required=True,
                   help="Oracle schema (owner) to migrate, e.g. HR")
    p.add_argument("--tables", nargs="*", default=None,
                   help="Optional subset of table names (default: all in schema)")
    p.add_argument("--statefile", default="migration_state.json",
                   help="Checkpoint file for resume/rollback "
                        "(default: migration_state.json)")
    p.add_argument("--batch-size", type=int, default=5000,
                   help="Rows fetched/loaded per batch (default: 5000)")
    p.add_argument("--dryrun", action="store_true",
                   help="Verify connections and tables only; write nothing")
    p.add_argument("--resume", action="store_true",
                   help="Resume from the existing state file")
    p.add_argument("--rollback", action="store_true",
                   help="Truncate loaded tables and reset the run")
    p.add_argument("--quiet", action="store_true",
                   help="Less verbose per-batch logging")
    args = p.parse_args()

    log = Log(verbose=not args.quiet)

    if args.dryrun:
        return do_dryrun(log, args.schema, only=args.tables)
    if args.rollback:
        return do_rollback(log, args.statefile)
    return do_migrate(log, args.schema, args.statefile, args.batch_size,
                      args.resume, only=args.tables)


if __name__ == "__main__":
    sys.exit(main())
