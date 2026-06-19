# Oracle → PostgreSQL Migration Tool

A single-file Python utility (`oracle_to_pg_migrate.py`) for a **one-time, data-only**
migration from an Oracle database to AWS RDS / Aurora PostgreSQL.

It streams each table out of Oracle in batches and loads it into PostgreSQL using the
client-side `COPY` protocol, with verbose progress, a resumable checkpoint file, a
no-write dry run, and a rollback path.

---

## Overview

- **One-time bulk data move.** Not a continuous replication or CDC tool.
- **Data only.** The target PostgreSQL schema (tables and columns) **must already
  exist** before you run a migration. Create it ahead of time with AWS SCT or your
  own DDL.
- **Read-only on Oracle.** The tool only issues `SELECT` and catalog queries against
  the source.
- **RDS/Aurora-friendly.** It uses psycopg's client-side `COPY ... FROM STDIN`, so it
  needs no server-side file access on the managed PostgreSQL instance.
- **Per-table transactions.** Each table is loaded inside a single transaction and
  committed on success; a failure rolls back only that table, leaving the checkpoint
  intact so `--resume` is safe.

## What it does NOT do

This tool moves **data**, nothing else. It does **not**:

- Create the schema, tables, or columns (these must pre-exist on the target).
- Create **indexes** or **foreign keys / constraints**.
- Reset or recreate **sequences** — Oracle sequences do **not** carry over. Skipping
  the post-migration sequence reset will cause primary-key collisions on the first
  inserts after cutover.
- Convert **PL/SQL** (packages, procedures, triggers, functions, views).
- Transform data types beyond what `COPY` accepts — it flags risky Oracle types during
  the dry run but does not rewrite values.

Handle all of the above separately. See **[Post-migration manual steps](#post-migration-manual-steps)**.

## Prerequisites

- **Python 3.8+**.
- **Network reachability to both databases** from wherever you run the tool. The common
  setup is to run from an **EC2 host inside the AWS VPC** that has:
  - a **VPN tunnel to the on-prem/remote Oracle** host, reachable on port **1521**, and
  - the **RDS/Aurora PostgreSQL** endpoint reachable on port **5432** (security group
    allows the EC2 host).
- **Database privileges:**
  - **Oracle:** `SELECT` on the schema/tables being migrated (read-only is sufficient).
  - **PostgreSQL:** a role that **owns the target schema** (needs `TRUNCATE` + `INSERT`/
    `COPY` on the target tables; rollback and clean-resume both `TRUNCATE`).

## Installation

```bash
git clone https://github.com/pulidongz/oracle-to-pg-migrate.git
cd oracle-to-pg-migrate

# (recommended) isolate dependencies
python3 -m venv .venv
source .venv/bin/activate

pip install -r requirements.txt
```

Dependencies are [`oracledb`](https://pypi.org/project/oracledb/) and
[`psycopg[binary]`](https://pypi.org/project/psycopg/). The `oracledb` driver runs in
thin mode by default, so no Oracle Instant Client install is required.

## Configuration

All credentials are read from **environment variables** — nothing is hardcoded in the
script. There are eleven variables (three are optional with defaults):

| Variable | Required | Default | Description |
|---|---|---|---|
| `ORA_HOST` | yes | — | Oracle hostname or IP |
| `ORA_PORT` | no | `1521` | Oracle listener port |
| `ORA_SERVICE` | yes | — | Oracle service name |
| `ORA_USER` | yes | — | Oracle user (SELECT privilege) |
| `ORA_PASSWORD` | yes | — | Oracle password |
| `PG_HOST` | yes | — | PostgreSQL / RDS endpoint |
| `PG_PORT` | no | `5432` | PostgreSQL port |
| `PG_DB` | yes | — | Target database name |
| `PG_USER` | yes | — | PostgreSQL user (owns target schema) |
| `PG_PASSWORD` | yes | — | PostgreSQL password |
| `PG_SSLMODE` | no | `require` | libpq SSL mode |

For local use, copy the template and fill it in:

```bash
cp .env.example .env
# edit .env with real values, then load it into your shell:
set -a; source .env; set +a
```

`.env` is gitignored. **For production, do not use a plaintext `.env`.** Pull the
credentials from **AWS Secrets Manager** (or SSM Parameter Store) and export them into
the environment just before invoking the tool.

> **Security:** never commit `.env` or the state file. Both are already covered by
> `.gitignore`. See [Security note](#security-note).

## Usage

The only always-required flag is `--schema` (the Oracle owner/schema to migrate).

```
oracle_to_pg_migrate.py --schema SCHEMA [--tables T1 T2 ...]
                        [--statefile migration_state.json]
                        [--batch-size 5000]
                        [--dryrun | --resume | --rollback]
                        [--quiet]
```

### Dry run (writes nothing — your go/no-go gate)

Verifies both connections, lists every table with row and column counts, checks each
target table exists on PostgreSQL, and flags type-mapping concerns. Exits non-zero if
any blocker is found.

```bash
./oracle_to_pg_migrate.py --schema HR --dryrun
```

### Full migration run

Streams every table in the schema and loads it via `COPY`, committing per table.

```bash
./oracle_to_pg_migrate.py --schema HR
```

### Migrate a subset of tables

```bash
./oracle_to_pg_migrate.py --schema HR --tables EMPLOYEES DEPARTMENTS
```

### Resume after an interruption

Continues from the checkpoint file: skips tables marked `done`, and **truncates +
reloads** any table that was mid-load when the previous run stopped.

```bash
./oracle_to_pg_migrate.py --schema HR --resume
```

### Rollback

Truncates every table this tool loaded (tracked in the state file) and removes the
state file so the next run starts clean. **Requires typing `ROLLBACK` to confirm.**

```bash
./oracle_to_pg_migrate.py --schema HR --rollback
```

### Other flags

- `--statefile PATH` — checkpoint file location (default `migration_state.json`).
- `--batch-size N` — rows fetched/loaded per batch (default `5000`). Tune for
  throughput vs. memory.
- `--quiet` — suppress the per-batch progress lines (per-table summaries still print).

## Recommended workflow

Follow this sequence for a safe cutover:

1. **`--dryrun`** — treat it as the **go/no-go gate**. Resolve every `BLOCKER`
   (e.g. `TARGET MISSING`, `BFILE` columns) before going further.
2. **First real run against one small table** via `--tables` — e.g.
   `--schema HR --tables DEPARTMENTS`.
3. **Verify the row count matches** on the PostgreSQL side
   (`SELECT count(*) FROM departments;`) against the Oracle source.
4. **Full run** — `--schema HR`.
5. **`--resume`** if the run is interrupted for any reason.

## Post-migration manual steps

The tool deliberately stops at data. After a successful load you must:

1. **Build indexes and foreign keys / constraints** on the target tables.
2. **Reset sequences.** Oracle sequences do not migrate. Advance each PostgreSQL
   sequence past the max existing key, e.g.:
   ```sql
   SELECT setval('employees_employee_id_seq',
                  (SELECT COALESCE(MAX(employee_id), 1) FROM employees));
   ```
   Skipping this causes **primary-key collisions** on the first post-cutover inserts.
3. **Convert PL/SQL** (procedures, packages, triggers, views) separately — none of it
   is handled here.
4. **Validate row counts** for every table (source vs. target) before cutover.

The tool prints a reminder of these steps at the end of a successful run.

## Troubleshooting

- **Connection failures (Oracle or PostgreSQL).** Almost always a network/access
  problem rather than a credential one: check the **VPN tunnel/routing** to Oracle
  (port 1521) and the **security-group rules** for the RDS endpoint (port 5432). The
  dry run is the fastest way to confirm both connections in isolation. Before each DB
  login the tool runs a **pre-flight TCP reachability check** — if a host/port can't be
  reached it reports `... is not reachable at host:port (...) This is a
  network/connectivity problem, not credentials`, which lets you tell a routing/firewall
  issue apart from an auth/service-name failure at a glance.
- **`TARGET MISSING` during dry run.** The target table doesn't exist on PostgreSQL —
  the schema wasn't fully pre-created. Create the missing DDL and re-run the dry run.
  (Note: the existence check matches by table name in `information_schema.tables`;
  ensure the table is created in a schema on the connection's `search_path`.)
- **A table failed mid-migration.** That table was rolled back; the rest of the
  checkpoint is intact. Fix the underlying issue and rerun with **`--resume`** — it
  will truncate the partial table and reload it cleanly.
- **Type warnings in the dry run.** `NUMBER` without precision, `LONG`, `ROWID`,
  `XMLTYPE`, etc. are flagged for review. `BFILE` is a hard **blocker** (an external
  file pointer that cannot be migrated as data).

## Security note

- Credentials are supplied **only via environment variables** — preferably from **AWS
  Secrets Manager** in production, never hardcoded.
- **Never commit** `.env` (real credentials) or `migration_state.json` (internal schema
  table names and row counts). Both are gitignored.
- The Oracle account only needs **read** access; grant `SELECT` and nothing more.

## License

[MIT](LICENSE).
