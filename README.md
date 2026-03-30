# local-schema-mirror

Mirror dbt **source tables** from Snowflake into a local DuckDB database, then expose it
to Claude via MCP so you can chat with your data without pasting schema context manually.

One `.db` file per client project. No extra Snowflake permissions needed — uses the same
SSO credentials as `dbt run`.

---

## How it works

```
dbt compile
    └── target/manifest.json
            └── sync_to_duckdb.py
                    ├── reads source nodes (RAW_* schemas)
                    ├── connects to Snowflake (browser SSO)
                    ├── fetches rows via snowflake-connector-python
                    └── writes to ~/.dbt-mirror/<project>_mirror.db
                                └── exposed to Claude via mcp-server-duckdb
```

---

## Setup

### 1. Install dependencies

```bash
cd Schema_Mirror
pip install -e .
# or with uv:
uv pip install -e .
```

### 2. Run from a dbt project root

```bash
cd /path/to/your/dbt-project

# Default: 10k rows per table, uses ./profiles.yml
python /path/to/sync_to_duckdb.py

# Full load on specific tables
python /path/to/sync_to_duckdb.py --tables CLIENTS_MASTER_DATA --tables FISCAL_YEARS --limit 0

# Structure only (no Snowflake connection needed)
python /path/to/sync_to_duckdb.py --schema-only

# Custom row limit
python /path/to/sync_to_duckdb.py --limit 50000
```

Browser SSO will open once per session (same as `dbt run`).

### 3. Wire up VS Code (optional)

Copy `tasks.json.template` to `.vscode/tasks.json` in your dbt project.

Add this to your `.vscode/settings.json`:
```json
{
    "mirror.scriptPath": "C:/path/to/Schema_Mirror/sync_to_duckdb.py"
}
```

`Ctrl+Shift+B` now runs `dbt compile` → sync to DuckDB in sequence.

---

## Connect Claude via MCP

Install the DuckDB MCP server (requires Node.js):
```bash
npm install -g mcp-server-duckdb
```

Register a mirror per project in Claude Code:
```bash
# MetaDuck
claude mcp add duckdb-metaduck -- npx mcp-server-duckdb ~/.dbt-mirror/metaduck_mirror.db --read-only

# ACE / Aquila
claude mcp add duckdb-ace -- npx mcp-server-duckdb ~/.dbt-mirror/ace_mirror.db --read-only
```

Switch active mirror by telling Claude which project you are working on — it will use the
correct MCP server. Only one needs to be active at a time.

---

## DuckDB file layout

```
~/.dbt-mirror/
├── metaduck_mirror.db
│   ├── raw_klardaten_api.clients_master_data
│   ├── raw_klardaten_api.account_postings
│   ├── raw_finstruct_config.pnl_category_mapping
│   └── ...
└── ace_mirror.db
    └── ...
```

Schemas are lowercased to match SQL conventions. Tables match the source identifier name.

---

## CLI reference

| Option | Default | Description |
|---|---|---|
| `--manifest` | `target/manifest.json` | Path to compiled manifest |
| `--profiles` | auto-detected | Path to profiles.yml |
| `--target` | profile default | dbt target name |
| `--db-dir` | `~/.dbt-mirror/` | Where .db files are stored |
| `--limit N` | `10000` | Rows per table (`0` = full load) |
| `--tables T` | all | Sync specific tables only (repeatable) |
| `--schema-only` | false | Structure only, no data fetch |
| `--exclude-schemas` | `` | Extra schemas to skip (comma-separated) |

---

## Per-table row limits

For high-volume tables (e.g. `ACCOUNT_POSTINGS`), use `--limit` or sync them separately:

```bash
# Sync reference tables fully, skip transactions
python sync_to_duckdb.py \
  --exclude-schemas RAW_KLARDATEN_API \
  --limit 0

# Then sync just the transaction table with a limit
python sync_to_duckdb.py \
  --tables ACCOUNT_POSTINGS \
  --limit 100000
```

---

## Updating the mirror

Re-run the script any time sources change or after a `dbt compile`. DuckDB tables are
fully replaced on each sync (`CREATE OR REPLACE TABLE`).
