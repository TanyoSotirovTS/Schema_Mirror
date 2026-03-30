#!/usr/bin/env python3
"""
sync_to_duckdb.py — Mirror dbt source tables from Snowflake into a local DuckDB database.

Reads target/manifest.json from the current dbt project, connects to Snowflake using
existing profiles.yml credentials (same SSO as dbt), and loads source tables into a
per-project DuckDB file at ~/.dbt-mirror/<project>_mirror.db.

Usage (run from any dbt project root):
    python /path/to/sync_to_duckdb.py [OPTIONS]

Examples:
    # Full sync, default 10k row limit
    python sync_to_duckdb.py

    # Schema structure only — no data fetched
    python sync_to_duckdb.py --schema-only

    # Specific tables, full load
    python sync_to_duckdb.py --tables CLIENTS_MASTER_DATA --tables FISCAL_YEARS --limit 0

    # Custom manifest / profiles path
    python sync_to_duckdb.py --manifest path/to/manifest.json --profiles ~/.dbt/profiles.yml
"""

import json
import os
import re
import sys
from pathlib import Path

import click
import duckdb
import snowflake.connector
import yaml

# ---------------------------------------------------------------------------
# profiles.yml helpers
# ---------------------------------------------------------------------------

_ENV_VAR_RE = re.compile(r"\{\{\s*env_var\(['\"]([^'\"]+)['\"]\)\s*\}\}")


def _resolve_str(value: str) -> str:
    """Replace {{ env_var('X') }} with the value of os.environ['X']."""
    def _sub(m: re.Match) -> str:
        var = m.group(1)
        val = os.environ.get(var)
        if val is None:
            raise EnvironmentError(
                f"profiles.yml references env var '{var}' which is not set. "
                "Make sure your dbt environment variables are exported."
            )
        return val
    return _ENV_VAR_RE.sub(_sub, value)


def _resolve(obj):
    """Recursively resolve env_var() references in a parsed YAML structure."""
    if isinstance(obj, dict):
        return {k: _resolve(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_resolve(v) for v in obj]
    if isinstance(obj, str):
        return _resolve_str(obj)
    return obj


def find_profiles(cwd: Path) -> Path:
    """Find profiles.yml: project root first, then ~/.dbt/profiles.yml."""
    local = cwd / "profiles.yml"
    if local.exists():
        return local
    global_path = Path.home() / ".dbt" / "profiles.yml"
    if global_path.exists():
        return global_path
    raise FileNotFoundError(
        "Could not find profiles.yml in the current directory or ~/.dbt/. "
        "Pass --profiles to specify the path explicitly."
    )


def load_profile_target(profiles_path: Path, target_override: str | None) -> dict:
    """
    Load and resolve a single dbt target config from profiles.yml.
    Returns the resolved dict (account, user, role, warehouse, database, authenticator, ...).
    """
    with open(profiles_path, encoding="utf-8") as f:
        raw = yaml.safe_load(f)

    # Find first profile that has an 'outputs' key
    profile_data = next(
        (v for v in raw.values() if isinstance(v, dict) and "outputs" in v),
        None,
    )
    if not profile_data:
        raise ValueError(f"No valid dbt profile found in {profiles_path}")

    target_name = target_override or profile_data.get("target", "development")
    outputs: dict = profile_data.get("outputs", {})

    if target_name not in outputs:
        raise ValueError(
            f"Target '{target_name}' not found in {profiles_path}. "
            f"Available targets: {list(outputs.keys())}"
        )

    return _resolve(outputs[target_name])


# ---------------------------------------------------------------------------
# manifest.json helpers
# ---------------------------------------------------------------------------

ALWAYS_EXCLUDE = {"INFORMATION_SCHEMA"}


def load_sources(manifest_path: Path, extra_exclude: set[str]) -> tuple[str, list[dict]]:
    """
    Parse manifest.json and return (project_name, [source_node, ...]).
    Each source node dict has: database, schema, name, identifier, columns, description.
    """
    with open(manifest_path, encoding="utf-8") as f:
        manifest = json.load(f)

    project_name: str = manifest.get("metadata", {}).get("project_name", "unknown")
    exclude = ALWAYS_EXCLUDE | {s.upper() for s in extra_exclude}
    sources = []

    for node in manifest.get("sources", {}).values():
        schema: str = node.get("schema", "")
        if schema.upper() in exclude:
            continue
        sources.append({
            "database":    node.get("database", ""),
            "schema":      schema,
            "name":        node.get("name", ""),
            "identifier":  node.get("identifier") or node.get("name", ""),
            "columns":     node.get("columns", {}),
            "description": node.get("description", ""),
        })

    return project_name, sources


# ---------------------------------------------------------------------------
# Snowflake → DuckDB type mapping
# ---------------------------------------------------------------------------

_TYPE_MAP: dict[str, str] = {
    "VARCHAR":       "VARCHAR",
    "TEXT":          "VARCHAR",
    "STRING":        "VARCHAR",
    "CHAR":          "VARCHAR",
    "CHARACTER":     "VARCHAR",
    "NUMBER":        "DECIMAL(38, 6)",
    "NUMERIC":       "DECIMAL(38, 6)",
    "DECIMAL":       "DECIMAL(38, 6)",
    "INT":           "BIGINT",
    "INTEGER":       "BIGINT",
    "BIGINT":        "BIGINT",
    "SMALLINT":      "SMALLINT",
    "TINYINT":       "TINYINT",
    "BYTEINT":       "TINYINT",
    "FLOAT":         "DOUBLE",
    "FLOAT4":        "FLOAT",
    "FLOAT8":        "DOUBLE",
    "DOUBLE":        "DOUBLE",
    "REAL":          "FLOAT",
    "BOOLEAN":       "BOOLEAN",
    "BOOL":          "BOOLEAN",
    "DATE":          "DATE",
    "TIME":          "TIME",
    "TIMESTAMP":     "TIMESTAMP",
    "TIMESTAMP_NTZ": "TIMESTAMP",
    "TIMESTAMP_LTZ": "TIMESTAMPTZ",
    "TIMESTAMP_TZ":  "TIMESTAMPTZ",
    "DATETIME":      "TIMESTAMP",
    "VARIANT":       "VARCHAR",   # stored as JSON string
    "OBJECT":        "VARCHAR",
    "ARRAY":         "VARCHAR",
    "BINARY":        "BLOB",
    "VARBINARY":     "BLOB",
}


def map_sf_type(sf_type: str) -> str:
    """Map a Snowflake data type string to the closest DuckDB equivalent."""
    if not sf_type:
        return "VARCHAR"
    base = sf_type.upper().split("(")[0].strip()
    return _TYPE_MAP.get(base, "VARCHAR")


# ---------------------------------------------------------------------------
# DuckDB helpers
# ---------------------------------------------------------------------------

def ensure_schema(duck: duckdb.DuckDBPyConnection, schema: str) -> None:
    duck.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema.lower()}"')


def create_typed_table(duck: duckdb.DuckDBPyConnection, schema: str, table: str, columns: dict) -> None:
    """
    Create a typed table using column definitions from manifest.json.
    Used for --schema-only mode. Falls back to a stub if no columns are defined.
    """
    schema_q = schema.lower()
    table_q  = table.lower()

    if not columns:
        duck.execute(
            f'CREATE TABLE IF NOT EXISTS "{schema_q}"."{table_q}" (_no_columns_defined VARCHAR)'
        )
        return

    col_defs = [
        f'    "{col_name}" {map_sf_type(col_meta.get("data_type", ""))}'
        for col_name, col_meta in columns.items()
    ]
    ddl = (
        f'CREATE OR REPLACE TABLE "{schema_q}"."{table_q}" (\n'
        + ",\n".join(col_defs)
        + "\n)"
    )
    duck.execute(ddl)


def load_dataframe(duck: duckdb.DuckDBPyConnection, schema: str, table: str, df) -> int:
    """
    Load a pandas DataFrame into DuckDB as a full replace.
    Uses CREATE OR REPLACE TABLE so actual Snowflake types (via pandas) are preserved.
    Returns number of rows loaded.
    """
    schema_q = schema.lower()
    table_q  = table.lower()

    duck.register("_sync_tmp", df)
    duck.execute(
        f'CREATE OR REPLACE TABLE "{schema_q}"."{table_q}" AS SELECT * FROM _sync_tmp'
    )
    duck.unregister("_sync_tmp")
    return len(df)


# ---------------------------------------------------------------------------
# Snowflake fetch
# ---------------------------------------------------------------------------

def fetch_table(sf_conn, database: str, schema: str, identifier: str, limit: int):
    """Fetch a source table from Snowflake and return a pandas DataFrame."""
    limit_clause = f" LIMIT {limit}" if limit > 0 else ""
    sql = f'SELECT * FROM "{database}"."{schema}"."{identifier}"{limit_clause}'
    cur = sf_conn.cursor()
    cur.execute(sql)
    return cur.fetch_pandas_all()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.option(
    "--manifest", default="target/manifest.json", show_default=True,
    help="Path to dbt manifest.json (relative to CWD or absolute).",
)
@click.option(
    "--profiles", default=None,
    help="Path to profiles.yml. Auto-detected (project root → ~/.dbt/) if omitted.",
)
@click.option(
    "--target", default=None,
    help="dbt target name. Uses the default target from profiles.yml if omitted.",
)
@click.option(
    "--db-dir", default=str(Path.home() / ".dbt-mirror"), show_default=True,
    help="Directory where DuckDB .db files are stored.",
)
@click.option(
    "--limit", default=10_000, show_default=True,
    help="Max rows to fetch per table. Set to 0 for a full load.",
)
@click.option(
    "--tables", multiple=True,
    help="Sync specific tables only (by source name). Can be repeated.",
)
@click.option(
    "--schema-only", is_flag=True, default=False,
    help="Create table structure from manifest types only — skip fetching data.",
)
@click.option(
    "--exclude-schemas", default="",
    help="Comma-separated additional schemas to skip (INFORMATION_SCHEMA always skipped).",
)
@click.option(
    "--schemas", default="",
    help="Comma-separated schemas to include. Only tables in these schemas are synced.",
)
@click.option(
    "--database", default=None,
    help="Override the Snowflake database for all queries (e.g. AQUILA_PROD).",
)
def main(manifest, profiles, target, db_dir, limit, tables, schema_only, exclude_schemas, schemas, database):
    """
    Mirror dbt source tables from Snowflake into a local DuckDB database.

    Run from the root of any dbt project. The DuckDB file is written to
    ~/.dbt-mirror/<project_name>_mirror.db by default.
    """
    cwd = Path.cwd()

    # --- Resolve paths ---
    manifest_path = Path(manifest) if Path(manifest).is_absolute() else cwd / manifest
    db_dir_path   = Path(db_dir).expanduser()
    extra_exclude = {s.strip().upper() for s in exclude_schemas.split(",") if s.strip()}
    table_filter  = {t.upper() for t in tables}
    schema_filter = {s.strip().upper() for s in schemas.split(",") if s.strip()}

    # --- Load manifest ---
    if not manifest_path.exists():
        click.echo(f"ERROR: manifest.json not found at {manifest_path}\nRun `dbt compile` first.", err=True)
        sys.exit(1)

    project_name, sources = load_sources(manifest_path, extra_exclude)

    if schema_filter:
        sources = [s for s in sources if s["schema"].upper() in schema_filter]
    if table_filter:
        sources = [s for s in sources if s["name"].upper() in table_filter]

    schemas_found = sorted({s["schema"] for s in sources})
    click.echo(f"\nProject  : {project_name}")
    click.echo(f"Sources  : {len(sources)} tables across {len(schemas_found)} schemas")
    click.echo(f"Schemas  : {', '.join(schemas_found)}")
    if limit == 0:
        click.echo("Row limit: FULL LOAD")
    else:
        click.echo(f"Row limit: {limit:,} rows per table")
    if database:
        click.echo(f"Database : {database} (override)")
    if schema_only:
        click.echo("Mode     : schema only (no data)")
    click.echo()

    if not sources:
        click.echo("No source tables to sync. Check --tables filter or manifest.", err=True)
        sys.exit(0)

    # --- Load dbt profile (only needed when fetching data) ---
    profile_cfg = {}
    if not schema_only:
        try:
            profiles_path = Path(profiles).expanduser() if profiles else find_profiles(cwd)
            profile_cfg   = load_profile_target(profiles_path, target)
            click.echo(f"Profiles : {profiles_path}")
            click.echo(f"Target   : {target or 'default'}")
            click.echo(f"Account  : {profile_cfg.get('account')}")
            click.echo(f"Database : {profile_cfg.get('database')}")
            click.echo()
        except (FileNotFoundError, ValueError, EnvironmentError) as e:
            click.echo(f"ERROR loading profiles.yml: {e}", err=True)
            sys.exit(1)

    # --- Connect to Snowflake ---
    if not schema_only:
        click.echo("Connecting to Snowflake (browser SSO may open)...")
        try:
            # Strip .snowflakecomputing.com suffix — connector appends it automatically
            account_id = profile_cfg["account"].removesuffix(".snowflakecomputing.com")
            sf_conn = snowflake.connector.connect(
                account       = account_id,
                user          = profile_cfg["user"],
                role          = profile_cfg.get("role"),
                warehouse     = profile_cfg.get("warehouse"),
                database      = profile_cfg.get("database"),
                authenticator = profile_cfg.get("authenticator", "externalbrowser"),
                client_store_temporary_credential = True,
            )
            click.echo("Connected.\n")
        except Exception as e:
            click.echo(f"ERROR connecting to Snowflake: {e}", err=True)
            sys.exit(1)
    else:
        sf_conn = None

    # --- Open DuckDB ---
    db_dir_path.mkdir(parents=True, exist_ok=True)
    db_path = db_dir_path / f"{project_name}_mirror.db"
    duck    = duckdb.connect(str(db_path))
    click.echo(f"DuckDB   : {db_path}\n")

    # --- Sync loop ---
    ok = skipped = errors = 0

    for src in sources:
        schema     = src["schema"]
        table      = src["name"]
        identifier = src["identifier"]
        # Use --database override if provided, otherwise default to DEV
        db = database if database else src["database"].replace("PROD", "DEV").replace("prod", "dev")
        label      = f"{schema}.{table}"

        try:
            ensure_schema(duck, schema)

            if schema_only:
                create_typed_table(duck, schema, table, src["columns"])
                click.echo(f"  [SCHEMA] {label}")
                skipped += 1
                continue

            df   = fetch_table(sf_conn, db, schema, identifier, limit)
            rows = load_dataframe(duck, schema, table, df)

            suffix = "  ! limit reached" if limit > 0 and rows >= limit else ""
            click.echo(f"  [OK]     {label:<50}  {rows:>8,} rows{suffix}")
            ok += 1

        except Exception as e:
            click.echo(f"  [SKIP]   {label} — {e}", err=True)
            errors += 1

    # --- Cleanup ---
    if sf_conn:
        sf_conn.close()
    duck.close()

    click.echo(f"\n{'-' * 60}")
    click.echo(f"Done.  loaded={ok}  schema-only={skipped}  errors={errors}")
    click.echo(f"DuckDB file: {db_path}")

    if errors:
        sys.exit(1)


if __name__ == "__main__":
    main()
