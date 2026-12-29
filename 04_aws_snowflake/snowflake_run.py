import argparse
import os
import re
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parent.parent
SQL_DIR = Path(__file__).resolve().parent / "snowflake"
SQL_FILES = ["01_setup_stage.sql", "02_copy_into.sql", "03_risk_analytics.sql"]


def split_statements(sql_text: str) -> list[str]:
    cleaned_lines = [line for line in sql_text.splitlines() if not line.strip().startswith("--")]
    joined = "\n".join(cleaned_lines)
    return [stmt.strip() for stmt in joined.split(";") if stmt.strip()]


def render_sql(sql_text: str, env: dict[str, str]) -> str:
    def repl(match: re.Match) -> str:
        key = match.group(1)
        if key not in env or not env[key]:
            raise ValueError(f"Missing required environment variable for SQL: {key}")
        return env[key]

    return re.sub(r"\$\{([A-Z0-9_]+)\}", repl, sql_text)


def print_result(cols: list[str], rows: list[tuple]) -> None:
    if not rows:
        print("(0 rows)")
        return
    widths = [max(len(str(c)), max(len(str(r[i])) for r in rows)) for i, c in enumerate(cols)]
    print(" | ".join(str(c).ljust(widths[i]) for i, c in enumerate(cols)))
    print("-+-".join("-" * w for w in widths))
    for r in rows[:25]:
        print(" | ".join(str(r[i]).ljust(widths[i]) for i in range(len(cols))))


def main() -> int:
    load_dotenv(ROOT_DIR / ".env")
    parser = argparse.ArgumentParser(description="Run Snowflake stage, COPY INTO, and IKE risk SQL scripts.")
    parser.add_argument("--dry-run", action="store_true", help="Verify connector import and SQL files without connecting")
    parser.add_argument("--authenticator", default=None, help="Optional Snowflake authenticator (e.g. externalbrowser)")
    args = parser.parse_args()

    import snowflake.connector  # noqa: F401

    if args.dry_run:
        for fname in SQL_FILES:
            p = SQL_DIR / fname
            stmts = split_statements(p.read_text(encoding="utf-8"))
            print(f"[DRY-RUN] {fname}: {len(stmts)} SQL statements")
        print("\nSnowflake connector imported OK and all SQL scripts parsed cleanly.")
        return 0

    account = os.getenv("SNOWFLAKE_ACCOUNT", "").strip()
    user = os.getenv("SNOWFLAKE_USER", "").strip()
    password = os.getenv("SNOWFLAKE_PASSWORD", "").strip()
    if not account or not user or (not password and not args.authenticator):
        print("ERROR: Fill SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER (and SNOWFLAKE_PASSWORD) in .env first.")
        return 1

    env_map = {
        "AWS_S3_BUCKET": os.getenv("AWS_S3_BUCKET", "").strip(),
        "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", "").strip(),
        "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", "").strip(),
    }

    conn_kwargs = {"account": account, "user": user}
    if args.authenticator:
        conn_kwargs["authenticator"] = args.authenticator
    else:
        conn_kwargs["password"] = password

    print(f"Connecting to Snowflake account '{account}' as '{user}'...")
    conn = snowflake.connector.connect(**conn_kwargs)
    try:
        cur = conn.cursor()
        for fname in SQL_FILES:
            print(f"\n==================== {fname} ====================")
            raw_sql = (SQL_DIR / fname).read_text(encoding="utf-8")
            rendered = render_sql(raw_sql, env_map)
            for stmt in split_statements(rendered):
                header = stmt.splitlines()[0][:80]
                if "CREDENTIALS" in stmt:
                    header = "CREATE OR REPLACE STAGE S3_IKE_STAGE (credentials redacted)"
                print(f"\n> {header}...")
                cur.execute(stmt)
                if cur.description:
                    cols = [d[0] for d in cur.description]
                    rows = cur.fetchall()
                    print_result(cols, rows)
        print("\nAll Snowflake scripts completed successfully!")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
