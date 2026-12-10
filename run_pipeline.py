"""Run the SDN development pipeline and contract checks from any directory."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parent
SCHEMA_DIR = ROOT / "data" / "schemas"
SIMULATION = (
    "sdn/tests/test_phase5_e2e_integration_and_handoff.py"
    "::test_p5_03_end_to_end_12_step_lifecycle_across_multiple_ticks"
)
POSTGRES_SUITES = (
    "data.ingestion.test_management_api",
    "data.ingestion.test_online_ingestion",
    "testing.scripts.test_postgresql_contracts",
    "testing.scripts.test_postgresql_h5_i06",
    "sdn.tests.integration_postgres_v14",
)


def database_setup(database_url):
    """Apply the existing transactional SQL files under a session lock."""
    import psycopg2

    migrations = [SCHEMA_DIR / "schema_postgresql_dbeaver.sql"]
    migrations.extend(sorted(SCHEMA_DIR.glob("[0-9][0-9][0-9]_*.sql")))
    versions = [1, *(int(path.name.split("_", 1)[0]) for path in migrations[1:])]
    if versions != list(range(1, len(versions) + 1)):
        raise ValueError("SQL migrations must be contiguous and uniquely numbered")

    with closing(psycopg2.connect(database_url, connect_timeout=5)) as connection:
        connection.autocommit = True
        with connection.cursor() as cursor:
            cursor.execute("SET search_path TO public")
            cursor.execute("SELECT pg_catalog.pg_advisory_lock(62110317)")
            cursor.execute("SELECT pg_catalog.to_regclass('public.schema_migrations')")
            installed = []
            if cursor.fetchone()[0] is not None:
                cursor.execute("SELECT version FROM public.schema_migrations ORDER BY version")
                installed = [row[0] for row in cursor.fetchall()]
            if installed != versions[:len(installed)]:
                raise ValueError(f"Unexpected installed migration versions: {installed}")
            for version, path in zip(versions[len(installed):], migrations[len(installed):]):
                cursor.execute(path.read_text(encoding="utf-8"))
                print(f"Applied {version:03d} {path.name}", flush=True)
    print("PostgreSQL schema ready. Versions " + ", ".join(map(str, versions)), flush=True)


def run_module(module, *args):
    subprocess.run([sys.executable, "-m", module, *args], cwd=ROOT, check=True)


def require_database_url(parser):
    database_url = os.getenv("SDN_DATABASE_URL")
    if not database_url:
        parser.error("set SDN_DATABASE_URL or add it to the repository .env")
    return database_url


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("db_setup", help="Apply pending PostgreSQL schema migrations")
    commands.add_parser("db_test", help="Run PostgreSQL contract tests with zero skips")
    commands.add_parser("simulate", help="Exercise the in-memory SDN lifecycle")
    quick_start = commands.add_parser("quick_start", help="Set up DB, train/evaluate demo ML, and simulate SDN")
    quick_start.add_argument("--out", type=Path, help="New output directory, relative to the repository root")
    native = commands.add_parser("native", help="Forward arguments to the native Mininet/OVS launcher")
    native.add_argument("launcher_args", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)

    if (ROOT / ".env").is_file():
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env", override=False)

    try:
        if args.command in {"db_setup", "quick_start"}:
            database_setup(require_database_url(parser))
        if args.command == "db_test":
            require_database_url(parser)
            suite = unittest.defaultTestLoader.loadTestsFromNames(POSTGRES_SUITES)
            result = unittest.TextTestRunner(verbosity=2).run(suite)
            return int(not result.testsRun or bool(result.skipped) or not result.wasSuccessful())
        if args.command == "quick_start":
            output = args.out or Path(os.getenv("SDN_PIPELINE_OUTPUT", "ml/artifacts/quick_start"))
            run_module("ml", "demo", "--out", str(ROOT / output))
        if args.command in {"simulate", "quick_start"}:
            run_module("pytest", "-q", SIMULATION)
        if args.command == "native":
            run_module("integration.orchestration.launcher", *args.launcher_args)
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        parser.exit(1, f"{exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
