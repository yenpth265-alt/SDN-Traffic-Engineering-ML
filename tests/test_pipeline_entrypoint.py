import subprocess
import sys

from run_pipeline import ROOT


def test_cli_help_works_outside_repository(tmp_path):
    result = subprocess.run(
        [sys.executable, str(ROOT / "run_pipeline.py"), "--help"],
        cwd=tmp_path, capture_output=True, text=True, check=True,
    )
    assert {"db_setup", "db_test", "simulate", "quick_start", "native"} <= {
        arg.strip(",") for arg in result.stdout.split()
    }
