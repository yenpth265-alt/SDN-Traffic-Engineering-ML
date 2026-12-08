"""F07 (config lane): a tampered ML deployment must be rejected before any run starts.

Logic: pinned_profile() compares deployment fields with the signed baseline. We feed it a
mutated copy of the deployment YAML in memory (no file is edited) and require a ValueError
naming the tampered field. Complexity: O(k) for k tampered fields; each call reads a few files.
Usage: python -m testing.scripts.check_config_rejection
"""
import sys
from pathlib import Path
from unittest import mock

from integration.orchestration import run_manifest

CASES = (
    ("model_sha256", "0" * 64, "model_sha256 differs"),
    ("ml_config_sha256", "f" * 64, "ml_config_sha256 differs"),
    ("lookback_L", 29, "lookback_L differs"),
    ("model_version", "tampered-version", "model_version differs"),
)


def tamperedRead(field, value, original, target):
    def read(path, *args, **kwargs):
        data = original(path, *args, **kwargs)
        if str(path).replace("\\", "/").endswith(target):
            data = {**data, field: value}
        return data
    return read


def main():
    root = Path.cwd()
    original = run_manifest.read_yaml
    target = original(root / run_manifest.PROFILES["H1"])["ml_deployment_config"]
    run_manifest.pinned_profile(root, "H1")  # control: untampered config must pass
    print("PASS  control: untampered H1 profile accepted")
    failed = 0
    for field, value, expected in CASES:
        with mock.patch.object(run_manifest, "read_yaml", tamperedRead(field, value, original, target)):
            try:
                run_manifest.pinned_profile(root, "H1")
                print(f"FAIL  {field}={value!r} was ACCEPTED")
                failed += 1
            except Exception as exc:  # the contract raises its own error type
                ok = expected in str(exc)
                print(("PASS  " if ok else "FAIL  ") + f"{field}: rejected [{exc}]")
                failed += 0 if ok else 1
    print(f"-> {failed} check(s) failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
