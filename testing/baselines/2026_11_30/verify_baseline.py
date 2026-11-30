"""Verify immutable source pins and fixture byte digests using Git objects."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess


ROOT = Path(__file__).resolve().parents[3]
BASE = Path(__file__).resolve().parent
REL = BASE.relative_to(ROOT).as_posix()


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


def git_text(*args):
    return git(*args).decode("utf-8").strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle-ref", default="HEAD")
    parser.add_argument("--working-tree", action="store_true", help="Verify copied files before committing")
    args = parser.parse_args()
    manifest = json.loads((BASE / "baseline_manifest.json").read_text(encoding="utf-8"))
    fixtures = json.loads((BASE / "fixtures/source_manifest.json").read_text(encoding="utf-8"))
    negative = json.loads((BASE / "fixtures/negative_manifest.json").read_text(encoding="utf-8"))
    source = manifest["baseline"]["git_commit"]
    assert git_text("rev-parse", f"{source}^{{tree}}") == manifest["baseline"]["tree_sha"]
    for entry in manifest["source_file_pins"]:
        obj = git_text("rev-parse", f"{source}:{entry['path']}")
        assert obj == entry["git_blob_sha"], entry["path"]
        assert int(git_text("cat-file", "-s", obj)) == entry["bytes"], entry["path"]
    for entry in fixtures:
        obj = git_text("rev-parse", f"{source}:{entry['source_path']}")
        assert obj == entry["git_blob_sha"], entry["source_path"]
        if args.working_tree:
            actual_copy = (BASE / entry["path"]).read_bytes()
            assert hashlib.sha256(actual_copy).hexdigest() == entry["sha256"], entry["path"]
        else:
            assert git_text("rev-parse", f"{args.bundle_ref}:{REL}/{entry['path']}") == obj, entry["path"]
        raw = git("cat-file", "blob", obj)
        assert len(raw) == entry["size_bytes"], entry["path"]
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"], entry["path"]
    for entry in negative:
        raw = ((BASE / entry["path"]).read_bytes() if args.working_tree
               else git("show", f"{args.bundle_ref}:{REL}/{entry['path']}"))
        assert hashlib.sha256(raw).hexdigest() == entry["sha256"], entry["path"]
        assert entry["status"] == "NOT_RUN_NEW_VARIANT", entry["path"]
    print(json.dumps({"source_commit": source,
                      "source_pins": len(manifest["source_file_pins"]),
                      "producer_fixtures": len(fixtures),
                      "negative_fixture_hashes": len(negative),
                      "status": "PIN_VERIFICATION_PASS",
                      "does_not_imply": "OWNER_SIGNOFF_OR_LIVE_ACCEPTANCE"}))


if __name__ == "__main__":
    main()
