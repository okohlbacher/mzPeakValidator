#!/usr/bin/env python3
"""Check that the profile's copies of the specification's artifacts equal the pinned spec commit.

The profile bundles schema/*.json of HUPO-PSI/mzPeak-specification byte for byte (schema/json/, and
the CvMapping files under cv_mapping/); profile.json names the commit. This fetches that commit's
files and compares. `--update` rewrites the copies instead (use after changing the commit).

    python tools/check_spec_pin.py [--update] [--spec /path/to/a/checkout]
"""
import json, sys, urllib.request
from pathlib import Path

PROFILE = Path(__file__).resolve().parent.parent / "mzpeak_validator" / "profiles" / "mzpeak-0.9"
# bundled path -> name under schema/ in the specification repository
RENAMED = {"cv_mapping/table_rules.json": "table_rules.json", "cv_mapping/semantic_rules.json": "semantic_rules.json",
           "cv_mapping/cv_mapping_rule.schema.json": "cv_mapping_rule.json"}

def main():
    spec = json.loads((PROFILE / "profile.json").read_text())["mzpeak_spec"]
    local = Path(sys.argv[sys.argv.index("--spec") + 1]) if "--spec" in sys.argv else None
    files = {f"schema/json/{p.name}": p.name for p in sorted((PROFILE / "schema" / "json").glob("*.json"))}
    files.update(RENAMED)
    bad = 0
    for ours, theirs in files.items():
        if local:
            want = (local / "schema" / theirs).read_bytes()
        else:
            url = f"https://raw.githubusercontent.com/HUPO-PSI/mzPeak-specification/{spec['commit']}/schema/{theirs}"
            want = urllib.request.urlopen(url, timeout=60).read()
        if (PROFILE / ours).read_bytes() != want:
            bad += 1
            if "--update" in sys.argv:
                (PROFILE / ours).write_bytes(want); print("updated", ours)
            else:
                print("DIFFERS", ours, "from schema/" + theirs, "at", spec["commit"][:12])
    print(f"{len(files)} bundled spec artifacts, {bad} {'updated' if '--update' in sys.argv else 'differing'}")
    return 0 if "--update" in sys.argv or not bad else 1

if __name__ == "__main__":
    sys.exit(main())
