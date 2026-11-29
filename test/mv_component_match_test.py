#!/usr/bin/env python3
"""A regex and %c / %d on a multivalue attribute match each component, not the joined "a|b" value.

    mv_component_match_test.py --pando build/pando --pando-index build/pando-index

A self-authored corpus with a multivalue gloss attribute (several glosses per word, as in a morpheme-glossed
corpus). Requires, in native pando-CQL:
  * `[gl="(water|eau)"]` finds "eau|x" (a component matches the whole pattern);
  * `[gl="water"%c]` and `[gl="(?i)water"]` find "Water|go" and "mother|WATER";
  * `%c` after a pattern makes it case-insensitive, as in CQP (it was ignored);
  * a pattern never spans components: `(?i)wat.*go` does not match "Water|go";
  * `!=` (literal with %c, or a pattern): no component matches.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile

TOKENS = [("a", "Water|go"), ("b", "water"), ("c", "draw water"), ("d", "mother|WATER"), ("e", "go"), ("f", "eau|x")]

CASES = [
    ('[gl="water"]', "b"),
    ('[gl="water"%c]', "a b d"),
    ('[gl="(?i)water"]', "a b d"),
    ('[gl="(water|eau)"]', "b f"),
    ('[gl="(water|eau)"%c]', "a b d f"),
    ('[gl="draw.*"%c]', "c"),
    ('[form="a" & gl="(?i)wat.*go"]', ""),
    ('[gl="WATER"%c | form="e"]', "a b d e"),
    ('[gl!="water"%c]', "c e f"),
    ('[gl!="(?i)water"]', "c e f"),
    ('[gl!="wat.*"]', "a c d e f"),
    ('[gl="go"]', "a e"),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando", required=True)
    ap.add_argument("--pando-index", required=True)
    a = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pando_mvmatch_")
    src, idx = os.path.join(tmp, "c.jsonl"), os.path.join(tmp, "idx")
    events = [{"type": "header", "version": 2, "positional": ["form", "gl"], "multivalue": ["gl"], "structural": ["s"]}]
    events += [{"type": "token", "form": f, "gl": g} for f, g in TOKENS]
    events.append({"type": "region", "struct": "s", "start_pos": 0, "end_pos": len(TOKENS) - 1, "attrs": {"id": "s1"}})
    with open(src, "w") as fh:
        for e in events:
            fh.write(json.dumps(e) + "\n")
    r = subprocess.run([a.pando_index, "--format", "jsonl", src, idx], capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stderr, file=sys.stderr)
        return 2
    fails = 0
    for q, want in CASES:
        r = subprocess.run([a.pando, "--api", "--json", idx, q + "; count by form"], capture_output=True, text=True)
        try:
            res = json.loads(r.stdout)["result"]
        except (ValueError, KeyError):
            print(f"{q}: no result ({r.stderr.strip()})", file=sys.stderr)
            return 2
        got = " ".join(sorted(row["key"] for row in res.get("rows", [])))
        if got != want:
            fails += 1
            print(f"FAIL {q}: {got!r}, want {want!r}")
    print(f"mv_component_match: {len(CASES)} queries, " + (f"{fails} FAILED" if fails else "ok"))
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
