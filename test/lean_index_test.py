#!/usr/bin/env python3
"""Optional index parts (index_optional.h): `pando-index --lean`, build-time --bitmaps / --dep-pairs / --dcoll-attrs /
--head-attrs, `--upgrade` removing what is switched off and leaving it off.

    lean_index_test.py --pando build/pando --pando-index build/pando-index --conllu test/data/sample.conllu

Requires: a default build writes bitmaps, edge postings, dcoll totals and head attributes; --lean writes none of them
(and records that in corpus.info); queries give the same counts either way; a default --upgrade leaves a lean index
lean; naming a part brings it back (the others stay off); --upgrade --lean removes the parts of a default index.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""
import argparse
import os
import subprocess
import sys
import tempfile

PARTS = {
    "bitmaps": lambda f: f.endswith(".bm") or f.endswith(".bm.idx"),
    "dep_pairs": lambda f: f.startswith("dep.pair."),
    "dcoll": lambda f: f.endswith(".dcoll"),
    "head_attrs": lambda f: f.startswith("head#"),
}
QUERIES = ['[upos="NOUN"]', '[upos="NOUN"] > [upos="ADJ"]', '[upos="VERB" & child [deprel="nsubj"]]',
           '[upos="NOUN" & parent [upos="VERB"]]']


def have(d, part):
    return any(PARTS[part](f) for f in os.listdir(d))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando", required=True)
    ap.add_argument("--pando-index", required=True)
    ap.add_argument("--conllu", required=True)
    a = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pando_lean_")
    failures = 0

    def check(ok, what):
        nonlocal failures
        failures += not ok
        print(("ok   " if ok else "FAIL ") + what)

    def run(*args):
        r = subprocess.run([a.pando_index, *args], capture_output=True, text=True)
        if r.returncode != 0:
            print(r.stdout, r.stderr, file=sys.stderr)
            sys.exit(2)
        return r.stderr

    def count(d, q):
        r = subprocess.run([a.pando, "--count-only", d, q], capture_output=True, text=True)
        return r.stdout.split()[-1] if r.returncode == 0 and r.stdout.split() else "ERROR " + r.stderr[:100]

    full, lean = os.path.join(tmp, "full"), os.path.join(tmp, "lean")
    run(a.conllu, full)
    run("--lean", a.conllu, lean)
    for p in PARTS:
        check(have(full, p), f"default build has {p}")
        check(not have(lean, p), f"--lean build has no {p}")
    info = open(os.path.join(lean, "corpus.info")).read().splitlines()
    for key in ("bitmaps=", "dep_pairs=", "dcoll_attrs=", "head_attrs="):
        check(key in info, f"corpus.info records {key}")
    for q in QUERIES:
        check(count(full, q) == count(lean, q), f"same count for {q}: {count(full, q)}")

    run("--upgrade", lean)
    check(not any(have(lean, p) for p in PARTS), "a default --upgrade leaves a lean index lean")

    run("--upgrade", lean, "--bitmaps", "auto")
    check(have(lean, "bitmaps"), "--bitmaps auto brings the bitmaps back")
    check(not any(have(lean, p) for p in PARTS if p != "bitmaps"), "the other parts stay off")
    check("bitmaps=" not in open(os.path.join(lean, "corpus.info")).read().splitlines(), "bitmaps= no longer recorded")

    run("--upgrade", full, "--lean")
    check(not any(have(full, p) for p in PARTS), "--upgrade --lean removes the parts of a default index")
    for q in QUERIES:
        check(count(full, q) == count(lean, q), f"same count after removal for {q}")

    mixed = os.path.join(tmp, "mixed")
    run("--lean", "--bitmaps", "auto", a.conllu, mixed)
    check(have(mixed, "bitmaps") and not have(mixed, "dcoll"), "--lean --bitmaps auto: bitmaps only")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
