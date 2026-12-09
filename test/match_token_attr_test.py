#!/usr/bin/env python3
"""`:: match.<token attribute> op value` filters on the first token of the hit (MATCH-ATTR-FILTER).

    match_token_attr_test.py --pando build/pando --pando-index build/pando-index --conllu test/data/sample.conllu

`match.<region attribute>` always worked; `match.form="x"` gave 0 hits. Requires, for every case, the same count
(as a hit total, and as `count by form` rows) from `[A] :: match.attr op value` as from the same condition written
inside the token, `[A & attr op value]`; and for a two-token sequence that the filter reads the first token:
  * `=`, `!=`, a pattern, and a region attribute next to a token attribute;
  * a filter that nothing satisfies gives 0;
  * a name the corpus does not have (`match.nosuch`) is an error naming it, not 0 hits; `match.pos` suggests upos.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""

import argparse
import os
import subprocess
import sys
import tempfile

# (query with filter, the same query with the condition inside the token)
CASES = [
    ('[lemma="library"] :: match.form="library"', '[lemma="library" & form="library"]'),
    ('[lemma="library"] :: match.form="nothing"', '[lemma="library" & form="nothing"]'),
    ('[upos="NOUN"] :: match.lemma="library"', '[upos="NOUN" & lemma="library"]'),
    ('[upos="NOUN"] :: match.upos!="NOUN"', '[upos="NOUN" & upos!="NOUN"]'),
    ('[upos="NOUN"] :: match.form="lib.*"', '[upos="NOUN" & form="lib.*"]'),
    ('[upos="NOUN"] :: match.lemma="library" & match.text_lang="English"',
     '[upos="NOUN" & lemma="library"] :: match.text_lang="English"'),
    ('[upos="NOUN"] [upos="VERB"] :: match.form="library"', '[upos="NOUN" & form="library"] [upos="VERB"]'),
    ('[upos="DET"] [upos="NOUN"] :: match.upos="DET"', '[upos="DET"] [upos="NOUN"]'),
]


def run(a, idx, q):
    r = subprocess.run([a.pando, idx, q, "--total"], capture_output=True, text=True)
    if r.returncode != 0:
        return None, r.stderr.strip()
    last = r.stdout.strip().splitlines()[-1] if r.stdout.strip() else ""
    return last, ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando", required=True)
    ap.add_argument("--pando-index", required=True)
    ap.add_argument("--conllu", required=True)
    a = ap.parse_args()
    idx = os.path.join(tempfile.mkdtemp(prefix="pando_matchattr_"), "idx")
    r = subprocess.run([a.pando_index, a.conllu, idx], capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stderr, file=sys.stderr)
        return 2
    fails = 0
    nonzero = 0
    for filt, inside in CASES:
        got, e1 = run(a, idx, filt)
        want, e2 = run(a, idx, inside)
        if got is None or want is None:
            print("RUN ERROR", filt, e1, e2)
            return 2
        grp = "; count by form"
        g2, _ = run(a, idx, filt + grp)
        w2, _ = run(a, idx, inside + grp)
        ok = got == want and g2 == w2
        nonzero += want != "0 matches"
        print(("ok   " if ok else "FAIL ") + filt + "  ->  " + got + ("" if ok else "  (token form: " + want + ")"))
        fails += not ok
    for q, want in [('[lemma="library"] :: match.nosuch="x"', "Unknown attribute 'nosuch'"),
                    ('[lemma="library"] :: match.pos="NOUN"', "did you mean upos")]:
        r = subprocess.run([a.pando, idx, q, "--total"], capture_output=True, text=True)
        out = r.stdout + r.stderr
        ok = want in out
        print(("ok   " if ok else "FAIL ") + q + "  ->  " + out.strip().splitlines()[-1])
        fails += not ok
    if nonzero < 4:
        print("FAIL: too few cases find hits, the test proves little")
        fails += 1
    print("%d failure(s)" % fails)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
