#!/usr/bin/env python3
"""A region label's attributes in `::` filters, and rows per source (`"group": "source"`) without a total.

    region_label_attrs_test.py --pando-index build/pando-index --server build/pando-server

A self-authored parallel corpus: three texts (English, Czech, German), sentences `s` with `tuid` (the alignment
units), and tokens with a token attribute `tuid` of their own (word alignment ids), so `b.tuid` on a region label
can be told apart from the token attribute at the region's first position. Requires:
  * `b:<s> … :: a.s_tuid = b.tuid` is `… = b.s_tuid` (the region's own attribute), either way round;
  * `b.text_lang` on a region label is the text around it (`& b.text_lang = "ces"`, also `!=`);
  * a name that is no attribute of the region, of a structure, or of a token (`b.lang`, `b.tuidd`) is an error;
  * a token label's `a.tuid` is still the token attribute;
  * `b:<s> :: b.text_lang = "deu"` and `:: b.id = "c1"` without `with`;
  * `"group": "source"` with a small `limit` and no `total`: every row has all its partners, and the page counts
    rows and pairs of the whole result, not of the page.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""

import argparse, json, os, socket, subprocess, sys, tempfile, time, urllib.error, urllib.request

# (lang, [(sentence id, unit, words, word ids)])
TEXTS = [
    ("eng", [("e0", "u0", "the old house", "w1 w2 w3"), ("e1", "u1", "a house here", "w4 w3 w5"),
             ("e2", "u2", "the dog", "w1 w6")]),
    ("ces", [("c0", "u0", "starý dům", "w2 w3"), ("c1", "u1", "dům tady", "w3 w5"), ("c2", "u2", "pes", "w6")]),
    ("deu", [("d0", "u0", "das alte Haus", "w1 w2 w3"), ("d1", "u1", "ein Haus hier", "w4 w3 w5")]),
]


def corpus():
    ev = [{"type": "header", "version": 2, "positional": ["form", "tuid"], "structural": ["s", "text"]}]
    pos = 0
    for lang, sents in TEXTS:
        start = pos
        for sid, unit, words, wids in sents:
            ws = words.split()
            ev += [{"type": "token", "form": w, "tuid": t} for w, t in zip(ws, wids.split())]
            ev.append({"type": "region", "struct": "s", "start_pos": pos, "end_pos": pos + len(ws) - 1,
                       "attrs": {"id": sid, "tuid": unit}})
            pos += len(ws)
        ev.append({"type": "region", "struct": "text", "start_pos": start, "end_pos": pos - 1,
                   "attrs": {"lang": lang, "id": lang}})
    return ev


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando-index", required=True)
    ap.add_argument("--server", required=True)
    a = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pando_rla_")
    src, d = os.path.join(tmp, "c.jsonl"), os.path.join(tmp, "idx")
    with open(src, "w") as f:
        for e in corpus():
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    p = subprocess.run([a.pando_index, "--format", "jsonl", src, d], capture_output=True, text=True)
    if p.returncode:
        print("run error:", p.stderr)
        return 2
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    srv = subprocess.Popen([a.server, d, str(port), "2"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    failures = 0

    def check(ok, msg):
        nonlocal failures
        if not ok:
            failures += 1
            print("FAIL:", msg)

    def post(body):
        req = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
        try:
            return json.loads(urllib.request.urlopen(req, timeout=30).read())
        except urllib.error.HTTPError as e:
            return json.loads(e.read())

    def pairs(q, **kw):
        r = post({"query": q, "limit": 100, "total": True, **kw})
        if "result" not in r:
            e = r.get("error", r)
            return e.get("message", str(e)) if isinstance(e, dict) else str(e)
        return sorted((x["source"]["context"]["match"], x["target"]["context"]["match"]) for x in r["result"]["pairs"])

    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1); break
            except Exception:
                time.sleep(0.1)
        src_q = 'a:[form="house" & text_lang="eng"] with b:<s>'
        prefixed = pairs(src_q + " :: a.s_tuid = b.s_tuid")
        check(isinstance(prefixed, list) and len(prefixed) == 4, f"b.s_tuid: 4 pairs (2 hits x ces, deu): {prefixed}")
        check(pairs(src_q + " :: a.s_tuid = b.tuid") == prefixed, "b.tuid on a region label = b.s_tuid")
        check(pairs(src_q + " :: b.tuid = a.s_tuid") == prefixed, "b.tuid = a.s_tuid (written the other way round)")
        ces = pairs(src_q + ' :: a.s_tuid = b.tuid & b.text_lang = "ces"')
        check(ces == [("house", "dům tady"), ("house", "starý dům")], f"b.text_lang = ces: {ces}")
        not_ces = pairs(src_q + ' :: a.s_tuid = b.s_tuid & b.text_lang != "ces"')
        check(not_ces == [("house", "das alte Haus"), ("house", "ein Haus hier")], f"b.text_lang != ces: {not_ces}")
        for cond, name in ((' :: a.s_tuid = b.s_tuid & b.lang = "x"', "lang"), (" :: a.s_tuid = b.tuidd", "tuidd")):
            got = pairs(src_q + cond)
            check(isinstance(got, str) and f"'{name}'" in got, f"b.{name} is an error naming it: {got}")
        # a token label: a.tuid / b.tuid are the token attribute (word ids: both houses and both dům are w3), not the unit
        tok = pairs('a:[form="house" & text_lang="eng"] with b:[text_lang="ces"] :: a.tuid = b.tuid')
        check(tok == [("house", "dům")] * 4, f"token label a.tuid = b.tuid on the token attribute: {tok}")
        r = post({"query": 'b:<s> :: b.text_lang = "deu"', "limit": 10, "total": True})
        check(r.get("result", {}).get("page", {}).get("total") == 2, f"b:<s> :: b.text_lang = deu: {r.get('result', r).get('page', r)}")
        r = post({"query": 'b:<s> :: b.id = "c1"', "limit": 10, "total": True})
        hits = r.get("result", {}).get("hits", [])
        check(len(hits) == 1 and hits[0]["context"]["match"] == "dům tady", f"b:<s> :: b.id = c1: {hits}")

        # rows per source, a page of 1 without total: the row is complete, the counts are the whole result's
        q = 'a:[text_lang="eng" & form="the"] with b:<s> :: a.s_tuid = b.s_tuid'
        full = post({"query": q, "group": "source", "limit": 10, "total": True})["result"]
        check(full["page"]["total"] == 2 and full["page"]["total_pairs"] == 3
              and [x["partner_count"] for x in full["rows"]] == [2, 1], f"rows with total: {full['page']}")
        for off in (0, 1):
            r = post({"query": q, "group": "source", "limit": 1, "offset": off})["result"]
            want = full["rows"][off]
            check(len(r["rows"]) == 1 and r["rows"][0]["partner_count"] == want["partner_count"]
                  and len(r["rows"][0]["partners"]) == want["partner_count"],
                  f"row {off} complete without total: {[(x['partner_count'], len(x['partners'])) for x in r['rows']]}")
            check(r["page"]["total"] == 2 and r["page"]["total_pairs"] == 3 and r["page"]["total_sources"] == 2,
                  f"page {off} counts are the result's, not the page's: {r['page']}")
    finally:
        srv.terminate()
        srv.wait()
    print("region-label attributes: " + ("as required" if not failures else f"{failures} problem(s)"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
