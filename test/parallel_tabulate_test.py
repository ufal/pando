#!/usr/bin/env python3
"""`tabulate` over aligned pairs (`a:<s …> with b:<s …> :: a.s_tuid = b.s_tuid; tabulate a.id, a.s_tuid, b.id`).

    parallel_tabulate_test.py --pando-index build/pando-index --server build/pando-server

A tiny self-authored corpus: an English and a Dutch text, three sentences each, the sentences aligned by `s_tuid`
(the third English one has no Dutch partner). Requires one tabulate row per aligned pair, the fields of both sides
(region attributes by `id` or by the index's own `s_id`, a source token, the target text), the example context of
each row to be the source sentence, and a pair-less query to answer as before.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""
import argparse, json, os, socket, subprocess, sys, tempfile, time, urllib.request

EN = [["the", "house"], ["a", "dog"], ["old", "cat"]]
NL = [["het", "huis"], ["een", "hond"]]


def corpus():
    ev = [{"type": "header", "version": 2, "positional": ["form"], "structural": ["s", "text"]}]
    pos = 0
    for lang, sents in (("eng", EN), ("nld", NL)):
        first = pos
        for k, s in enumerate(sents):
            ev += [{"type": "token", "form": w} for w in s]
            ev.append({"type": "region", "struct": "s", "start_pos": pos, "end_pos": pos + len(s) - 1,
                       "attrs": {"id": f"{lang}-s{k}", "tuid": f"u{k}"}})
            pos += len(s)
        ev.append({"type": "region", "struct": "text", "start_pos": first, "end_pos": pos - 1,
                   "attrs": {"lang": lang, "id": lang}})
    return ev


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando-index", required=True)
    ap.add_argument("--server", required=True)
    a = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pando_ptab_")
    src, d = os.path.join(tmp, "c.jsonl"), os.path.join(tmp, "idx")
    with open(src, "w") as f:
        for e in corpus():
            f.write(json.dumps(e) + "\n")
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

    def run(q):
        req = urllib.request.Request(f"http://127.0.0.1:{port}/run", json.dumps({"cql": q}).encode(),
                                     {"Content-Type": "application/json"})
        return json.loads(urllib.request.urlopen(req, timeout=30).read())

    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1); break
            except Exception:
                time.sleep(0.2)
        base = 'a:<s text_lang="eng"> with b:<s text_lang="nld"> :: a.s_tuid = b.s_tuid'
        want = [["eng-s0", "u0", "nld-s0"], ["eng-s1", "u1", "nld-s1"]]
        for fields in ("a.id, a.s_tuid, b.id", "a.s_id, a.s_tuid, b.s_id"):
            r = run(f"{base}; tabulate {fields}")
            x = r.get("result", {})
            check(r.get("ok") and x.get("rows") == want, f"tabulate {fields}: {x.get('rows', r.get('error'))}")
            check(len(x.get("row_contexts", [])) == len(want), f"tabulate {fields}: a context per row")
        r = run('a:[form="house"] with b:<s text_lang="nld"> :: a.s_tuid = b.s_tuid; tabulate a.form, b.id, b.text_id')
        x = r.get("result", {})
        check(r.get("ok") and x.get("rows", [[]])[0][:2] == ["house", "nld-s0"], f"token source: {x.get('rows', r)}")
        ctx = (x.get("row_contexts") or [{}])[0] or {}
        check(ctx.get("tokens") == ["the", "house"], f"row context is the source sentence: {ctx.get('tokens')}")
        r = run('a:<s text_lang="eng">; tabulate a.id, a.s_id')
        check(r.get("result", {}).get("rows", [[]])[0] == ["eng-s0", "eng-s0"], f"single query: {r}")
        # region_xml: each named region of a hit as its own element, the start tag with all its attributes
        req = urllib.request.Request(f"http://127.0.0.1:{port}/query", json.dumps(
            {"query": base, "region_xml": True, "limit": 5}).encode(), {"Content-Type": "application/json"})
        pairs = json.loads(urllib.request.urlopen(req, timeout=30).read())["result"]["pairs"]
        check(len(pairs) == 2, f"region_xml: {len(pairs)} pairs")
        if pairs:
            xa = pairs[0]["source"]["named_regions"]["a"].get("xml", "")
            xb = pairs[0]["target"]["named_regions"]["b"].get("xml", "")
            check(xa.startswith('<s tuid="u0" id="eng-s0"><tok') and xa.endswith("</s>") and ">house</tok>" in xa,
                  f"region_xml source: {xa}")
            check(xb.startswith('<s tuid="u0" id="nld-s0"><tok') and ">huis</tok>" in xb, f"region_xml target: {xb}")
    finally:
        srv.terminate()
    print("parallel tabulate: " + ("as required" if not failures else f"{failures} problem(s)"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
