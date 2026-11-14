#!/usr/bin/env python3
"""Sentences as token groups: contiguous, discontinuous and without members (`<s corresp="x"/>`).

    token_group_sentences_test.py --pando-index build/pando-index --server build/pando-server

English sentences are `s` regions; the Dutch ones a token-group layer `sg` with `tuid`: u0 contiguous (het huis), u1
without members (`"spans": []`, placed before token 8), u2 over two runs (oude ... kat, with `nu` between), u3 alone.
Requires: the empty group kept and listed (4 groups); a hit reporting its group (id, attributes, runs, `empty`,
`discontinuous`, tok_ids) and its text from the members only (`oude … kat`); the XML with a
`<gap reason="discontinuous"/>` between the runs, `<s …/>` for the empty one, `region_xml_tag` renaming the element;
`with` pairing the English sentences with all three (also the empty one) by `b.sg_tuid` and `b.tuid`; `tabulate`
over those pairs.
Exit status 0 = all as required, 1 = a difference, 2 = a run error.
"""
import argparse, json, os, socket, subprocess, sys, tempfile, time, urllib.request


def corpus():
    ev = [{"type": "header", "version": 2, "positional": ["form", "sg_gid", "sg_tuid"],
           "multivalue": ["sg_gid", "sg_tuid"], "structural": ["s", "text"], "token_groups": ["sg"],
           "token_group_membership": ["sg_gid"], "token_group_prop_attrs": {"sg": ["tuid"]}}]
    tok = lambda w: {"type": "token", "form": w}
    pos = 0
    for words, tuid, i in (("the house", "u0", "e0"), ("a dog", "u1", "e1"), ("old cat", "u2", "e2")):
        ws = words.split()
        ev += [tok(w) for w in ws]
        ev.append({"type": "region", "struct": "s", "start_pos": pos, "end_pos": pos + len(ws) - 1,
                   "attrs": {"id": i, "tuid": tuid}})
        pos += len(ws)
    ev.append({"type": "region", "struct": "text", "start_pos": 0, "end_pos": 5, "attrs": {"lang": "eng", "id": "eng"}})
    ev += [tok(w) for w in ("het", "huis", "oude", "nu", "kat")]
    ev.append({"type": "region", "struct": "s", "start_pos": 6, "end_pos": 10, "attrs": {"id": "nS", "tuid": "_"}})
    ev.append({"type": "region", "struct": "text", "start_pos": 6, "end_pos": 10, "attrs": {"lang": "nld", "id": "nld"}})
    # a second English text with a sentence nothing is aligned with
    ev += [tok("the"), tok("end")]
    ev.append({"type": "region", "struct": "s", "start_pos": 11, "end_pos": 12, "attrs": {"id": "e3", "tuid": "u9"}})
    ev.append({"type": "region", "struct": "text", "start_pos": 11, "end_pos": 12, "attrs": {"lang": "eng", "id": "eng2"}})
    # (n3 is aligned with two units, u2|u3: the English "old cat" has two partners)
    for gid, tuid, spans, at in (("n0", "u0", [[6, 7]], None), ("n1", "u1", [], 8), ("n2", "u2", [[8, 8], [10, 10]], None),
                                 ("n3", "u2|u3", [[9, 9]], None)):
        e = {"type": "region", "struct": "sg", "spans": spans, "attrs": {"id": gid, "tuid": tuid}}
        if at is not None:
            e["at"] = at
        ev.append(e)
    return ev


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pando-index", required=True)
    ap.add_argument("--server", required=True)
    a = ap.parse_args()
    tmp = tempfile.mkdtemp(prefix="pando_tgs_")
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

    def post(path, body):
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", json.dumps(body).encode(),
                                     {"Content-Type": "application/json"})
        return json.loads(urllib.request.urlopen(req, timeout=30).read())

    try:
        for _ in range(50):
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1); break
            except Exception:
                time.sleep(0.2)
        r = post("/query", {"query": "g:<sg>", "region_xml": True, "limit": 10})["result"]
        by = {h["token_group"]["attrs"]["tuid"]: h for h in r["hits"]}
        check(r["page"]["total"] == 4 and sorted(by) == ["u0", "u1", "u2", "u2|u3"], f"4 groups, the empty one too: {sorted(by)}")
        g = by.get("u2", {})
        check(g.get("context", {}).get("match") == "oude … kat", f"u2 text from the members: {g.get('context')}")
        tg = g.get("token_group", {})
        check(tg.get("runs") == [[8, 8], [10, 10]] and tg.get("discontinuous") and not tg.get("empty")
              and tg.get("id") == "n2" and tg.get("tok_ids") == ["w-9", "w-11"], f"u2 group fields: {tg}")
        check(tg.get("xml") == '<sg id="n2" tuid="u2"><tok id="w-9">oude</tok> <gap reason="discontinuous"/> '
                               '<tok id="w-11">kat</tok></sg>', f"u2 xml: {tg.get('xml')}")
        e = by.get("u1", {})
        check(e.get("context", {}).get("match") == "" and e["token_group"]["empty"] and e["token_group"]["runs"] == []
              and e["token_group"]["xml"] == '<sg id="n1" tuid="u1"/>', f"u1 empty: {e}")
        c = by.get("u0", {})
        check(c["token_group"]["xml"] == '<sg id="n0" tuid="u0"><tok id="w-7">het</tok> <tok id="w-8">huis</tok></sg>'
              and not c["token_group"]["discontinuous"] and c["context"]["match"] == "het huis", f"u0: {c}")
        r = post("/query", {"query": 'g:<sg tuid="u1">', "region_xml": True, "region_xml_tag": "s"})["result"]
        check(r["hits"] and r["hits"][0]["token_group"]["xml"] == '<s id="n1" tuid="u1"/>', f"region_xml_tag: {r['hits']}")
        for attr in ("b.sg_tuid", "b.tuid"):
            r = post("/query", {"query": f'a:<s text_lang="eng"> with b:<sg> :: a.s_tuid = {attr}', "limit": 10})["result"]
            got = [(p["source"]["context"]["match"], p["target"]["token_group"]["id"], p["target"]["context"]["match"])
                   for p in r.get("pairs", [])]
            check(got == [("the house", "n0", "het huis"), ("a dog", "n1", ""), ("old cat", "n2", "oude … kat"),
                          ("old cat", "n3", "nu")], f"with {attr}: {got}")
        t = post("/run", {"cql": 'a:<s text_lang="eng"> with b:<sg> :: a.s_tuid = b.tuid; tabulate a.id, b.id, b.tuid'})
        check(t.get("result", {}).get("rows") == [["e0", "n0", "u0"], ["e1", "n1", "u1"], ["e2", "n2", "u2"],
                                                  ["e2", "n3", "u2|u3"]],
              f"tabulate over pairs: {t.get('result', t)}")
        # tag values: a list, and multivalue components (u2|u3 is found by u3 and by u2)
        for q, want in (('r:<sg tuid in ("u0","u3")>', ["n0", "n3"]), ('r:<sg tuid="u1"|"u3">', ["n1", "n3"]),
                        ('r:<sg tuid="u2">', ["n2", "n3"]), ('r:<s tuid in ("u0","u9")>', None)):
            r = post("/query", {"query": q, "limit": 10})["result"]
            got = [h["token_group"]["id"] for h in r["hits"]] if want is not None else r["page"]["total"]
            check(got == (want if want is not None else 2), f"{q}: {got}")
        # `with?` keeps the English sentence nothing is aligned with; rows per source, paged by source
        q = 'a:<s text_lang="eng"> with? b:<sg> :: a.s_tuid = b.tuid'
        r = post("/query", {"query": q, "limit": 10})["result"]
        check(r["page"]["total"] == 5 and r["page"]["unpaired_sources"] == 1
              and r["pairs"][-1]["target"] is None and r["pairs"][-1]["aligned"] is False, f"with?: {r['page']}")
        r = post("/query", {"query": q, "group": "source", "limit": 2, "offset": 2, "region_xml": True,
                            "region_xml_tag": "s"})["result"]
        rows = r["rows"]
        check(r["page"]["total"] == 4 and r["page"]["total_pairs"] == 4 and len(rows) == 2, f"grouped page: {r['page']}")
        check([x["source"]["context"]["match"] for x in rows] == ["old cat", "the end"]
              and [x["partner_count"] for x in rows] == [2, 0]
              and [p["token_group"]["id"] for p in rows[0]["partners"]] == ["n2", "n3"] and rows[1]["partners"] == [],
              f"rows: {[(x['source']['context']['match'], x['partner_count']) for x in rows]}")
        r = post("/query", {"query": q.replace("with?", "with"), "group": "source", "limit": 10})["result"]
        check(r["page"]["total"] == 3 and [x["partner_count"] for x in r["rows"]] == [1, 1, 2], f"grouped inner join: {r['page']}")
    finally:
        srv.terminate()
    print("token-group sentences: " + ("as required" if not failures else f"{failures} problem(s)"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
