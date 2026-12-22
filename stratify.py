"""Stratified mode: a fixed budget of text characters per language, split over classes
given by a strata plug-in, rare classes lifted to a floor. Four steps, run by
sl-hplt-sampler:

  count  SHARD   pass 1: per class, documents and text characters in the shard
  plan   RUNDIR  character quota per class; documents per class per shard (urn draw)
  sample SHARD   pass 2: per class, a uniform reservoir of the planned size
  final  RUNDIR  keep a random prefix of each class's drawn documents up to its
                 quota; samples.jsonl, classes.tsv, distribution.tsv

Quotas: each class gets max(floor, x * natural share) characters, capped at what it
has, with x set so the quotas sum to the budget; a class with less than the floor is
taken whole. The plan converts quotas to documents with a margin (documents differ in
length), so the final step trims; a random prefix of a uniform sample is uniform.
Output lines are the HPLT records as-is. Characters = len() of the "text" field.

Standard library only, Python 3.6 (LUMI's /usr/bin/python3, which can read the
catalogue).
"""
import argparse
import bisect
import glob
import hashlib
import importlib.util
import json
import math
import os
import random
import sys

import shardio

TEXT_KEY = '"text":"'


def load_plugin(path):
    spec = importlib.util.spec_from_file_location("strata_plugin", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def seeded(*parts):
    return random.Random(int(hashlib.sha256(":".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:16], 16))


def text_chars(line, decoder=json.JSONDecoder()):
    i = line.find(TEXT_KEY)
    if i < 0:
        return 0
    s, _ = decoder.raw_decode(line, i + len(TEXT_KEY) - 1)
    return len(s)


def read_run(rundir):
    with open(os.path.join(rundir, "run.json"), encoding="utf-8") as fh:
        return json.load(fh)


def atomic_json(path, obj):
    with open(path + ".tmp", "w", encoding="utf-8") as fh:
        json.dump(obj, fh, indent=1)
        fh.write("\n")
    os.replace(path + ".tmp", path)


# ---------- pass 1 ----------

def cmd_count(a):
    run = read_run(a.rundir)
    classify = load_plugin(run["strata"]).classifier(run["lang"])
    fname = a.shard.split("/")[-1]
    out = os.path.join(a.rundir, "strata-counts", fname + ".json")
    if os.path.exists(out):
        print("[STRAT-COUNT] {} exists, skipping".format(out))
        return 0
    os.makedirs(os.path.dirname(out), exist_ok=True)
    st = os.stat(a.shard)
    docs, classes = 0, {}
    for raw in shardio.iter_local_lines(a.shard):
        docs += 1
        line = raw.decode("utf-8", errors="replace")
        c = classify(line)
        if c is None:
            continue
        e = classes.setdefault(c, [0, 0])
        e[0] += 1
        e[1] += text_chars(line)
    atomic_json(out, {"filename": fname, "url": a.shard, "docs": docs, "bytes": st.st_size,
                      "mtime": int(st.st_mtime), "classes": classes})
    print("[STRAT-COUNT] {}: {} docs, {} in classes".format(fname, docs, sum(v[0] for v in classes.values())))
    return 0


# ---------- plan ----------

def quotas(avail, budget, floor):
    """Token quota per class: min(avail, max(min(floor, avail), x * share)), sum = budget."""
    total = sum(avail.values())
    if total <= budget:
        return dict(avail)
    share = {c: v / total for c, v in avail.items()}

    def q(x):
        return {c: min(avail[c], max(min(floor, avail[c]), x * share[c])) for c in avail}
    lo, hi = 0.0, budget / min(s for s in share.values() if s > 0)
    for _ in range(200):
        mid = (lo + hi) / 2
        if sum(q(mid).values()) < budget:
            lo = mid
        else:
            hi = mid
    return q(hi)


def urn(counts, n, seed):
    """counts: {shard: docs of the class}; draw n of all, count per shard (filename order)."""
    order = sorted(counts)
    total = sum(counts.values())
    if n >= total:
        return dict(counts)
    ends, acc = [], 0
    for s in order:
        acc += counts[s]
        ends.append(acc)
    take = {s: 0 for s in order}
    for i in seeded(seed, "allocation").sample(range(total), n):
        take[order[bisect.bisect_right(ends, i)]] += 1
    return take


def cmd_plan(a):
    run = read_run(a.rundir)
    with open(os.path.join(a.rundir, "shard_list.txt"), encoding="utf-8") as fh:
        shards = [ln.strip().split("/")[-1] for ln in fh if ln.strip()]
    per = {}
    missing = []
    for s in shards:
        p = os.path.join(a.rundir, "strata-counts", s + ".json")
        if not os.path.exists(p):
            missing.append(s)
            continue
        with open(p, encoding="utf-8") as fh:
            per[s] = json.load(fh)
    if missing:
        print("[STRAT-PLAN] ERROR: {} shards not counted, e.g. {}".format(len(missing), missing[0]), file=sys.stderr)
        return 3
    docs, chars, by_shard = {}, {}, {}
    for s, e in per.items():
        for c, (n, ch) in e["classes"].items():
            docs[c] = docs.get(c, 0) + n
            chars[c] = chars.get(c, 0) + ch
            by_shard.setdefault(c, {})[s] = n
    avail = chars
    q = quotas(avail, float(run["budget_chars"]), float(run["floor_chars"]))
    plan = {"classes": {}, "corpus_docs": sum(e["docs"] for e in per.values())}
    for c in sorted(docs):
        whole = q[c] >= avail[c] * 0.999
        cpd = avail[c] / docs[c]
        n = docs[c] if whole else min(docs[c], int(math.ceil(q[c] / cpd * float(run["margin"]))) + 10)
        plan["classes"][c] = {"docs": docs[c], "chars": avail[c], "quota_chars": q[c], "whole": whole,
                              "n_docs": n, "shards": {s: k for s, k in urn(by_shard[c], n, "{}:{}".format(run["seed"], c)).items() if k}}
    atomic_json(os.path.join(a.rundir, "strata-plan.json"), plan)
    print("[STRAT-PLAN] {} classes; quotas {:.1f} M chars of {:.1f} M available; {} documents to draw".format(
        len(docs), sum(q.values()) / 1e6, sum(avail.values()) / 1e6, sum(v["n_docs"] for v in plan["classes"].values())))
    return 0


# ---------- pass 2 ----------

def cmd_sample(a):
    run = read_run(a.rundir)
    classify = load_plugin(run["strata"]).classifier(run["lang"])
    fname = a.shard.split("/")[-1]
    outdir = os.path.join(a.rundir, "strata-samples")
    done = os.path.join(outdir, fname + ".seen.json")
    if os.path.exists(done):
        print("[STRAT-SAMPLE] {} done, skipping".format(fname))
        return 0
    with open(os.path.join(a.rundir, "strata-plan.json"), encoding="utf-8") as fh:
        plan = json.load(fh)
    take = {c: e["shards"][fname] for c, e in plan["classes"].items() if fname in e["shards"]}
    rng = seeded(run["seed"], fname)
    res, seen, docs = {c: [] for c in take}, {}, 0
    for raw in shardio.iter_local_lines(a.shard):
        docs += 1
        if not take:
            continue
        line = raw.decode("utf-8", errors="replace")
        c = classify(line)
        if c not in take:
            if c is not None:
                seen[c] = seen.get(c, 0) + 1
            continue
        k = seen.get(c, 0)
        seen[c] = k + 1
        if k < take[c]:
            res[c].append(raw)
        else:
            j = rng.randint(0, k)
            if j < take[c]:
                res[c][j] = raw
    with open(os.path.join(a.rundir, "strata-counts", fname + ".json"), encoding="utf-8") as fh:
        pass1 = json.load(fh)
    expect = {c: v[0] for c, v in pass1["classes"].items()}
    if docs != pass1["docs"] or (take and seen != expect):  # with nothing to take, classes are not read
        print("[STRAT-SAMPLE] ERROR: {} read differently in pass 2 ({} docs vs {}); the shard changed?".format(
            fname, docs, pass1["docs"]), file=sys.stderr)
        return 4
    for c, lines in res.items():
        d = os.path.join(outdir, c)
        os.makedirs(d, exist_ok=True)
        with open(os.path.join(d, fname + ".jsonl"), "wb") as fh:
            for ln in lines:
                fh.write(ln if ln.endswith(b"\n") else ln + b"\n")
    atomic_json(done, {"filename": fname, "docs": docs, "taken": {c: len(v) for c, v in res.items()}})
    print("[STRAT-SAMPLE] {}: {} docs read, {} kept".format(fname, docs, sum(len(v) for v in res.values())))
    return 0


# ---------- final ----------

def cmd_final(a):
    run = read_run(a.rundir)
    with open(os.path.join(a.rundir, "strata-plan.json"), encoding="utf-8") as fh:
        plan = json.load(fh)
    sdir = os.path.join(a.rundir, "strata-samples")
    with open(os.path.join(a.rundir, "shard_list.txt"), encoding="utf-8") as fh:
        n_shards = sum(1 for ln in fh if ln.strip())
    if len(glob.glob(os.path.join(sdir, "*.seen.json"))) != n_shards:
        print("[STRAT-FINAL] ERROR: not every shard sampled; resume the run", file=sys.stderr)
        return 3
    out = os.path.join(a.rundir, "samples.jsonl")
    rows, dist = [], []
    with open(out + ".tmp", "wb") as fo, open(os.path.join(a.rundir, "classes.tsv.tmp"), "w", encoding="utf-8") as fc:
        fc.write("id\tclass\tchars\n")
        for c in sorted(plan["classes"]):
            e = plan["classes"][c]
            lines = []
            for p in sorted(glob.glob(os.path.join(sdir, c, "*.jsonl"))):
                with open(p, "rb") as fh:
                    lines.extend(ln for ln in fh if ln.strip())
            if len(lines) != e["n_docs"]:
                print("[STRAT-FINAL] ERROR: class {}: {} drawn, plan {}".format(c, len(lines), e["n_docs"]), file=sys.stderr)
                return 4
            seeded(run["seed"], c, "final").shuffle(lines)
            kept, nch = 0, 0
            for ln in lines:
                if not e["whole"] and nch >= e["quota_chars"]:
                    break
                r = json.loads(ln.decode("utf-8", errors="replace"))
                n = len(r.get("text") or "")
                fo.write(ln)
                fc.write("{}\t{}\t{}\n".format(r["id"], c, n))
                kept += 1
                nch += n
            rows.append(kept)
            dist.append({"class": c, "natural_docs": e["docs"], "natural_chars": e["chars"],
                         "quota_chars": round(e["quota_chars"]), "sampled_docs": kept, "sampled_chars": nch,
                         "doc_weight": e["docs"] / kept if kept else None, "whole_class": e["whole"],
                         "short": (not e["whole"]) and nch < e["quota_chars"]})
            del lines
            print("[STRAT-FINAL] {}: {} docs, {:.1f} M chars (quota {:.1f} M){}".format(
                c, kept, nch / 1e6, e["quota_chars"] / 1e6, " SHORT" if dist[-1]["short"] else ""))
    os.replace(out + ".tmp", out)
    os.replace(os.path.join(a.rundir, "classes.tsv.tmp"), os.path.join(a.rundir, "classes.tsv"))
    keys = list(dist[0].keys()) if dist else []
    with open(os.path.join(a.rundir, "distribution.tsv"), "w", encoding="utf-8") as fh:
        fh.write("\t".join(keys) + "\n")
        for d in dist:
            fh.write("\t".join("" if d[k] is None else str(d[k]) for k in keys) + "\n")
    tot = sum(d["sampled_chars"] for d in dist)
    short = [d["class"] for d in dist if d["short"]]
    print("[STRAT-FINAL] {} documents, {:.1f} M chars in {} classes{}".format(
        sum(rows), tot / 1e6, len(dist), "; SHORT of quota (margin too small): " + " ".join(short) if short else ""))
    return 5 if short else 0


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = p.add_subparsers(dest="cmd")
    for name in ("count", "sample"):
        s = sub.add_parser(name)
        s.add_argument("rundir")
        s.add_argument("shard")
    for name in ("plan", "final"):
        sub.add_parser(name).add_argument("rundir")
    a = p.parse_args()
    return {"count": cmd_count, "plan": cmd_plan, "sample": cmd_sample, "final": cmd_final}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
