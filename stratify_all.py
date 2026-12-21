"""Submit a stratified sample (hplt-stratify) for every language of a local corpus root
that carries a given key, largest first.

    python3 stratify_all.py --strata strata/register_classes.py --seed N [--key web-register]
        [--local-root ROOT] [--task-gb 250] [--reserve 40] [--dry-run] [-- hplt-stratify options]

Each language gets one task per --task-gb of compressed shards (so tasks run about the
same time), as many as the queue has room for, and is submitted when at least --reserve
queue slots (or all it needs, if fewer) are free. A language whose run directory exists
is skipped. Run it from the directory that should hold the run directories, best as a
Slurm job of its own (it only sleeps and submits): sbatch sl-stratify-all ...

Standard library only; runs under Python 3.6 (LUMI's /usr/bin/python3).
"""
import argparse
import glob
import json
import math
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from submit import V4_DEFAULT_ROOT, default_max_tasks, user_jobs  # noqa: E402


def log(msg):
    print("[STRATIFY-ALL] {} {}".format(time.strftime("%Y-%m-%d %H:%M:%S"), msg), flush=True)


def targets(root, key):
    out = []
    for lang in sorted(os.listdir(root)):
        d = os.path.join(root, lang)
        cj = os.path.join(d, "counts.json")
        if not os.path.isfile(cj):
            continue
        with open(cj, encoding="utf-8") as fh:
            keys = json.load(fh).get("keys", {})
            if key not in keys.get("required", []) + keys.get("optional", []):
                continue
        size = sum(os.path.getsize(f) for f in glob.glob(os.path.join(d, "*.jsonl.zst")))
        if size:
            out.append((size, lang))
    return sorted(out, reverse=True)


def main():
    p = argparse.ArgumentParser(description="Stratified samples of every language of a local root.")
    p.add_argument("--strata", required=True)
    p.add_argument("--seed", type=int, required=True, help="one seed for all languages")
    p.add_argument("--key", default="web-register", help="only languages whose counts.json lists this key")
    p.add_argument("--local-root", default=V4_DEFAULT_ROOT)
    p.add_argument("--task-gb", type=float, default=250, help="compressed GB per task (default 250, ~2 h a pass)")
    p.add_argument("--reserve", type=int, default=40)
    p.add_argument("--poll", type=int, default=120)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("extra", nargs="*", help="passed on to hplt-stratify (after --)")
    a = p.parse_args()
    max_tasks = int(os.environ.get("MAX_TASKS") or default_max_tasks(os.environ.get("WORKER_PARTITION", "small")))
    strata = os.path.abspath(a.strata)

    todo = targets(a.local_root, a.key)
    log("{} languages with {}, {:.1f} TB".format(len(todo), a.key, sum(t[0] for t in todo) / 1e12))
    failed = []
    for size, lang in todo:
        want = max(1, int(math.ceil(size / (a.task_gb * 1e9))))
        need = min(2 * want + 2, a.reserve)
        if a.dry_run:
            print("{:>10.1f} GB  {}  {} tasks per pass wanted".format(size / 1e9, lang, want))
            continue
        if glob.glob("results-v4-*-{}-*-strata-*-s{}".format(lang, a.seed)):
            log("{}: run directory exists, skipping".format(lang))
            continue
        while max_tasks - user_jobs() < need:
            time.sleep(a.poll)
        cmd = [os.path.join(HERE, "hplt-stratify"), lang, "--strata", strata, "--seed", str(a.seed),
               "--local-root", a.local_root, "--tasks", str(want)] + a.extra
        log("{} ({:.1f} GB, up to {} tasks per pass)".format(lang, size / 1e9, want))
        r = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)
        print(r.stdout, end="", flush=True)
        if r.returncode != 0:
            failed.append(lang)
        time.sleep(2)  # let squeue see the new jobs
    log("all submitted; {} failed to submit{}".format(len(failed), ": " + " ".join(failed) if failed else ""))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
