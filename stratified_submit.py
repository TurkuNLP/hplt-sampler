"""hplt-stratify: submit a stratified sample of one language (see stratify.py).

    hplt-stratify LANG --strata strata/register_classes.py [--budget-chars 1e9]
                       [--floor-chars 20e6] [--seed N] [--local-root ROOT] [--wds 5-10]
    hplt-stratify --resume RUNDIR [--sample-mem 12G] [--time-factor 2]

Budget and floor are in characters of the "text" field. Stages, all submitted at once
with afterok: strata-count array (pass 1) -> plan -> strata-sample array (pass 2) ->
final (trim each class to its quota). The two arrays share one size-balanced packing
of the shards.
Standard library only; runs under Python 3.6 (LUMI's /usr/bin/python3).
"""
import argparse
import json
import os
import random
import shutil
import sys
from datetime import datetime, timezone

from submit import (HERE, V4_DEFAULT_ROOT, default_max_tasks, die, git, hms, list_shards, log, pack,
                    run_jobs_queued, sbatch, user_jobs, walltime, write_run)

def sample_mem_gb(rundir, bytes_per_char=10.0):
    """Memory for a pass-2 task: the largest shard's drawn records (planned docs x mean
    chars per doc x raw bytes per char; CJK lines run ~9 bytes per text char)."""
    with open(os.path.join(rundir, "strata-plan.json"), encoding="utf-8") as fh:
        plan = json.load(fh)
    per = {}
    for e in plan["classes"].values():
        cpd = e["chars"] / max(1, e["docs"])
        for s, k in e["shards"].items():
            per[s] = per.get(s, 0) + k * cpd
    return max(2, int(max(per.values(), default=0) * bytes_per_char * 1.25 / 1e9) + 2)


def resume(rundir, a):
    """Resubmit a stratified run from its first unfinished stage; finished shards skip."""
    import glob
    rundir = os.path.abspath(rundir)
    run = json.load(open(os.path.join(rundir, "run.json"), encoding="utf-8"))
    if run_jobs_queued(run["tag"]):
        die("jobs of this run are queued already")
    shards = [ln.strip().split("/")[-1] for ln in open(os.path.join(rundir, "shard_list.txt"), encoding="utf-8") if ln.strip()]
    ntasks = len(glob.glob(os.path.join(rundir, "tasks", "strata-*.txt")))
    counted = sum(os.path.exists(os.path.join(rundir, "strata-counts", s + ".json")) for s in shards)
    sampled = sum(os.path.exists(os.path.join(rundir, "strata-samples", s + ".seen.json")) for s in shards)
    has_plan = os.path.exists(os.path.join(rundir, "strata-plan.json"))
    stages = ["strata-count", "strata-plan", "strata-sample", "strata-final"]
    first = 0 if counted < len(shards) else 1 if not has_plan else 2 if sampled < len(shards) else 3
    sizes = []
    for i in range(ntasks):
        tf = os.path.join(rundir, "tasks", "strata-{:03d}.txt".format(i))
        sizes.append(sum(os.path.getsize(x.strip()) for x in open(tf, encoding="utf-8") if x.strip()))
    t = hms(int(min(72 * 3600, walltime(max(sizes), True) * a.time_factor)))
    smem = a.sample_mem or ("{}G".format(sample_mem_gb(rundir)) if has_plan else os.environ.get("STRATA_SAMPLE_MEM", "16G"))
    log("{}: {}/{} counted, plan {}, {}/{} sampled; resuming from {}; task time {}, sample mem {}".format(
        run["lang"], counted, len(shards), "yes" if has_plan else "no", sampled, len(shards), stages[first], t, smem))
    if a.dry_run:
        return 0
    account = os.environ.get("ACCOUNT", "")
    partition = os.environ.get("WORKER_PARTITION", "small")
    env = dict(os.environ, RUNDIR=rundir, SAMPLER_HOME=HERE)
    common = ["--account=" + account, "--partition=" + partition, "--export=ALL"]
    arr = "--array=0-{}".format(ntasks - 1)
    extra = {"strata-count": [arr, "--mem=" + os.environ.get("STRATA_MEM", "2G"), "--time=" + t],
             "strata-plan": ["--mem=4G", "--time=00:30:00"],
             "strata-sample": [arr, "--mem=" + smem, "--time=" + t],
             "strata-final": ["--mem=16G", "--time=02:00:00"]}
    jobs, j = {}, None
    for mode in stages[first:]:
        logs = os.path.join(rundir, "logs", "{}_%A_%a.out".format(mode))
        dep = ["--dependency=afterok:" + j, "--kill-on-invalid-dep=yes"] if j else []
        j = sbatch(common + ["--job-name=hplt_{}-{}".format(mode, run["tag"]), "--output=" + logs, "--error=" + logs]
                   + dep + extra[mode] + [os.path.join(HERE, "sl-hplt-sampler")], dict(env, MODE=mode))
        jobs[mode] = j
        log("submitted {} job {}".format(mode, j))
    run["submissions"].append({"at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "jobs": jobs,
                               "tasks": ntasks, "resume": True})
    write_run(rundir, run)
    return 0


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--resume":
        r = argparse.ArgumentParser(prog="hplt-stratify --resume")
        r.add_argument("--resume", dest="rundir", required=True)
        r.add_argument("--sample-mem", default=None, help="pass-2 memory (default: sized from the plan)")
        r.add_argument("--time-factor", type=float, default=1.0, help="multiply task time limits")
        r.add_argument("--dry-run", action="store_true")
        ra = r.parse_args()
        return resume(ra.rundir, ra)
    p = argparse.ArgumentParser(prog="hplt-stratify", description="Stratified sample of one HPLT language on Slurm.")
    p.add_argument("lang")
    p.add_argument("--strata", required=True, help="strata plug-in (a .py defining classifier(lang))")
    p.add_argument("--budget-chars", type=float, default=1e9)
    p.add_argument("--floor-chars", type=float, default=20e6)
    p.add_argument("--margin", type=float, default=1.5, help="documents drawn per class = quota / mean chars per doc x margin")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--local-root", default=V4_DEFAULT_ROOT)
    p.add_argument("--wds", default="")
    p.add_argument("--max-tasks", type=int, default=None)
    p.add_argument("--tasks", type=int, default=None, help="at most this many tasks per pass (default: all free queue slots)")
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()

    account = os.environ.get("ACCOUNT", "")
    partition = os.environ.get("WORKER_PARTITION", "small")
    max_tasks = a.max_tasks or int(os.environ.get("MAX_TASKS") or default_max_tasks(partition))
    if not account and not a.dry_run:
        die("ACCOUNT is not set")
    strata = os.path.abspath(a.strata)
    seed = a.seed if a.seed is not None else random.SystemRandom().randrange(1, 2 ** 30)
    shards = list_shards(a.lang, a.local_root, a.wds)
    if not shards:
        die("no shards for " + a.lang)
    sizes = {s: os.path.getsize(s) for s in shards}
    subset = os.path.basename(os.path.normpath(a.local_root))
    name = os.path.splitext(os.path.basename(strata))[0]
    tag = "v4-{}-{}-{}-strata-{}-b{:g}Mc-s{}".format(subset, a.lang, (a.wds or "all").replace(",", "+"), name, a.budget_chars / 1e6, seed)
    rundir = os.path.join(os.getcwd(), "results-" + tag)
    if os.path.exists(rundir) and not a.dry_run:
        die("{} exists".format(rundir))
    if run_jobs_queued(tag):
        die("jobs of this run are queued already")

    avail = max_tasks - (0 if a.dry_run else user_jobs())
    k = (avail - 2) // 2
    if a.tasks:
        k = min(k, a.tasks)
    if k < 1:
        die("no room in the queue: {} allowed, {} queued".format(max_tasks, max_tasks - avail))
    bins, load = pack(shards, sizes, k)
    t = hms(walltime(max(load), True))
    nbytes = sum(sizes.values())
    log("{}: {} shards, {:.1f} GB; {} tasks per pass, {} each; budget {:g} M chars, floor {:g} M, seed {}".format(
        a.lang, len(shards), nbytes / 1e9, len(bins), t, a.budget_chars / 1e6, a.floor_chars / 1e6, seed))
    if a.dry_run:
        log("dry run: run directory would be " + rundir)
        return 0

    os.makedirs(os.path.join(rundir, "tasks"))
    os.makedirs(os.path.join(rundir, "logs"))
    with open(os.path.join(rundir, "shard_list.txt"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(shards) + "\n")
    with open(os.path.join(rundir, "shard_inventory.tsv"), "w", encoding="utf-8") as fh:
        for s in shards:
            st = os.stat(s)
            fh.write("{}\t{}\t{}\n".format(s, st.st_size, int(st.st_mtime)))
    for i, b in enumerate(bins):
        with open(os.path.join(rundir, "tasks", "strata-{:03d}.txt".format(i)), "w", encoding="utf-8") as fh:
            fh.write("\n".join(b) + "\n")
    shutil.copy(strata, os.path.join(rundir, "strata.py"))  # the rule this run used
    run = {"started": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "mode": "stratified",
           "lang": a.lang, "corpus": "v4", "local_root": a.local_root, "wds": a.wds or "all", "seed": seed,
           "strata": os.path.join(rundir, "strata.py"), "strata_source": strata,
           "budget_chars": a.budget_chars, "floor_chars": a.floor_chars, "margin": a.margin,
           "n_shards": len(shards), "tag": tag, "sampler_commit": git("rev-parse", "HEAD") or "unknown",
           "sampler_dirty": bool(git("status", "--porcelain", "--untracked-files=no")),
           "python": sys.version.split()[0], "submissions": []}
    write_run(rundir, run)

    env = dict(os.environ, RUNDIR=rundir, SAMPLER_HOME=HERE)
    worker = os.path.join(HERE, "sl-hplt-sampler")
    common = ["--account=" + account, "--partition=" + partition, "--export=ALL"]
    mem = os.environ.get("STRATA_MEM", "2G")
    jobs = {}

    def submit(mode, extra, after=None):
        logs = os.path.join(rundir, "logs", "{}_%A_%a.out".format(mode))
        dep = ["--dependency=afterok:" + after, "--kill-on-invalid-dep=yes"] if after else []
        jid = sbatch(common + ["--job-name=hplt_{}-{}".format(mode, tag), "--output=" + logs, "--error=" + logs]
                     + dep + extra + [worker], dict(env, MODE=mode))
        jobs[mode] = jid
        log("submitted {} job {}{}".format(mode, jid, " (after {})".format(after) if after else ""))
        return jid

    arr = "--array=0-{}".format(len(bins) - 1)
    j = submit("strata-count", [arr, "--mem=" + mem, "--time=" + t])
    j = submit("strata-plan", ["--mem=4G", "--time=00:30:00"], j)
    j = submit("strata-sample", [arr, "--mem=" + mem, "--time=" + t], j)
    submit("strata-final", ["--mem=16G", "--time=02:00:00"], j)
    run["submissions"].append({"at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), "jobs": jobs, "tasks": len(bins)})
    write_run(rundir, run)
    log("run directory {}; done when samples.jsonl and distribution.tsv appear".format(rundir))
    return 0


if __name__ == "__main__":
    sys.exit(main())
