"""Spark, Visually · Part II · Episode 8: Send the Small Table.

Every number the episode shows or says is computed here, checked, and written to e08_numbers.json.

    python e08_numbers.py        # runs Spark, prints the ledger, writes e08_numbers.json

Rules kept here (blueprint, "Rules Spark adds"):
  * Code on screen runs: the code panel (CODE_ON_SCREEN) and every card run verbatim.
  * Plans come from Spark: each join's strategy, walls and copies are read from its own plan, before and after it runs.
  * Exact where exact: rows crossing each wall and rows copied come from Spark's own metrics. No durations.
  * Like with like: Spark's "data size" is the rows' bytes for a shuffle but the hash table's memory for a broadcast,
    so the two are never set against each other; the race compares rows with rows.
  * Measuring at scale runs each plan through its own QueryExecution (toRdd().count()), so the metrics read back are
    the ones of the plan that ran, with no million rows collected to the driver.
"""
from __future__ import annotations

import contextlib
import io
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1]))      # the series root, for the shared sv package
from sv.cast import NAMES, PATIENTS, SEED, TRAYS, cast_rows, write_cast  # noqa: E402
from sv.runlog import MASTER, SPARK_PIN, parse_events, parse_jobs, session  # noqa: E402

WORK = Path("/tmp/sv_e08")
EVENTS = WORK / "events"
SCALE = 10_000                    # the race and the backfire, on the cast ten thousand times over
REGION = {"Alder": "North", "Birch": "North", "Cedar": "East", "Dune": "South", "Elm": "West"}   # simulated
LIMIT = "1m"                      # S07: spark.driver.maxResultSize lowered for the backfire, shown on screen

CODE_ON_SCREEN = [
    'from pyspark.sql.functions import broadcast',
    'merged = df.join(clinics.hint("merge"), "clinic")',
    'copied = df.join(broadcast(clinics), "clinic")',
    'auto = df.join(clinics, "clinic")',
    'auto.explain()',
    '[q.collect() for q in (merged, copied, auto)]',
]
FULL = 'df.join(broadcast(clinics), "clinic", "full")'                       # S05: a full outer join copies nothing
BACKFIRE = 'clinics.join(broadcast(big), "clinic")'                          # S07: copy the big side instead
SCORES = ['scores = big.select("patient", (F.col("x") + F.col("y")).alias("score"))',   # S07: Spark copies a
          'big.join(scores, "patient")']                                     # million rows on its own
SHUFFLE_HASH = 'df.join(clinics.hint("shuffle_hash"), "clinic")'             # S08: deal both, hash instead of sort
RANGE = 'df.join(clinics, df.patient.between(clinics.start, clinics.end))'   # S08: no key to deal or hash on

JOIN_RE = r"(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)"

BACKFIRE_RUN = r'''
import json, sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast
spark = (SparkSession.builder.master("local[8]").config("spark.driver.maxResultSize", sys.argv[3])
         .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("OFF")
ns = {"big": spark.read.parquet(sys.argv[1]), "clinics": spark.read.parquet(sys.argv[2]), "broadcast": broadcast}
out = {"limit": spark.conf.get("spark.driver.maxResultSize")}
try:
    eval(sys.argv[4], ns).write.format("noop").mode("overwrite").save()
    out["error"] = None
except Exception as e:
    m = str(e)
    i = m.find("Total size of serialized results")
    out["error"] = m[i:m.find(")", m.find("maxResultSize", i)) + 1] if i >= 0 else m[:300]
spark.stop()
print("BACKFIRE_RESULT " + json.dumps(out))
'''

CONNECT_RUN = r'''
import contextlib, io, json, re, sys
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("local[4]").getOrCreate()
ns = {"df": spark.read.parquet(sys.argv[1]), "clinics": spark.read.parquet(sys.argv[2])}
lines = json.loads(sys.argv[3])
for line in lines[:4]:
    exec(line, ns)
def join_of(q):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        q.explain()
    t = buf.getvalue()
    return {"join": re.findall(sys.argv[4], t), "walls": len(re.findall(r"(?<!Broadcast)Exchange \w+\(", t)),
            "copies": t.count("BroadcastExchange")}
out = {k: join_of(ns[k]) for k in ("merged", "copied", "auto")}
out["rows"] = [len(r) for r in eval(lines[5], ns)]
try:
    spark.conf.set("spark.driver.maxResultSize", "1m")
    out["result_limit_set"] = "accepted"
except Exception as e:
    m = re.findall(r"\[([A-Z_]+)\]", str(e))
    out["result_limit_set"] = m[0] if m else type(e).__name__
spark.stop()
print("CONNECT_RESULT " + json.dumps(out))
'''

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(ok), detail))


def explained(q) -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        q.explain()
    return buf.getvalue().strip()


def shape(text: str) -> dict:
    """A printed plan's join, walls (shuffle Exchanges; a BroadcastExchange is not a wall), copies and sorts."""
    return {"join": re.findall(JOIN_RE, text), "walls": re.findall(r"(?<!Broadcast)Exchange (\w+\([^)]*\))", text),
            "copies": len(re.findall(r"BroadcastExchange ", text)), "sorts": len(re.findall(r"[:+]- Sort \[", text)),
            "build": re.findall(r"Build(Left|Right)", text)}


def ran(q) -> list[dict]:
    """The plan as it ran (adaptive query stages opened), node by node, with Spark's own SQL metrics. q must have run
    through its own QueryExecution."""
    out = []

    def walk(n):
        name = n.nodeName()
        if name.startswith("AdaptiveSparkPlan"):
            return walk(n.executedPlan())
        if "QueryStage" in name:
            return walk(n.plan())
        ms, it, m = n.metrics(), n.metrics().keys().iterator(), {}
        while it.hasNext():
            k = it.next()
            m[k] = int(ms.apply(k).value())
        out.append({"node": name, "metrics": m})
        ch = n.children()
        for i in range(ch.size()):
            walk(ch.apply(i))
    walk(q._jdf.queryExecution().executedPlan())
    return out


def moved(q) -> dict:
    """What crossed a wall and what was copied, as Spark's metrics count it (the left side first)."""
    nodes = ran(q)
    walls = [{"rows": n["metrics"].get("shuffleRecordsWritten", 0), "data_size": n["metrics"].get("dataSize", 0),
              "bytes_written": n["metrics"].get("shuffleBytesWritten", 0)} for n in nodes if n["node"] == "Exchange"]
    copies = [{"rows": n["metrics"].get("numOutputRows", 0), "hash_table_bytes": n["metrics"].get("dataSize", 0)}
              for n in nodes if n["node"] == "BroadcastExchange"]
    joins = [n for n in nodes if re.fullmatch(JOIN_RE, n["node"])]
    return {"join": [n["node"] for n in joins], "walls": walls, "copies": copies,
            "rows_out": joins[0]["metrics"].get("numOutputRows", 0) if joins else None}


def sub_run(script: str, args: list[str], marker: str) -> dict:
    r = subprocess.run([sys.executable, "-c", script, *args], capture_output=True, text=True, timeout=900)
    line = next((ln for ln in r.stdout.splitlines() if ln.startswith(marker + " ")), None)
    assert line, f"{marker} run failed:\n{r.stdout[-1500:]}\n{r.stderr[-1500:]}"
    return json.loads(line[len(marker) + 1:])


def main() -> int:
    shutil.rmtree(WORK, ignore_errors=True)
    EVENTS.mkdir(parents=True)

    import pyspark
    from pyspark.sql import functions as F

    spark = session("spark-visually-e08", EVENTS, spark__ui__showConsoleProgress="false")
    sc = spark.sparkContext
    check(f"pinned engine: Apache Spark {SPARK_PIN}", pyspark.__version__ == SPARK_PIN, pyspark.__version__)

    def tagged(tag: str, action):
        sc.setJobDescription(tag)
        try:
            return action()
        finally:
            sc.setJobDescription(None)

    # ---- the tables: the cast as four files, the clinics table as one, and the cast ten thousand times over
    four, clin, bigp = WORK / "cast", WORK / "clinics", WORK / "cast_scaled"
    tagged("setup.four", lambda: write_cast(spark, str(four)))
    numbered = sorted(cast_rows())                                    # patients are numbered in clinic order
    span = {k: (min(r[0] for r in numbered if r[1] == k), max(r[0] for r in numbered if r[1] == k)) for k in NAMES}
    clinic_rows = [(k, REGION[k], *span[k]) for k in NAMES]
    tagged("setup.clinics", lambda: spark.createDataFrame(clinic_rows, "clinic string, region string, start int, end int")
           .coalesce(1).write.parquet(str(clin)))
    df, clinics = spark.read.parquet(str(four)), spark.read.parquet(str(clin))
    tagged("setup.big", lambda: df.crossJoin(spark.range(SCALE)).select(
        (F.col("patient") * SCALE + F.col("id")).alias("patient"), "clinic", "x", "y").write.parquet(str(bigp)))
    big = spark.read.parquet(str(bigp))
    ns = {"spark": spark, "df": df, "clinics": clinics, "big": big, "F": F}
    on_disk = lambda p: sum(f.stat().st_size for f in Path(p).glob("*.parquet"))
    estimate = lambda q: int(str(q._jdf.queryExecution().optimizedPlan().stats().sizeInBytes()))
    threshold = int(spark.conf.get("spark.sql.autoBroadcastJoinThreshold").rstrip("b"))
    trays = {str(t): {k: 0 for k in NAMES} for t in range(TRAYS)}
    for r in tagged("setup.trays", lambda: df.withColumn("tray", F.spark_partition_id()).groupBy("tray", "clinic").count().collect()):
        trays[str(r["tray"])][r["clinic"]] = r["count"]

    # ---- the code panel, on the cast: three joins, their starting plans, then all three run
    for line in CODE_ON_SCREEN[:4]:
        exec(line, ns)
    before = {k: shape(explained(ns[k])) for k in ("merged", "copied", "auto")}
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        tagged("line5", lambda: eval(CODE_ON_SCREEN[4], ns))
    explain_auto = printed.getvalue().strip()
    results = tagged("race.cast", lambda: eval(CODE_ON_SCREEN[5], ns))
    answers = [sorted((r["patient"], r["region"]) for r in rows) for rows in results]
    cast_moved = {k: moved(ns[k]) for k in ("merged", "copied", "auto")}
    # each version again, on fresh DataFrames, under its own tag, to count the jobs it runs
    fresh = dict(ns)
    for line in CODE_ON_SCREEN[1:4]:
        exec(line, fresh)
    for k in ("merged", "copied", "auto"):
        tagged(f"jobs.{k}", lambda k=k: fresh[k].collect())

    # ---- S05: who decides
    est = {"clinics": estimate(clinics), "cast": estimate(df), "big": estimate(big)}
    files = {"clinics": on_disk(clin), "cast": on_disk(four), "big": on_disk(bigp)}
    full = shape(explained(eval(FULL, ns)))
    # a hint overrides Spark's own choice: with the size rule switched off, the same lines plan as their hints ask
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    off = {k: shape(explained(eval(CODE_ON_SCREEN[i].split(" = ", 1)[1], ns)))["join"]
           for i, k in ((1, "merged"), (2, "copied"), (3, "auto"))}
    # which side a copy may be: never the side whose unmatched rows a join keeps (S05's card, s9_1)
    sides = {how: shape(explained(eval(f'df.join(broadcast(clinics), "clinic", "{how}")', ns)))
             for how in ("inner", "left", "left_semi", "left_anti", "right", "full")}
    sides["right, left side copied"] = shape(explained(eval('broadcast(clinics).join(df, "clinic", "right")', ns)))
    rng_off = {"inner": shape(explained(eval(RANGE, ns))),
               "full, copy asked": shape(explained(eval('df.join(broadcast(clinics), df.patient.between(clinics.start, clinics.end), "full")', ns)))}
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

    # ---- S06: the race, on the cast ten thousand times over: the same two lines, df bound to the big table
    bns = dict(ns, df=big)
    exec(CODE_ON_SCREEN[0], bns)
    for line in CODE_ON_SCREEN[1:3]:
        exec(line, bns)
    for k in ("merged", "copied"):
        tagged(f"race.big.{k}", lambda k=k: bns[k]._jdf.queryExecution().toRdd().count())
    big_moved = {k: moved(bns[k]) for k in ("merged", "copied")}

    # ---- S07: the backfire. Copy the big side: what the copy holds, against Spark's estimate of it
    exec(CODE_ON_SCREEN[0], ns)
    bf = eval(BACKFIRE, ns)
    bf_before = shape(explained(bf))
    tagged("backfire", lambda: bf._jdf.queryExecution().toRdd().count())
    bf_moved = moved(bf)
    # ... and Spark makes the same copy on its own when a million-row side's estimate is under the threshold
    sns = dict(ns)
    exec(SCORES[0], sns)
    sq = eval(SCORES[1], sns)
    sq_before = shape(explained(sq))
    est["scores"] = estimate(sns["scores"])
    tagged("scores", lambda: sq._jdf.queryExecution().toRdd().count())
    sq_moved = moved(sq)

    # ---- S08: two more joins
    shj = shape(explained(eval(SHUFFLE_HASH, ns)))
    rq = eval(RANGE, ns)
    rng = shape(explained(rq))
    range_answer = sorted((r["patient"], r["region"]) for r in tagged("range", lambda: rq.collect()))

    try:
        spark.conf.set("spark.driver.maxResultSize", LIMIT)
        refused = None
    except Exception as e:                                            # a core setting: fixed when the session starts
        refused = (re.findall(r"\[([A-Z_]+)\]", str(e)) or [type(e).__name__])[0]
    est["big, filtered"] = estimate(big.filter(F.col("x") == 1))       # S07: a filter leaves the estimate unchanged
    settings = {k: spark.conf.get(k) for k in ("spark.sql.adaptive.enabled", "spark.sql.shuffle.partitions",
                                               "spark.sql.autoBroadcastJoinThreshold")}
    settings["spark.driver.maxResultSize"] = sc.getConf().get("spark.driver.maxResultSize", "1g")   # unset: the default
    spark.stop()

    # ---- S07 with the driver's result limit lowered, and the code panel over Spark Connect
    backfire_limited = sub_run(BACKFIRE_RUN, [str(bigp), str(clin), LIMIT, BACKFIRE], "BACKFIRE_RESULT")
    connect = sub_run(CONNECT_RUN, [str(four), str(clin), json.dumps(CODE_ON_SCREEN), JOIN_RE], "CONNECT_RESULT")

    # ------------------------------------------------------------------------- the event log: jobs per version
    J, ev = parse_jobs(EVENTS), parse_events(EVENTS)
    jobs = list(J["jobs"].values())

    def jobs_of(tag):
        """Every job of the SQL executions a tag started (a broadcast's collecting job carries its own description)."""
        sqls = {j["sql"] for j in jobs if j["desc"] == tag and j["sql"] is not None}
        return sorted((j for j in jobs if j["sql"] in sqls), key=lambda j: j["job"])
    job_counts = {k: len(jobs_of(f"jobs.{k}")) for k in ("merged", "copied", "auto")}
    # copied's stages: (tasks, rows read from storage). One reads the clinics file for the copy, one the cast.
    copy_stages = sorted((len(st["tasks"]), sum(t["input_records"] for t in st["tasks"])) for st in ev.get("jobs.copied", []))

    # ------------------------------------------------------------------------- checks
    regions = sorted((r[0], REGION[r[1]]) for r in cast_rows())
    check("all three joins give every patient their clinic's region", answers[0] == answers[1] == answers[2] == regions,
          f"{len(answers[0])} rows")
    M, C, A = before["merged"], before["copied"], before["auto"]
    check("merged: a sort-merge join, with a wall on each side and both sides sorted",
          M["join"] == ["SortMergeJoin"] and len(M["walls"]) == 2 and M["sorts"] == 2 and M["copies"] == 0, str(M))
    check("copied: a broadcast hash join that copies clinics (the right side); no wall",
          C["join"] == ["BroadcastHashJoin"] and C["build"] == ["Right"] and not C["walls"] and C["copies"] == 1, str(C))
    check("auto: Spark chooses the broadcast hash join on its own", A["join"] == ["BroadcastHashJoin"] and A["build"] == ["Right"]
          and not A["walls"], str(A))
    check("auto.explain() prints the broadcast hash join and its BroadcastExchange",
          "BroadcastHashJoin" in explain_auto and "BroadcastExchange" in explain_auto)
    cm, cc = cast_moved["merged"], cast_moved["copied"]
    check("merged, run: the cast's 103 rows cross one wall and the clinics' 5 rows the other",
          [w["rows"] for w in cm["walls"]] == [PATIENTS, len(NAMES)] and not cm["copies"], str(cm))
    check("copied, run: no row crosses a wall; the 5 clinic rows are collected and copied",
          not cc["walls"] and [c["rows"] for c in cc["copies"]] == [len(NAMES)], str(cc))
    check("copied runs two jobs: one reads the 5 clinic rows for the copy, the other reads the cast's 103 rows",
          job_counts["copied"] == 2 and copy_stages == [(1, len(NAMES)), (TRAYS, PATIENTS)], f"{job_counts}, {copy_stages}")
    check("Spark's size estimate for clinics is its file's size, far under the broadcast threshold",
          est["clinics"] == files["clinics"] < threshold, f"{est['clinics']} bytes, threshold {threshold}")
    check("a hint overrides Spark's own choice: with the size rule off, auto deals both sides, copied still copies",
          off == {"merged": ["SortMergeJoin"], "copied": ["BroadcastHashJoin"], "auto": ["SortMergeJoin"]}, str(off))
    check("a copy may be only the side whose unmatched rows the join doesn't keep: broadcast(clinics) is honoured in "
          "inner, left, semi and anti joins, ignored in right and full outer joins; a right outer join copies its left side",
          all(sides[h]["join"] == ["BroadcastHashJoin"] and sides[h]["build"] == ["Right"] for h in ("inner", "left", "left_semi", "left_anti"))
          and sides["right"]["join"] == sides["full"]["join"] == ["SortMergeJoin"]
          and sides["right, left side copied"]["join"] == ["BroadcastHashJoin"] and sides["right, left side copied"]["build"] == ["Left"],
          str({h: (v["join"], v["build"]) for h, v in sides.items()}))
    check("with nothing small enough to copy, a range join compares every pair with no copy; a full outer range join "
          "copies when asked, as a nested loop",
          rng_off["inner"]["join"] == ["CartesianProduct"] and not rng_off["inner"]["copies"]
          and rng_off["full, copy asked"]["join"] == ["BroadcastNestedLoopJoin"], str(rng_off))
    check("spark.driver.maxResultSize can't be changed in a running session, classic or over Spark Connect",
          refused == "CANNOT_MODIFY_CONFIG" and connect["result_limit_set"] == "CANNOT_MODIFY_CONFIG",
          f"classic {refused}, connect {connect['result_limit_set']}")
    check("an estimate starts from the size on disk: a select shrinks it, a filter does not",
          est["big"] == files["big"] and est["scores"] < est["big"] and est["big, filtered"] == est["big"],
          f"big {est['big']}, scores {est['scores']}, filtered {est['big, filtered']}")
    check("a full outer join copies nothing, even when asked: both sides are dealt",
          full["join"] == ["SortMergeJoin"] and len(full["walls"]) == 2 and full["copies"] == 0, str(full))
    bm, bc = big_moved["merged"], big_moved["copied"]
    check("at scale, merged deals all 1,030,000 rows across its wall, plus the 5 clinic rows",
          [w["rows"] for w in bm["walls"]] == [PATIENTS * SCALE, len(NAMES)] and bm["rows_out"] == PATIENTS * SCALE, str(bm))
    check("at scale, copied moves no row across a wall and copies the same 5 clinic rows",
          not bc["walls"] and [c["rows"] for c in bc["copies"]] == [len(NAMES)] and bc["rows_out"] == PATIENTS * SCALE, str(bc))
    check("backfire: broadcast() copies the big side, all 1,030,000 rows",
          bf_before["join"] == ["BroadcastHashJoin"] and bf_before["build"] == ["Right"]
          and [c["rows"] for c in bf_moved["copies"]] == [PATIENTS * SCALE], str(bf_moved))
    hb = bf_moved["copies"][0]["hash_table_bytes"]
    check("its hash table is far bigger in memory than Spark's estimate, which is the size on disk and under the threshold",
          est["big"] == files["big"] < threshold and hb > 10 * est["big"], f"hash table {hb}, estimate {est['big']}")
    check("with spark.driver.maxResultSize at 1 MB, the copy fails as the driver collects it",
          backfire_limited["limit"] == LIMIT and backfire_limited["error"] is not None
          and "spark.driver.maxResultSize (1024.0 KiB)" in backfire_limited["error"], str(backfire_limited))
    check("on its own, Spark copies a million-row side whose estimate is under the threshold",
          sq_before["join"] == ["BroadcastHashJoin"] and est["scores"] < threshold
          and [c["rows"] for c in sq_moved["copies"]] == [PATIENTS * SCALE], f"{sq_moved}, estimate {est['scores']}")
    check("shuffled hash join: both sides dealt, then hashed, not sorted",
          shj["join"] == ["ShuffledHashJoin"] and len(shj["walls"]) == 2 and shj["sorts"] == 0, str(shj))
    check("a range condition: a broadcast nested loop join, comparing every pair; same answer as the equal keys",
          rng["join"] == ["BroadcastNestedLoopJoin"] and not rng["walls"] and range_answer == answers[0], str(rng))
    check("over Spark Connect the three plans and their answers are the same",
          [connect[k]["join"] for k in ("merged", "copied", "auto")] == [M["join"], C["join"], A["join"]]
          and [connect[k]["walls"] for k in ("merged", "copied", "auto")] == [2, 0, 0]
          and connect["rows"] == [PATIENTS] * 3, str(connect))

    result = {
        "series": "Spark, Visually", "part": "II · Why jobs are slow", "episode": 8, "title": "Send the Small Table",
        "engine": {"spark": SPARK_PIN, "master": MASTER, "cpus": os.cpu_count(), "settings": settings,
                   "note": "local mode: exact plans, walls, copies, jobs and rows; no durations"},
        "code_on_screen": CODE_ON_SCREEN, "cast": {"patients": PATIENTS, "files": TRAYS, "seed": SEED},
        "clinics": [dict(zip(("clinic", "region", "start", "end"), r)) for r in clinic_rows], "trays": trays,
        "plans_before_run": before, "explain_auto": explain_auto, "jobs": job_counts, "copy_stages": copy_stages,
        "cast_moved": cast_moved, "estimates": est, "files_on_disk": files, "threshold": threshold,
        "full_outer": {"code": FULL, **full}, "size_rule_off": off, "copy_sides": sides, "range_size_rule_off": rng_off,
        "result_limit_set_at_run_time": refused, "scale": SCALE, "big_moved": big_moved,
        "backfire": {"code": BACKFIRE, "plan": bf_before, "moved": bf_moved, "limited": backfire_limited},
        "scores": {"code": SCORES, "plan": sq_before, "moved": sq_moved},
        "shuffle_hash": {"code": SHUFFLE_HASH, **shj}, "range": {"code": RANGE, **rng, "pairs": PATIENTS * len(NAMES)},
        "connect": connect,
        "checks": [{"name": n, "ok": ok, "detail": d} for n, ok, d in CHECKS],
    }
    (HERE / "e08_numbers.json").write_text(json.dumps(result, indent=1, ensure_ascii=False) + "\n")
    for k in ("plans_before_run", "cast_moved", "big_moved", "estimates", "jobs"):
        print(f"{k}: {result[k]}")
    failed = [c for c in CHECKS if not c[1]]
    for n, ok, d in CHECKS:
        print(("PASS " if ok else "FAIL ") + n + (f"  [{d}]" if d else ""))
    print(f"{len(CHECKS) - len(failed)} of {len(CHECKS)} checks pass")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
