# Accuracy review: Spark, Visually · Episode 8: Send the Small Table

You are reviewing the script of one episode of *Spark, Visually*, an animated video series that shows what an Apache
Spark cluster does when PySpark code runs. Its viewers write PySpark on Databricks but have never watched a job run.
Another model wrote the script. You are the independent second opinion on technical accuracy, on draft 2. A first
review found six things; five were changed, and a Databricks caption is left out under the owner's rule (see Deliberate choices). Check the new wording as closely as the rest. Review accuracy only, not style or pacing.

## Ground rules

- Check every claim against Apache Spark 4.3.0 as the run below used it: PySpark in local mode, default settings
  unless stated, adaptive query execution on. If your knowledge rests on an earlier release, say which. Where
  Databricks Runtime would behave differently in a way a Databricks user would notice, say so.
- The measured facts below were captured from Spark's own plans, SQL metrics and event log, by the episode's numbers
  file, and every check listed there passed. Treat them as what this run did. If one looks wrong to you, explain why
  and how to check it.
- Judge each sentence as a viewer would take it. A claim that is true of this example but sounds like a general rule
  (or the reverse) is an issue.
- The "On screen" notes describe the animation. Check them too: the picture must not show Spark doing something it
  doesn't do.
- The series uses plain words on purpose (see "Deliberate choices"). Flag one only if it would leave a viewer with a
  wrong idea.
- Back each finding with Spark's source code (name the class or method), its configuration reference or its official
  documentation, and say how confident you are. If only running code would settle it, give the PySpark snippet to run.
- Don't rewrite clips that are correct, and don't propose new content beyond what a fix needs.

## What to check

1. Every number said or shown traces to the measured facts, with the right meaning (for example jobs against stages
   against tasks, or stages that ran against stages that were skipped).
2. Every statement about Spark is correct as worded: the sort-merge join and the broadcast hash join, the hints that force each, Spark's size estimate against the broadcast threshold, the full outer join's limit, rows moved at scale, a copy too big for memory and the driver's result limit, the shuffled hash join, and a range condition's nested loop.
3. The code on screen does what the narration says it does.
4. Nothing contradicts what earlier episodes taught, and nothing reinforces the misconceptions this episode targets.
5. The open questions at the end.
6. The five problems earlier reviews of this series kept finding. Look for each directly:
   - a setting the picture relies on that the screen doesn't show (adaptive execution, a broadcast threshold,
     filter pushdown);
   - a comparison or a check that sets two different queries against each other, or passes for the wrong reason;
   - task counts that leave out a final task, or stage counts that leave out a skipped stage;
   - a claim true of this small example but said as a rule (or the reverse);
   - behaviour that differs over Spark Connect: when errors appear, what `explain()` shows, where the plan lives.

## How to report

**A. Findings**, most serious first, each labelled Wrong (false as worded), Misleading (true, but leaves a wrong idea)
or Imprecise (worth a tighter wording). For each: the clip id; the sentence or visual, quoted; the problem; a suggested
wording in the script's style (short, plain, written to be spoken); your evidence and confidence.

**B. Open questions**: your answer to each, in a sentence or two.

**C. Verified**: what you checked and found correct, briefly.

**D. Unverified**: anything you couldn't settle, with the snippet to run.

## The episode

Part II, Episode 8: *Send the Small Table* (how two tables meet), module M8 · Send the small table.

- **Question:** How should two tables meet?
- **Learning objective:** The viewer can draw a sort-merge join and a broadcast hash join, choose between them by size, use the broadcast hint, and say when broadcasting backfires.
- **Core concept:** A join needs matching keys on the same machine. Either both tables are re-dealt by key and merged in sorted order, or the small one is copied to every executor and the large one never moves.

### Misconceptions this episode targets

- Broadcast data goes from storage straight to executors. (It is collected to the driver first, then spread.)
- Always broadcast the dimension table. (Size decides, not role.)
- A join always shuffles both sides. (Not with a broadcast, or when both sides are already partitioned by the key.)
- Any join can broadcast either side. (A full outer join cannot use a broadcast hash join, even when asked.)

### What earlier episodes taught

- Episode 1, Who does the work: the driver runs the notebook's code, plans and schedules; executors read their own files from storage, never through the driver. In a count, each task counts its file's rows and the partial counts go to one final task, which adds them and sends one number (103) to the driver. collect() brings every row to the driver. DataFrame work runs inside the executors; a Python UDF starts Python workers beside each executor.
- Episode 2, Piles of records: a partition, called a pile, is the rows one task processes on one core. Reads cut files into piles; data built in code starts as one pile per core; after a shuffle there are 200 piles by default, unless adaptive execution merges small ones. coalesce merges piles where they stand; repartition re-deals every row. A stage ends when its slowest task ends.
- Episode 3, Nothing happens until you ask: transformations add steps to a plan and run nothing; an action runs the whole plan from storage, in one pass per pile, and every action starts again from storage unless something is cached. Its closing line: a count of the filtered rows was one action, yet Spark ran it as 2 jobs and 2 stages.
- Episode 4, Cut at the walls (written after this episode, which was made first as the pilot): Spark cuts a plan into stages where rows are exchanged; one task per pile; between stages stands a wall, and nothing beyond it starts until everything before it is done; with adaptive execution one action can run as several jobs.
- Episode 5, Everyone sends to everyone: in a shuffle, each map task writes its output into bins by destination on its executor's local disk; after the wall, each reduce task fetches its bin from every map task. Partial aggregation sends one count per clinic per pile instead of every row; at scale that cuts the bytes sharply.
- Episode 6, Say what, not how: DataFrame code and SQL reach the same plan. Analysis resolves names; the optimiser adds checks, keeps only what is needed and reorders what is safe; physical planning hands the read a copy of the filter and the columns it needs, and splits an aggregate around an Exchange. A Python UDF hides its logic.
- Episode 7, Counting walls: narrow steps send each input pile whole to one output pile; wide steps build a wall, a shuffle Exchange in the plan, counted in a plan asked for before a run. Its gallery's join card used .hint("merge") so that both sides were dealt (two walls) and noted that copying the small table instead is Episode 8. Its race was told in rows and bytes across each wall; a step reuses the deal of the step before it on the same key.

### The data

The cast: 103 simulated patients in five clinics (Alder, Birch, Cedar, Dune, Elm), written as four Parquet files that Spark reads as four piles of 28, 25, 25 and 25 rows; patients are numbered in clinic order. `clinics` is a five-row Parquet table (one file): clinic, region (simulated: North, North, East, South, West), and start and end, the clinic's range of patient numbers. The animation shows a fixed cluster of one driver and four executors with two cores each; the numbers come from one machine in local mode. The race and the backfire use the cast ten thousand times over (1,030,000 rows, Parquet, one file per task that wrote it).

### Deliberate choices (not errors)

- The blueprint joins a provider table; the cast's key is `clinic`, so the episode joins a clinics table.
- No times: the sandbox has one CPU and the blueprint's crowd does not exist yet, so the cast ten thousand times over stands in, and the race is told in rows, which are exact.
- The sort-merge join uses .hint("merge"), as Episode 7's join card did: with default settings Spark copies a five-row table.
- Spark's "data size" metric means the rows' bytes for a shuffle, but the hash table's memory for a broadcast (HashedRelation.estimatedSize). The two are never compared. The five-row copy's hash table measures 2,098,176 bytes (allocated memory, not rows), so the episode quotes no byte figure for the small copy; it quotes the big copies' hash tables (120 MiB and 40 MiB) as memory.
- "From the driver or from a machine that already has one" follows TorrentBroadcast's documented behaviour; local mode runs one JVM, so the peer fetches are not measured.
- The rule of thumb is the blueprint's formula, said in rows moved; its "four machines" are the four benches drawn on screen.
- The backfire lowers spark.driver.maxResultSize to 1 MB, shown on screen, so the failure happens at this size. The task count and size in the error message vary from run to run, so the screen shows the message's fixed part.
- At scale, each plan runs through its own QueryExecution (toRdd().count()), so its SQL metrics can be read back without collecting a million rows to the driver.
- The blueprint's adaptive switch to a broadcast at run time is left to Episode 12, which owns it.
- Plain words on purpose: a pile is a partition, a wall is the boundary between stages (a shuffle Exchange), to deal is to shuffle by key, to copy is to broadcast, the cast is the example data. In the On screen notes, a chip is one record, a card is one clinic row, a tray is a pile as drawn, a bench is an executor, the driver desk is the driver, the shelf is storage.
- Sizes are in MiB, as the Spark UI shows them (spoken as megabytes); the threshold, 10485760 bytes, is 10 MiB.
- The result-limit card says the setting is made when the session or cluster starts: spark.conf.set refuses it (CANNOT_MODIFY_CONFIG), classic and over Spark Connect.
- Measured for draft 2: broadcast(clinics) is honoured in inner, left, semi and anti joins and ignored in right and full outer joins; a right outer join copies its left side; a full outer range join copies when asked, as a nested loop; with nothing small enough to copy, an inner range join is a CartesianProduct; a select shrinks an estimate and a filter does not.
- Databricks differences are not captioned (the owner's rule, with one exception in Episode 7), so the first review's Photon note on the sort-merge join is left out.

## Code on screen

These lines run verbatim in the numbers file, in this order.

```python
from pyspark.sql.functions import broadcast
merged = df.join(clinics.hint("merge"), "clinic")
copied = df.join(broadcast(clinics), "clinic")
auto = df.join(clinics, "clinic")
auto.explain()
[q.collect() for q in (merged, copied, auto)]
```

## Measured facts

### auto.explain(), as printed (the code panel's line 5)

```text
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Project [clinic#9, patient#8, x#10, y#11, region#13, start#14, end#15]
   +- BroadcastHashJoin [clinic#9], [clinic#12], Inner, BuildRight, false, false
      :- Filter isnotnull(clinic#9)
      :  +- FileScan parquet [patient#8,clinic#9,x#10,y#11] Batched: true, DataFilters: [isnotnull(clinic#9)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/sv_e08/cast], PartitionFilters: [], PushedFilters: [IsNotNull(clinic)], ReadSchema: struct<patient:int,clinic:string,x:int,y:int>
      +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=243]
         +- Filter isnotnull(clinic#12)
            +- FileScan parquet [clinic#12,region#13,start#14,end#15] Batched: true, DataFilters: [isnotnull(clinic#12)], Format: Parquet, Location: InMemoryFileIndex(1 paths)[file:/tmp/sv_e08/clinics], PartitionFilters: [], PushedFilters: [IsNotNull(clinic)], ReadSchema: struct<clinic:string,region:string,start:int,end:int>
```

### Everything else the numbers file recorded

Ids, counts and orders are exact; fields in milliseconds come from a one-CPU machine and matter only as order.

```json
{
 "series": "Spark, Visually",
 "part": "II · Why jobs are slow",
 "episode": 8,
 "title": "Send the Small Table",
 "engine": {"spark": "4.3.0", "master": "local[8]", "cpus": 1, "settings": {"spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "200", "spark.sql.autoBroadcastJoinThreshold": "10485760b", "spark.driver.maxResultSize": "1g"}, "note": "local mode: exact plans, walls, copies, jobs and rows; no durations"},
 "cast": {"patients": 103, "files": 4, "seed": 2026},
 "clinics": [
  {"clinic": "Alder", "region": "North", "start": 1, "end": 30},
  {"clinic": "Birch", "region": "North", "start": 31, "end": 60},
  {"clinic": "Cedar", "region": "East", "start": 61, "end": 80},
  {"clinic": "Dune", "region": "South", "start": 81, "end": 92},
  {"clinic": "Elm", "region": "West", "start": 93, "end": 103}
 ],
 "trays": {"0": {"Alder": 9, "Birch": 6, "Cedar": 10, "Dune": 2, "Elm": 1}, "1": {"Alder": 5, "Birch": 12, "Cedar": 2, "Dune": 3, "Elm": 3}, "2": {"Alder": 8, "Birch": 8, "Cedar": 3, "Dune": 3, "Elm": 3}, "3": {"Alder": 8, "Birch": 4, "Cedar": 5, "Dune": 4, "Elm": 4}},
 "plans_before_run": {"merged": {"join": ["SortMergeJoin"], "walls": ["hashpartitioning(clinic#9, 200)", "hashpartitioning(clinic#12, 200)"], "copies": 0, "sorts": 2, "build": []}, "copied": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "auto": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}},
 "jobs": {"merged": 3, "copied": 2, "auto": 2},
 "copy_stages": [[1, 5], [4, 103]],
 "cast_moved": {"merged": {"join": ["SortMergeJoin"], "walls": [{"rows": 103, "data_size": 4944, "bytes_written": 2568}, {"rows": 5, "data_size": 280, "bytes_written": 450}], "copies": [], "rows_out": 103}, "copied": {"join": ["BroadcastHashJoin"], "walls": [], "copies": [{"rows": 5, "hash_table_bytes": 2098176}], "rows_out": 103}, "auto": {"join": ["BroadcastHashJoin"], "walls": [], "copies": [{"rows": 5, "hash_table_bytes": 2098176}], "rows_out": 103}},
 "estimates": {"clinics": 1285, "cast": 5628, "big": 4279550, "scores": 1945250, "big, filtered": 4279550},
 "files_on_disk": {"clinics": 1285, "cast": 5628, "big": 4279550},
 "threshold": 10485760,
 "full_outer": {"code": "df.join(broadcast(clinics), \"clinic\", \"full\")", "join": ["SortMergeJoin"], "walls": ["hashpartitioning(clinic#9, 200)", "hashpartitioning(clinic#12, 200)"], "copies": 0, "sorts": 2, "build": []},
 "size_rule_off": {"merged": ["SortMergeJoin"], "copied": ["BroadcastHashJoin"], "auto": ["SortMergeJoin"]},
 "copy_sides": {"inner": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "left": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "left_semi": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "left_anti": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "right": {"join": ["SortMergeJoin"], "walls": ["hashpartitioning(clinic#9, 200)", "hashpartitioning(clinic#12, 200)"], "copies": 0, "sorts": 2, "build": []}, "full": {"join": ["SortMergeJoin"], "walls": ["hashpartitioning(clinic#9, 200)", "hashpartitioning(clinic#12, 200)"], "copies": 0, "sorts": 2, "build": []}, "right, left side copied": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Left"]}},
 "range_size_rule_off": {"inner": {"join": ["CartesianProduct"], "walls": [], "copies": 0, "sorts": 0, "build": []}, "full, copy asked": {"join": ["BroadcastNestedLoopJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}},
 "result_limit_set_at_run_time": "CANNOT_MODIFY_CONFIG",
 "scale": 10000,
 "big_moved": {"merged": {"join": ["SortMergeJoin"], "walls": [{"rows": 1030000, "data_size": 49440000, "bytes_written": 5436516}, {"rows": 5, "data_size": 280, "bytes_written": 450}], "copies": [], "rows_out": 1030000}, "copied": {"join": ["BroadcastHashJoin"], "walls": [], "copies": [{"rows": 5, "hash_table_bytes": 2098176}], "rows_out": 1030000}},
 "backfire": {"code": "clinics.join(broadcast(big), \"clinic\")", "plan": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "moved": {"join": ["BroadcastHashJoin"], "walls": [], "copies": [{"rows": 1030000, "hash_table_bytes": 125829120}], "rows_out": 1030000}, "limited": {"limit": "1m", "error": "Total size of serialized results of 2 tasks (1566.8 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)"}},
 "scores": {"code": ["scores = big.select(\"patient\", (F.col(\"x\") + F.col(\"y\")).alias(\"score\"))", "big.join(scores, \"patient\")"], "plan": {"join": ["BroadcastHashJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"]}, "moved": {"join": ["BroadcastHashJoin"], "walls": [], "copies": [{"rows": 1030000, "hash_table_bytes": 41794432}], "rows_out": 1030000}},
 "shuffle_hash": {"code": "df.join(clinics.hint(\"shuffle_hash\"), \"clinic\")", "join": ["ShuffledHashJoin"], "walls": ["hashpartitioning(clinic#9, 200)", "hashpartitioning(clinic#12, 200)"], "copies": 0, "sorts": 0, "build": ["Right"]},
 "range": {"code": "df.join(clinics, df.patient.between(clinics.start, clinics.end))", "join": ["BroadcastNestedLoopJoin"], "walls": [], "copies": 1, "sorts": 0, "build": ["Right"], "pairs": 515},
 "connect": {"merged": {"join": ["SortMergeJoin"], "walls": 2, "copies": 0}, "copied": {"join": ["BroadcastHashJoin"], "walls": 0, "copies": 1}, "auto": {"join": ["BroadcastHashJoin"], "walls": 0, "copies": 1}, "rows": [103, 103, 103], "result_limit_set": "CANNOT_MODIFY_CONFIG"},
 "checks": [
  {"name": "pinned engine: Apache Spark 4.3.0", "ok": true, "detail": "4.3.0"},
  {"name": "all three joins give every patient their clinic's region", "ok": true, "detail": "103 rows"},
  {"name": "merged: a sort-merge join, with a wall on each side and both sides sorted", "ok": true, "detail": "{'join': ['SortMergeJoin'], 'walls': ['hashpartitioning(clinic#9, 200)', 'hashpartitioning(clinic#12, 200)'], 'copies': 0, 'sorts': 2, 'build': []}"},
  {"name": "copied: a broadcast hash join that copies clinics (the right side); no wall", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': 1, 'sorts': 0, 'build': ['Right']}"},
  {"name": "auto: Spark chooses the broadcast hash join on its own", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': 1, 'sorts': 0, 'build': ['Right']}"},
  {"name": "auto.explain() prints the broadcast hash join and its BroadcastExchange", "ok": true, "detail": ""},
  {"name": "merged, run: the cast's 103 rows cross one wall and the clinics' 5 rows the other", "ok": true, "detail": "{'join': ['SortMergeJoin'], 'walls': [{'rows': 103, 'data_size': 4944, 'bytes_written': 2568}, {'rows': 5, 'data_size': 280, 'bytes_written': 450}], 'copies': [], 'rows_out': 103}"},
  {"name": "copied, run: no row crosses a wall; the 5 clinic rows are collected and copied", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': [{'rows': 5, 'hash_table_bytes': 2098176}], 'rows_out': 103}"},
  {"name": "copied runs two jobs: one reads the 5 clinic rows for the copy, the other reads the cast's 103 rows", "ok": true, "detail": "{'merged': 3, 'copied': 2, 'auto': 2}, [(1, 5), (4, 103)]"},
  {"name": "Spark's size estimate for clinics is its file's size, far under the broadcast threshold", "ok": true, "detail": "1285 bytes, threshold 10485760"},
  {"name": "a hint overrides Spark's own choice: with the size rule off, auto deals both sides, copied still copies", "ok": true, "detail": "{'merged': ['SortMergeJoin'], 'copied': ['BroadcastHashJoin'], 'auto': ['SortMergeJoin']}"},
  {"name": "a copy may be only the side whose unmatched rows the join doesn't keep: broadcast(clinics) is honoured in inner, left, semi and anti joins, ignored in right and full outer joins; a right outer join copies its left side", "ok": true, "detail": "{'inner': (['BroadcastHashJoin'], ['Right']), 'left': (['BroadcastHashJoin'], ['Right']), 'left_semi': (['BroadcastHashJoin'], ['Right']), 'left_anti': (['BroadcastHashJoin'], ['Right']), 'right': (['SortMergeJoin'], []), 'full': (['SortMergeJoin'], []), 'right, left side copied': (['BroadcastHashJoin'], ['Left'])}"},
  {"name": "with nothing small enough to copy, a range join compares every pair with no copy; a full outer range join copies when asked, as a nested loop", "ok": true, "detail": "{'inner': {'join': ['CartesianProduct'], 'walls': [], 'copies': 0, 'sorts': 0, 'build': []}, 'full, copy asked': {'join': ['BroadcastNestedLoopJoin'], 'walls': [], 'copies': 1, 'sorts': 0, 'build': ['Right']}}"},
  {"name": "spark.driver.maxResultSize can't be changed in a running session, classic or over Spark Connect", "ok": true, "detail": "classic CANNOT_MODIFY_CONFIG, connect CANNOT_MODIFY_CONFIG"},
  {"name": "an estimate starts from the size on disk: a select shrinks it, a filter does not", "ok": true, "detail": "big 4279550, scores 1945250, filtered 4279550"},
  {"name": "a full outer join copies nothing, even when asked: both sides are dealt", "ok": true, "detail": "{'join': ['SortMergeJoin'], 'walls': ['hashpartitioning(clinic#9, 200)', 'hashpartitioning(clinic#12, 200)'], 'copies': 0, 'sorts': 2, 'build': []}"},
  {"name": "at scale, merged deals all 1,030,000 rows across its wall, plus the 5 clinic rows", "ok": true, "detail": "{'join': ['SortMergeJoin'], 'walls': [{'rows': 1030000, 'data_size': 49440000, 'bytes_written': 5436516}, {'rows': 5, 'data_size': 280, 'bytes_written': 450}], 'copies': [], 'rows_out': 1030000}"},
  {"name": "at scale, copied moves no row across a wall and copies the same 5 clinic rows", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': [{'rows': 5, 'hash_table_bytes': 2098176}], 'rows_out': 1030000}"},
  {"name": "backfire: broadcast() copies the big side, all 1,030,000 rows", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': [{'rows': 1030000, 'hash_table_bytes': 125829120}], 'rows_out': 1030000}"},
  {"name": "its hash table is far bigger in memory than Spark's estimate, which is the size on disk and under the threshold", "ok": true, "detail": "hash table 125829120, estimate 4279550"},
  {"name": "with spark.driver.maxResultSize at 1 MB, the copy fails as the driver collects it", "ok": true, "detail": "{'limit': '1m', 'error': 'Total size of serialized results of 2 tasks (1566.8 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)'}"},
  {"name": "on its own, Spark copies a million-row side whose estimate is under the threshold", "ok": true, "detail": "{'join': ['BroadcastHashJoin'], 'walls': [], 'copies': [{'rows': 1030000, 'hash_table_bytes': 41794432}], 'rows_out': 1030000}, estimate 1945250"},
  {"name": "shuffled hash join: both sides dealt, then hashed, not sorted", "ok": true, "detail": "{'join': ['ShuffledHashJoin'], 'walls': ['hashpartitioning(clinic#9, 200)', 'hashpartitioning(clinic#12, 200)'], 'copies': 0, 'sorts': 0, 'build': ['Right']}"},
  {"name": "a range condition: a broadcast nested loop join, comparing every pair; same answer as the equal keys", "ok": true, "detail": "{'join': ['BroadcastNestedLoopJoin'], 'walls': [], 'copies': 1, 'sorts': 0, 'build': ['Right']}"},
  {"name": "over Spark Connect the three plans and their answers are the same", "ok": true, "detail": "{'merged': {'join': ['SortMergeJoin'], 'walls': 2, 'copies': 0}, 'copied': {'join': ['BroadcastHashJoin'], 'walls': 0, 'copies': 1}, 'auto': {'join': ['BroadcastHashJoin'], 'walls': 0, 'copies': 1}, 'rows': [103, 103, 103], 'result_limit_set': 'CANNOT_MODIFY_CONFIG'}"}
 ]
}
```

## The script

Each clip is one stretch of voiceover. "On screen" describes the animation; "Narration" is spoken.

### S01 · Cold open

- **s1_1**. On screen: The home shot: the cast's 103 chips in four trays on the benches. On the shelf beside the four files, a fifth: clinics, five cards, one per clinic, each with its region. Each chip needs its clinic's region.
  Narration: “Every patient needs one more column: their clinic's region. The patients fill four machines. The regions sit in a small table of five rows. How should the two tables meet?”
- **s1_2**. On screen: Two ways, side by side: both tables dealt across a wall, or the five cards copied to every bench.
  Narration: “Spark can deal both tables out by clinic, so that matching rows meet. Or it can copy the small table to every machine, and move no patients at all.”

### S02 · Title

- **s2_1**. On screen: Series wordmark, Spark, Visually; Part II, Why jobs are slow; the episode title.
  Narration: “Welcome to Spark, Visually. Part Two: why jobs are slow. Today: send the small table.”

### S03 · Deal both sides

- **s3_1**. On screen: Line 2 types: merged = df.join(clinics.hint("merge"), "clinic"). Chips and cards drop into bins by clinic; a wall rises on each side; 103 chips cross one, the five cards the other.
  Narration: “First, deal both sides, as this hint asks. It's the join from Episode 7's gallery. Every patient row and every clinic row is dealt by clinic across a wall: 103 rows cross one wall, and 5 the other.”
- **s3_2**. On screen: After the walls: a task holds a clinic's patients and its card, both sorted by clinic, and the two lists zip together. The plan's nodes: an Exchange and a Sort on each side, then SortMergeJoin.
  Narration: “After the walls, each clinic's patients and its row sit in the same task. Spark sorts both sides by clinic, then walks the two lists together, like a zipper. That's a sort-merge join.”

### S04 · Copy the small side

- **s4_1**. On screen: Line 3 types: copied = df.join(broadcast(clinics), "clinic"). A small job reads the five cards up to the driver desk, which builds a hash table. Each bench fetches a copy when its first task needs it: from the driver, or from a bench that already has one.
  Narration: “Now copy the small side. The broadcast function asks Spark to send clinics to every machine. A separate job reads its five rows up to the driver, which builds a small lookup table: a hash table. Each machine fetches a copy when its first task needs it, from the driver or from a machine that already has one.”
- **s4_2**. On screen: The chips stay put; each looks up its region in its bench's copy. The wall counter stays at 0, and no patient row moves. The plan: BroadcastExchange, then BroadcastHashJoin.
  Narration: “Then each patient row looks up its region where it lies. There's no wall, and not one patient row moves. That's a broadcast hash join.”

### S05 · Who decides

- **s5_1**. On screen: Line 4 types: auto = df.join(clinics, "clinic"), with no hint. Line 5, auto.explain(): BroadcastHashJoin and BroadcastExchange light. Beside the plan: Spark's estimate for clinics, 1,285 bytes, its file's size, against spark.sql.autoBroadcastJoinThreshold, 10485760 bytes (10 MiB).
  Narration: “With no hint, Spark decides. It estimates each side's size, here from its files: clinics takes 1,285 bytes on disk. That's under the threshold, 10 megabytes by default, so Spark copies it on its own. The plan says so: a broadcast hash join.”
- **s5_2**. On screen: Two hint cards: broadcast() asks for the copy; .hint("merge") asks for the deal. A third card, a full outer join with broadcast asked: SortMergeJoin, a wall on each side. Beneath it, which side a copy may be: inner, left, semi and anti joins, the right side; a right outer join, the left; a full outer join with equal keys, neither.
  Narration: “A hint overrides the estimate: broadcast asks to copy, merge asks to deal. But a full outer join keeps unmatched rows from both sides, and no single copy can tell which rows matched on another machine. So with equal keys it deals both, even when asked to copy.”

### S06 · The race

- **s6_1**. On screen: Lines 2 and 3 again, on the cast ten thousand times over: 1,030,000 chips against the same five cards. Deal: 1,030,000 rows cross one wall, 5 the other. Copy: the five rows to each bench, and the 1,030,000 stay put.
  Narration: “Now the cast ten thousand times over: just over a million patient rows, against the same five clinic rows. Dealing both sides moves every patient row across a wall: 1,030,000 of them, plus the five. Copying moves the five rows to each machine, and the million stay where they are.”
- **s6_2**. On screen: The rule of thumb, in rows moved: copy, machines times the small side; deal, both sides. On the four benches drawn here: 4 × 5 = 20 rows, against 1,030,005.
  Narration: “So copying pays when the small side, times the number of machines, is still far smaller than both sides together. On the four machines drawn here, that's twenty rows against more than a million.”

### S07 · Too big to copy

- **s7_1**. On screen: A card: clinics.join(broadcast(big), "clinic"), the big side copied. Spark's estimate: 4.1 MiB, its size on disk. The copy: 1,030,000 rows, a hash table of 120 MiB in memory, on the driver desk and on every bench; every gauge fills.
  Narration: “Copying backfires when the copy is big. Here broadcast forces a copy of all 1,030,000 patient rows. On disk they take 4.1 megabytes. As a hash table in memory, 120. The driver collects them first, then every machine holds the whole copy.”
- **s7_2**. On screen: A setting card: spark.driver.maxResultSize = 1m, set when the session or cluster starts, in the Spark config, not with spark.conf.set. The same copy fails at the driver desk: "Total size of serialized results … is bigger than spark.driver.maxResultSize (1024.0 KiB)". Then a card: big.join(scores, "patient"). With no hint, Spark copies scores, 1,030,000 rows: estimate 1.9 MiB, hash table 40 MiB.
  Narration: “With the driver's limit on collected results lowered to one megabyte, the same copy fails, at the driver. And Spark can make a copy this big on its own, because its estimate starts from the size on disk, and a select shrinks it. Join the big table to a table of scores, and the scores, a million rows, looked small enough to copy: every machine got 40 megabytes.”

### S08 · Two more joins

- **s8_1**. On screen: A card: df.join(clinics.hint("shuffle_hash"), "clinic"). A wall on each side; in each task, a hash table of the clinic rows instead of two sorted lists. The plan: ShuffledHashJoin, no Sort.
  Narration: “Two more joins, briefly. A shuffled hash join deals both sides too, then builds a hash table in each task instead of sorting.”
- **s8_2**. On screen: A card: df.join(clinics, df.patient.between(clinics.start, clinics.end)), each clinic's patients by their range of numbers. No key to deal or hash on: BroadcastNestedLoopJoin, every patient against every clinic, 103 × 5 = 515 pairs, and the same 103 rows as the equal keys give.
  Narration: “And when the condition isn't an equal key, a range of patient numbers, say, there's nothing to deal or hash on. Spark copies the smaller side, if it can, and checks every pair: 515 here. At a million rows, over five million.”

### S09 · Recap

- **s9_1**. On screen: Three recap cards: deal both sides, a wall each, every row moves; copy the small side, no wall, a copy on each machine; Spark picks by estimated size, and a hint asks, within what the join allows.
  Narration: “Let's gather it up. To join, Spark can deal both sides by key, or copy the small side to every machine and move nothing else. It copies on its own when a side's estimate is under the threshold, and a hint can ask for either way, within what the join allows. Just make sure the copy really is small.”
- **s9_2**. On screen: One clinic's tray towering over the others; the next episode's title: The one slow task.
  Narration: “But what if one key holds far more rows than all the rest? Next time: the one slow task.”
- **s9_3**. On screen: Series end card with the next episode title.
  Narration: “This has been Spark, Visually. Thanks for watching the cluster with us.”

## Open questions

1. s5_2: "So with equal keys it deals both, even when asked to copy." with the card of which side a copy may be. Accurate as worded?
2. s7_2: "its estimate starts from the size on disk, and a select shrinks it." Accurate as worded?
3. s4_1: "Each machine fetches a copy when its first task needs it, from the driver or from a machine that already has one." Accurate as worded?
