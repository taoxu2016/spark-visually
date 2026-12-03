# Episode 8 · second-model review of script draft 1

Pasted by the owner on 28 November 2026. The reviewer worked from `e08_accuracy_review_prompt.md` (draft 1). Draft 2
takes findings 1, 2, 4, 5 and 6 and both precisions in open question 1, each verified on Spark 4.3.0 first. Finding 3, a
Photon caption, is left out under the owner's rule that Databricks differences are not captioned; see the pull request.

---

I'll fetch the Episode 8 review prompt.

I ran Episode 8's three joins and every card on PySpark 4.3.0 (local[8], adaptive execution on). I added tests on size estimates, which join type may copy which side, memory, and settings. Your plans and rows reproduce. Merged is 3 jobs with 2 walls and 2 sorts, and copied and auto are 2 jobs each. The broadcast of 5 rows shows 2.0 MiB. With a 4.2 MB file like yours, the backfire's hash table is 125,829,120 bytes, exactly your figure. The problems are rules stated wider than they hold, plus one setting that can't be set the way its card suggests. I did not run Databricks.

## A. Findings

**1. Misleading · s5_2 and s9_1**
s5_2 on-screen: “broadcast() forces the copy; .hint("merge") forces the deal.” s9_1: “…and a hint can force either way.”
- **Problem.** The recap contradicts the episode's own full outer example, and the join type decides what a hint can do. A copy is allowed only for the side whose unmatched rows aren't kept. I tested with the size rule off:
  - `broadcast(clinics)` in an inner, left, semi or anti join gives a broadcast hash join.
  - In a **right** outer join it is silently ignored: sort-merge.
  - In a full outer join with equal keys it is also ignored: sort-merge.
  - A full outer join with a **range** condition does copy, as a nested-loop join (`BroadcastNestedLoopJoin`).
  - Databricks' own KB says the same: a full outer join doesn't support broadcast joins, and a right outer join can broadcast only its left side while a left outer join can broadcast only its right side.
- **Suggest.**
  - **s5_2.** “A hint overrides the estimate: broadcast asks to copy, merge asks to deal.” And: “So with equal keys it deals both, even when asked to copy.”
  - **s9_1.** “…and a hint can ask for either, within what the join allows.”
  - **On screen.** The two hint cards say “asks”, not “forces”.
- **Evidence.** `joins.scala` (`canBuildBroadcastLeft` allows inner and right outer; `canBuildBroadcastRight` allows inner, left outer, semi and anti); `SparkStrategies` (a full outer join without equal keys picks a nested loop); my runs. High.

**2. Imprecise (code on screen) · s7_2**
“A setting card: spark.driver.maxResultSize = 1m.”
- **Problem.** `spark.conf.set("spark.driver.maxResultSize", "1m")` is refused (`CANNOT_MODIFY_CONFIG`) in classic and over Spark Connect, and the copy then runs to the end. The series' other setting cards are `spark.conf.set(...)` lines, so a viewer will copy this one. It works only when the session or cluster starts. With it set that way, my run failed with “Total size of serialized results of 1 tasks (12.3 MiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)”.
- **Suggest.** Label the card “set when the session or cluster starts, in the Spark config, not with spark.conf.set”. The narration already says “lowered”.
- **Evidence.** `RuntimeConfig.requireNonStaticConf`, which rejects Spark core config entries; my three runs. High.

**3. Imprecise (Databricks) · s3_2**
“…That's a sort-merge join.” (On screen: Exchange, Sort, SortMergeJoin.)
- **Problem.** Databricks says Photon replaces sort-merge joins with hash joins. On Photon compute, `merged` will probably show a hash join and no Sort nodes. It still has 2 walls.
- **Suggest.** A caption: “On Databricks Photon compute, this join can run as a hash join instead; the two walls are the same.” Copy the real plan lines from your cluster first (D1).
- **Evidence.** The Databricks documentation above. Moderate; not run.

**4. Imprecise · s7_2 (Open Question 4)**
“…because its estimate comes from the size on disk.”
- **Problem.** True as a start, but the estimate is of the plan being copied. On my 4.18 MB `big`, the estimate equalled the file size exactly. `scores`, a select keeping 2 of 4 columns, was 40% of it, and a filter didn't shrink it at all. A factor multiplies it: `spark.sql.sources.fileCompressionFactor`, default 1.0, took the estimate from 1.67 to 5.0 to 10.0 MB at 1, 3 and 6. This is a known risk: on-disk size often understates the real size of encoded, compressed Parquet or ORC, which can cause out-of-memory errors when loading into a hash table, and Spark compares the projected plan's estimate with the threshold, not the relation's size, so a narrow select can make a huge table look small.
- **Suggest.** “…because its estimate starts from the size on disk, and a select shrinks it.”
- **Evidence.** `HadoopFsRelation.sizeInBytes` (file size × the factor); my runs. High.

**5. Imprecise · s7_1 and s7_2 (units)**
“…4.3 megabytes. As a hash table in memory, 126.” and “…every machine got 42 megabytes.”
- **Problem.** The figures are decimal megabytes. Spark's UI uses binary units, so a viewer who opens the SQL tab sees 120.0 MiB (not 126), about 4.1 MiB (not 4.3) and 39.9 MiB (not 42). The threshold “10 MB” is 10 MiB.
- **Suggest.** Quote the UI's numbers (“about 120”), or caption “MB; the UI shows MiB”.
- **Evidence.** The byte counts in your facts. High; low severity.

**6. Imprecise · s8_2**
“Spark copies the small side and checks every pair.”
- **Problem.** True when one side is small. With nothing small enough to copy (threshold off), an inner range join became a `CartesianProduct` with no copy. A left outer range join still used a nested loop with a `BroadcastExchange`, however big the side.
- **Suggest.** “Spark copies the smaller side, if it can, and checks every pair.”
- **Evidence.** My runs; `SparkStrategies` (nested-loop fallback). High; low severity.

## B. Open questions

1. **s4_1.** Accurate. `TorrentBroadcast` splits the value into `spark.broadcast.blockSize` pieces, keeps them on the driver and fetches them lazily in random order, from the driver or from any peer that holds a piece. After fetching, a machine stores the piece so others can fetch from it. Two precisions: it's pulled when a task first needs it, not pushed, and by executors that run tasks of the join.
2. **s5_2.** The reason is right for hash-joinable joins (finding 1): the copied side's unmatched rows can't be decided on one machine. It isn't a rule about full outer joins in general.
3. **s7_1.** Fair as the table's memory. `BroadcastExchange`'s data size is `HashedRelation.estimatedSize`, the allocated pages (hence 2 MiB for 5 rows). What travels is much smaller: the serialized, compressed pieces, about 22.5 MB here (the block manager's growth in my run). Each machine holds the table plus those pieces, and the driver more (rows, table and pieces).
4. **s7_2.** See finding 4. For Delta I couldn't verify the starting figure. Databricks' KB says stale statistics can make Spark overestimate and recommends `ANALYZE TABLE … COMPUTE STATISTICS`. Its AQE can switch a sort-merge join to a broadcast at run time, from measured sizes, under `spark.databricks.adaptive.autoBroadcastJoinThreshold`, 30 MB by default.

## C. Verified

- **Plans.** Merged is a sort-merge join with a wall and a sort on each side. Copied and auto are broadcast hash joins that build the right side, with no wall. The copy runs as its own 1-task job that reads the 5 clinic rows.
- **Rows.** 103 and 5 across the walls on the cast, and 1,030,000 and 5 at scale. The copy moves 5 rows.
- **Hint versus estimate.** With the size rule off, a hint still copies and auto deals.
- **Size estimates.** The estimates equal the file sizes.
- **Shuffled hash join.** Two walls, no sort, build side right.
- **Range join.** A nested loop with a copy, over 103 × 5 = 515 pairs.
- **Defaults.** `spark.sql.broadcastTimeout` is 300 s, `spark.sql.maxBroadcastTableSize` is 8 GiB (new in 4.1.0), and `spark.driver.maxResultSize` is 1g. At the defaults, the backfire copy would go through and just cost memory; your lowered limit is what makes it fail.
- **The five recurring problems.** (a) Found: the setting card (finding 2) and Photon (finding 3). (b) None: shuffle bytes and hash-table memory are never compared. (c) No counts quoted. (d) Found: findings 1, 4 and 6. (e) Found: finding 2, the same refusal over Connect; otherwise nothing differs.

## D. Unverified

1. **Databricks.** I haven't run these: Photon's join strategy, the Delta size estimate, and the default `spark.driver.maxResultSize`.
```python
merged.explain()    # Photon: hash join? Sort nodes? copy the lines into the caption
spark.conf.get("spark.databricks.adaptive.autoBroadcastJoinThreshold", "unset")
spark.sql("DESCRIBE DETAIL my_delta_table").select("sizeInBytes").show()   # the size a Delta table starts from
```
