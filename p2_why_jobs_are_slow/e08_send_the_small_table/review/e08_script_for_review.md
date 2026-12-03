# Episode 8: Send the Small Table · script for review

Draft 2, revised after the second-model review (see review/e08_review_report.md): for the owner's review. Not voiced.

9 scenes, 18 clips, 668 words. Every number comes from `e08_numbers.json`.

## S01 · Cold open

| Clip | On screen | Narration |
| --- | --- | --- |
| s1_1 | The home shot: the cast's 103 chips in four trays on the benches. On the shelf beside the four files, a fifth: clinics, five cards, one per clinic, each with its region. Each chip needs its clinic's region. | Every patient needs one more column: their clinic's region. The patients fill four machines. The regions sit in a small table of five rows. How should the two tables meet? |
| s1_2 | Two ways, side by side: both tables dealt across a wall, or the five cards copied to every bench. | Spark can deal both tables out by clinic, so that matching rows meet. Or it can copy the small table to every machine, and move no patients at all. |

## S02 · Title

| Clip | On screen | Narration |
| --- | --- | --- |
| s2_1 | Series wordmark, Spark, Visually; Part II, Why jobs are slow; the episode title. | Welcome to Spark, Visually. Part Two: why jobs are slow. Today: send the small table. |

## S03 · Deal both sides

| Clip | On screen | Narration |
| --- | --- | --- |
| s3_1 | Line 2 types: merged = df.join(clinics.hint("merge"), "clinic"). Chips and cards drop into bins by clinic; a wall rises on each side; 103 chips cross one, the five cards the other. | First, deal both sides, as this hint asks. It's the join from Episode 7's gallery. Every patient row and every clinic row is dealt by clinic across a wall: 103 rows cross one wall, and 5 the other. |
| s3_2 | After the walls: a task holds a clinic's patients and its card, both sorted by clinic, and the two lists zip together. The plan's nodes: an Exchange and a Sort on each side, then SortMergeJoin. | After the walls, each clinic's patients and its row sit in the same task. Spark sorts both sides by clinic, then walks the two lists together, like a zipper. That's a sort-merge join. |

## S04 · Copy the small side

| Clip | On screen | Narration |
| --- | --- | --- |
| s4_1 | Line 3 types: copied = df.join(broadcast(clinics), "clinic"). A small job reads the five cards up to the driver desk, which builds a hash table. Each bench fetches a copy when its first task needs it: from the driver, or from a bench that already has one. | Now copy the small side. The broadcast function asks Spark to send clinics to every machine. A separate job reads its five rows up to the driver, which builds a small lookup table: a hash table. Each machine fetches a copy when its first task needs it, from the driver or from a machine that already has one. |
| s4_2 | The chips stay put; each looks up its region in its bench's copy. The wall counter stays at 0, and no patient row moves. The plan: BroadcastExchange, then BroadcastHashJoin. | Then each patient row looks up its region where it lies. There's no wall, and not one patient row moves. That's a broadcast hash join. |

## S05 · Who decides

| Clip | On screen | Narration |
| --- | --- | --- |
| s5_1 | Line 4 types: auto = df.join(clinics, "clinic"), with no hint. Line 5, auto.explain(): BroadcastHashJoin and BroadcastExchange light. Beside the plan: Spark's estimate for clinics, 1,285 bytes, its file's size, against spark.sql.autoBroadcastJoinThreshold, 10485760 bytes (10 MiB). | With no hint, Spark decides. It estimates each side's size, here from its files: clinics takes 1,285 bytes on disk. That's under the threshold, 10 megabytes by default, so Spark copies it on its own. The plan says so: a broadcast hash join. |
| s5_2 | Two hint cards: broadcast() asks for the copy; .hint("merge") asks for the deal. A third card, a full outer join with broadcast asked: SortMergeJoin, a wall on each side. Beneath it, which side a copy may be: inner, left, semi and anti joins, the right side; a right outer join, the left; a full outer join with equal keys, neither. | A hint overrides the estimate: broadcast asks to copy, merge asks to deal. But a full outer join keeps unmatched rows from both sides, and no single copy can tell which rows matched on another machine. So with equal keys it deals both, even when asked to copy. |

## S06 · The race

| Clip | On screen | Narration |
| --- | --- | --- |
| s6_1 | Lines 2 and 3 again, on the cast ten thousand times over: 1,030,000 chips against the same five cards. Deal: 1,030,000 rows cross one wall, 5 the other. Copy: the five rows to each bench, and the 1,030,000 stay put. | Now the cast ten thousand times over: just over a million patient rows, against the same five clinic rows. Dealing both sides moves every patient row across a wall: 1,030,000 of them, plus the five. Copying moves the five rows to each machine, and the million stay where they are. |
| s6_2 | The rule of thumb, in rows moved: copy, machines times the small side; deal, both sides. On the four benches drawn here: 4 × 5 = 20 rows, against 1,030,005. | So copying pays when the small side, times the number of machines, is still far smaller than both sides together. On the four machines drawn here, that's twenty rows against more than a million. |

## S07 · Too big to copy

| Clip | On screen | Narration |
| --- | --- | --- |
| s7_1 | A card: clinics.join(broadcast(big), "clinic"), the big side copied. Spark's estimate: 4.1 MiB, its size on disk. The copy: 1,030,000 rows, a hash table of 120 MiB in memory, on the driver desk and on every bench; every gauge fills. | Copying backfires when the copy is big. Here broadcast forces a copy of all 1,030,000 patient rows. On disk they take 4.1 megabytes. As a hash table in memory, 120. The driver collects them first, then every machine holds the whole copy. |
| s7_2 | A setting card: spark.driver.maxResultSize = 1m, set when the session or cluster starts, in the Spark config, not with spark.conf.set. The same copy fails at the driver desk: "Total size of serialized results … is bigger than spark.driver.maxResultSize (1024.0 KiB)". Then a card: big.join(scores, "patient"). With no hint, Spark copies scores, 1,030,000 rows: estimate 1.9 MiB, hash table 40 MiB. | With the driver's limit on collected results lowered to one megabyte, the same copy fails, at the driver. And Spark can make a copy this big on its own, because its estimate starts from the size on disk, and a select shrinks it. Join the big table to a table of scores, and the scores, a million rows, looked small enough to copy: every machine got 40 megabytes. |

## S08 · Two more joins

| Clip | On screen | Narration |
| --- | --- | --- |
| s8_1 | A card: df.join(clinics.hint("shuffle_hash"), "clinic"). A wall on each side; in each task, a hash table of the clinic rows instead of two sorted lists. The plan: ShuffledHashJoin, no Sort. | Two more joins, briefly. A shuffled hash join deals both sides too, then builds a hash table in each task instead of sorting. |
| s8_2 | A card: df.join(clinics, df.patient.between(clinics.start, clinics.end)), each clinic's patients by their range of numbers. No key to deal or hash on: BroadcastNestedLoopJoin, every patient against every clinic, 103 × 5 = 515 pairs, and the same 103 rows as the equal keys give. | And when the condition isn't an equal key, a range of patient numbers, say, there's nothing to deal or hash on. Spark copies the smaller side, if it can, and checks every pair: 515 here. At a million rows, over five million. |

## S09 · Recap

| Clip | On screen | Narration |
| --- | --- | --- |
| s9_1 | Three recap cards: deal both sides, a wall each, every row moves; copy the small side, no wall, a copy on each machine; Spark picks by estimated size, and a hint asks, within what the join allows. | Let's gather it up. To join, Spark can deal both sides by key, or copy the small side to every machine and move nothing else. It copies on its own when a side's estimate is under the threshold, and a hint can ask for either way, within what the join allows. Just make sure the copy really is small. |
| s9_2 | One clinic's tray towering over the others; the next episode's title: The one slow task. | But what if one key holds far more rows than all the rest? Next time: the one slow task. |
| s9_3 | Series end card with the next episode title. | This has been Spark, Visually. Thanks for watching the cluster with us. |
