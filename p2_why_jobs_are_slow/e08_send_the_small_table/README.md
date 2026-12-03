# Spark, Visually · Part II · Episode 8: Send the Small Table

Module M8 of the series blueprint: how two tables meet. Deal both sides by key (a sort-merge join), or copy the small
side to every machine (a broadcast hash join); who chooses, and when a copy backfires.

**Status: script draft 2, revised after the second-model review (`review/e08_review_report.md`); for the owner's review. Not voiced.**

| File | What it is |
| --- | --- |
| `e08_numbers.py` | Runs the code panel and every card verbatim on Apache Spark 4.3.0. Reads each join's plan before and after it runs, the rows crossing each wall and the rows copied (Spark's own SQL metrics), the jobs each version runs, Spark's size estimates against the broadcast threshold, the race on the cast ten thousand times over, the backfire (a copy's hash table in memory, and a run with the driver's result limit lowered), the shuffled hash join, a range condition's nested loop, and the code panel over Spark Connect. Writes `e08_numbers.json`. |
| `narration/build_script.py` | Builds `narration/narration.json` (9 scenes, 18 clips) and `review/e08_script_for_review.md`, tracing every spoken number. |
| `review/` | The script for review, the review brief, the review prompt built from them, and the review report. |
