# Spark, Visually · Part II · Episode 7: Counting Walls

Module M7 of the series blueprint: reading a job's cost from its code, by counting its walls. It opens Part II.

**Status: script approved by the owner on 28 November 2026 (draft 3, after two second-model reviews: `review/e07_review_report.md` on draft 1, `review/e07_review_report_2.md` on draft 2). Voiced with am_fenrir; scenes in `episode/episode07.py`. First cut (720p) on the [Review cuts](https://github.com/taoxu2016/spark-visually/releases/tag/review-cuts) release, for the owner's approval.**

| File | What it is |
| --- | --- |
| `e07_numbers.py` | Runs the code panel and every gallery card verbatim on Apache Spark 4.3.0; counts each plan's walls (shuffle Exchanges), the jobs and stages each card runs, and the rows and bytes crossing each wall for the three versions, on the cast and on the cast ten thousand times over; what `explain()` prints before and after a run, classic and over Spark Connect; a step reusing the deal of the step before it, a cached deal, and the second review's finer-then-coarser case. Writes `e07_numbers.json`. |
| `narration/build_script.py` | Builds `narration/narration.json` (8 scenes, 15 clips) and `review/e07_script_for_review.md`, tracing every spoken number. |
| `review/` | The script for review, the review brief, the review prompt built from them, and the two review reports. |
