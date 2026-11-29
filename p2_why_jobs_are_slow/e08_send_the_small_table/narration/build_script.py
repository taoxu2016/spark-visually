"""Builds Episode 8's narration.json and its script-for-review table from one source, and checks its numbers."""
import json
import re
from pathlib import Path

EP = Path(__file__).resolve().parents[1]                 # the episode folder
N = json.loads((EP / "e08_numbers.json").read_text())
T = lambda text, say=None: ({"text": text, "say": say} if say else {"text": text})

S = [
 ("S01_ColdOpen", None, [
  ("s1_1", "The home shot: the cast's 103 chips in four trays on the benches. On the shelf beside the four files, a fifth: clinics, five cards, one per clinic, each with its region. Each chip needs its clinic's region.",
   [T("Every patient needs one more column: their clinic's region."),
    T("The patients fill four machines. The regions sit in a small table of five rows. How should the two tables meet?")]),
  ("s1_2", "Two ways, side by side: both tables dealt across a wall, or the five cards copied to every bench.",
   [T("Spark can deal both tables out by clinic, so that matching rows meet. Or it can copy the small table to every machine, and move no patients at all.")]),
 ]),
 ("S02_Title", None, [
  ("s2_1", "Series wordmark, Spark, Visually; Part II, Why jobs are slow; the episode title.",
   [T("Welcome to Spark, Visually. Part Two: why jobs are slow."), T("Today: send the small table.")]),
 ]),
 ("S03_Deal", "Deal both sides", [
  ("s3_1", "Line 2 types: merged = df.join(clinics.hint(\"merge\"), \"clinic\"). Chips and cards drop into bins by clinic; a wall rises on each side; 103 chips cross one, the five cards the other.",
   [T("First, deal both sides, as this hint asks. It's the join from Episode 7's gallery."),
    T("Every patient row and every clinic row is dealt by clinic across a wall: 103 rows cross one wall, and 5 the other.",
      "Every patient row and every clinic row is dealt by clinic across a wall: a hundred and three rows cross one wall, and five the other.")]),
  ("s3_2", "After the walls: a task holds a clinic's patients and its card, both sorted by clinic, and the two lists zip together. The plan's nodes: an Exchange and a Sort on each side, then SortMergeJoin.",
   [T("After the walls, each clinic's patients and its row sit in the same task. Spark sorts both sides by clinic, then walks the two lists together, like a zipper."),
    T("That's a sort-merge join.")]),
 ]),
 ("S04_Copy", "Copy the small side", [
  ("s4_1", "Line 3 types: copied = df.join(broadcast(clinics), \"clinic\"). A small job reads the five cards up to the driver desk, which builds a hash table. Each bench fetches a copy when its first task needs it: from the driver, or from a bench that already has one.",
   [T("Now copy the small side. The broadcast function asks Spark to send clinics to every machine."),
    T("A separate job reads its five rows up to the driver, which builds a small lookup table: a hash table."),
    T("Each machine fetches a copy when its first task needs it, from the driver or from a machine that already has one.")]),
  ("s4_2", "The chips stay put; each looks up its region in its bench's copy. The wall counter stays at 0, and no patient row moves. The plan: BroadcastExchange, then BroadcastHashJoin.",
   [T("Then each patient row looks up its region where it lies. There's no wall, and not one patient row moves."),
    T("That's a broadcast hash join.")]),
 ]),
 ("S05_Choose", "Who decides", [
  ("s5_1", "Line 4 types: auto = df.join(clinics, \"clinic\"), with no hint. Line 5, auto.explain(): BroadcastHashJoin and BroadcastExchange light. Beside the plan: Spark's estimate for clinics, 1,285 bytes, its file's size, against spark.sql.autoBroadcastJoinThreshold, 10485760 bytes (10 MiB).",
   [T("With no hint, Spark decides. It estimates each side's size, here from its files: clinics takes 1,285 bytes on disk.",
      "With no hint, Spark decides. It estimates each side's size, here from its files: clinics takes twelve hundred and eighty-five bytes on disk."),
    T("That's under the threshold, 10 megabytes by default, so Spark copies it on its own. The plan says so: a broadcast hash join.",
      "That's under the threshold, ten megabytes by default, so Spark copies it on its own. The plan says so: a broadcast hash join.")]),
  ("s5_2", "Two hint cards: broadcast() asks for the copy; .hint(\"merge\") asks for the deal. A third card, a full outer join with broadcast asked: SortMergeJoin, a wall on each side. Beneath it, which side a copy may be: inner, left, semi and anti joins, the right side; a right outer join, the left; a full outer join with equal keys, neither.",
   [T("A hint overrides the estimate: broadcast asks to copy, merge asks to deal."),
    T("But a full outer join keeps unmatched rows from both sides, and no single copy can tell which rows matched on another machine. So with equal keys it deals both, even when asked to copy.")]),
 ]),
 ("S06_Race", "The race", [
  ("s6_1", "Lines 2 and 3 again, on the cast ten thousand times over: 1,030,000 chips against the same five cards. Deal: 1,030,000 rows cross one wall, 5 the other. Copy: the five rows to each bench, and the 1,030,000 stay put.",
   [T("Now the cast ten thousand times over: just over a million patient rows, against the same five clinic rows."),
    T("Dealing both sides moves every patient row across a wall: 1,030,000 of them, plus the five.",
      "Dealing both sides moves every patient row across a wall: a million and thirty thousand of them, plus the five."),
    T("Copying moves the five rows to each machine, and the million stay where they are.")]),
  ("s6_2", "The rule of thumb, in rows moved: copy, machines times the small side; deal, both sides. On the four benches drawn here: 4 × 5 = 20 rows, against 1,030,005.",
   [T("So copying pays when the small side, times the number of machines, is still far smaller than both sides together."),
    T("On the four machines drawn here, that's twenty rows against more than a million.")]),
 ]),
 ("S07_Backfire", "Too big to copy", [
  ("s7_1", "A card: clinics.join(broadcast(big), \"clinic\"), the big side copied. Spark's estimate: 4.1 MiB, its size on disk. The copy: 1,030,000 rows, a hash table of 120 MiB in memory, on the driver desk and on every bench; every gauge fills.",
   [T("Copying backfires when the copy is big. Here broadcast forces a copy of all 1,030,000 patient rows.",
      "Copying backfires when the copy is big. Here broadcast forces a copy of all a million and thirty thousand patient rows."),
    T("On disk they take 4.1 megabytes. As a hash table in memory, 120. The driver collects them first, then every machine holds the whole copy.",
      "On disk they take four point one megabytes. As a hash table in memory, a hundred and twenty. The driver collects them first, then every machine holds the whole copy.")]),
  ("s7_2", "A setting card: spark.driver.maxResultSize = 1m, set when the session or cluster starts, in the Spark config, not with spark.conf.set. The same copy fails at the driver desk: \"Total size of serialized results … is bigger than spark.driver.maxResultSize (1024.0 KiB)\". Then a card: big.join(scores, \"patient\"). With no hint, Spark copies scores, 1,030,000 rows: estimate 1.9 MiB, hash table 40 MiB.",
   [T("With the driver's limit on collected results lowered to one megabyte, the same copy fails, at the driver."),
    T("And Spark can make a copy this big on its own, because its estimate starts from the size on disk, and a select shrinks it. Join the big table to a table of scores, and the scores, a million rows, looked small enough to copy: every machine got 40 megabytes.",
      "And Spark can make a copy this big on its own, because its estimate starts from the size on disk, and a select shrinks it. Join the big table to a table of scores, and the scores, a million rows, looked small enough to copy: every machine got forty megabytes.")]),
 ]),
 ("S08_Others", "Two more joins", [
  ("s8_1", "A card: df.join(clinics.hint(\"shuffle_hash\"), \"clinic\"). A wall on each side; in each task, a hash table of the clinic rows instead of two sorted lists. The plan: ShuffledHashJoin, no Sort.",
   [T("Two more joins, briefly. A shuffled hash join deals both sides too, then builds a hash table in each task instead of sorting.")]),
  ("s8_2", "A card: df.join(clinics, df.patient.between(clinics.start, clinics.end)), each clinic's patients by their range of numbers. No key to deal or hash on: BroadcastNestedLoopJoin, every patient against every clinic, 103 × 5 = 515 pairs, and the same 103 rows as the equal keys give.",
   [T("And when the condition isn't an equal key, a range of patient numbers, say, there's nothing to deal or hash on."),
    T("Spark copies the smaller side, if it can, and checks every pair: 515 here. At a million rows, over five million.",
      "Spark copies the smaller side, if it can, and checks every pair: five hundred and fifteen here. At a million rows, over five million.")]),
 ]),
 ("S09_Recap", "Recap", [
  ("s9_1", "Three recap cards: deal both sides, a wall each, every row moves; copy the small side, no wall, a copy on each machine; Spark picks by estimated size, and a hint asks, within what the join allows.",
   [T("Let's gather it up."),
    T("To join, Spark can deal both sides by key, or copy the small side to every machine and move nothing else."),
    T("It copies on its own when a side's estimate is under the threshold, and a hint can ask for either way, within what the join allows. Just make sure the copy really is small.")]),
  ("s9_2", "One clinic's tray towering over the others; the next episode's title: The one slow task.",
   [T("But what if one key holds far more rows than all the rest? Next time: the one slow task.")]),
  ("s9_3", "Series end card with the next episode title.",
   [T("This has been Spark, Visually. Thanks for watching the cluster with us.")]),
 ]),
]

# ---- every number in the narration must trace to the numbers JSON
P, K = N["cast"]["patients"], len(N["clinics"])
B = N["big_moved"]
allowed = {
 "103": "cast.patients (rows across merged's first wall)", "5": "clinics rows (across merged's second wall; copied)",
 "7": "Episode 7", "1,285": "estimates.clinics (bytes, its file's size)", "10": "threshold, 10485760 bytes = 10 MiB",
 "1,030,000": "big_moved.merged.walls[0].rows", "4.1": "files_on_disk.big, in MiB", "120": "backfire hash table, in MiB",
 "40": "scores hash table, in MiB", "515": "range.pairs",
}
assert [w["rows"] for w in N["cast_moved"]["merged"]["walls"]] == [P, K] == [103, 5]
assert N["estimates"]["clinics"] == N["files_on_disk"]["clinics"] == 1285 and N["threshold"] == 10 * 1024 * 1024
assert [w["rows"] for w in B["merged"]["walls"]] == [P * N["scale"], K] and P * N["scale"] == 1_030_000
assert not B["copied"]["walls"] and [c["rows"] for c in B["copied"]["copies"]] == [K]
MiB = 2 ** 20                                            # the Spark UI's unit
assert f"{N['files_on_disk']['big'] / MiB:.1f}" == "4.1" and N["estimates"]["big"] == N["files_on_disk"]["big"]
assert round(N["backfire"]["moved"]["copies"][0]["hash_table_bytes"] / MiB) == 120
assert "spark.driver.maxResultSize (1024.0 KiB)" in N["backfire"]["limited"]["error"]
assert round(N["scores"]["moved"]["copies"][0]["hash_table_bytes"] / MiB) == 40 and N["estimates"]["scores"] < N["threshold"]
assert f"{N['estimates']['scores'] / MiB:.1f}" == "1.9" and N["estimates"]["big, filtered"] == N["estimates"]["big"]
assert N["copy_sides"]["right"]["join"] == N["copy_sides"]["full"]["join"] == ["SortMergeJoin"]
assert N["result_limit_set_at_run_time"] == "CANNOT_MODIFY_CONFIG"
assert N["range"]["pairs"] == P * K == 515 and N["range"]["join"] == ["BroadcastNestedLoopJoin"]
assert N["full_outer"]["join"] == ["SortMergeJoin"] and len(N["full_outer"]["walls"]) == 2
assert N["jobs"]["copied"] == 2 and all(c["ok"] for c in N["checks"])
found = set()
for _, _, segs in S:
    for _, _, sents in segs:
        for s in sents:
            for num in re.findall(r"\d[\d,.]*\d|\d", s["text"]):
                assert num in allowed, f"untraced number {num!r} in: {s['text']}"
                found.add(num)

narr = {
 "series": "Spark, Visually", "arc": "Part II · Why Jobs Are Slow", "episode": 8,
 "title": "Send the Small Table", "subtitle": "how two tables meet",
 "name": "SparkVisually_P2_E08_SendTheSmallTable",
 "status": "Draft 2, revised after the second-model review (see review/e08_review_report.md): for the owner's review. Not voiced.",
 "voice": {"engine": "kokoro-onnx v1.0", "name": "am_fenrir", "speed": 0.92, "lang": "en-us",
           "pause_between_sentences": 0.32, "tail_pad": 0.15},
 "pronunciations": {},
 "scenes": [{"id": sid, "chapter": ch, "segments": [{"id": gid, "visual": vis, "sentences": sents} for gid, vis, sents in segs]}
            for sid, ch, segs in S],
}
(EP / "narration" / "narration.json").write_text(json.dumps(narr, indent=1, ensure_ascii=False) + "\n")
words = sum(len(s["text"].split()) for _, _, segs in S for _, _, sents in segs for s in sents)
clips = sum(len(segs) for _, _, segs in S)
print("scenes", len(S), "clips", clips, "words", words, f"(~{words / 165:.1f} min of speech)", "numbers traced", sorted(found))

# ---- the script for review, as one markdown file beside the review prompt
lines = [f"# Episode {narr['episode']}: {narr['title']} · script for review", "", narr["status"], "",
         f"{len(S)} scenes, {clips} clips, {words} words. Every number comes from `e08_numbers.json`.", ""]
for sid, ch, segs in S:
    lines += [f"## {sid.split('_')[0]} · {ch or ('Cold open' if sid.endswith('ColdOpen') else 'Title')}", "",
              "| Clip | On screen | Narration |", "| --- | --- | --- |"]
    lines += [f"| {gid} | {vis.replace('|', '/')} | {' '.join(s['text'] for s in sents)} |" for gid, vis, sents in segs]
    lines.append("")
(EP / "review" / "e08_script_for_review.md").write_text("\n".join(lines))
