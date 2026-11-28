"""Spark, Visually · Part II · Episode 7: Counting Walls (reading a job's cost from its code).

ANIMATION PASS, cut to the am_fenrir voiceover. One count per clinic, written three ways, builds two walls, one and
one, as Spark's own plans show. Narrow steps send each pile whole to one output pile; wide steps build a wall. The
plan's Exchange lines count the walls, in a plan asked for before a run. The race, on the cast ten thousand times
over, is told in rows and bytes across each wall. A step reuses the deal of the step before it on the same key; a
deal paid once pays when it is cached and reused (Episode 17). Every number comes from e07_numbers.json.

Render one scene:   manim -qm --media_dir build/media episode/episode07.py S05_Count      (from the episode folder)
All content stays above y = -3.0 so that burned-in captions never cover it.
"""
from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

EP = Path(__file__).resolve().parents[1]                     # this episode's folder
SERIES = EP.parents[1]                                        # the series root, for the shared sv package
os.environ["MIM_EPISODE"] = str(EP)
sys.path[:0] = [str(Path(os.environ.get("MIM_REPO", SERIES / "external" / "model-in-motion"))), str(SERIES), str(EP)]
from mim.common import *  # noqa: E402,F403
from sv.stage import *  # noqa: E402,F403
from sv.board import Board, chapter, fmt, lag_for  # noqa: E402
from sv.cast import TRAYS, trays_from_counts  # noqa: E402

N = json.loads((EP / "e07_numbers.json").read_text())
CODE = N["code_on_screen"]
NEXT = "Send the small table"                                 # the next episode's title (blueprint M8)
PATIENTS, SCALE = N["cast"]["patients"], N["scale"]
TRAY = trays_from_counts(N["trays"])                          # tray -> [(clinic, readmitted)], as Spark holds them
NARROW, WIDE, SORTW = N["narrow"], N["wide"], N["sort_within"]
assert all(not c["walls"] and c["stages_run"] == 1 for c in NARROW)
assert [len(c["walls"]) for c in WIDE] == [1, 1, 2, 1, 1, 1] and not SORTW["walls"] and SORTW["jobs"] == 1
ORDER = WIDE[5]
assert ORDER["code"].startswith("df.orderBy") and ORDER["rows_read_per_job"][:2] == [PATIENTS, PATIENTS]
PILES = N["piles"]
P0 = PILES["cast"]
assert PILES["union"] == P0 * 2 and PILES["coalesce"] == [P0[0] + P0[1], P0[2] + P0[3]]
assert {k: len(v) for k, v in N["walls"].items()} == {"slow": 2, "fast": 1, "kept": 1}
R = N["race"]["big"]
assert R["slow"][0]["rows"] == R["kept"][0]["rows"] == PATIENTS * SCALE
BYTES = {k: sum(x["bytes"] for x in v) for k, v in R.items()}
assert BYTES["fast"] < BYTES["kept"] < BYTES["slow"]
AFTER = N["explain_after_run"]
assert AFTER["classic"]["exchange_lines"] == {"slow": 4, "fast": 2, "kept": 2} and AFTER["connect"]["after"] == [2, 1, 1]
FOLLOW, CACHED = N["follow"], N["cached"]
assert len(FOLLOW["walls"]) == 1 and len(FOLLOW["walls_with_deal_up_front"]) == 1
assert not CACHED["walls_above_the_cache"] and not CACHED["walls_crossed_by_the_count"]
ANSWERS = N["answers"]
CLINICS = list(CLINIC_COLOR)


def plan_steps(text: str) -> list[str]:
    """A printed plan's nodes, the scan first, in the chain's words. Every Exchange line is a wall."""
    steps = []
    for ln in text.splitlines():
        if "FileScan" in ln:
            steps.append("scan")
        elif re.search(r"\+- Exchange ", ln):
            steps.append("Exchange")
        elif "partial_count" in ln:
            steps.append("partial count")
        elif "HashAggregate" in ln:
            steps.append("count")
    return steps[::-1]


STEPS = {k: plan_steps(N[f"explain_{k}"]) for k in ("slow", "fast", "kept")}
assert STEPS == {"slow": ["scan", "Exchange", "partial count", "Exchange", "count"],
                 "fast": ["scan", "partial count", "Exchange", "count"],
                 "kept": ["scan", "Exchange", "count"]}, STEPS


def plan_lines(text: str) -> list[str]:
    """slow.explain() as printed, without expression ids and plan ids, the scan's long tail cut."""
    out = []
    for ln in text.splitlines():
        if not ln.strip() or ln.startswith("=="):
            continue
        ln = re.sub(r", \[plan_id=\d+\]", "", re.sub(r"#\d+", "", ln))
        if "FileScan" in ln:
            ln = ln[:ln.index("]") + 1] + " \u2026"
        out.append(ln)
    return out


SLOW_LINES = plan_lines(N["explain_slow"])
EXCHANGE_ROWS = [k for k, ln in enumerate(SLOW_LINES) if "+- Exchange " in ln]
assert len(EXCHANGE_ROWS) == 2 and "RoundRobinPartitioning(200)" in SLOW_LINES[EXCHANGE_ROWS[1]]


# ---------------------------------------------------------------- pieces
def mono(s, size=13, color=PAPER):
    return txt(s, size, color, font=MONO)


def fit(m, width):
    if m.width > width:
        m.scale_to_fit_width(width)
    return m


def quiet(s, size=14, color=MUTED):
    return txt(s, size, color, font=SERIF, slant=ITALIC)


def kb(b: int) -> str:
    return f"{b / 1000:.1f} kB" if b < 10_000 else f"{b / 1000:.0f} kB"


def backing(h: float = 3.8, y: float = -0.05):
    """One card over the cluster's benches, for this episode's galleries, plans and ledgers."""
    return card(X1 - X0 - 0.15, h).move_to([CX, y, 0])


def counter(value=None, label="walls", lit=False):
    """The wall counter in the frame's top right corner; blank until a plan fills it."""
    box = card(1.9, 0.95).move_to([5.45, 2.55, 0])
    lab = quiet(label, 15).move_to([4.95, 2.55, 0])
    num = txt("\u2013" if value is None else str(value), 34, ACCENT if lit else PAPER, weight=SEMIBOLD,
              font=DISPLAY).move_to([5.95, 2.55, 0])
    return VGroup(box, lab, num)


def piles_row(n: int, x: float, y: float, dx: float = 0.36, color=MUTED, w=0.26, h=0.12):
    """n trays in a row, centred on x: one pile each."""
    return VGroup(*[RoundedRectangle(corner_radius=0.03, width=w, height=h, stroke_color=color, stroke_width=1.4,
                                     fill_color=color, fill_opacity=0.25).move_to([x + (j - (n - 1) / 2) * dx, y, 0])
                    for j in range(n)])


def link(a, b, color=MUTED, width=1.6):
    return Line(a.get_bottom() + DOWN * 0.02, b.get_top() + UP * 0.02, stroke_width=width, color=color)


def narrow_icon(kind: str, x: float, y: float, dy: float = 0.15):
    """Input piles above, output piles below: straight down, stacked (union) or merged with a neighbour (coalesce)."""
    if kind == "union":
        top = VGroup(piles_row(4, x - 0.78, y + dy, dx=0.36), piles_row(4, x + 0.78, y + dy, dx=0.36, color=PAPER))
        ins = list(top[0]) + list(top[1])
        bot = piles_row(8, x, y - dy, dx=0.36)
        lines = [link(a, b) for a, b in zip(ins, bot)]
    elif kind == "coalesce":
        top = piles_row(4, x, y + dy, dx=0.42)
        bot = piles_row(2, x, y - dy, dx=0.84, w=0.5)
        lines = [link(top[j], bot[j // 2]) for j in range(4)]
    else:
        top = piles_row(4, x, y + dy, dx=0.42)
        bot = piles_row(4, x, y - dy, dx=0.42)
        lines = [link(a, b) for a, b in zip(top, bot)]
    return VGroup(top, bot, VGroup(*lines))


def lattice_icon(x: float, y: float, n_in: int = 4, dy: float = 0.15, dx: float = 0.42, color=ACCENT):
    """Episode 5's all-to-all, small: every input pile sends to every output pile."""
    top = piles_row(n_in, x, y + dy, dx=dx)
    bot = piles_row(4, x, y - dy, dx=dx)
    lines = VGroup(*[Line(a.get_bottom() + DOWN * 0.02, b.get_top() + UP * 0.02, stroke_width=0.9, color=color,
                          stroke_opacity=0.6) for a in top for b in bot])
    return VGroup(top, bot, lines)


def gallery_row(code: str, icon, tag: str, y: float, tag_color=MUTED):
    if ".over(" in code:                                       # the window card: two lines, cut before .over(
        cut = code.index(".over(")
        c = VGroup(mono(code[:cut], 13, PAPER), mono("  " + code[cut:], 13, PAPER)).arrange(DOWN, buff=0.06, aligned_edge=LEFT)
    else:
        c = mono(code, 13, PAPER)
    fit(c, 4.4)
    c.move_to([X0 + 0.25 + c.width / 2, y, 0])
    t = txt(tag, 14, tag_color, weight=SEMIBOLD)
    t.move_to([X1 - 0.3 - t.width / 2, y, 0])
    return VGroup(c, icon, t)


def chain(steps, y: float, x: float = CX, scale: float = 1.9, marked=()):
    c = driver_plan(steps, marked=marked)
    return c.scale(scale).move_to([x, y, 0])


def code_card(lines, x: float, y: float, size=13, width=None):
    body = VGroup(*[mono(ln, size, PAPER) for ln in lines]).arrange(DOWN, buff=0.1, aligned_edge=LEFT)
    if width:
        fit(body, width - 0.3)
    box = card(body.width + 0.35, body.height + 0.3)
    return VGroup(box, body.move_to(box)).move_to([x, y, 0])


def trays(opacity: float = 1.0):
    return VGroup(*[tray(t, TRAY[t], opacity=opacity) for t in range(TRAYS)])


def dealt_by_clinic():
    """The cast after a deal by clinic: each clinic's rows on one bench (Dune and Elm share the last)."""
    allrows = [r for t in range(TRAYS) for r in TRAY[t]]
    by = {k: [r for r in allrows if r[0] == k] for k in CLINICS}
    return VGroup(*[tray(i, rows) for i, rows in enumerate([by["Alder"], by["Birch"], by["Cedar"], by["Dune"] + by["Elm"]])])


class E07Board(Board):
    CODE, SHELF = CODE, None


# =================================================================================== S01
class S01_ColdOpen(E07Board):
    def construct(self):
        with self.nar("s1_1") as seg:
            self.frame(fade=1.0, files=files(), store=storage_label(), counter=counter())
            seg.wait_until(seg.word(0, "three ways"))
            self.code_to(0, rt=0.7)
            self.code_to(1, rt=0.6)
            seg.wait_until(seg.word(0, "patients per clinic"))
            self.code_to(2, rt=0.7)
            seg.wait_until(seg.word(0, "Every version"))
            row = VGroup(*[VGroup(chip(CLINIC_COLOR[k], True, r=0.1), txt(f"{k} {ANSWERS[k]}", 15, PAPER))
                           .arrange(RIGHT, buff=0.1) for k in CLINICS]).arrange(RIGHT, buff=0.3)
            ans = VGroup(card(row.width + 0.6, 0.75), row)
            ans.move_to([CX, -0.2, 0])
            row.move_to(ans[0])
            self.show(rt=0.7, ans=ans)
            seg.wait_until(seg.s(1))
            self.code_rest(rt=0.4)
            ask = txt("which runs fastest?", 24, ACCENT, font=SERIF, slant=ITALIC).move_to([CX, -1.05, 0])
            self.show(rt=0.7, marks=ask)
        xs = [CX - 3.15, CX, CX + 3.15]
        names = ["slow", "fast", "kept"]

        def wall_card(k, value=None):
            box = card(2.7, 1.9).move_to([xs[k], -0.1, 0])
            head = txt(names[k], 24, PAPER, weight=SEMIBOLD, font=DISPLAY).move_to([xs[k], 0.45, 0])
            lab = quiet("walls, from its plan", 14).move_to([xs[k], 0.0, 0])
            num = txt("\u2013" if value is None else str(value), 40, ACCENT if value else MUTED, weight=SEMIBOLD,
                      font=DISPLAY).move_to([xs[k], -0.6, 0])
            return VGroup(box, head, lab, num)

        with self.nar("s1_2", gap=0.8) as seg:
            self.show(rt=0.7, ans=None, marks=None, counter=None,
                      **{f"w{k}": wall_card(k) for k in range(3)})
            for k, cue in enumerate(["Two, one", "one, and", "and one"]):
                seg.wait_until(seg.word(0, cue))
                self.morph(rt=0.35, **{f"w{k}": wall_card(k, len(N["walls"][names[k]]))})
        self.fade_all()


# =================================================================================== S02
class S02_Title(E07Board):
    def construct(self):
        head, line, name, sub = title_card(SPEC["arc"], SPEC["episode"], SPEC["title"], SPEC["subtitle"])
        with self.nar("s2_1", gap=0.6) as seg:
            self.play(Write(head), run_time=1.2)
            seg.wait_until(seg.s(1) - 0.2)
            self.play(LaggedStart(FadeIn(line, shift=UP * 0.15), FadeIn(name, shift=UP * 0.2),
                                  FadeIn(sub, shift=UP * 0.15), lag_ratio=0.25), run_time=1.6)
        self.wait(0.8)
        self.fade_all()


# =================================================================================== S03
class S03_Narrow(E07Board):
    def construct(self):
        ys = [1.15 - 0.62 * k for k in range(5)]
        kinds = ["straight", "straight", "straight", "union", "coalesce"]
        rows = [gallery_row(c["code"], narrow_icon(kinds[k], 2.35, ys[k]),
                            f"{len(c['walls'])} walls \u00b7 {c['stages_run']} stage", ys[k]) for k, c in enumerate(NARROW)]
        with self.nar("s3_1") as seg:
            self.frame(code=(3, None), tag=chapter("S03_Narrow"), counter=counter(0))
            back = backing()
            head = quiet("each input pile goes whole to one output pile", 15).move_to([CX, 1.68, 0])
            self.play(FadeIn(back), FadeIn(head), run_time=0.8)
            self.p.update(back=back, head=head)
            for k, cue in enumerate(["A filter", "a select", "a new column"]):
                seg.wait_until(seg.word(0, cue))
                self.show(rt=0.6, **{f"r{k}": rows[k]})
            seg.wait_until(seg.s(1))
            self.show(rt=0.6, r3=rows[3])
            seg.wait_until(seg.word(1, "coalesce merges"))
            self.show(rt=0.6, r4=rows[4])
            seg.wait_until(seg.word(1, "No wall"))
            sql = quiet("in SQL, union is UNION ALL; plain UNION also removes duplicates, and that is a wall", 13)
            self.show(rt=0.6, sql=fit(sql, X1 - X0 - 0.6).move_to([CX, -1.75, 0]))
            self.play(*[Indicate(r[2], color=ACCENT, scale_factor=1.1) for r in rows],
                      Indicate(self.p["counter"][2], color=ACCENT, scale_factor=1.25), run_time=1.0)
        self.fade_all()


# =================================================================================== S04
class S04_Wide(E07Board):
    def construct(self):
        ys = [1.25 - 0.54 * k for k in range(6)]
        rows = []
        for k, c in enumerate(WIDE):
            n = len(c["walls"])
            icon = (VGroup(lattice_icon(3.0, ys[k], dx=0.3), lattice_icon(4.6, ys[k], n_in=1, dx=0.3)) if n == 2
                    else lattice_icon(3.2, ys[k]))
            tag = "2 walls" if n == 2 else "1 wall"
            rows.append(gallery_row(c["code"], icon, tag, ys[k], tag_color=ACCENT))
        with self.nar("s4_1") as seg:
            self.frame(code=(3, None), tag=chapter("S04_Wide"), counter=counter(0))
            back = backing()
            head = quiet("every input pile sends to every output pile: a wall", 15).move_to([CX, 1.68, 0])
            self.play(FadeIn(back), FadeIn(head), run_time=0.8)
            self.p.update(back=back, head=head)
            cues = ["a count per clinic", "distinct rows", "a join", "a re-deal", "a window over", "a sort"]
            for k, cue in enumerate(cues):
                seg.wait_until(seg.word(0, cue))
                self.show(rt=0.45, **{f"r{k}": rows[k]})
                self.morph(rt=0.25, counter=counter(len(WIDE[k]["walls"]), lit=True))
            seg.wait_until(seg.s(1))
            join = rows[2]
            hint = quiet("both tables dealt, as the hint asks; copying the small table instead is Episode 8", 13).move_to([CX, -1.8, 0])
            self.morph(rt=0.3, counter=counter(2, lit=True))
            self.play(Indicate(join[0], color=ACCENT, scale_factor=1.06), Indicate(join[2], color=ACCENT), FadeIn(hint), run_time=1.0)
            self.p["hint"] = hint
        with self.nar("s4_2", gap=0.8) as seg:
            self.play(*[FadeOut(self.p.pop(k)) for k in ("back", "head", "hint", "r0", "r1", "r2", "r3", "r4", "r5")],
                      run_time=0.6)
            card1 = code_card([ORDER["code"]], CODE_C[0], -0.45)
            self.show(rt=0.5, files=files(), store=storage_label(), order=card1, counter=counter(1, lit=True))
            seg.wait_until(seg.word(0, "an extra job"))
            jobs = [f"job 1, the sampling job: reads all {ORDER['rows_read_per_job'][0]} rows",
                    f"job 2, the map stage: reads all {ORDER['rows_read_per_job'][1]} again"]
            for j, label in enumerate(jobs):
                lab = quiet(label, 14, ACCENT).move_to([CX, 1.32, 0])
                self.play(*[Indicate(f, color=ACCENT, scale_factor=1.08) for f in self.p["files"]], FadeIn(lab), run_time=0.6)
                read = trays()
                self.play(LaggedStart(*[FadeIn(m, shift=UP * 0.2) for m in read], lag_ratio=0.15), run_time=1.1)
                self.adopt(f"read{j}", read)
                self.p[f"lab{j}"] = lab
                if j == 0:
                    self.play(FadeOut(self.p.pop("read0")), FadeOut(self.p.pop("lab0")), run_time=0.5)
            self.show(rt=0.6, lab1=None, wall=wall("range wall"))
            seg.wait_until(seg.s(1))
            card2 = code_card([SORTW["code"]], CODE_C[0], -1.55)
            self.show(rt=0.6, wall=None, sortw=card2, counter=counter(0))
            sorted_trays = VGroup()
            for t in range(TRAYS):
                order = sorted(TRAY[t], key=lambda r: CLINICS.index(r[0]))      # patients are numbered in clinic order
                sorted_trays.add(tray(t, order))
            self.play(ReplacementTransform(self.p.pop("read1"), sorted_trays), run_time=1.6)
            self.p["sorted"] = sorted_trays
            self.show(rt=0.5, sortnote=quiet("each pile sorted where it lies: no wall, one job", 14, ACCENT).move_to([CX, 1.32, 0]))
        self.fade_all()


# =================================================================================== S05
class S05_Count(E07Board):
    def construct(self):
        with self.nar("s5_1") as seg:
            self.frame(code=(3, None), tag=chapter("S05_Count"), counter=counter())
            seg.wait_until(seg.word(0, "Ask for the plan"))
            self.code_to(3, rt=0.8)
            back = backing()
            head = quiet("slow.explain(), asked before the run: the starting plan", 15).move_to([CX, 1.62, 0])
            lines = VGroup(*[mono(ln, 13, MUTED) for ln in SLOW_LINES]).arrange(DOWN, buff=0.16, aligned_edge=LEFT)
            fit(lines, X1 - X0 - 0.6).move_to([CX, 0.25, 0])
            self.play(FadeIn(back), FadeIn(head), LaggedStart(*[FadeIn(m) for m in lines], lag_ratio=0.08), run_time=1.2)
            self.p.update(back=back, head=head, plan=lines)
            seg.wait_until(seg.word(0, "begin with Exchange"))
            self.play(*[lines[k].animate.set_color(PAPER) for k in EXCHANGE_ROWS], run_time=0.6)
            seg.wait_until(seg.word(1, "a re-deal into"))
            self.play(lines[EXCHANGE_ROWS[1]].animate.set_color(ACCENT), run_time=0.4)
            self.morph(rt=0.3, counter=counter(1, "walls \u00b7 slow", lit=True))
            seg.wait_until(seg.word(1, "the deal by clinic"))
            self.play(lines[EXCHANGE_ROWS[0]].animate.set_color(ACCENT), run_time=0.4)
            self.morph(rt=0.3, counter=counter(2, "walls \u00b7 slow", lit=True))
            photon = quiet("On Databricks Photon compute, a wall can also appear as a PhotonShuffleExchangeSink line; "
                           "count those too.", 13)
            self.show(rt=0.6, photon=fit(photon, X1 - X0 - 0.6).move_to([CX, -1.75, 0]))
        with self.nar("s5_2", gap=0.8) as seg:
            self.drop("plan", "head", "photon", rt=0.4)
            top = chain(STEPS["fast"], 0.85, scale=1.7)
            bot = chain(STEPS["kept"], -0.55, scale=1.7)
            labels = VGroup(txt("fast", 20, PAPER, weight=SEMIBOLD, font=DISPLAY).move_to([X0 + 0.6, 0.85, 0]),
                            txt("kept", 20, PAPER, weight=SEMIBOLD, font=DISPLAY).move_to([X0 + 0.6, -0.55, 0]))
            tags = VGroup(txt("1 wall", 15, ACCENT, weight=SEMIBOLD).move_to([X1 - 0.6, 0.85, 0]),
                          txt("1 wall", 15, ACCENT, weight=SEMIBOLD).move_to([X1 - 0.6, -0.55, 0]))
            head = quiet("their plans, before the run", 15).move_to([CX, 1.62, 0])
            self.play(FadeIn(head), FadeIn(labels[0]), FadeIn(top), FadeIn(tags[0]), run_time=0.7)
            self.p.update(head=head, fast=VGroup(labels[0], top, tags[0]))
            self.morph(rt=0.3, counter=counter(1, "walls \u00b7 fast", lit=True))
            seg.wait_until(seg.word(0, "So does kept"))
            self.play(FadeIn(labels[1]), FadeIn(bot), FadeIn(tags[1]), run_time=0.7)
            self.p["kept"] = VGroup(labels[1], bot, tags[1])
            self.morph(rt=0.3, counter=counter(1, "walls \u00b7 kept", lit=True))
            seg.wait_until(seg.word(0, "already in one place"))
            self.play(Indicate(bot[0][1], color=ACCENT, scale_factor=1.15), run_time=0.7)
            after = VGroup(quiet("After a run, classic Spark prints the final plan above the starting one, so each wall appears twice;", 13),
                           quiet("over Spark Connect, explain() shows the starting plan every time.", 13)).arrange(DOWN, buff=0.08)
            self.show(rt=0.6, after=fit(after, X1 - X0 - 0.6).move_to([CX, -1.66, 0]))
        self.fade_all()


# =================================================================================== S06
class S06_Race(E07Board):
    def construct(self):
        names = ["slow", "fast", "kept"]
        ys = {"slow": 0.62, "fast": -0.18, "kept": -0.98}
        COL = [-0.35, 1.75]                                     # the two walls' columns
        BAR_X0, BAR_W = 3.05, 2.45

        def cell(k, j, value=None):
            v = "" if value is None else fmt(value)
            box = RoundedRectangle(corner_radius=0.06, width=1.75, height=0.52, stroke_color=FAINT, stroke_width=1.4,
                                   fill_color=INK, fill_opacity=1).move_to([COL[j], ys[k], 0])
            t = txt(v, 19, PAPER if value is None or value < 10_000 else ACCENT, weight=SEMIBOLD, font=DISPLAY).move_to(box)
            return VGroup(box, t)

        with self.nar("s6_1") as seg:
            self.frame(code=(4, None), tag=chapter("S06_Race"))
            self.code_to(4, rt=0.8)
            back = backing()
            head = quiet(f"the cast \u00d7 {SCALE:,}: {fmt(PATIENTS * SCALE)} rows \u00b7 rows across each wall", 15).move_to([CX, 1.62, 0])
            cols = VGroup(quiet("wall 1", 14).move_to([COL[0], 1.17, 0]), quiet("wall 2", 14).move_to([COL[1], 1.17, 0]))
            labs = VGroup(*[txt(k, 20, PAPER, weight=SEMIBOLD, font=DISPLAY).move_to([X0 + 0.65, ys[k], 0]) for k in names])
            cells = {f"c_{k}_{j}": cell(k, j) for k in names for j in range(len(R[k]))}
            self.play(FadeIn(back), FadeIn(head), FadeIn(cols), FadeIn(labs), *[FadeIn(c) for c in cells.values()], run_time=1.0)
            self.p.update(back=back, head=head, cols=cols, labs=labs, **cells)
            steps = [(1, "Slow sends every row", "slow", 0), (1, "then 1,000 partial", "slow", 1),
                     (2, "Fast sends only", "fast", 0), (2, "Kept sends every row", "kept", 0)]
            for s, cue, k, j in steps:
                seg.wait_until(seg.word(s, cue))
                self.morph(rt=0.5, **{f"c_{k}_{j}": cell(k, j, R[k][j]["rows"])})
            seg.wait_until(seg.word(2, "one per clinic per pile"))
            note = quiet(f"{len(ANSWERS)} clinics \u00d7 {R['fast'][0]['tasks']} piles", 13).next_to(self.p["c_fast_0"], RIGHT, buff=0.2)
            self.show(rt=0.5, fastnote=note)
        with self.nar("s6_2", gap=0.8) as seg:
            top = max(BYTES.values())
            bhead = quiet("bytes written, on this table", 14).move_to([BAR_X0 + BAR_W / 2, 1.17, 0])
            self.show(rt=0.4, fastnote=None, bhead=bhead)
            bars = {}
            for k in names:
                w = max(0.03, BAR_W * BYTES[k] / top)
                bar = Rectangle(width=w, height=0.34, stroke_width=0, fill_color=ACCENT if k == "fast" else MUTED,
                                fill_opacity=1).move_to([BAR_X0 + w / 2, ys[k], 0])
                lab = txt(kb(BYTES[k]), 15, PAPER, weight=SEMIBOLD).next_to(bar, RIGHT, buff=0.12)
                bars[k] = VGroup(bar, lab)
            seg.wait_until(seg.word(0, "fast wins"))
            self.play(LaggedStart(*[GrowFromEdge(bars[k][0], LEFT) for k in ("fast", "kept", "slow")], lag_ratio=0.25),
                      run_time=1.2)
            self.play(*[FadeIn(bars[k][1]) for k in names], run_time=0.4)
            self.p.update(**{f"bar_{k}": bars[k] for k in names})
            seg.wait_until(seg.word(1, "only five clinics"))
            why = quiet("five clinics: the partial counts are tiny", 13, ACCENT).move_to([CX, -1.68, 0])
            self.show(rt=0.5, why=why)
            seg.wait_until(seg.word(1, "With many more groups"))
            self.show(rt=0.5, why=quiet("many more groups: many more partial counts", 13, ACCENT).move_to([CX, -1.68, 0]))
        self.fade_all()


# =================================================================================== S07
class S07_Kept(E07Board):
    def construct(self):
        with self.nar("s7_1") as seg:
            self.frame(code=(5, None), tag=chapter("S07_Kept"))
            back = backing()
            code = FOLLOW["code"]
            cut = code.index(".groupBy")
            fcard = code_card([code[:cut], "  " + code[cut:]], CX, 1.05, size=13, width=X1 - X0 - 0.6)
            steps = ["scan", "Exchange", "window", "count"]
            ch = chain(steps, -0.05, scale=1.6)
            tag = txt(f"{len(FOLLOW['walls'])} wall, nothing dealt up front", 15, ACCENT, weight=SEMIBOLD).move_to([CX, -0.6, 0])
            self.play(FadeIn(back), FadeIn(fcard), run_time=0.8)
            self.p.update(back=back, follow=fcard)
            seg.wait_until(seg.word(0, "when one step follows"))
            self.show(rt=0.6, chain=ch)
            seg.wait_until(seg.word(0, "reuses the first"))
            arc = ArcBetweenPoints(ch[0][1].get_top() + UP * 0.08, ch[0][3].get_top() + UP * 0.08, angle=-1.0,
                                   stroke_width=2.5, color=ACCENT)
            self.play(Create(arc), FadeIn(tag), run_time=0.9)
            self.p.update(arc=arc, tag=tag)
            seg.wait_until(seg.s(1))
            c17 = code_card(CACHED["lines"], X0 + 2.45, -1.27, size=12)
            lab17 = VGroup(quiet("Episode 17", 13, ACCENT), txt("no new wall", 14, PAPER, weight=SEMIBOLD)).arrange(
                DOWN, buff=0.06).next_to(c17, RIGHT, buff=0.25)
            self.show(rt=0.7, c17=VGroup(c17, lab17))
            seg.wait_until(seg.s(2))
            slow = code_card(["df.repartition(200)"], X1 - 1.55, -1.32, size=12)
            no = quiet("helps no step here", 13).next_to(slow, DOWN, buff=0.1)
            slow.set_opacity(0.6)
            self.show(rt=0.6, slowcard=VGroup(slow, no))
        with self.nar("s7_2", gap=0.8) as seg:
            self.play(*[FadeOut(self.p.pop(k)) for k in ("back", "follow", "chain", "arc", "tag", "c17", "slowcard")], run_time=0.6)
            dealt = dealt_by_clinic()
            self.show(rt=0.8, files=files(), store=storage_label(), dealt=dealt)
            seg.wait_until(seg.word(0, "already dealt the right way"))
            ok = quiet("already dealt by clinic: a count by clinic builds no new wall", 14, ACCENT).move_to([CX, 1.32, 0])
            self.show(rt=0.6, ok=ok)
            seg.wait_until(seg.word(0, "a small table"))
            src = code_card(["clinics: 5 rows"], DRIVER_C[0], DRIVER_C[1] - 0.2, size=12)
            copies = [code_card(["clinics"], BENCH_XS[t], 0.62, size=11) for t in range(TRAYS)]
            self.play(FadeIn(src), run_time=0.4)
            self.play(LaggedStart(*[ReplacementTransform(src.copy(), c) for c in copies], lag_ratio=0.15), run_time=1.2)
            self.adopt("copies", VGroup(*copies))
            self.p["src"] = src
            self.show(rt=0.5, ok=quiet("a small table copied to every bench: Episode 8", 14, ACCENT).move_to([CX, 1.32, 0]))
        self.fade_all()


# =================================================================================== S08
class S08_Recap(E07Board):
    def construct(self):
        i1 = narrow_icon("straight", 0, 0)
        i2 = VGroup(lattice_icon(0, 0), DashedLine([-0.9, 0.0, 0], [0.9, 0.0, 0], dash_length=0.08, stroke_width=3, color=ACCENT))
        i3 = VGroup(mono("Exchange \u2026", 15, PAPER), mono("Exchange \u2026", 15, PAPER)).arrange(DOWN, buff=0.12)
        cards = [recap_card(0, "Narrow", "each pile where it lies", i1.scale(1.6)),
                 recap_card(1, "Wide", "a wall, unless rows are in place", i2.scale(1.5)),
                 recap_card(2, "Count them", "Exchange lines, before a run", i3)]
        with self.nar("s8_1") as seg:
            self.show(rt=0.7, tag=chapter("S08_Recap"))
            for k, cue in enumerate(["Narrow steps", "Wide steps", "Exchange lines"]):
                seg.wait_until(seg.word(1, cue))
                self.play(FadeIn(cards[k], shift=UP * 0.3), run_time=0.7)
                self.p[f"r{k}"] = cards[k]
            seg.wait_until(seg.s(2))
            line = txt("fewer walls, and less across each", 22, ACCENT, font=SERIF, slant=ITALIC).move_to([0, -2.3, 0])
            self.show(rt=0.8, line=line)
        with self.nar("s8_2") as seg:
            self.show(rt=0.6, r0=None, r1=None, r2=None, tag=None, line=None)
            ch = driver_plan(["df", "Exchange", "join", "Exchange", "clinics"]).scale(1.9).move_to([-0.6, 0.6, 0])
            q = VGroup(RoundedRectangle(corner_radius=0.08, width=1.0, height=0.6, stroke_color=ACCENT, stroke_width=2),
                       txt("?", 26, ACCENT, weight=SEMIBOLD))
            q[1].move_to(q[0])
            q.next_to(ch, RIGHT, buff=0.4)
            self.play(FadeIn(ch), FadeIn(q, scale=1.3), run_time=0.9)
            self.p.update(chain=ch, q=q)
            seg.wait_until(seg.word(0, "Next time"))
            nxt = txt(f"Next: Part II \u00b7 {NEXT}", 30, PAPER, weight=SEMIBOLD, font=DISPLAY).move_to([0, -1.3, 0])
            self.play(FadeIn(nxt, shift=UP * 0.15), run_time=0.8)
            self.p["nxt"] = nxt
        with self.nar("s8_3", gap=1.2) as seg:
            self.play(*[FadeOut(m) for m in self.mobjects], run_time=0.8)
            self.p.clear()
            end = end_card(NEXT)
            self.play(Write(end[0]), FadeIn(end[1], shift=UP * 0.1), run_time=1.2)
        self.wait(0.6)
        self.fade_all()
