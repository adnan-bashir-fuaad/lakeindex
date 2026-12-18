# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 6 — evaluation: counting, correctness gate, measured results and limits."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import DOWN, LEFT, RIGHT, UP, FadeIn, RoundedRectangle, Scene, VGroup

import style as S  # noqa: E402


def _bar_row(label: str, value: str, maximum: int) -> VGroup:
    width = 2.25 * int(value.replace(",", "")) / maximum
    bar = RoundedRectangle(
        width=width, height=0.22, corner_radius=0.05,
        stroke_width=0, fill_color=S.READ, fill_opacity=0.85,
    )
    return VGroup(
        S.txt(f"{label}  {value} B", "small", S.INK, font=S.MONO), bar
    ).arrange(RIGHT, buff=0.12)


class Scene6Evaluation(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("Counting bytes, gating on results")
        top = VGroup(
            S.card("count", "bytes, pages, read calls", width=4.1, height=1.0),
            S.card("not a stopwatch", "local store, no network latency", width=4.1, height=1.0),
            S.card("correctness gate", "same rows as a full scan", width=4.1, height=1.0),
        ).arrange(RIGHT, buff=0.30).next_to(head, DOWN, buff=0.34)

        footnote = VGroup(
            S.txt("Source: paper/data/numbers.tex", "small", S.MUTED),
            S.txt(
                "Limits: local object store; read calls are not HTTP requests; "
                "planning I/O excluded.",
                "small", S.MUTED,
            ),
        ).arrange(DOWN, buff=0.08).to_edge(DOWN, buff=0.25)
        conclusion = S.txt(
            "Conditional gain: sorting makes page pruning pay off.", "label"
        ).to_edge(DOWN, buff=0.92)

        S.speak(
            self, "s6_gate",
            FadeIn(head), FadeIn(top, shift=UP * 0.10), run_time=1.5,
        )
        S.assert_layout({"head": head, "top": top}, "s6_gate")

        if S.RESULTS_PENDING:
            pending = S.frame(
                VGroup(
                    S.txt("RESULTS PENDING", "title", S.QUERY),
                    S.txt(
                        "No measured figures are shown until the data is final.",
                        "body", S.MUTED,
                    ),
                ).arrange(DOWN, buff=0.18),
                10.5, 2.6,
            ).next_to(top, DOWN, buff=0.55)
            S.speak(self, "s6_pending", FadeIn(pending, shift=UP * 0.10), run_time=1.3)
            S.assert_layout(
                {"head": head, "top": top, "pending": pending}, "s6_pending"
            )
            return

        n = S.load_numbers()
        before = n["PilotSortedPointFilesBytes"]
        after = n["PilotSortedPointPagesBytes"]
        maximum = int(before.replace(",", ""))
        left_content = VGroup(
            S.txt("Sorted point query", "label"),
            S.txt("bytes read", "small", S.MUTED),
            _bar_row("file scan", before, maximum),
            _bar_row("page-level scan", after, maximum),
            S.txt(f"{n['SweepSortedPointSavedPct']}% fewer bytes", "label", S.SKIPPED),
            S.txt(
                f"pages read: {n['PilotSortedPointFilesPages']} to "
                f"{n['PilotSortedPointPagesPages']}",
                "body",
            ),
            S.txt(
                f"rows decoded: {n['PilotSortedPointFilesRows']} to "
                f"{n['PilotSortedPointPagesRows']}",
                "body",
            ),
        ).arrange(DOWN, aligned_edge=LEFT, buff=0.10)
        right_content = VGroup(
            S.txt("Index cost and limits", "label"),
            S.txt(
                f"page index: {n['WriterIndexRatioMinPct']}-"
                f"{n['WriterIndexRatioMaxPct']}% of data bytes",
                "small", S.INDEX_COST,
            ),
            S.txt(
                f"10% of dates: {n['SweepSortedTenPctFilesBytes']} to "
                f"{n['SweepSortedTenPctPagesBytes']} B",
                "small", S.READ,
            ),
            S.txt("unsorted data: no page pruning", "small", S.MUTED),
        ).arrange(DOWN, aligned_edge=LEFT, buff=0.20)
        left = S.frame(left_content, 6.2, 2.75)
        right = S.frame(right_content, 6.2, 2.75)
        main_row = VGroup(left, right).arrange(RIGHT, buff=0.40).next_to(
            top, DOWN, buff=0.36
        )

        S.speak(self, "s6_result", FadeIn(left, shift=UP * 0.10), run_time=1.5)
        S.assert_layout({"head": head, "top": top, "left": left}, "s6_result")

        S.speak(self, "s6_cost", FadeIn(right, shift=UP * 0.10), run_time=1.4)
        S.assert_layout(
            {"head": head, "top": top, "left": left, "right": right}, "s6_cost"
        )

        S.speak(
            self, "s6_limits",
            FadeIn(conclusion, shift=UP * 0.08), FadeIn(footnote), run_time=1.3,
        )
        S.assert_layout(
            {
                "head": head, "top": top, "main": main_row,
                "conclusion": conclusion, "footnote": footnote,
            },
            "s6_limits",
        )
