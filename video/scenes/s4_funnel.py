# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 4 — the pruning funnel and the geometry of sorting."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import (  # noqa: E402
    DOWN, LEFT, RIGHT, UP, FadeIn, FadeOut, Rectangle, RoundedRectangle, Scene, VGroup,
)

import style as S  # noqa: E402

DAYS = (12, 13, 14, 15, 16, 17)
X0, SPAN = -2.9, 6.4
UNIT = SPAN / (len(DAYS) - 1)


def _x(day: float) -> float:
    return X0 + (day - 12) * UNIT


def _cells(count: int, cols: int) -> tuple[list, VGroup]:
    boxes = [RoundedRectangle(
        width=0.58, height=0.40, corner_radius=0.07, stroke_color=S.LINE,
        stroke_width=1.2, fill_color=S.PANEL, fill_opacity=1.0,
    ) for _ in range(count)]
    return boxes, VGroup(*boxes).arrange_in_grid(rows=count // cols, cols=cols, buff=0.12)


def _lane(rows, ys) -> tuple[VGroup, list]:
    bars = []
    for (low, high, name), y in zip(rows, ys):
        width = (_x(high) - _x(low)) + 1.10
        center = (_x(low) + _x(high)) / 2
        box = RoundedRectangle(
            width=width, height=0.36, corner_radius=0.10,
            stroke_color=S.LINE, stroke_width=1.4,
            fill_color=S.PANEL, fill_opacity=1.0,
        )
        bar = VGroup(box, S.txt(name, "small", S.INK, font=S.MONO).move_to(box))
        bar.move_to([center, y, 0])
        bars.append(bar)
    return VGroup(*bars), bars


class Scene4Funnel(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("Pruning happens at three levels", "TOY EXAMPLE")

        file_boxes, file_grid = _cells(12, 4)
        rg_boxes, rg_grid = _cells(6, 3)
        page_boxes, page_grid = _cells(4, 2)
        columns = VGroup(
            VGroup(S.txt("files", "label"), file_grid).arrange(DOWN, buff=0.18),
            VGroup(S.txt("row groups", "label"), rg_grid).arrange(DOWN, buff=0.18),
            VGroup(S.txt("pages", "label"), page_grid).arrange(DOWN, buff=0.18),
        ).arrange(RIGHT, buff=0.75)
        funnel_arrows = VGroup(
            S.arrow(columns[0].get_right(), columns[1].get_left(), color=S.MUTED),
            S.arrow(columns[1].get_right(), columns[2].get_left(), color=S.MUTED),
        )
        funnel = VGroup(columns, funnel_arrows).next_to(head, DOWN, buff=0.55)

        sorted_rows = ((12, 13, "P1"), (14, 14, "P2"), (15, 15, "P3"), (16, 17, "P4"))
        unsorted_rows = ((12, 17, "P1"), (12, 17, "P2"), (12, 17, "P3"), (12, 17, "P4"))
        sorted_bars, sorted_nodes = _lane(sorted_rows, (2.05, 1.56, 1.07, 0.58))
        unsorted_bars, unsorted_nodes = _lane(unsorted_rows, (-0.40, -0.89, -1.38, -1.87))
        sorted_boxes = [node[0] for node in sorted_nodes]
        unsorted_boxes = [node[0] for node in unsorted_nodes]

        sorted_heading = VGroup(
            S.txt("sorted by ship_date", "label"),
            S.txt("narrow, disjoint pages", "small", S.MUTED),
        ).arrange(DOWN, buff=0.05).next_to(sorted_bars, LEFT, buff=0.30)
        unsorted_heading = VGroup(
            S.txt("unsorted", "label"), S.txt("overlapping pages", "small", S.MUTED)
        ).arrange(DOWN, buff=0.05).next_to(unsorted_bars, LEFT, buff=0.30)

        band = Rectangle(
            width=0.90, height=4.45, stroke_color=S.QUERY, stroke_width=1.2,
            fill_color=S.QUERY, fill_opacity=0.12,
        ).move_to([_x(15), 0.075, 0]).set_z_index(-1)
        query = S.pill(
            "query: June 15", color=S.QUERY, fill="#1B2028",
            text_color=S.QUERY, size="small", font=S.MONO,
        ).next_to(sorted_bars, UP, buff=0.22)
        ticks = VGroup(*[
            S.txt(str(day), "small", S.MUTED, font=S.MONO).move_to([_x(day), -2.38, 0])
            for day in DAYS
        ])
        comparison = VGroup(
            sorted_bars, unsorted_bars, sorted_heading, unsorted_heading,
            band, query, ticks,
        )

        bottom = VGroup(
            S.pill(
                "page index bytes are read on open", color=S.INDEX_COST,
                fill="#1B1728", text_color=S.INDEX_COST, size="small",
            ),
            S.txt("sorting turns overlap into skippable ranges", "small", S.MUTED),
        ).arrange(RIGHT, buff=0.50).to_edge(DOWN, buff=0.25)

        S.speak(self, "s4_levels", FadeIn(head), FadeIn(funnel, shift=UP * 0.12), run_time=1.5)
        S.assert_layout({"head": head, "funnel": funnel}, "s4_levels")

        S.speak(
            self, "s4_toy",
            *[
                box.animate.set_fill(S.READ, opacity=0.24).set_stroke(S.READ, width=1.4)
                for box in file_boxes[:4] + rg_boxes[:3]
            ],
            *[box.animate.set_fill(S.SKIPPED, opacity=0.15).set_stroke(S.SKIPPED, width=1.3)
              for box in file_boxes[4:] + rg_boxes[3:] + page_boxes[1:]],
            page_boxes[0].animate.set_fill(S.READ, opacity=0.34).set_stroke(S.READ, width=1.7),
            run_time=1.5,
        )
        S.assert_layout({"head": head, "funnel": funnel}, "s4_toy")

        S.speak(
            self, "s4_sort",
            FadeOut(funnel, shift=UP * 0.08),
            FadeIn(comparison, shift=UP * 0.10), run_time=1.6,
        )
        S.assert_layout({"head": head, "comparison": comparison}, "s4_sort")

        S.speak(
            self, "s4_cost",
            sorted_boxes[2].animate.set_fill(S.READ, opacity=0.40).set_stroke(
                S.READ, width=1.7
            ),
            *[
                sorted_boxes[i].animate.set_fill(S.SKIPPED, opacity=0.16).set_stroke(
                    S.SKIPPED, width=1.5
                )
                for i in (0, 1, 3)
            ],
            *[
                box.animate.set_fill(S.READ, opacity=0.40).set_stroke(S.READ, width=1.7)
                for box in unsorted_boxes
            ],
            FadeIn(bottom, shift=UP * 0.08), run_time=1.6,
        )
        S.assert_layout(
            {"head": head, "comparison": comparison, "bottom": bottom},
            "s4_cost",
        )
