# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 1 — the hook: bytes read versus bytes needed."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import (  # noqa: E402
    DOWN, LEFT, ORIGIN, RIGHT, UP, FadeIn, FadeOut, LaggedStart,
    Rectangle, Scene, VGroup,
)

import style as S  # noqa: E402

ROWS = (
    ("ship_date", "amount"), ("2024-06-12", "42"), ("2024-06-13", "18"),
    ("2024-06-15", "31"), ("2024-06-15", "27"), ("2024-06-16", "64"),
    ("2024-06-17", "53"),
)
MATCH_ROWS = (3, 4)  # zero-based table rows: the two June 15 shipments


def _table() -> tuple[VGroup, list[Rectangle], list[VGroup]]:
    widths = (2.35, 1.45)
    cells: list[VGroup] = []
    boxes: list[Rectangle] = []
    for row_index, values in enumerate(ROWS):
        for column, value in enumerate(values):
            box = Rectangle(
                width=widths[column], height=0.44, stroke_color=S.LINE,
                stroke_width=1.2, fill_color=S.PANEL if row_index else "#1F2731",
                fill_opacity=1.0,
            )
            label = S.txt(value, "small", S.INK if row_index else S.MUTED, font=S.MONO)
            cells.append(VGroup(box, label.move_to(box)))
            boxes.append(box)
    grid = VGroup(*cells).arrange_in_grid(rows=len(ROWS), cols=2, buff=0)
    rows = [VGroup(*cells[i * 2 : (i + 1) * 2]) for i in range(len(ROWS))]
    return grid, boxes, rows


class Scene1Hook(Scene):
    def construct(self):
        self.camera.background_color = S.BG

        header = VGroup(
            S.txt("How much data does a query need?", "title"),
            S.pill("TOY EXAMPLE", text_color=S.MUTED, size="small"),
        ).arrange(RIGHT, buff=0.5).to_edge(UP, buff=0.28)

        query = S.pill(
            "WHERE ship_date = 2024-06-15", color=S.QUERY, fill="#1B2028",
            text_color=S.QUERY, size="body", font=S.MONO,
        ).next_to(header, DOWN, buff=0.22)

        table, boxes, row_groups = _table()
        needed = VGroup(
            S.txt("needed", "label", S.NEEDED),
            S.row_bar(S.NEEDED, {2, 3}),
            S.txt("2 matching rows", "small", S.MUTED),
        ).arrange(DOWN, aligned_edge=LEFT, buff=0.12)
        read = VGroup(
            S.txt("read", "label", S.READ),
            S.row_bar(S.READ, set(range(6))),
            S.txt("all 6 rows in 2 columns", "small", S.MUTED),
        ).arrange(DOWN, aligned_edge=LEFT, buff=0.12)
        panel = VGroup(needed, read).arrange(DOWN, aligned_edge=LEFT, buff=0.38)
        VGroup(table, panel).arrange(RIGHT, buff=0.85).next_to(query, DOWN, buff=0.32)

        matching = [boxes[r * 2 + c] for r in MATCH_ROWS for c in (0, 1)]
        read_only = [
            boxes[r * 2 + c] for r in range(1, len(ROWS)) for c in (0, 1)
            if r not in MATCH_ROWS
        ]

        def check(name: str, **parts) -> None:
            S.assert_layout(parts, name)

        def highlight(items, color: str, width: float):
            return [
                box.animate.set_fill(color, opacity=0.36).set_stroke(color, width=width)
                for box in items
            ]

        S.speak(
            self, "s1_shipments",
            FadeIn(header, shift=DOWN * 0.15),
            FadeIn(query, shift=DOWN * 0.15),
            LaggedStart(
                *[FadeIn(row, shift=UP * 0.08) for row in row_groups], lag_ratio=0.12
            ),
            run_time=1.6,
        )
        check("s1_shipments", header=header, query=query, table=table)

        S.speak(
            self, "s1_matches",
            *highlight(matching, S.NEEDED, 1.8),
            FadeIn(needed, shift=LEFT * 0.12), run_time=1.3,
        )
        check("s1_matches", header=header, query=query, table=table, needed=needed)

        S.speak(
            self, "s1_scan",
            *highlight(read_only, S.READ, 1.6),
            FadeIn(read, shift=UP * 0.12), run_time=1.5,
        )
        check(
            "s1_scan", header=header, query=query, table=table,
            needed=needed, read=read,
        )

        question = VGroup(
            S.txt("The question", "small", S.MUTED),
            S.txt("Can metadata prove", "title"),
            S.txt("what a query can skip?", "title", S.QUERY),
        ).arrange(DOWN, buff=0.2).move_to(ORIGIN)

        S.speak(
            self, "s1_question",
            FadeOut(VGroup(header, query, table, needed, read), shift=UP * 0.12),
            FadeIn(question, shift=UP * 0.12), run_time=1.4,
        )
        check("s1_question", question=question)
