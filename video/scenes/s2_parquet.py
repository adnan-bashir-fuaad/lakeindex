# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 2 — Parquet anatomy: file, row groups, column chunks, pages, bounds."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import (  # noqa: E402
    DOWN, RIGHT, UP, FadeIn, RoundedRectangle, Scene, VGroup,
)

import style as S  # noqa: E402


class Scene2Parquet(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("Inside one Parquet file", "TOY EXAMPLE")

        file_box = RoundedRectangle(
            width=12.2, height=1.12, corner_radius=0.16, stroke_color=S.LINE,
            stroke_width=S.BOX_STROKE, fill_color=S.PANEL, fill_opacity=0.8,
        )
        rg_nodes = []
        for index in range(3):
            label = S.txt(
                f"row group {index + 1}", "label",
                S.INK if index == 0 else S.MUTED,
            )
            box = RoundedRectangle(
                width=3.55, height=0.70, corner_radius=0.12,
                stroke_color=S.LINE, stroke_width=1.4,
                fill_color="#111820", fill_opacity=1.0,
            )
            rg_nodes.append(VGroup(box, label.move_to(box)))
        rgs = VGroup(*rg_nodes).arrange(RIGHT, buff=0.25).move_to(file_box)
        file_group = VGroup(
            S.txt("Parquet file", "label"), VGroup(file_box, rgs)
        ).arrange(DOWN, buff=0.10).next_to(head, DOWN, buff=0.26)

        chunk_nodes = []
        for name, width in (("ship_date", 2.7), ("amount", 2.2), ("region", 2.0)):
            label = S.txt(name, "label", S.INK, font=S.MONO)
            box = RoundedRectangle(
                width=width, height=0.62, corner_radius=0.12,
                stroke_color=S.LINE, stroke_width=1.4,
                fill_color=S.PANEL, fill_opacity=1.0,
            )
            chunk_nodes.append(VGroup(box, label.move_to(box)))
        chunks_group = VGroup(
            S.txt("column chunks in row group 1", "label", S.MUTED),
            VGroup(*chunk_nodes).arrange(RIGHT, buff=0.22),
        ).arrange(DOWN, buff=0.12).next_to(file_group, DOWN, buff=0.40)

        query = S.pill(
            "query: June 15", color=S.QUERY, fill="#1B2028",
            text_color=S.QUERY, size="small", font=S.MONO,
        )
        pages_head = VGroup(
            S.txt("ship_date pages: min to max", "label", S.MUTED), query
        ).arrange(RIGHT, buff=0.40)
        page_nodes = []
        for name, span in (("P1", "12-13"), ("P2", "14-14"), ("P3", "15-15"), ("P4", "16-17")):
            box = RoundedRectangle(
                width=2.15, height=0.86, corner_radius=0.12,
                stroke_color=S.LINE, stroke_width=1.4,
                fill_color=S.PANEL, fill_opacity=1.0,
            )
            label = VGroup(
                S.txt(name, "small", S.MUTED, font=S.MONO),
                S.txt(span, "label", S.INK, font=S.MONO),
            ).arrange(DOWN, buff=0.04)
            page_nodes.append(VGroup(box, label.move_to(box)))
        pages_group = VGroup(
            pages_head, VGroup(*page_nodes).arrange(RIGHT, buff=0.18)
        ).arrange(DOWN, buff=0.16).next_to(chunks_group, DOWN, buff=0.36)

        bottom = VGroup(
            S.pill(
                "footer stores the page index", color=S.INDEX_COST,
                fill="#1B1728", text_color=S.INDEX_COST, size="small",
            ),
            S.txt("skip only when bounds prove no match", "small", S.SKIPPED),
        ).arrange(RIGHT, buff=0.50).to_edge(DOWN, buff=0.25)

        S.speak(
            self, "s2_file",
            FadeIn(head), FadeIn(file_group, shift=UP * 0.12), run_time=1.4,
        )
        S.assert_layout({"head": head, "file": file_group}, "s2_file")

        S.speak(
            self, "s2_pages",
            rg_nodes[0][0].animate.set_stroke(S.INK, width=2.4),
            chunk_nodes[0][0].animate.set_stroke(S.INK, width=2.4),
            FadeIn(chunks_group, shift=UP * 0.12), run_time=1.5,
        )
        S.assert_layout(
            {"head": head, "file": file_group, "chunks": chunks_group},
            "s2_pages",
        )

        S.speak(
            self, "s2_index",
            FadeIn(pages_group, shift=UP * 0.12),
            page_nodes[2][0].animate.set_fill(S.NEEDED, opacity=0.36).set_stroke(
                S.NEEDED, width=1.8
            ),
            *[
                page_nodes[i][0].animate.set_fill(S.SKIPPED, opacity=0.16).set_stroke(
                    S.SKIPPED, width=1.5
                )
                for i in (0, 1, 3)
            ],
            run_time=1.5,
        )
        S.assert_layout(
            {
                "head": head, "file": file_group,
                "chunks": chunks_group, "pages": pages_group,
            },
            "s2_index",
        )

        S.speak(self, "s2_rule", FadeIn(bottom, shift=UP * 0.10), run_time=1.2)
        S.assert_layout(
            {
                "head": head, "file": file_group, "chunks": chunks_group,
                "pages": pages_group, "bottom": bottom,
            },
            "s2_rule",
        )
