# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 3 — Iceberg metadata: snapshot to manifests to file-level pruning."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import (  # noqa: E402
    DOWN, RIGHT, UP, FadeIn, RoundedRectangle, Scene, VGroup,
)

import style as S  # noqa: E402


def _file_card(name: str, span: str) -> VGroup:
    box = RoundedRectangle(
        width=3.55, height=1.35, corner_radius=0.14,
        stroke_color=S.LINE, stroke_width=1.5,
        fill_color=S.PANEL, fill_opacity=0.85,
    )
    content = VGroup(
        S.txt(name, "label", S.INK),
        S.txt("ship_date", "small", S.MUTED, font=S.MONO),
        S.txt(span, "body", S.INK, font=S.MONO),
    ).arrange(DOWN, buff=0.05)
    return VGroup(box, content.move_to(box))


class Scene3Iceberg(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("Which files can a query skip?", "ICEBERG")
        query = S.pill(
            "query: ship_date = 2024-06-15", color=S.QUERY, fill="#1B2028",
            text_color=S.QUERY, size="small", font=S.MONO,
        ).next_to(head, DOWN, buff=0.20)

        nodes = [
            S.card(title, body, width=2.55, height=0.95)
            for title, body in (
                ("table metadata", "schema, spec"),
                ("snapshot", "immutable state"),
                ("manifest list", "lists manifests"),
                ("manifest", "files + bounds"),
            )
        ]
        chain = VGroup(*nodes).arrange(RIGHT, buff=0.55).next_to(query, DOWN, buff=0.30)
        arrows = VGroup(
            *[
                S.arrow(nodes[i].get_right(), nodes[i + 1].get_left(), color=S.MUTED)
                for i in range(len(nodes) - 1)
            ]
        )
        top_row = VGroup(chain, arrows)

        cards = [
            _file_card("file A", "06-12..06-14"),
            _file_card("file B", "06-15..06-15"),
            _file_card("file C", "06-16..06-17"),
        ]
        files = VGroup(*cards).arrange(RIGHT, buff=0.35).next_to(top_row, DOWN, buff=0.55)
        link = S.arrow(top_row.get_bottom(), files.get_top(), color=S.MUTED)

        outcomes = VGroup(
            S.pill("skip", color=S.SKIPPED, fill="#12231A", text_color=S.SKIPPED, size="small"),
            S.pill("keep", color=S.NEEDED, fill="#12232A", text_color=S.NEEDED, size="small"),
            S.pill("skip", color=S.SKIPPED, fill="#12231A", text_color=S.SKIPPED, size="small"),
        )
        for outcome, card in zip(outcomes, cards):
            outcome.next_to(card, DOWN, buff=0.16)

        takeaway = VGroup(
            S.txt("Planning reads metadata, not data.", "body", S.INK),
            S.txt("One file survives; the others are never opened.", "small", S.MUTED),
        ).arrange(DOWN, buff=0.08).to_edge(DOWN, buff=0.35)

        S.speak(
            self, "s3_chain",
            FadeIn(head), FadeIn(top_row, shift=UP * 0.12), run_time=1.6,
        )
        S.assert_layout({"head": head, "chain": top_row}, "s3_chain")

        S.speak(
            self, "s3_plan",
            FadeIn(query, shift=DOWN * 0.10),
            FadeIn(files, shift=UP * 0.12), FadeIn(link), run_time=1.5,
        )
        S.assert_layout(
            {"head": head, "query": query, "chain": top_row, "files": files},
            "s3_plan",
        )

        S.speak(
            self, "s3_files",
            cards[0][0].animate.set_stroke(S.SKIPPED, width=2.0).set_fill(
                S.SKIPPED, opacity=0.14
            ),
            cards[2][0].animate.set_stroke(S.SKIPPED, width=2.0).set_fill(
                S.SKIPPED, opacity=0.14
            ),
            cards[1][0].animate.set_stroke(S.NEEDED, width=2.0).set_fill(
                S.NEEDED, opacity=0.22
            ),
            FadeIn(outcomes), run_time=1.4,
        )
        S.assert_layout(
            {
                "head": head, "query": query, "chain": top_row,
                "files": files, "outcomes": outcomes,
            },
            "s3_files",
        )

        S.speak(self, "s3_coarse", FadeIn(takeaway, shift=UP * 0.10), run_time=1.2)
        S.assert_layout(
            {
                "head": head, "query": query, "chain": top_row,
                "files": files, "outcomes": outcomes, "takeaway": takeaway,
            },
            "s3_coarse",
        )
