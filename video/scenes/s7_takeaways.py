# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 7 — three takeaways and where to read next."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import DOWN, RIGHT, UP, FadeIn, LaggedStart, Scene, VGroup

import style as S  # noqa: E402


class Scene7Takeaways(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("Three things to remember")

        cards = VGroup(
            S.card(
                "1. Prune safely",
                "only when metadata proves no match",
                width=3.95, height=2.1,
            ),
            S.card(
                "2. Sorting matters",
                "page bounds need narrow, disjoint ranges",
                width=3.95, height=2.1,
            ),
            S.card(
                "3. Change with proof",
                "pin a snapshot, rewrite, verify results",
                width=3.95, height=2.1,
            ),
        ).arrange(RIGHT, buff=0.32).next_to(head, DOWN, buff=0.65)

        next_steps = VGroup(
            S.txt("Read next", "small", S.MUTED, font=S.MONO),
            S.pill("ARCHITECTURE.md", size="small", font=S.MONO),
            S.pill("paper/CLAIMS.md", size="small", font=S.MONO),
        ).arrange(RIGHT, buff=0.35).to_edge(DOWN, buff=0.45)

        S.speak(
            self, "s7_points",
            FadeIn(head),
            LaggedStart(
                *[FadeIn(card, shift=UP * 0.10) for card in cards], lag_ratio=0.15
            ),
            run_time=1.7,
        )
        S.assert_layout({"head": head, "cards": cards}, "s7_points")

        S.speak(self, "s7_next", FadeIn(next_steps, shift=UP * 0.08), run_time=1.2)
        S.assert_layout(
            {"head": head, "cards": cards, "next": next_steps}, "s7_next"
        )
