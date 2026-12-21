# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 5 — LakeIndex is index-first: derived sidecars and a lookup, not a rewrite."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import (  # noqa: E402
    DOWN, LEFT, ORIGIN, RIGHT, UP, FadeIn, LaggedStart, Scene, VGroup,
)

import style as S  # noqa: E402


class Scene5LakeIndex(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("LakeIndex: an index beside the table", "WORKFLOW")

        evidence = VGroup(
            S.card("table state", "snapshot, files", width=2.95, height=1.25),
            S.card("layout", "groups, pages, bounds", width=2.95, height=1.25),
            S.card("workload", "columns filtered", width=2.95, height=1.25),
            S.card("sidecars", "derived, rebuildable", width=2.95, height=1.25),
        ).arrange(RIGHT, buff=0.24).next_to(head, DOWN, buff=0.34)

        advisor = S.card(
            "advisor", "policy + explainable cost model, no ML",
            width=6.8, height=1.0, title_size="heading", body_size="small",
        ).next_to(evidence, DOWN, buff=0.52)
        conv = VGroup(
            *[
                S.arrow(card.get_bottom(), advisor.get_top() + offset, color=S.MUTED)
                for card, offset in zip(evidence, (LEFT * 1.4, LEFT * 0.45, RIGHT * 0.45, RIGHT * 1.4))
            ]
        )

        flow_chain = VGroup(
            S.card("plan", "source snapshot", width=2.6, height=0.9),
            S.card("build sidecars", "never table state", width=2.6, height=0.9),
            S.card("lookup", "candidates, not rows", width=2.6, height=0.9),
            S.card("fallback", "normal scan if incomplete", width=2.6, height=0.9),
        ).arrange(RIGHT, buff=0.34).next_to(advisor, DOWN, buff=0.46)
        flow = VGroup(
            flow_chain,
            VGroup(
                *[
                    S.arrow(
                        flow_chain[i].get_right(), flow_chain[i + 1].get_left(),
                        color=S.MUTED,
                    )
                    for i in range(3)
                ]
            ),
        )
        down_link = S.arrow(advisor.get_bottom(), flow.get_top(), color=S.MUTED)

        safety = VGroup(
            S.pill("coverage is explicit", size="small", text_color=S.INK),
            S.pill("truncated means fall back", size="small", text_color=S.INK),
            S.pill("rewrite only by policy", size="small", text_color=S.INK),
        ).arrange(RIGHT, buff=0.26).next_to(flow, DOWN, buff=0.38)

        steps = [
            S.pill(text, size="small", font=S.MONO)
            for text in ("index build", "index lookup", "index serve")
        ]
        ribbon = VGroup(*steps).arrange(RIGHT, buff=0.42)
        ribbon_arrows = VGroup(
            *[
                S.arrow(steps[i].get_right(), steps[i + 1].get_left(), color=S.MUTED)
                for i in range(len(steps) - 1)
            ]
        )
        cli = VGroup(
            S.txt("CLI flow", "small", S.MUTED), VGroup(ribbon, ribbon_arrows)
        ).arrange(DOWN, buff=0.12).to_edge(DOWN, buff=0.20)

        S.speak(
            self, "s5_evidence",
            FadeIn(head),
            LaggedStart(*[FadeIn(card, shift=UP * 0.10) for card in evidence], lag_ratio=0.10),
            run_time=1.8,
        )
        S.assert_layout({"head": head, "evidence": evidence}, "s5_evidence")

        S.speak(
            self, "s5_advisor",
            FadeIn(conv), FadeIn(advisor, shift=DOWN * 0.08), run_time=1.4,
        )
        S.assert_layout({"head": head, "evidence": evidence, "advisor": advisor}, "s5_advisor")

        S.speak(
            self, "s5_rewrite",
            FadeIn(down_link), FadeIn(flow, shift=UP * 0.10), run_time=1.5,
        )
        S.assert_layout(
            {"head": head, "evidence": evidence, "advisor": advisor, "flow": flow},
            "s5_rewrite",
        )

        S.speak(self, "s5_verify", FadeIn(safety, shift=UP * 0.08), run_time=1.3)
        S.assert_layout(
            {"head": head, "evidence": evidence, "advisor": advisor, "flow": flow, "safety": safety},
            "s5_verify",
        )

        S.speak(self, "s5_cli", FadeIn(cli, shift=UP * 0.08), run_time=1.4)
        S.assert_layout(
            {"cli": cli}, "s5_cli"
        )
