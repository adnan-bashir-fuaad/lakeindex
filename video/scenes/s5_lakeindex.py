# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 5 — LakeIndex architecture, safety, and the CLI flow."""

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
        head = S.header("LakeIndex: evidence to safe rewrite", "WORKFLOW")

        evidence = VGroup(
            S.card("table state", "schema, snapshot, files", width=3.9, height=1.25),
            S.card("physical layout", "row groups, pages, bounds", width=3.9, height=1.25),
            S.card("observed workload", "columns and values filtered", width=3.9, height=1.25),
        ).arrange(RIGHT, buff=0.30).next_to(head, DOWN, buff=0.34)

        advisor = S.card(
            "advisor", "explainable cost model + policy, no ML",
            width=6.6, height=1.0, title_size="heading", body_size="small",
        ).next_to(evidence, DOWN, buff=0.55)
        conv = VGroup(
            *[
                S.arrow(card.get_bottom(), advisor.get_top() + offset, color=S.MUTED)
                for card, offset in zip(evidence, (LEFT * 0.9, ORIGIN, RIGHT * 0.9))
            ]
        )

        flow_chain = VGroup(
            S.card("plan", "pinned to snapshot", width=2.7, height=0.9),
            S.card("rewrite", "new data files", width=2.7, height=0.9),
            S.card("verify", "results must match", width=2.7, height=0.9),
            S.card("commit", "atomic swap", width=2.7, height=0.9),
        ).arrange(RIGHT, buff=0.55).next_to(advisor, DOWN, buff=0.50)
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
            S.pill("plan pins one snapshot", size="small", text_color=S.INK),
            S.pill("verify results before commit", size="small", text_color=S.INK),
            S.pill("no automatic cleanup", size="small", text_color=S.INK),
        ).arrange(RIGHT, buff=0.30).next_to(flow, DOWN, buff=0.42)

        steps = [
            S.pill(text, size="small", font=S.MONO)
            for text in ("sync", "workload ingest", "plan --dry-run", "apply --plan --confirm")
        ]
        ribbon = VGroup(*steps).arrange(RIGHT, buff=0.50)
        ribbon_arrows = VGroup(
            *[
                S.arrow(steps[i].get_right(), steps[i + 1].get_left(), color=S.MUTED)
                for i in range(len(steps) - 1)
            ]
        )
        cli = VGroup(
            S.txt("CLI flow", "small", S.MUTED), VGroup(ribbon, ribbon_arrows)
        ).arrange(DOWN, buff=0.14).to_edge(DOWN, buff=0.24)

        S.speak(
            self, "s5_evidence",
            FadeIn(head),
            LaggedStart(
                *[FadeIn(card, shift=UP * 0.10) for card in evidence], lag_ratio=0.12
            ),
            run_time=1.8,
        )
        S.assert_layout({"head": head, "evidence": evidence}, "s5_evidence")

        S.speak(
            self, "s5_advisor",
            FadeIn(conv), FadeIn(advisor, shift=DOWN * 0.08), run_time=1.4,
        )
        S.assert_layout(
            {"head": head, "evidence": evidence, "advisor": advisor}, "s5_advisor"
        )

        S.speak(
            self, "s5_rewrite",
            FadeIn(down_link), FadeIn(flow, shift=UP * 0.10), run_time=1.5,
        )
        S.assert_layout(
            {
                "head": head, "evidence": evidence,
                "advisor": advisor, "flow": flow,
            },
            "s5_rewrite",
        )

        S.speak(self, "s5_verify", FadeIn(safety, shift=UP * 0.08), run_time=1.3)
        S.assert_layout(
            {
                "head": head, "evidence": evidence, "advisor": advisor,
                "flow": flow, "safety": safety,
            },
            "s5_verify",
        )

        S.speak(self, "s5_cli", FadeIn(cli, shift=UP * 0.08), run_time=1.4)
        S.assert_layout(
            {
                "head": head, "evidence": evidence, "advisor": advisor,
                "flow": flow, "safety": safety, "cli": cli,
            },
            "s5_cli",
        )
