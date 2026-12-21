# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Scene 6 — A lookup is a candidate set; the reference adapter verifies it."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from manim import DOWN, LEFT, RIGHT, UP, FadeIn, Scene, VGroup  # noqa: E402

import style as S  # noqa: E402


class Scene6Lookup(Scene):
    def construct(self):
        self.camera.background_color = S.BG
        head = S.header("A lookup is a hint; the scan is the truth", "LOOKUP")

        flow_chain = VGroup(
            S.card("request", "table, snapshot, predicate", width=2.6, height=1.05),
            S.card("lookup", "candidate files + row ranges", width=2.6, height=1.05),
            S.card("adapter", "read candidates only", width=2.6, height=1.05),
            S.card("verify", "digest equals full scan", width=2.6, height=1.05),
        ).arrange(RIGHT, buff=0.34).next_to(head, DOWN, buff=0.55)
        arrows = VGroup(
            *[
                S.arrow(flow_chain[i].get_right(), flow_chain[i + 1].get_left(), color=S.MUTED)
                for i in range(3)
            ]
        )

        contract = VGroup(
            S.card("coverage", "which fields are indexed", width=3.6, height=1.0),
            S.card("fallback", "scan normally where uncovered", width=3.6, height=1.0),
            S.card("truncated", "a prefix is not complete", width=3.6, height=1.0),
        ).arrange(RIGHT, buff=0.34).next_to(flow_chain, DOWN, buff=0.62)

        fail = S.card(
            "never treat a missing sidecar as proof",
            "unknown snapshot or incomplete coverage -> full scan",
            width=8.2, height=1.0, title_size="heading", body_size="small",
        ).next_to(contract, DOWN, buff=0.45)

        note = S.txt("The adapter is a reference consumer, not a Trino plugin.", "small", S.MUTED)
        note.next_to(fail, DOWN, buff=0.30)

        S.speak(
            self, "s6_lookup_request",
            FadeIn(head), FadeIn(flow_chain[0], shift=UP * 0.10), FadeIn(flow_chain[1], shift=UP * 0.10),
            FadeIn(arrows[0]), run_time=1.6,
        )
        S.assert_layout({"head": head, "request": flow_chain[0], "lookup": flow_chain[1]}, "s6_lookup_request")

        S.speak(
            self, "s6_lookup_contract",
            FadeIn(contract, shift=UP * 0.08), run_time=1.5,
        )
        S.assert_layout(
            {"head": head, "flow": flow_chain, "contract": contract}, "s6_lookup_contract"
        )

        S.speak(
            self, "s6_lookup_adapter",
            FadeIn(flow_chain[2], shift=UP * 0.10), FadeIn(flow_chain[3], shift=UP * 0.10),
            FadeIn(arrows[1]), FadeIn(arrows[2]), FadeIn(fail, shift=UP * 0.08),
            run_time=1.7,
        )
        S.assert_layout(
            {"head": head, "flow": flow_chain, "contract": contract, "fail": fail},
            "s6_lookup_adapter",
        )

        S.speak(self, "s6_lookup_limit", FadeIn(note, shift=UP * 0.05), run_time=1.2)
        S.assert_layout(
            {"head": head, "flow": flow_chain, "contract": contract, "fail": fail, "note": note},
            "s6_lookup_limit",
        )
