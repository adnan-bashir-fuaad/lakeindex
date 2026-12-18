# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
"""Shared visual language, layout checks and narration helpers for the video."""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
from collections.abc import Mapping
from pathlib import Path

from manim import DOWN, RIGHT, UP, Arrow, Mobject, RoundedRectangle, Text, VGroup, config

VIDEO_DIR = Path(__file__).resolve().parent
NUMBERS_FILE = VIDEO_DIR.parent / "paper" / "data" / "numbers.tex"
NARRATION_FILE = VIDEO_DIR / "narration.md"
AUDIO_DIR = VIDEO_DIR / "out" / "audio"

# Palette: a colour keeps one meaning in every scene.
BG = "#0E1116"
INK = "#E7EDF4"
MUTED = "#8A94A3"
PANEL = "#161C24"
LINE = "#34404D"
READ = "#F0A35E"
NEEDED = "#4CC9F0"
SKIPPED = "#63C58A"
INDEX_COST = "#B58CF2"
QUERY = "#F2D16B"

FONT = "Avenir Next"
MONO = "Menlo"
TYPE = {
    "title": 40,
    "heading": 30,
    "body": 24,
    "label": 21,
    "small": 16,
}
ARROW_STROKE = 2.4
ARROW_TIP = 0.18
BOX_STROKE = 1.6
BEAT_GAP = 0.55

VOICE = os.environ.get("LAKEINDEX_VOICE", "Samantha")
SAY_RATE = int(os.environ.get("LAKEINDEX_VOICE_RATE", "140"))
RESULTS_PENDING = os.environ.get("LAKEINDEX_RESULTS_PENDING", "").lower() in {"1", "true", "yes"}

config.background_color = BG


def txt(content: str, size: str = "body", color: str = INK, font: str = FONT) -> Text:
    """Create text on the shared type scale."""
    return Text(content, font=font, font_size=TYPE[size], color=color)


def pill(
    content: str,
    *,
    color: str = LINE,
    fill: str = PANEL,
    text_color: str = INK,
    size: str = "label",
    font: str = FONT,
) -> VGroup:
    """A label and its box as one layout unit."""
    label = txt(content, size, text_color, font)
    box = RoundedRectangle(
        width=label.width + 0.42,
        height=label.height + 0.22,
        corner_radius=0.12,
        stroke_color=color,
        stroke_width=BOX_STROKE,
        fill_color=fill,
        fill_opacity=1.0,
    )
    return VGroup(box, label.move_to(box))


def header(title: str, tag: str | None = None) -> VGroup:
    """Scene title at the top edge, optionally with a small right-hand tag."""
    items = [txt(title, "title")]
    if tag:
        items.append(pill(tag, text_color=MUTED, size="small"))
    return VGroup(*items).arrange(RIGHT, buff=0.5).to_edge(UP, buff=0.28)


def card(
    title: str,
    body: str | None = None,
    *,
    width: float = 3.6,
    height: float = 1.0,
    title_size: str = "label",
    body_size: str = "small",
    title_color: str = INK,
    body_color: str = MUTED,
    color: str = LINE,
    fill: str = PANEL,
    font: str = FONT,
    body_font: str = FONT,
) -> VGroup:
    """A titled box whose text is grouped with the box for layout checks."""
    lines = [txt(title, title_size, title_color, font)]
    if body:
        lines.append(txt(body, body_size, body_color, body_font))
    content = VGroup(*lines).arrange(DOWN, buff=0.08)
    box = RoundedRectangle(
        width=width,
        height=height,
        corner_radius=0.16,
        stroke_color=color,
        stroke_width=BOX_STROKE,
        fill_color=fill,
        fill_opacity=0.9,
    )
    return VGroup(box, content.move_to(box))


def frame(
    content: VGroup,
    width: float,
    height: float,
    *,
    color: str = LINE,
    fill: str = PANEL,
    fill_opacity: float = 0.55,
) -> VGroup:
    """A background panel with its content as one layout unit."""
    box = RoundedRectangle(
        width=width,
        height=height,
        corner_radius=0.18,
        stroke_color=color,
        stroke_width=BOX_STROKE,
        fill_color=fill,
        fill_opacity=fill_opacity,
    )
    content.move_to(box)
    return VGroup(box, content)


def row_bar(color: str, active: set[int], count: int = 6) -> VGroup:
    """A small row-quantity diagram: active positions use the semantic colour."""
    segments = []
    for index in range(count):
        on = index in active
        segments.append(
            RoundedRectangle(
                width=0.5,
                height=0.28,
                corner_radius=0.05,
                stroke_color=color if on else LINE,
                stroke_width=1.0,
                fill_color=color if on else PANEL,
                fill_opacity=0.85 if on else 0.7,
            )
        )
    return VGroup(*segments).arrange(RIGHT, buff=0.07)


def arrow(start, end, color: str = INK) -> Arrow:
    """Fixed stroke and tip length; the tip never scales with arrow length."""
    return Arrow(
        start,
        end,
        buff=0.12,
        color=color,
        stroke_width=ARROW_STROKE,
        tip_length=ARROW_TIP,
        max_tip_length_to_length_ratio=1.0,
    )


def _bounds(mob: Mobject) -> tuple[float, float, float, float]:
    return (
        mob.get_left()[0],
        mob.get_bottom()[1],
        mob.get_right()[0],
        mob.get_top()[1],
    )


def assert_layout(groups: Mapping[str, Mobject], label: str, margin: float = 0.15) -> None:
    """Fail the render if a labeled group leaves the frame or overlaps another."""
    half_w = config.frame_width / 2
    half_h = config.frame_height / 2
    boxes = {name: _bounds(mob) for name, mob in groups.items()}
    errors: list[str] = []
    for name, (left, bottom, right, top) in boxes.items():
        if left < -half_w + margin or right > half_w - margin:
            errors.append(f"{name} leaves left/right frame edge")
        if bottom < -half_h + margin or top > half_h - margin:
            errors.append(f"{name} leaves top/bottom frame edge")
    names = list(boxes)
    for i, first in enumerate(names):
        l1, b1, r1, t1 = boxes[first]
        for second in names[i + 1 :]:
            l2, b2, r2, t2 = boxes[second]
            overlap_x = min(r1, r2) - max(l1, l2) > 0.02
            overlap_y = min(t1, t2) - max(b1, b2) > 0.02
            if overlap_x and overlap_y:
                errors.append(f"{first} overlaps {second}")
    if errors:
        raise AssertionError(f"layout check '{label}': " + "; ".join(errors))


def load_numbers() -> dict[str, str]:
    """Read the committed measured macros; never hand-type a measured value."""
    if not NUMBERS_FILE.exists():
        raise FileNotFoundError(f"missing generated numbers file: {NUMBERS_FILE}")
    text = NUMBERS_FILE.read_text(encoding="utf-8")
    macros = dict(re.findall(r"\\newcommand\{\\([A-Za-z]+)\}\{([^{}]*)\}", text))
    if not macros:
        raise ValueError(f"no number macros found in {NUMBERS_FILE}")
    return macros


_BEAT_RE = re.compile(
    r"<!--\s*beat:([a-z0-9_]+)\s*-->\s*\n(.*?)(?=\n\s*<!--\s*beat:|\n##\s|\Z)",
    re.DOTALL,
)


def load_beats() -> dict[str, str]:
    """Parse beat-tagged spoken text from narration.md."""
    if not NARRATION_FILE.exists():
        return {}
    text = NARRATION_FILE.read_text(encoding="utf-8")
    beats: dict[str, str] = {}
    for match in _BEAT_RE.finditer(text):
        spoken = " ".join(match.group(2).split())
        if spoken:
            beats[match.group(1)] = spoken
    return beats


def audio_path(beat_id: str) -> Path:
    return AUDIO_DIR / f"{beat_id}.wav"


def audio_duration(path: Path) -> float:
    result = subprocess.run(
        [
            "ffprobe",
            "-v",
            "error",
            "-show_entries",
            "format=duration",
            "-of",
            "default=noprint_wrappers=1:nokey=1",
            str(path),
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"ffprobe failed for {path}: {result.stderr.strip()[-400:]}")
    return float(result.stdout.strip())


def _run(command: list[str]) -> None:
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"{command[0]} failed: {result.stderr.strip()[-400:]}"
        )


def ensure_audio(beats: dict[str, str] | None = None) -> None:
    """Build each narration beat's cached WAV with macOS say, skipping unchanged clips."""
    beats = beats if beats is not None else load_beats()
    AUDIO_DIR.mkdir(parents=True, exist_ok=True)
    for beat_id, spoken in beats.items():
        wav = audio_path(beat_id)
        stamp = wav.with_suffix(".sha256")
        digest = hashlib.sha256(
            f"{VOICE}|{SAY_RATE}|{spoken}".encode("utf-8")
        ).hexdigest()
        if wav.exists() and stamp.exists() and stamp.read_text() == digest:
            continue
        aiff = wav.with_suffix(".aiff")
        try:
            _run(["say", "-v", VOICE, "-r", str(SAY_RATE), "-o", str(aiff), spoken])
            _run(
                [
                    "ffmpeg",
                    "-nostdin",
                    "-y",
                    "-loglevel",
                    "error",
                    "-i",
                    str(aiff),
                    "-ar",
                    "44100",
                    "-ac",
                    "1",
                    "-c:a",
                    "pcm_s16le",
                    str(wav),
                ]
            )
        finally:
            aiff.unlink(missing_ok=True)
        stamp.write_text(digest)
        print(f"voice {beat_id}: {audio_duration(wav):.2f}s")


def speak(
    scene,
    beat_id: str,
    *animations,
    run_time: float = 1.2,
    gap: float = BEAT_GAP,
) -> float:
    """Start a narration beat, play its animation, then hold until the clip ends."""
    path = audio_path(beat_id)
    if not path.exists():
        raise FileNotFoundError(
            f"missing narration audio {path}; run: python video/style.py voice"
        )
    duration = audio_duration(path)
    scene.add_sound(str(path))
    played = 0.0
    if animations:
        played = min(run_time, duration)
        scene.play(*animations, run_time=played)
    remaining = duration + gap - played
    if remaining > 0:
        scene.wait(remaining)
    return duration


def voice_main() -> None:
    beats = load_beats()
    if not beats:
        raise SystemExit(f"no beats found in {NARRATION_FILE}")
    ensure_audio(beats)
    total = 0.0
    for beat_id in beats:
        duration = audio_duration(audio_path(beat_id))
        total += duration
        print(f"{beat_id}: {duration:.2f}s")
    print(f"speech total: {total:.2f}s over {len(beats)} beats")


if __name__ == "__main__":
    voice_main()
