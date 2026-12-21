<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# LakeIndex explainer video

A Manim Community Edition explainer for software engineers new to data engineering: what a query
reads, how Parquet and Iceberg metadata let it read less, and how LakeIndex plans and verifies a
safe layout change. The video is narrated with built-in macOS speech; no LaTeX distribution is
needed because every label uses `Text`/`Paragraph` only.

## Files

- `storyboard.md` — eight scenes, messages, visuals, target seconds and claim support.
- `narration.md` — beat-tagged spoken text with target and measured durations.
- `style.py` — shared palette, fonts, type scale, fixed arrows, layout assertions, narration
  generation, and `load_numbers()` (reads `evidence/numbers.json`).
- `scenes/` — one Manim scene per file (`Scene1Hook` … `Scene8Takeaways`; the lookup scene is `s6_lookup.py`).
- `render.sh` — render and concatenate either the low-quality preview or the 1080p30 final.

## Setup

Prerequisites: macOS, Python 3.12, ffmpeg/ffprobe, the Avenir Next and Menlo fonts, and Manim's
system libraries (pycairo, ffmpeg, pango, pkg-config; Python 3.12 here). Dependencies are pinned
in `requirements.txt`.

```bash
python3.12 -m venv video/.venv
video/.venv/bin/python -m pip install -r video/requirements.txt
```

The built-in narration uses macOS `say` with the Samantha voice at rate 140. Override it with
`LAKEINDEX_VOICE` (any installed `say` voice) and `LAKEINDEX_VOICE_RATE`.

## Render

```bash
./video/render.sh ql       # 480p15 preview with audio; writes out/ql/lakeindex-explainer-ql.mp4
./video/render.sh final    # 1920x1080, 30 fps, with audio; writes out/final/lakeindex-explainer-final.mp4
```

Each scene is rendered once, logged under `out/logs/`, and concatenated with ffmpeg. The final
render is opt-in; preview renders are the default. Each scene calls `style.assert_layout()` at its
key moments, so overlapping labels or off-frame groups stop the render.

## Content rules

- Measured figures appear in the evaluation scene and are loaded from `evidence/numbers.json`; the
  claims ledger is `paper/CLAIMS.md`. Teaching diagrams are labelled "Toy example".
- Set `RESULTS_PENDING = True` in `style.py` (or run with `LAKEINDEX_RESULTS_PENDING=1`) to
  replace the evaluation scene's measured panels with a "RESULTS PENDING" card and use the pending narration
  beat. No measured numbers are shown.
- Render outputs, generated audio, logs, virtual environments and caches are ignored by git.
- Python is allowed only inside `video/`; this directory is outside the sbt build.
