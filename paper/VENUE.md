# VENUE.md — target venue, verified facts

All facts below were re-verified on the official sites on 2026-12-16 (access date in each line).
The brief's venue leads were treated as unverified until checked against these pages.

## Decision

- Primary target: **CIDR 2028** (user decision 2026-12-16, PLAN D38).
- Fallback: **PVLDB** rolling submission (facts for Volume 20 recorded below).

## CIDR 2028 — primary target

- **Call for papers: not published as of 2026-12-16.** `https://www.cidrdb.org/cidr2028/`,
  `https://www.cidrdb.org/cidr2028/index.html` and `https://www.cidrdb.org/cidr2028/cfp.html` all
  returned HTTP 404; the official home page lists editions only up to CIDR 2027
  (https://www.cidrdb.org/, accessed 2026-12-16). Re-check before planning the submission.
- No deadline, page limit, or template for CIDR 2028 can be stated until its call is published.

## CIDR 2027 — latest published call (working template; history, not 2028 facts)

Source for all items unless noted: https://www.cidrdb.org/cidr2027/cfp.html (accessed 2026-12-16).

- Submission deadline: August 4, 2026, 11:59pm Pacific Time (passed). Notification: October 6,
  2026. Camera-ready: December 4, 2026.
- Conference: January 24–27, 2027, Amsterdam, The Netherlands
  (https://www.cidrdb.org/cidr2027/index.html, accessed 2026-12-16).
- Two kinds of contributions: papers (at most 6 pages) and demos (video or description, at most
  6 pages). Each person may be an author/co-author of at most one submission of any kind.
- Page limit: "must not exceed 6 pages in length including all references and appendix". Final
  versions of accepted papers have no page limit and can be significantly expanded.
- Format: double-column ACM sigconf style
  (https://www.acm.org/publications/proceedings-template).
- Official LaTeX class: `cidr-2027.cls`, linked from the CFP; downloaded 2026-12-16 from
  https://www.cidrdb.org/cidr2027/cidr-2027.cls (93,495 bytes, SHA-256
  `f5fb0613b16d34828b94a3d26a7f60baa3103e31605f2ae65a08a06d2f623480`) and stored verbatim as
  `paper/cidr-2027.cls`. Never hand-edit it. Note: the class is a 2021 acmart v1.78 docstrip; with
  TeX Live 2026 it needs `hyperref` preloaded before `\documentclass` (the class loads an old
  hyperxmp-before-hyperref order that current hyperxmp rejects) — done in `paper/main.tex` with
  `\PassOptionsToPackage` + `\RequirePackage{hyperref}` so the official class stays unmodified.
- Review model: single-blind — authors must include names and affiliations on the first page.
- Submission site: https://cmt3.research.microsoft.com/CIDR2027.
- Camera-ready: CC-BY 4.0 copyright notice at the bottom left of the first page; the official
  class includes the notice (CFP, "Camera-Ready Guidelines").

## PVLDB — rolling fallback (Volume 20, 2027)

- Rolling deadline: submissions due the 1st of each month, 5:00 PM Pacific Time; abstract due the
  25th of the previous month; CMT opens on the 20th of the preceding month
  (https://www.vldb.org/pvldb/volumes/20/submission, accessed 2026-12-16).
- Volume 20: first deadline April 1, 2026; final deadline March 1, 2027; "no extensions will be
  granted" (same page). "Later papers go to the next volume" — check the next volume's page when
  relevant (same page; the brief's phrasing re-verified).
- Research-track caps for Volume 20: monthly submission cap of two papers per author; yearly cap
  of twelve (same page).
- Review model: single-blind; author names and affiliations must appear on page 1 (same page).
- Paper categories (https://www.vldb.org/pvldb/volumes/20/contributions, accessed 2026-12-16):
  Regular Research Papers; Experiment, Analysis & Benchmark (EA&B); Scalable Data Science (SDS);
  Vision Papers.
- Page limits (references excluded, "no limit on the number of pages used for them"; appendices
  and acknowledgements count toward the limit): Regular up to 12 pages; EA&B up to 12 pages;
  SDS up to 8 pages; Vision up to 6 pages; EA&B/SDS/Vision append a category tag to the title
  (https://vldb.org/2027/submission-guidelines.html, accessed 2026-12-16).
- Reproducibility: supplemental material in a publicly accessible archival repository with a URL
  at submission; for Volume 20 EA&B submissions "the initial submission must include a link to
  the full reproducibility package of all experiments, data, and artifacts" with meaningful
  instructions; EA&B papers are "required to make available all experimental data and related
  software" and must submit for reproducibility evaluation
  (https://vldb.org/2027/submission-guidelines.html and
  https://www.vldb.org/pvldb/volumes/20/submission, accessed 2026-12-16).
- Template: official VLDB template https://github.com/vldbproceedings/VLDB-Template (linked from
  https://www.vldb.org/pvldb/volumes/20/formatting, accessed 2026-12-16); formatting deviations
  ("missing copyright, reference format, artifact, etc.") can lead to desk rejection (same page).

## Template status (G1)

- `paper/main.tex` compiles with the official `cidr-2027.cls` under TeX Live 2026
  (`make paper`). CIDR 2028 template: pending the 2028 call.
- Note the CIDR page budget: 6 pages **including** references and appendix — materially tighter
  than the 12-pages-excluding-references budget the brief assumed for PVLDB. Re-plan the paper
  length at G4/G5 once the target and its rules are final.

## Backward timeline proposal (from the CIDR cadence; CIDR 2028 dates unverified)

Historical cadence only — CIDR 2027's deadline was Aug 4, 2026; a CIDR 2028 deadline in early
August 2027 is an assumption, to be replaced when the 2028 call is published.

| Date (assumed) | Milestone |
|---|---|
| 2026-12-16 | G1 done (this gate) |
| 2027-01-31 | G2 literature + gap statement done; refs.bib verified |
| 2027-03-31 | G3: `lakeindex-research` measurement driver, correctness gate, SF1 pilot, writer study |
| 2027-05-31 | G4: full sweeps, numbers.tex, one-page summary + thesis; user approves |
| 2027-07-31 | G5: paper + slides + repro package complete; freeze |
| ~2027-08-01 | assumed submission deadline (unverified) |

Fallback trigger: if the CIDR 2028 call is not published by mid-2027 or the target changes, the
PVLDB rolling route applies (Volume 20 final deadline March 1, 2027; later submissions go to the
next volume — check its page when needed).

## Author block

- Supplied by the user on 2026-12-16: Shekh Ahammed Adnan Bashir · CSE, BUET ·
  1018052026@grad.cse.buet.ac.bd. Set in `paper/main.tex`; `\city{Dhaka}` / `\country{Bangladesh}`
  added to satisfy the class and can be reworded on request. Target confirmed: CIDR 2028.
