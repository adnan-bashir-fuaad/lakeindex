# Teach-back test — Gate S2 (sections 1–6)

Method: read only the slide text of `presentation/slides.pdf` (frames 1–43, no speaker notes)
as a software engineer who knows programming, APIs, SQL-as-a-user and git but has no
data-engineering background. List every term or step that is not followable from the slide text
alone, fix the slides, and re-read.

## Terms/steps that were not followable on the first read (and fixes)

| # | Where | Problem on first read | Fix applied |
|---|---|---|---|
| 1 | 4 | "S3-style object storage" and "GET bytes [a,b)" assumed cloud/HTTP vocabulary | Replaced with "like a cloud object store"; diagram says "read bytes [a,b)" |
| 2 | 5 | "metadata" and "schema evolution" used without a plain definition | Added "(changing columns safely)" and "metadata — data that describes the data"; early "statistics" replaced with "summary values" |
| 3 | 11 | "statistics" in the footer text/preview before slide 13 defines min/max statistics | Footer text says "summary values"; diagram label says "summaries"; min/max statistics is defined on slide 13 |
| 4 | 17 | "a catalog service performs the pointer swap" used catalog before slide 19 defined it | Changed to "a table service performs the pointer swap"; catalog is defined on slide 19 |
| 5 | 18 | "for scan planning" used scan planning before slide 20 defined it | Rephrased to "for filtering files before reading them" |
| 6 | 20 | Analogy limit mentioned partitions, sort orders and delete files before those terms were defined | Replaced with "more metadata (such as physical grouping and row order)"; definitions now come before use |
| 7 | 21 | "A rewrite may later physically remove deleted rows" used rewrite before slide 28 | Changed to "A later cleanup job may physically remove deleted rows" |
| 8 | 26, 37 | "parquet-mr" / "ColumnIndexFilter" assumed library knowledge | Slide 26 says "the Parquet reader that understands the page index"; slide 37 says "the Java Parquet library's ColumnIndexFilter" and "Iceberg Java API (TableScan)" |
| 9 | 36 | "Puffin blob" was unexplained jargon | Reworded to "an Iceberg Puffin side file"; notes cite `iceberg-puffin` |
| 10 | 13 | "NULL/NaN" used in the analogy limit without plain words | Added "(missing / not-a-number)" |
| 11 | 19 | "compare-and-swap" assumed concurrency knowledge | Diagram now says "compare-and-swap (swap only if unchanged)" |
| 12 | titles of 4, 11–13, 19, 28, 39 | Technical terms appeared in a frame title before the body definition, so a reader met the word first in the title | First definition is carried by `\newterm{...}` in the title/body; `make slides-lint` enforces the order |
| 13 | 10 | "row groups" plural in the definition did not count as defining the singular term used next | Text defines "a row group" singular, then uses it; lint passes |

## Re-read result

After the fixes, every technical term used in sections 1–6 is defined in plain words on first
appearance (and tracked in `presentation/glossary-terms.txt`), every analogy is labeled with
its limit, and `make slides-lint` passes (frame notes present; glossary order clean; no
TODO/placeholder markers). The remaining intentional non-claim text is the toy running example,
which carries "Toy example — not a measurement" on every diagram that uses it.
