#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Generate presentation/talk-script.md (English) from the Beamer speaker notes (Phase R-slides).
# The notes are the single source of truth; this script extracts title + \note per frame in deck
# order and converts the LaTeX to plain Markdown. Bengali translation lives separately in
# presentation/talk-script.bn.md (never in the Beamer source).
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

perl -CSD -0777 -e '
  use strict; use warnings;

  sub grab {
    my ($r) = @_;
    $$r =~ s/^\s*//;
    return "" unless $$r =~ s/^\{//;
    my $depth = 1;
    my $out = "";
    while (length($$r) && $depth > 0) {
      my $c = substr($$r, 0, 1, "");
      if ($c eq "\\") {
        my $n = substr($$r, 0, 1, "");
        $out .= "\\" . $n;
        next;
      }
      if ($c eq "{") { $depth++; $out .= $c; next; }
      if ($c eq "}") { $depth--; if ($depth > 0) { $out .= $c; } next; }
      $out .= $c;
    }
    return $out;
  }

  sub clean {
    my ($s) = @_;
    $s =~ s/\\newterm\{([^{}]*)\}/$1/g;
    $s =~ s/\\texttt\{([^{}]*)\}/$1/g;
    $s =~ s/\\textbf\{([^{}]*)\}/$1/g;
    $s =~ s/\\textit\{([^{}]*)\}/$1/g;
    $s =~ s/\\emph\{([^{}]*)\}/$1/g;
    $s =~ s/\\source\{[^{}]*\}//g;
    $s =~ s/\\cite\{[^}]*\}//g;
    $s =~ s/\$\\to\$/ -> /g;
    $s =~ s/\$\\times\$/ x /g;
    $s =~ s/\$\\approx\$/ ~ /g;
    $s =~ tr/\x24//d;
    $s =~ s/\\%/%/g;
    $s =~ s/\\_/_/g;
    $s =~ s/\\&/&/g;
    $s =~ s/\\ldots/.../g;
    $s =~ s/\\dots/.../g;
    $s =~ s/``/"/g;
    $s =~ s/\x27\x27/"/g;
    $s =~ s/\\-/ /g;
    $s =~ s/---/ - /g;
    $s =~ s/--/-/g;
    $s =~ s/[{}]//g;
    $s =~ s/\s+/ /g;
    $s =~ s/^ //;
    $s =~ s/ $//;
    return $s;
  }

  my @files = @ARGV;
  my %short = map { $_ => 1 }
    (1, 0, 9, 11, 13, 17, 20, 24, 25, 26, 27, 29, 32, 33, 34, 35, 37, 45, 46, 47, 49, 50,
     51, 52, 53, 55, 56);
  # Slide 2 is frame 1 of s1; the title is frame 0. Use explicit content-slide numbers below.
  my @short_content = (2, 9, 11, 13, 17, 20, 24, 25, 26, 27, 29, 32, 33, 34, 35, 37, 45, 46,
    47, 49, 50, 51, 52, 53, 55, 56);
  my %isshort = map { $_ => 1 } @short_content;

  my $out = "# Talk script (English)\n\n";
  $out .= "Generated from the Beamer speaker notes in `presentation/sections/` by\n";
  $out .= "`scripts/slides-script.sh` (main deck, slides 1-56). Slides marked *(short path)*\n";
  $out .= "form the ~20-minute `\\ifshort` variant. Every measured number quoted in the talk\n";
  $out .= "comes from the generated macros in `paper/data/numbers.tex`; the appendix notes live\n";
  $out .= "in `presentation/appendix/`.\n\n";

  my $slide = 0;
  for my $f (@files) {
    open my $fh, "<", $f or die "open $f: $!";
    my $t = do { local $/; <$fh> };
    close $fh;
    $t =~ s/(?<!\\)%.*$//mg;
    while ($t =~ /\\begin\{frame\}(.*?)\\end\{frame\}/sg) {
      my $body = $1;
      $slide++;
      my $title = "";
      if ($body =~ /\\titlepage/) {
        $title = "When Do Page Indexes Help Apache Iceberg?";
      } else {
        my $rest = $body;
        $rest =~ s/^\s*\[[^\]]*\]//;
        $rest =~ s/^\s*<[^>]*>//;
        $rest =~ s/^\s*//;
        if ($rest =~ /^\{/) { $title = grab(\$rest); }
        $title = "Slide $slide" if $title eq "";
      }
      my $note = "";
      if ($body =~ /\\note\s*\{/) {
        my $rest = $body;
        $rest =~ s/^.*?\\note\s*//s;
        $note = grab(\$rest);
      }
      $title = clean($title);
      $note = clean($note);
      my $mark = $isshort{$slide} ? " *(short path)*" : "";
      $out .= "## Slide $slide - $title$mark\n\n$note\n\n";
    }
  }
  open my $oh, ">", "presentation/talk-script.md" or die $!;
  print $oh $out;
  close $oh;
' presentation/deck.tex \
  presentation/sections/s1-problem.tex \
  presentation/sections/s2-data-eng.tex \
  presentation/sections/s3-iceberg.tex \
  presentation/sections/s4-pruning.tex \
  presentation/sections/s5-approach.tex \
  presentation/sections/s6-lakeindex.tex \
  presentation/sections/s7-results.tex \
  presentation/sections/s8-takeaways.tex

echo "presentation/talk-script.md"
