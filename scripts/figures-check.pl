#!/usr/bin/env perl
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# figures-check.pl — audit harness for the slide deck's TikZ diagrams (PLAN Phase F).
#
# Extracts every TikZ figure from presentation/sections/*.tex (including figures pulled in
# with \input, currently paper/figures/f3_funnel) and the two TikZ macros defined in
# presentation/preamble/macros.tex (\progress, \recapbox). Each figure is compiled on its own
# as a plain 16:9 Beamer frame (scripts/build-tex.sh's toolchain: pdflatex), every overlay page
# is rendered to a 1920x1080 PNG (plus a 480x270 gray raster for the edge check), and these
# checks run per figure:
#   (a) LaTeX log: Overfull/Underfull box and "Dimension too large" warnings;
#   (b) text-text overlap: word bounding boxes from pdftotext -bbox-layout;
#   (c) source lint: thick/very thick/ultra thick/line width outside the shared style file,
#       \resizebox/\scalebox/scale=/transform shape, absolute node coordinates (\node ... at
#       (...)), nodes without text width, the same draw path or node coordinate used more
#       than once (overlay redraw), and font sizes below \footnotesize;
#   (d) edge check: text/raster bounding boxes must stay inside the frame margins.
# It also builds the full deck (presentation/slides.pdf) and reports word-box overlaps on
# every slide page (toy labels and other text outside the TikZ blocks are caught there).
#
# Outputs:
#   presentation/figures/audit/render/<id>[-stepN].png   (1920x1080)
#   presentation/figures/audit/figures-check-report.md   (full detail)
#   target/figures-check/                                 (generated wrappers/logs, gitignored)
# Exit status: 0 when every check is clean, 1 otherwise.
#
# No Python, no shell-escape, TeX Live via the existing build-tex.sh recipe (D37/D42/D43).
use strict;
use warnings;
use utf8;
use FindBin qw($Bin);
use Cwd qw(abs_path);
use File::Path qw(make_path remove_tree);
use File::Basename qw(basename dirname);
use List::Util qw(min max);
use Encode qw(decode encode);

binmode(STDOUT, ':encoding(UTF-8)');

my $root = abs_path("$Bin/..");
chdir $root or die "chdir $root: $!";

my $pres       = "$root/presentation";
my $build      = "$root/target/figures-check";
my $audit_dir  = "$root/presentation/figures/audit";
my $render_dir = "$audit_dir/render";
my $report_md  = "$audit_dir/figures-check-report.md";
my $margin_pt  = 6.0;   # content must stay this far inside the 16:9 page on every side
my $skip_deck  = $ENV{FIGURES_CHECK_SKIP_DECK} ? 1 : 0;
my $quiet      = $ENV{FIGURES_CHECK_QUIET} ? 1 : 0;

make_path("$root/target");
remove_tree($build) if -d $build;
make_path($build);
remove_tree($render_dir) if -d $render_dir;
make_path($render_dir);
make_path($audit_dir);

# ---------------------------------------------------------------------------------------------
# Small helpers

sub slurp {
    my ($path) = @_;
    open my $fh, '<:encoding(UTF-8)', $path or die "open $path: $!";
    local $/;
    my $t = <$fh>;
    close $fh;
    return $t;
}

sub rel_path {
    my ($abs) = @_;
    my $r = abs_path($abs);
    $r =~ s{^\Q$root\E/}{};
    return $r;
}

sub line_of {
    my ($text, $off) = @_;
    my $sub = substr($text, 0, $off);
    my $n = ($sub =~ tr/\n//);
    return $n + 1;
}

sub strip_comments {
    my ($s) = @_;
    my $out = $s;
    $out =~ s/(?<!\\)%.*$//mg;
    return $out;
}

sub balanced_delim {
    my ($s, $i, $open, $close) = @_;
    my $n = length($s);
    $i++ while $i < $n && substr($s, $i, 1) =~ /\s/;
    die "expected $open in figure source" unless substr($s, $i, 1) eq $open;
    my $start = $i;
    my $depth = 0;
    my $brace = 0;
    my $j = $i;
    while ($j < $n) {
        my $c = substr($s, $j, 1);
        if ($c eq '\\') { $j += 2; next; }
        if ($brace == 0 && $c eq $open) { $depth++; }
        elsif ($brace == 0 && $c eq $close) {
            $depth--;
            if ($depth == 0) {
                return (substr($s, $start + 1, $j - $start - 1), $j + 1, $start);
            }
        }
        elsif ($c eq '{') { $brace++; }
        elsif ($c eq '}') { $brace-- if $brace > 0; }
        $j++;
    }
    die "unbalanced $open...$close";
}

sub balanced_brace {
    my ($s, $i) = @_;
    return balanced_delim($s, $i, '{', '}');
}

sub balanced_bracket {
    my ($s, $i) = @_;
    return balanced_delim($s, $i, '[', ']');
}

sub tikz_blocks {
    my ($text) = @_;
    my @out;
    my $p = 0;
    my $bs = '\begin{tikzpicture}';
    my $es = '\end{tikzpicture}';
    while (($p = index($text, $bs, $p)) >= 0) {
        my $e = index($text, $es, $p);
        last if $e < 0;
        $e += length($es);
        push @out, { start => $p, end => $e, body => substr($text, $p, $e - $p) };
        $p = $e;
    }
    return @out;
}

sub column_spans {
    my ($body) = @_;
    my @cols;
    my $p = 0;
    my $bs = '\begin{column}';
    my $es = '\end{column}';
    while (($p = index($body, $bs, $p)) >= 0) {
        my $q = $p + length($bs);
        $q++ while $q < length($body) && substr($body, $q, 1) =~ /\s/;
        if (substr($body, $q, 1) eq '{') {
            my ($width, $next) = balanced_brace($body, $q);
            my $e = index($body, $es, $next);
            last if $e < 0;
            $e += length($es);
            push @cols, { start => $p, end => $e, width => $width };
            $p = $e;
        } else {
            $p += length($bs);
        }
    }
    return @cols;
}

sub width_for_offset {
    my ($off, $cols) = @_;
    for my $c (@$cols) {
        return $c->{width} if $off >= $c->{start} && $off < $c->{end};
    }
    return undef;
}

sub clean_title {
    my ($t) = @_;
    $t =~ s/\\newterm\{([^{}]*)\}/$1/g;
    $t =~ s/\$\\to\$/→/g;
    $t =~ s/\$\\approx\$/≈/g;
    $t =~ s/``/"/g;
    $t =~ s/''/"/g;
    $t =~ s/\$/ /g;
    $t =~ s/\s+/ /g;
    $t =~ s/^\s+|\s+$//g;
    return $t;
}

# ---------------------------------------------------------------------------------------------
# Extraction

my @figures;
my %seen_ids;
my %macro_frames = (progress => [], recapbox => []);
my @recap_args;

my @sections = sort glob("$pres/sections/*.tex");
for my $path (@sections) {
    my $text = slurp($path);
    my $rel  = rel_path($path);
    (my $sec_tag = basename($path)) =~ s/\.tex$//;
    (my $short = $sec_tag) =~ s/[-_].*$//;
    my $fs = 0;
    while (($fs = index($text, '\begin{frame}', $fs)) >= 0) {
        my $body_start = $fs + length('\begin{frame}');
        my $fend = index($text, '\end{frame}', $body_start);
        last if $fend < 0;
        my $body = substr($text, $body_start, $fend - $body_start);
        my $frame_line = line_of($text, $fs);

        # frame title: skip optional [...] then read {...}
        my $ti = 0;
        $ti++ while $ti < length($body) && substr($body, $ti, 1) =~ /\s/;
        if (substr($body, $ti, 1) eq '[') {
            my (undef, $next) = balanced_bracket($body, $ti);
            $ti = $next;
            $ti++ while $ti < length($body) && substr($body, $ti, 1) =~ /\s/;
        }
        my $title = '';
        if (substr($body, $ti, 1) eq '{') {
            my ($arg) = balanced_brace($body, $ti);
            $title = clean_title($arg);
        }

        # macro invocations (for the frame lists in AUDIT and the recapbox sample)
        pos($body) = undef;
        while ($body =~ /\\progress\s*\{/g) {
            my $brace = $+[0] - 1;
            push @{ $macro_frames{progress} }, {
                source => $rel, line => line_of($text, $body_start + $-[0]), title => $title };
        }
        pos($body) = undef;
        while ($body =~ /\\recapbox\s*\{/g) {
            my $brace = $+[0] - 1;
            my ($arg) = balanced_brace($body, $brace);
            push @recap_args, $arg;
            push @{ $macro_frames{recapbox} }, {
                source => $rel, line => line_of($text, $body_start + $-[0]), title => $title };
        }
        pos($body) = undef;

        my @cols = column_spans($body);

        # inline tikzpicture environments
        for my $b (tikz_blocks($body)) {
            my $abs_off = $body_start + $b->{start};
            my $line = line_of($text, $abs_off);
            my $id = sprintf("%s-L%d", $short, $line);
            while ($seen_ids{$id}++) { $id .= "b"; }
            push @figures, {
                id             => $id,
                kind           => 'inline',
                source         => $rel,
                source_line    => $line,
                frame          => $title,
                frame_line     => $frame_line,
                column_width   => width_for_offset($b->{start}, \@cols),
                render_content => $b->{body},
                lint_content   => $b->{body},
                frames         => [ { source => $rel, line => $frame_line, title => $title } ],
            };
        }

        # \input{...} figures (e.g. the paper's shared funnel figure)
        pos($body) = undef;
        while ($body =~ /\\input\{([^}]+)\}/g) {
            my $arg = $1;
            my $ioff = $-[0];
            my $target = "$pres/$arg";
            $target .= '.tex' unless -f $target;
            next unless -f $target;
            my $ttext = slurp($target);
            my @tblocks = tikz_blocks($ttext);
            next unless @tblocks;
            my $tb = $tblocks[0];
            (my $base = basename($target)) =~ s/\.tex$//;
            my $id = "paper-$base";
            while ($seen_ids{$id}++) { $id .= "b"; }
            push @figures, {
                id             => $id,
                kind           => 'input',
                source         => rel_path($target),
                source_line    => line_of($ttext, $tb->{start}),
                frame          => $title,
                frame_line     => $frame_line,
                column_width   => width_for_offset($ioff, \@cols),
                render_content => $tb->{body},
                lint_content   => $tb->{body},
                frames         => [ {
                    source => $rel, line => $frame_line, title => $title,
                    include_line => line_of($text, $body_start + $ioff),
                } ],
            };
        }
        pos($body) = undef;

        $fs = $fend + length('\end{frame}');
    }
}

# TikZ macros in preamble/macros.tex (progress bar and recap box)
{
    my $macro_path = "$pres/preamble/macros.tex";
    my $mtext = slurp($macro_path);
    my $mrel  = rel_path($macro_path);
    for my $b (tikz_blocks($mtext)) {
        my $pre = substr($mtext, 0, $b->{start});
        (my $name = '') = ($pre =~ /(?:^|\n)\s*\\(?:re)?newcommand\s*\{\\([A-Za-z]+)\}/g);
        # take the last \newcommand before this tikzpicture
        my $last = '';
        while ($pre =~ /\\newcommand\s*\{\\([A-Za-z]+)\}/g) { $last = $1; }
        $name = $last;
        next unless $name eq 'progress' || $name eq 'recapbox';
        my $id = "macro-$name";
        my $render;
        if ($name eq 'progress') {
            $render = '\progress{1}';
        } else {
            my $long = '';
            for my $a (@recap_args) { $long = $a if length($a) > length($long); }
            $long ||= 'One sentence.';
            $render = "\\recapbox{$long}";
        }
        push @figures, {
            id             => $id,
            kind           => 'macro',
            source         => $mrel,
            source_line    => line_of($mtext, $b->{start}),
            frame          => '(macro definition)',
            frame_line     => undef,
            column_width   => undef,
            render_content => $render,
            lint_content   => $b->{body},
            frames         => $macro_frames{$name},
        };
    }
}

# ---------------------------------------------------------------------------------------------
# Source lint

# Styles in the shared library that supply a text width (directly or by inheritance) satisfy
# the "node has text width" rule; figures never redefine styles locally.
my $STYLE_FILE = "$pres/preamble/tikz-styles.tex";
my $STYLE_HAS_TW = {};
if (-f $STYLE_FILE) {
    my $st = strip_comments(slurp($STYLE_FILE));
    my %defn;
    while ($st =~ /(?<![A-Za-z])([A-Za-z][A-Za-z0-9_]*)\/\.style\s*=\s*\{/g) {
        my $name = $1;
        my $brace = $+[0] - 1;
        my ($body) = balanced_brace($st, $brace);
        $defn{$name} = $body;
    }
    my $changed = 1;
    while ($changed) {
        $changed = 0;
        for my $n (keys %defn) {
            next if $STYLE_HAS_TW->{$n};
            if ($defn{$n} =~ /\btext\s+width\s*=/) { $STYLE_HAS_TW->{$n} = 1; $changed = 1; next; }
            for my $n2 (keys %$STYLE_HAS_TW) {
                if ($defn{$n} =~ /(?<![A-Za-z0-9_])$n2(?![A-Za-z0-9_])/) {
                    $STYLE_HAS_TW->{$n} = 1; $changed = 1; last;
                }
            }
        }
    }
}

sub opts_have_text_width {
    my ($opts) = @_;
    return 1 if $opts =~ /\btext\s+width\s*=/;
    for my $s (keys %$STYLE_HAS_TW) {
        return 1 if $opts =~ /(?<![A-Za-z0-9_])$s(?![A-Za-z0-9_])/;
    }
    return 0;
}

sub scan_nodes {
    my ($content) = @_;
    my @nodes;
    pos($content) = undef;
    my $n = length($content);
    while (1) {
        last unless $content =~ /\\node\b/g;
        my $start = $-[0];
        my $i = $+[0];
        $i++ while $i < $n && substr($content, $i, 1) =~ /\s/;
        my $opts = '';
        if ($i < $n && substr($content, $i, 1) eq '[') {
            my ($o, $next) = balanced_bracket($content, $i);
            $opts = $o;
            $i = $next;
        }
        my $j = $i;
        my $depth = 0;
        while ($j < $n) {
            my $c = substr($content, $j, 1);
            if ($c eq '\\') { $j += 2; next; }
            if ($c eq '{') { $depth++; }
            elsif ($c eq '}') { $depth-- if $depth > 0; }
            elsif ($c eq ';' && $depth == 0) { last; }
            $j++;
        }
        $j = $n - 1 if $j >= $n;
        my $stmt = substr($content, $start, $j - $start + 1);
        my $rest = substr($content, $i, $j - $i);

        # placement part = before the first top-level brace group (the node text)
        my $k = $i;
        my $bd = 0;
        my $firstbrace = -1;
        while ($k < $j) {
            my $c = substr($content, $k, 1);
            if ($c eq '\\') { $k += 2; next; }
            if ($c eq '{') {
                if ($bd == 0) { $firstbrace = $k; last; }
                $bd++;
            } elsif ($c eq '}') { $bd-- if $bd > 0; }
            $k++;
        }
        my $place = $firstbrace >= 0 ? substr($content, $i, $firstbrace - $i) : $rest;
        my $text = '';
        if ($firstbrace >= 0) {
            my ($t) = balanced_brace($content, $firstbrace);
            $text = $t;
        }
        push @nodes, {
            start => $start,
            stmt  => $stmt,
            opts  => $opts,
            place => $place,
            text  => $text,
        };
        pos($content) = $j + 1;
    }
    return @nodes;
}

sub scan_draw_statements {
    my ($content) = @_;
    my @stmts;
    pos($content) = undef;
    my $n = length($content);
    while (1) {
        last unless $content =~ /\\(?:filldraw|shadedraw|fill|draw|path|shade)\b/g;
        my $start = $-[0];
        my $j = $+[0];
        my $depth = 0;
        while ($j < $n) {
            my $c = substr($content, $j, 1);
            if ($c eq '\\') { $j += 2; next; }
            if ($c eq '{') { $depth++; }
            elsif ($c eq '}') { $depth-- if $depth > 0; }
            elsif ($c eq ';' && $depth == 0) { last; }
            $j++;
        }
        $j = $n - 1 if $j >= $n;
        push @stmts, substr($content, $start, $j - $start + 1);
        pos($content) = $j + 1;
    }
    return @stmts;
}

sub lint_source {
    my ($content) = @_;
    my %f = (
        thick => [], linewidth => [], scale => [], abs => [],
        notextwidth => [], dup_path => [], dup_coord => [], font => [],
    );
    my $c = strip_comments($content);

    while ($c =~ /(?<![A-Za-z])(thick|very\s+thick|ultra\s+thick)(?![A-Za-z])/g) {
        my $m = $1;
        push @{ $f{thick} }, $m;
    }
    while ($c =~ /\bline\s+width\b/g) {
        push @{ $f{linewidth} }, 'line width';
    }
    while ($c =~ /\\(?:resizebox|scalebox)\b|\bscale\s*=|\btransform\s+shape\b/g) {
        push @{ $f{scale} }, $&;
    }
    while ($c =~ /\\(?:tiny|scriptsize)\b/g) {
        push @{ $f{font} }, $&;
    }

    my @nodes = scan_nodes($c);
    my %coord_count;
    for my $node (@nodes) {
        if ($node->{place} =~ /\bat\s*\(([^)]*)\)/) {
            my $coord = $1;
            my $is_named = ($coord =~ /^\s*[A-Za-z][A-Za-z0-9_.]*\s*$/);
            if (!$is_named && $coord =~ /[0-9]/) {
                push @{ $f{abs} }, ($node->{text} =~ /(\S+(?:\s+\S+){0,3})/ ? $1 : 'node');
            }
        }
        unless (opts_have_text_width($node->{opts})) {
            my $snippet = $node->{text};
            $snippet =~ s/\s+/ /g;
            $snippet = substr($snippet, 0, 34);
            push @{ $f{notextwidth} }, $snippet;
        }
        if ($node->{place} =~ /\bat\s*\(([^)]*)\)/) {
            my $coord = $1;
            $coord =~ s/\s+//g;
            push @{ $f{dup_coord} }, $coord if ++$coord_count{$coord} == 2;
        }
    }

    my %drawn;
    for my $stmt (scan_draw_statements($c)) {
        (my $norm = $stmt) =~ s/\s+/ /g;
        push @{ $f{dup_path} }, $norm if ++$drawn{$norm} == 2;
    }
    return \%f;
}

# ---------------------------------------------------------------------------------------------
# Build wrappers, compile, render and analyze

my $PREAMBLE = <<'TEX';
% Generated by scripts/figures-check.pl — do not edit.
\PassOptionsToClass{aspectratio=169}{beamer}
\documentclass{beamer}
\usepackage{tikz}
\usepackage{pgfplots}
\usepackage{natbib}
\setcitestyle{numbers,square}
\pgfplotsset{compat=1.18}
\input{preamble/theme}
\input{preamble/tikz-styles}
\input{preamble/macros}
\providecommand{\datadir}{../paper/data}
\input{../paper/data/numbers}
\pdfstringdefDisableCommands{\def\translate#1{#1}}
TEX

sub write_wrapper {
    my ($fig) = @_;
    my $col = $fig->{column_width};
    my $body = "\\begin{frame}[plain]\n\\centering\n";
    $body .= "\\begin{minipage}{$col}\n\\centering\n" if defined $col && length $col;
    $body .= $fig->{render_content};
    $body .= "\n\\end{minipage}\n" if defined $col && length $col;
    $body .= "\\end{frame}\n";
    my $tex = "$PREAMBLE\\begin{document}\n$body\\end{document}\n";
    my $file = "$build/$fig->{id}.tex";
    open my $fh, '>:encoding(UTF-8)', $file or die "write $file: $!";
    print $fh $tex;
    close $fh;
    return $file;
}

sub run_pdftotext_bbox {
    my ($pdf, $page) = @_;
    open my $fh, '-|', 'pdftotext', '-f', $page, '-l', $page, '-bbox-layout', $pdf, '-'
        or die "pdftotext: $!";
    local $/;
    my $xml = <$fh>;
    close $fh;
    return '' unless defined $xml;
    return $xml;
}

sub parse_words {
    my ($xml) = @_;
    my ($pw, $ph) = (453.543, 255.118);
    if ($xml =~ /<page\s+width="([\d.]+)"\s+height="([\d.]+)"/) {
        ($pw, $ph) = ($1, $2);
    }
    my @words;
    while ($xml =~ /<word\s+xMin="([\d.]+)"\s+yMin="([\d.]+)"\s+xMax="([\d.]+)"\s+yMax="([\d.]+)">(.*?)<\/word>/g) {
        my ($x0, $y0, $x1, $y1, $t) = ($1, $2, $3, $4, $5);
        $t = decode('UTF-8', $t);
        $t =~ s/&amp;/&/g; $t =~ s/&lt;/</g; $t =~ s/&gt;/>/g; $t =~ s/&#(\d+);/chr($1)/ge;
        push @words, { x0 => $x0, y0 => $y0, x1 => $x1, y1 => $y1, t => $t };
    }
    return (\@words, $pw, $ph);
}

sub text_overlaps {
    my ($words) = @_;
    my @ov;
    my $n = scalar @$words;
    for my $i (0 .. $n - 1) {
        my $a = $words->[$i];
        for my $j ($i + 1 .. $n - 1) {
            my $b = $words->[$j];
            # List-marker glyphs (bullets) get a tall font box in pdftotext and sit in
            # consecutive lines; their ink never overlaps, so skip marker-only words.
            next if $a->{t} =~ /^[\x{2022}\x{25E6}\x{2023}\x{25AA}\x{25CF}\x{2219}\x{00B7}]+$/
                 || $b->{t} =~ /^[\x{2022}\x{25E6}\x{2023}\x{25AA}\x{25CF}\x{2219}\x{00B7}]+$/;
            my $ox = min($a->{x1}, $b->{x1}) - max($a->{x0}, $b->{x0});
            my $oy = min($a->{y1}, $b->{y1}) - max($a->{y0}, $b->{y0});
            next unless $ox > 0.4 && $oy > 0.4;
            my $area = $ox * $oy;
            next unless $area > 1.0;
            push @ov, { a => $a, b => $b, ox => $ox, oy => $oy, area => $area };
        }
    }
    return @ov;
}

sub edge_issues_text {
    my ($words, $pw, $ph, $margin) = @_;
    my @e;
    for my $w (@$words) {
        my $side = '';
        $side .= 'left '   if $w->{x0} < $margin;
        $side .= 'right '  if $w->{x1} > $pw - $margin;
        $side .= 'top '    if $w->{y0} < $margin;
        $side .= 'bottom ' if $w->{y1} > $ph - $margin;
        if ($side) {
            push @e, sprintf("text '%s' outside %smargin (x %.1f..%.1f, y %.1f..%.1f of %.1fx%.1f)",
                $w->{t}, $side, $w->{x0}, $w->{x1}, $w->{y0}, $w->{y1}, $pw, $ph);
        }
    }
    return @e;
}

sub pgm_bbox {
    my ($file) = @_;
    open my $fh, '<:raw', $file or return;
    local $/;
    my $data = <$fh>;
    close $fh;
    return unless defined $data;
    return unless $data =~ /\AP5\s+(\d+)\s+(\d+)\s+(\d+)\s/s;
    my ($w, $h, $maxv) = ($1, $2, $3);
    my $hlen = $+[0];
    my $pix = substr($data, $hlen);
    my ($minx, $miny, $maxx, $maxy) = ($w, $h, -1, -1);
    my $thresh = 248;
    for my $y (0 .. $h - 1) {
        my @row = unpack('C*', substr($pix, $y * $w, $w));
        for my $x (0 .. $w - 1) {
            if ($row[$x] < $thresh) {
                $minx = $x if $x < $minx;
                $maxx = $x if $x > $maxx;
                $miny = $y if $y < $miny;
                $maxy = $y if $y > $maxy;
            }
        }
    }
    return if $maxx < 0;
    return ($w, $h, $minx, $miny, $maxx, $maxy);
}

sub edge_issues_raster {
    my ($pgm, $pw, $ph, $margin) = @_;
    my ($w, $h, $minx, $miny, $maxx, $maxy) = pgm_bbox($pgm);
    return () unless defined $w;
    my $sx = $pw / $w;
    my $sy = $ph / $h;
    my $x0 = $minx * $sx;
    my $x1 = ($maxx + 1) * $sx;
    my $y0 = $miny * $sy;
    my $y1 = ($maxy + 1) * $sy;
    my @e;
    my $side = '';
    $side .= 'left '   if $x0 < $margin;
    $side .= 'right '  if $x1 > $pw - $margin;
    $side .= 'top '    if $y0 < $margin;
    $side .= 'bottom ' if $y1 > $ph - $margin;
    if ($side) {
        push @e, sprintf("drawing outside %smargin (bbox %.1f..%.1f x %.1f..%.1f of %.1fx%.1f)",
            $side, $x0, $x1, $y0, $y1, $pw, $ph);
    }
    return @e;
}

sub analyze_page {
    my ($pdf, $page, $pgm) = @_;
    my $xml = run_pdftotext_bbox($pdf, $page);
    my ($words, $pw, $ph) = parse_words($xml);
    my @ov = text_overlaps($words);
    my @edge = (edge_issues_text($words, $pw, $ph, $margin_pt),
                edge_issues_raster($pgm, $pw, $ph, $margin_pt));
    $pgm =~ s/\Q$build\E\///;
    return { overlaps => \@ov, edge => \@edge, pw => $pw, ph => $ph, nwords => scalar @$words };
}

my @results;
for my $fig (@figures) {
    my $id = $fig->{id};
    write_wrapper($fig);
    my $tex = "$build/$id.tex";
    my $out = "$build/$id.pdflatex.out";
    my $cmd = "cd " . shq($pres) . " && pdflatex -interaction=nonstopmode -halt-on-error -file-line-error "
            . "-output-directory=" . shq($build) . " " . shq($tex) . " > " . shq($out) . " 2>&1";
    my $rc = system($cmd);
    my $pdf = "$build/$id.pdf";
    my $log = "$build/$id.log";
    my @warn;
    my $compile_error = '';
    if ($rc != 0 || !-f $pdf) {
        my $tail = '';
        if (-f $out) {
            my $tmp = slurp($out);
            my @lines = split /\n/, $tmp;
            $tail = join(' | ', @lines[-min(6, scalar @lines) .. -1]);
        }
        $compile_error = "pdflatex exit " . ($rc >> 8) . ($tail ? ": $tail" : "");
    }
    if (-f $log) {
        my $lt = slurp($log);
        for my $line (split /\n/, $lt) {
            push @warn, $line if $line =~ /(?:Overfull|Underfull) \\[hv]box|Dimension too large/;
        }
    }
    my $pages = 0;
    if (-f $pdf) {
        open my $pinfo, '-|', 'pdfinfo', $pdf or die "pdfinfo: $!";
        local $/;
        my $info = <$pinfo>;
        close $pinfo;
        $pages = $1 if defined $info && $info =~ /^Pages:\s+(\d+)/m;
    }
    my (@pngs, @page_results);
    for my $p (1 .. $pages) {
        my $suffix = $pages > 1 ? "-step$p" : "";
        my $prefix = "$render_dir/$id$suffix";
        system('pdftoppm', '-f', $p, '-l', $p, '-singlefile',
               '-scale-to-x', '1920', '-scale-to-y', '1080', '-png', $pdf, $prefix);
        push @pngs, "$prefix.png";
        my $pgmprefix = "$build/$id-p$p";
        system('pdftoppm', '-f', $p, '-l', $p, '-singlefile',
               '-gray', '-scale-to-x', '480', '-scale-to-y', '270', $pdf, $pgmprefix);
        my $pgm = "$pgmprefix.pgm";
        my $pr = analyze_page($pdf, $p, $pgm);
        push @page_results, $pr;
    }
    my $lint = lint_source($fig->{lint_content});
    my %lint_count = map { $_ => scalar @{ $lint->{$_} } } keys %$lint;
    push @results, {
        fig => $fig, rc => $rc, compile_error => $compile_error, pdf => $pdf,
        pages => $pages, pngs => \@pngs, warn => \@warn, page_results => \@page_results,
        lint => $lint, lint_count => \%lint_count,
    };

    my $fail = (result_failed($results[-1])) ? 'FAIL' : 'PASS';
    if (!$quiet) {
        my $ov = 0; my $edge = 0;
        $ov += scalar @{ $_->{overlaps} } for @page_results;
        $edge += scalar @{ $_->{edge} } for @page_results;
        printf("[%s] %-28s pages=%d warn=%d overlap=%d edge=%d lint{thick=%d,linewidth=%d,scale=%d,abs=%d,notext=%d,dupPath=%d,dupCoord=%d,font=%d}%s\n",
            $fail, $id, $pages, scalar @warn, $ov, $edge,
            (map { $lint_count{$_} // 0 }
                qw(thick linewidth scale abs notextwidth dup_path dup_coord font)),
            ($compile_error ne '' ? " COMPILE_ERROR: $compile_error" : ''));
    }
}

# ---------------------------------------------------------------------------------------------
# Full-deck text-overlap check (toy labels and frame-level text are outside TikZ blocks)

my @deck_issues;
my $deck_pdf = "$pres/slides.pdf";
my $deck_build_ok = 0;
my $deck_pages = 0;
if (!$skip_deck) {
    my $out = "$build/deck-build.out";
    my $rc = system("bash scripts/build-tex.sh presentation/slides.tex > " . shq($out) . " 2>&1");
    $deck_build_ok = ($rc == 0 && -f $deck_pdf) ? 1 : 0;
    if ($deck_build_ok) {
        open my $pinfo, '-|', 'pdfinfo', $deck_pdf or die $!;
        local $/;
        my $info = <$pinfo>;
        close $pinfo;
        $deck_pages = $1 if defined $info && $info =~ /^Pages:\s+(\d+)/m;
        for my $p (1 .. $deck_pages) {
            my $xml = run_pdftotext_bbox($deck_pdf, $p);
            my ($words) = parse_words($xml);
            my @ov = text_overlaps($words);
            for my $o (@ov) {
                push @deck_issues, sprintf("slide page %d: '%s' overlaps '%s' (%.1f x %.1f pt)",
                    $p, $o->{a}{t}, $o->{b}{t}, $o->{ox}, $o->{oy});
            }
        }
    }
}

# ---------------------------------------------------------------------------------------------
# Markdown report

open my $rfh, '>:encoding(UTF-8)', $report_md or die "write $report_md: $!";
print $rfh "# figures-check report\n\n";
print $rfh "Generated by `make figures-check` (scripts/figures-check.pl). Toolchain: TeX Live "
         . "via pdflatex, pdftoppm, pdftotext (D37/D42/D43). Renders are 1920x1080 PNGs in "
         . "`presentation/figures/audit/render/`.\n\n";

my ($n_fig, $n_pages, $n_warn, $n_ov, $n_edge, $n_lint) = (0, 0, 0, 0, 0, 0);
for my $r (@results) {
    $n_fig++;
    $n_pages += $r->{pages};
    $n_warn += scalar @{ $r->{warn} };
    for my $pr (@{ $r->{page_results} }) {
        $n_ov += scalar @{ $pr->{overlaps} };
        $n_edge += scalar @{ $pr->{edge} };
    }
    $n_lint += scalar grep { $r->{lint_count}{$_} } keys %{ $r->{lint_count} };
}
print $rfh "## Summary\n\n";
print $rfh "- figures extracted: $n_fig ($n_pages rendered pages)\n";
print $rfh "- figures with LaTeX box/Dimension warnings: $n_warn\n";
print $rfh "- text-text overlap pairs: $n_ov\n";
print $rfh "- edge findings: $n_edge\n";
print $rfh "- source-lint findings (outside shared style file): "
         . "thick=" . count_lint(\@results, 'thick')
         . ", line width=" . count_lint(\@results, 'linewidth')
         . ", scale/transform=" . count_lint(\@results, 'scale')
         . ", absolute node=" . count_lint(\@results, 'abs')
         . ", node without text width=" . count_lint(\@results, 'notextwidth')
         . ", duplicate path=" . count_lint(\@results, 'dup_path')
         . ", duplicate node coord=" . count_lint(\@results, 'dup_coord')
         . ", font below footnotesize=" . count_lint(\@results, 'font') . "\n";
print $rfh "- full deck: " . ($skip_deck ? "not checked (FIGURES_CHECK_SKIP_DECK=1)" :
        ($deck_build_ok ? "$deck_pages pages built; " . scalar(@deck_issues) . " text-overlap pairs"
                        : "build failed (see target/figures-check/deck-build.out)")) . "\n\n";

print $rfh "## Figures\n\n";
for my $r (@results) {
    my $f = $r->{fig};
    my $id = $f->{id};
    my $status = result_failed($r) ? 'FAIL' : 'PASS';
    print $rfh "### $id — $status\n\n";
    print $rfh "- source: `$f->{source}:$f->{source_line}`";
    print $rfh " (frame `$f->{frame}`" . (defined $f->{frame_line} ? ", line $f->{frame_line}" : '') . ")";
    print $rfh "\n- kind: $f->{kind}";
    print $rfh "; column context: `$f->{column_width}`" if defined $f->{column_width};
    print $rfh "; overlay pages: $r->{pages}\n";
    if (@{ $f->{frames} }) {
        my @fs = map { "$_->{title}" . (defined $_->{include_line} ? " (included at line $_->{include_line})" : "") } @{ $f->{frames} };
        print $rfh "- frame(s): " . join('; ', @fs) . "\n";
    }
    for my $p (0 .. $#{ $r->{pngs} }) {
        print $rfh "- PNG page " . ($p + 1) . ": `" . rel_path($r->{pngs}[$p]) . "`\n";
    }
    if ($r->{compile_error} ne '') { print $rfh "- COMPILE ERROR: $r->{compile_error}\n"; }
    if (@{ $r->{warn} }) {
        print $rfh "- LaTeX log warnings (" . scalar(@{ $r->{warn} }) . "):\n";
        print $rfh "  - $_\n" for @{ $r->{warn} };
    } else { print $rfh "- LaTeX log: clean\n"; }
    for my $p (0 .. $#{ $r->{page_results} }) {
        my $pr = $r->{page_results}[$p];
        for my $o (@{ $pr->{overlaps} }) {
            print $rfh sprintf("- overlap page %d: '%s' vs '%s' (%.1f x %.1f pt)\n",
                $p + 1, $o->{a}{t}, $o->{b}{t}, $o->{ox}, $o->{oy});
        }
        for my $e (@{ $pr->{edge} }) {
            print $rfh "- edge page " . ($p + 1) . ": $e\n";
        }
    }
    my @lint_lines;
    for my $k (qw(thick linewidth scale abs notextwidth dup_path dup_coord font)) {
        next unless @{ $r->{lint}{$k} };
        my @items = @{ $r->{lint}{$k} };
        my $show = join(', ', map { s/\s+/ /g; length($_) > 70 ? substr($_, 0, 67) . '...' : $_ } @items);
        push @lint_lines, "$k (" . scalar(@items) . "): $show";
    }
    if (@lint_lines) {
        print $rfh "- source lint:\n";
        print $rfh "  - $_\n" for @lint_lines;
    } else { print $rfh "- source lint: clean\n"; }
    print $rfh "\n";
}

print $rfh "## Full deck text-overlap check\n\n";
if ($skip_deck) {
    print $rfh "Skipped (FIGURES_CHECK_SKIP_DECK=1).\n";
} elsif (!$deck_build_ok) {
    print $rfh "Deck build failed; see `target/figures-check/deck-build.out`.\n";
} elsif (!@deck_issues) {
    print $rfh "Clean ($deck_pages pages, 0 overlapping word pairs).\n";
} else {
    print $rfh "$deck_pages pages, " . scalar(@deck_issues) . " overlapping word pairs:\n\n";
    print $rfh "- $_\n" for @deck_issues;
}
close $rfh;

# ---------------------------------------------------------------------------------------------
# Summary output and exit status

my $total_fail = 0;
for my $r (@results) {
    my $bad = result_failed($r);
    $total_fail++ if $bad;
}
my $deck_fail = (!$skip_deck && (!$deck_build_ok || @deck_issues)) ? 1 : 0;
if (!$quiet) {
    print "\n";
    print "figures-check: $n_fig figures, $n_pages pages; "
        . ($total_fail ? "$total_fail figure(s) with findings" : "all figures clean") . "; "
        . ($skip_deck ? "deck check skipped" :
           $deck_build_ok ? "deck: $deck_pages pages, " . scalar(@deck_issues) . " text-overlap pair(s)"
                          : "deck build FAILED") . "\n";
    print "figures-check: report -> " . rel_path($report_md) . "\n";
}
exit(($total_fail || $deck_fail) ? 1 : 0);

# ---------------------------------------------------------------------------------------------

sub result_failed {
    my ($r) = @_;
    return 1 if $r->{compile_error} ne '';
    return 1 if @{ $r->{warn} };
    for my $pr (@{ $r->{page_results} }) {
        return 1 if @{ $pr->{overlaps} } || @{ $pr->{edge} };
    }
    for my $k (keys %{ $r->{lint_count} }) {
        return 1 if $r->{lint_count}{$k};
    }
    return 0;
}

sub shq {
    my ($s) = @_;
    $s =~ s/'/'"'"'/g;
    return "'$s'";
}

sub count_lint {
    my ($res, $key) = @_;
    my $n = 0;
    $n += scalar @{ $_->{lint}{$key} } for @$res;
    return $n;
}
