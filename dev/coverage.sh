#!/usr/bin/env bash
# Line coverage with cargo-llvm-cov: HTML report plus a shields.io endpoint
# badge JSON, written into the given output directory. CI
# (.github/workflows/coverage.yml) runs this and pages.yml publishes the
# output on GitHub Pages (https://featherbitplatform.github.io/gateway-operator/).
#
# Usage:
#   bash dev/coverage.sh <out-dir>                          # run the suite once, write <out-dir>/html/ + badge.json
#   bash dev/coverage.sh --badge <percent> <out-dir> [label]  # write badge.json only, no tests (for checks)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Round a percent to one decimal (the badge's <P> format).
round1() { awk -v p="$1" 'BEGIN { printf "%.1f", p }'; }

# Percent (one decimal) -> shields.io colour.
badge_color() {
  awk -v p="$1" 'BEGIN {
    if (p >= 90)      print "brightgreen"
    else if (p >= 80) print "green"
    else if (p >= 70) print "yellowgreen"
    else if (p >= 60) print "yellow"
    else if (p >= 50) print "orange"
    else              print "red"
  }'
}

# Rounds the percent to one decimal, maps it to a colour and writes the
# shields.io endpoint badge JSON. Prints the rounded percent on stdout, or
# `unknown` when the percent is not a plain number (empty or odd report:
# jq yields `null`), in which case the badge reads unknown/lightgrey.
write_badge() { # write_badge <percent> <out-dir> <label>
  local percent="$1" out_dir="$2" label="$3" rounded color
  mkdir -p "$out_dir"
  if ! is_percent "$percent"; then
    printf '{"schemaVersion":1,"label":"%s","message":"unknown","color":"lightgrey"}\n' \
      "$label" >"$out_dir/badge.json"
    printf '%s\n' "unknown"
    return 0
  fi
  rounded="$(round1 "$percent")"
  color="$(badge_color "$rounded")"
  printf '{"schemaVersion":1,"label":"%s","message":"%s%%","color":"%s"}\n' \
    "$label" "$rounded" "$color" >"$out_dir/badge.json"
  printf '%s\n' "$rounded"
}

# True when the argument is a plain percent number (digits with an optional
# decimal part) rather than `null` or anything else awk would compare as a
# string.
is_percent() { [[ "$1" =~ ^[0-9]+(\.[0-9]+)?$ ]]; }

# Metric for the step summary: one decimal when the percent is a plain
# number, `unknown` otherwise (never calls round1 on a non-number).
summary_metric() {
  if is_percent "$1"; then round1 "$1"; else printf '%s\n' "unknown"; fi
}

# One summary bullet: "- <name>: <P>%" or "- <name>: unknown".
summary_line() { # summary_line <name> <percent>
  local metric; metric="$(summary_metric "$2")"
  if [ "$metric" = "unknown" ]; then
    printf -- '- %s: unknown\n' "$1"
  else
    printf -- '- %s: %s%%\n' "$1" "$metric"
  fi
}

# The usage lines, shared by the count checks and require_out_dir.
USAGE_BADGE="bash dev/coverage.sh --badge <percent> <out-dir> [label]"
USAGE_RUST="bash dev/coverage.sh <out-dir>"

# Rejects an empty out-dir argument: "" would resolve to "$PWD/" and the
# report would land in the caller's directory, not in a folder of its own.
require_out_dir() { # require_out_dir <out-dir> <usage>
  [ -n "$1" ] || { printf 'usage: %s\n' "$2" >&2; exit 2; }
}

# Refuses an out-dir that resolves to the repository root: the report (html/
# and badge.json) would then sit among the source files. Compared physically,
# so `.`, `./` and the root's absolute path are caught. Called before any
# cargo command, so a refusal never starts a build.
refuse_repo_root() { # refuse_repo_root <out-dir>
  local out_dir="$1" out_phys repo_phys
  # A `..` segment defeats the physical comparison below when the path does
  # not exist yet (the cd fails and the lexical fallback keeps the path, so
  # `nonexist/..` would slip through), hence any parent segment is refused
  # outright: `..`, `../x`, `x/..`, `x/../y`; a name like `a..b` is fine.
  # Nothing is created on disk by a refused call.
  case "/$out_dir/" in
    */../*)
      echo "refusing an out-dir with a parent (..) segment: $out_dir" >&2
      exit 2
      ;;
  esac
  case "$out_dir" in
    /*) ;;
    *) out_dir="$PWD/$out_dir" ;;
  esac
  out_phys="$(cd "$out_dir" 2>/dev/null && pwd -P)" || out_phys="$out_dir"
  repo_phys="$(cd "$REPO_ROOT" && pwd -P)"
  if [ "$out_phys" = "$repo_phys" ]; then
    echo "refusing to write the coverage report into the repository root" >&2
    exit 2
  fi
}

if [ "${1:-}" = "--badge" ]; then
  { [ "$#" -eq 3 ] || [ "$#" -eq 4 ]; } \
    || { echo "usage: $USAGE_BADGE" >&2; exit 2; }
  require_out_dir "$3" "$USAGE_BADGE"
  refuse_repo_root "$3"
  write_badge "$2" "$3" "${4:-coverage}" >/dev/null
  exit 0
fi

[ "$#" -eq 1 ] || { echo "usage: $USAGE_RUST" >&2; exit 2; }
require_out_dir "$1" "$USAGE_RUST"
OUT_DIR="$1"
case "$OUT_DIR" in
  /*) ;;
  *) OUT_DIR="$PWD/$OUT_DIR" ;;
esac
refuse_repo_root "$OUT_DIR"

cd "$REPO_ROOT"

if ! command -v cargo >/dev/null 2>&1 || ! cargo llvm-cov --version >/dev/null 2>&1; then
  echo "cargo-llvm-cov is missing: install it (cargo install cargo-llvm-cov --locked, rustup component add llvm-tools-preview)" >&2
  exit 2
fi
if ! command -v jq >/dev/null 2>&1; then
  echo "jq is missing: install it first" >&2
  exit 2
fi

# The number counts only this crate's own src/: the gateway crate is linked
# as a git dependency (and the rest from the registry), so their checkouts
# are skipped. The same filter goes to the HTML run and to the JSON totals,
# so the badge and the report cannot disagree.
IGNORE_REGEX="$REPO_ROOT/target/|/\.cargo/(git|registry)/"

# One test run; cargo-llvm-cov writes the HTML report into <out-dir>/html/.
cargo llvm-cov --locked --html --output-dir "$OUT_DIR" --ignore-filename-regex "$IGNORE_REGEX"

# Totals from the same run, without re-running the tests.
report="$(cargo llvm-cov report --json --summary-only --ignore-filename-regex "$IGNORE_REGEX")"
lines="$(jq -r '.data[0].totals.lines.percent' <<<"$report")"
functions="$(jq -r '.data[0].totals.functions.percent' <<<"$report")"
regions="$(jq -r '.data[0].totals.regions.percent' <<<"$report")"

rounded="$(write_badge "$lines" "$OUT_DIR" "coverage")"
if [ "$rounded" = "unknown" ]; then
  echo "line coverage: unknown"
else
  echo "line coverage: ${rounded}%"
fi

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  {
    echo "## Rust coverage (cargo-llvm-cov)"
    echo
    summary_line lines "$lines"
    summary_line functions "$functions"
    summary_line regions "$regions"
  } >>"$GITHUB_STEP_SUMMARY"
fi
