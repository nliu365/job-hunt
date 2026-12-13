#!/usr/bin/env bash
# Create a new file from a template.
#   new.sh company   <slug>
#   new.sh interview <company-slug> <round>
#   new.sh story     <slug>
#   new.sh retro
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
kind="${1:-}"
make() { # template target
  if [ -e "$2" ]; then echo "exists: $2" >&2; exit 1; fi
  cp "$1" "$2"; echo "created ${2#"$root"/}"
}
case "$kind" in
  company)   make "$root/companies/_template.md"  "$root/companies/${2:?slug}.md" ;;
  interview) make "$root/interviews/_template.md" "$root/interviews/$(date +%F)-${2:?company}-${3:?round}.md" ;;
  story)     make "$root/stories/_template.md"    "$root/stories/${2:?slug}.md" ;;
  retro)     make "$root/retro/weekly/_template.md" "$root/retro/weekly/$(date +%G-W%V).md" ;;
  *) sed -n '2,6p' "$0" >&2; exit 1 ;;
esac
