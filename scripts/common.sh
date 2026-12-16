#!/usr/bin/env bash
# Shared helpers: load .env, logging, colours, prerequisite checks.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [[ -f "$ROOT/.env" ]]; then
  set -a; source "$ROOT/.env"; set +a
else
  echo "Missing .env, copy .env.example to .env first" >&2; exit 1
fi

BOLD=$'\033[1m'; CYAN=$'\033[36m'; GREEN=$'\033[32m'; RED=$'\033[31m'; DIM=$'\033[2m'; RESET=$'\033[0m'
section() { printf '\n%s%s=== %s ===%s\n' "$BOLD" "$CYAN" "$*" "$RESET"; }
info()    { printf '%s%s%s\n' "$DIM" "$*" "$RESET"; }
ok()      { printf '%s%s%s\n' "$GREEN" "$*" "$RESET"; }
die()     { printf '%s%s%s\n' "$RED" "$*" "$RESET" >&2; exit 1; }
need()    { command -v "$1" >/dev/null 2>&1 || die "Missing prerequisite: $1"; }

CLASSPATH_JAVA="$ROOT/clients/java/target/classes:$ROOT/clients/java/target/lib/*"
