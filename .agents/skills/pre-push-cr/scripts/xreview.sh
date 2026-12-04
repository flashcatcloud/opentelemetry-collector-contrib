#!/usr/bin/env bash
# Heterogeneous second-opinion cross-review helper for pre-push-cr.
# Priority chain: Codex CLI -> standalone cursor-agent CLI -> clean skip (exit 0).
#
# Usage:
#   bash .agents/skills/pre-push-cr/scripts/xreview.sh <merge-base> [findings-file]
#   bash .agents/skills/pre-push-cr/scripts/xreview.sh <merge-base> <<'EOF'
#   ...Round 1 High/Medium findings...
#   EOF

set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <merge-base-ref-or-sha> [findings-file]" >&2
  exit 2
fi

MERGE_BASE_INPUT="$1"
FINDINGS_FILE="${2:-}"
if [[ "$MERGE_BASE_INPUT" == -* ]]; then
  echo "Invalid merge-base commit: ${MERGE_BASE_INPUT}" >&2
  exit 2
fi
REPO_DIR="$(git rev-parse --show-toplevel)"

if ! MERGE_BASE="$(git -C "$REPO_DIR" rev-parse --verify "${MERGE_BASE_INPUT}^{commit}" 2>/dev/null)"; then
  echo "Invalid merge-base commit: ${MERGE_BASE_INPUT}" >&2
  exit 2
fi

PROMPT_FILE="$(mktemp "${TMPDIR:-/tmp}/pre_push_xreview_prompt.XXXXXX")"
FINDINGS_TMP="$(mktemp "${TMPDIR:-/tmp}/pre_push_xreview_findings.XXXXXX")"
OUT_FILE="$(mktemp "${TMPDIR:-/tmp}/pre_push_xreview_out.XXXXXX")"
ERR_FILE="$(mktemp "${TMPDIR:-/tmp}/pre_push_xreview_err.XXXXXX")"
trap 'rm -f "$PROMPT_FILE" "$FINDINGS_TMP" "$OUT_FILE" "$ERR_FILE"' EXIT

if [[ -n "$FINDINGS_FILE" ]]; then
  if [[ ! -f "$FINDINGS_FILE" ]]; then
    echo "Findings file not found: ${FINDINGS_FILE}" >&2
    exit 2
  fi
  cat "$FINDINGS_FILE" > "$FINDINGS_TMP"
elif [[ ! -t 0 ]]; then
  cat > "$FINDINGS_TMP"
else
  echo "No Round 1 findings provided via file argument or stdin." >&2
  exit 2
fi

if [[ ! -s "$FINDINGS_TMP" ]]; then
  echo "=== Cross-Review Skipped (empty Round 1 findings) ==="
  exit 0
fi

{
  cat <<'EOF'
You are performing an independent second-opinion adversarial review on the net branch changes below.
Constraints: read-only static & contract audit only; do NOT edit files, run slow test suites, start background servers, or run web searches.

Round 1 reviewer reported the following High/Medium findings:
EOF
  cat "$FINDINGS_TMP"
  cat <<'EOF'

Tasks:
1. Adjudicate each Round 1 finding by tracing real production call paths in this repo:
   - `CONFIRMED`: Real, reachable production bug/risk that must be fixed.
   - `SPECULATIVE`: Unreachable theoretical edge case, already handled by lower layers, or speculative over-engineering (do NOT fix; state exact evidence).
   - `ADJUST_FIX`: Problem is real, but Round 1's suggested fix is over-broad or risky; state the minimal safe fix.
2. Review the net changed files/diff below (and read full files in workspace if truncated) for any OTHER High/Medium production blockers missed by Round 1 so all real fixes can be batched in one pass.
Output concisely in Chinese with file:line citations.
EOF
  printf '\n=== Changed Files (git status & diff --stat %s) ===\n' "$MERGE_BASE"
  git -C "$REPO_DIR" status --short --untracked-files=all | head -n 200 || true
  git -C "$REPO_DIR" diff --stat "$MERGE_BASE"
  printf '\n=== Net Diff (git diff %s, capped at 60KB; read workspace files directly if truncated) ===\n' "$MERGE_BASE"
  git -C "$REPO_DIR" diff "$MERGE_BASE" | head -c 60000 | iconv -c -f UTF-8 -t UTF-8 || true
  printf '\n'
} > "$PROMPT_FILE"

CODEX_BIN="$(command -v codex 2>/dev/null || true)"
if [[ -z "$CODEX_BIN" && -x "/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex" ]]; then
  CODEX_BIN="/Applications/ChatGPT.app/Contents/Resources/codex-cli/bin/codex"
fi

# Check standalone cursor-agent binary only (never invoke `cursor agent`, which downloads an installer when absent).
CURSOR_AGENT_BIN="$(command -v cursor-agent 2>/dev/null || true)"
if [[ -z "$CURSOR_AGENT_BIN" && -x "${HOME}/.local/bin/cursor-agent" ]]; then
  CURSOR_AGENT_BIN="${HOME}/.local/bin/cursor-agent"
fi

if [[ -n "$CODEX_BIN" ]] && "$CODEX_BIN" exec --skip-git-repo-check \
    -s read-only --ephemeral -c mcp_servers.node_repl.enabled=false \
    -C "$REPO_DIR" -o "$OUT_FILE" - < "$PROMPT_FILE" >"$ERR_FILE" 2>&1 && [[ -s "$OUT_FILE" ]]; then
  echo "=== Cross-Review via Codex CLI ==="
  cat "$OUT_FILE"
elif [[ -n "$CURSOR_AGENT_BIN" ]] && "$CURSOR_AGENT_BIN" \
    -p --trust --mode ask --output-format text --workspace "$REPO_DIR" \
    -- "$(cat "$PROMPT_FILE")" > "$OUT_FILE" 2>>"$ERR_FILE" && [[ -s "$OUT_FILE" ]]; then
  echo "=== Cross-Review via Cursor Agent CLI ==="
  cat "$OUT_FILE"
else
  echo "=== Cross-Review Skipped (neither codex nor cursor-agent available/authenticated) ==="
  [[ -s "$ERR_FILE" ]] && tail -n 10 "$ERR_FILE" || true
fi
