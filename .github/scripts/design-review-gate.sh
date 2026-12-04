#!/usr/bin/env bash
# Shared trigger-threshold and stateless synchronize-skip logic for design-philosophy-review.yml.
# Sourced by .github/workflows/design-philosophy-review.yml.

design_review_is_exempt_path() {
    case "${1:-}" in
        *.md|*.txt|*.json|*.png|*.jpg|*.jpeg|*.svg|*/go.sum|go.sum|*/metadata.yaml|*/testdata/*|.chloggen/*|docs/*)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

design_review_count_core_diff() {
    local from_ref="$1" to_ref="$2"
    local files=0 lines=0 added="" deleted="" rel_path=""
    while IFS=$'\t' read -r added deleted rel_path; do
        [[ -n "${rel_path:-}" ]] || continue
        design_review_is_exempt_path "$rel_path" && continue
        files=$((files + 1))
        if [[ "$added" =~ ^[0-9]+$ ]]; then
            lines=$((lines + added))
        fi
        if [[ "$deleted" =~ ^[0-9]+$ ]]; then
            lines=$((lines + deleted))
        fi
    done < <(git -c core.quotePath=false diff --no-renames --numstat "$from_ref" "$to_ref")
    printf '%s %s\n' "$files" "$lines"
}

_design_review_is_valid_sha40() {
    local sha="${1:-}"
    [[ "$sha" =~ ^[0-9a-f]{40}$ && "$sha" != "0000000000000000000000000000000000000000" ]]
}

design_review_extract_last_reviewed_sha() {
    local body="${1:-}" line="" sha=""
    while IFS= read -r line; do
        line="${line%$'\r'}"
        if [[ "$line" =~ ^\<!--\ fncloud-agy-design-review-sha:([0-9a-f]{40})\ --\>$ ]]; then
            sha="${BASH_REMATCH[1]}"
            if _design_review_is_valid_sha40 "$sha"; then
                printf '%s\n' "$sha"
                return 0
            fi
        fi
    done <<< "$body"
    return 0
}

design_review_eval_gate() {
    local event_name="$1"
    local event_action="$2"
    local has_design_label="$3"
    local merge_base="$4"
    local diff_head="$5"
    local pr_head_sha="$6"
    local last_reviewed_sha="${7:-}"

    local core_files=0 core_lines=0
    read -r core_files core_lines < <(design_review_count_core_diff "$merge_base" "$diff_head")

    DESIGN_REVIEW_SHOULD_RUN="false"
    DESIGN_REVIEW_TRIGGER_REASON=""
    if [[ "$event_name" == "workflow_dispatch" ]]; then
        DESIGN_REVIEW_SHOULD_RUN="true"
        DESIGN_REVIEW_TRIGGER_REASON="manual workflow_dispatch"
    elif [[ "$has_design_label" == "true" ]]; then
        DESIGN_REVIEW_SHOULD_RUN="true"
        DESIGN_REVIEW_TRIGGER_REASON="label: design-review"
    elif (( core_lines > 150 || core_files >= 4 )); then
        DESIGN_REVIEW_SHOULD_RUN="true"
        DESIGN_REVIEW_TRIGGER_REASON="core diff threshold (${core_files} files, ${core_lines} lines)"
    else
        DESIGN_REVIEW_TRIGGER_REASON="below threshold (${core_files} core files, ${core_lines} core lines; add label 'design-review' to force)"
    fi

    # Skip synchronize when no core files changed since the last actually reviewed commit
    # (preventing cancelled/failed intermediate core runs from being skipped); fail open otherwise.
    if [[ "$DESIGN_REVIEW_SHOULD_RUN" == "true" && "$event_name" == "pull_request" && "$event_action" == "synchronize" && "$has_design_label" != "true" ]]; then
        if _design_review_is_valid_sha40 "$last_reviewed_sha" \
            && git cat-file -e "${last_reviewed_sha}^{commit}" 2>/dev/null \
            && git cat-file -e "${pr_head_sha}^{commit}" 2>/dev/null \
            && git merge-base --is-ancestor "$last_reviewed_sha" "$pr_head_sha" 2>/dev/null; then
            local incr_core_files=0
            read -r incr_core_files _ < <(design_review_count_core_diff "$last_reviewed_sha" "$pr_head_sha")
            if (( incr_core_files == 0 )); then
                DESIGN_REVIEW_SHOULD_RUN="false"
                DESIGN_REVIEW_TRIGGER_REASON="synchronize touched no core files since last reviewed commit ${last_reviewed_sha:0:8}"
            fi
        fi
    fi
}
