#!/usr/bin/env bash
set -euo pipefail

scanner=${1:?Gitleaks executable is required}
head=$(git rev-parse --verify HEAD)
policy_commit=$head
range=''
zero_sha=0000000000000000000000000000000000000000

fail() {
  printf '::error::%s\n' "$1" >&2
  exit 1
}

require_commit() {
  [[ $1 =~ ^[0-9a-f]{40}$ ]] && git cat-file -e "$1^{commit}" 2>/dev/null
}

[[ $head == "${SCAN_HEAD_SHA:-}" ]] || fail 'The checkout does not match the event source commit.'

case "$GITHUB_EVENT_NAME" in
  pull_request|pull_request_target)
    require_commit "${PR_BASE_SHA:-}" || fail 'The pull request base commit is unavailable.'
    ancestor=$(git merge-base "$PR_BASE_SHA" "$head") || fail 'The pull request has no available merge base.'
    range="$ancestor..$head"
    policy_commit=$PR_BASE_SHA
    ;;
  push)
    if [[ ${PUSH_BEFORE_SHA:-} == "$zero_sha" ]]; then
      range=$head
    else
      require_commit "${PUSH_BEFORE_SHA:-}" || fail 'The previous push commit is unavailable.'
      range="$PUSH_BEFORE_SHA..$head"
      policy_commit=$PUSH_BEFORE_SHA
    fi
    ;;
esac

policy_dir=$(mktemp -d "$RUNNER_TEMP/gitleaks-policy.XXXXXXXX")
trap 'rm -rf -- "$policy_dir"' EXIT
if ! git show "$policy_commit:.gitleaks.toml" >"$policy_dir/config.toml" 2>/dev/null; then
  printf '[extend]\nuseDefault = true\n' >"$policy_dir/config.toml"
fi
if ! git show "$policy_commit:.gitleaksignore" >"$policy_dir/.gitleaksignore" 2>/dev/null; then
  : >"$policy_dir/.gitleaksignore"
fi
flags=(--config "$policy_dir/config.toml" --gitleaks-ignore-path "$policy_dir/.gitleaksignore"
       --ignore-gitleaks-allow --redact=100 --no-banner --no-color)
if [[ -n $range ]]; then
  printf 'Scanning Git history range %s\n' "$range"
  "$scanner" git "${flags[@]}" --log-opts="--full-history -m $range" .
else
  printf 'Scanning checked-out source at %s\n' "$head"
  # Export the tracked tree to keep runner state and Git metadata out of the scan.
  mkdir "$policy_dir/source"
  GIT_INDEX_FILE="$policy_dir/index" git read-tree "$head"
  GIT_INDEX_FILE="$policy_dir/index" git checkout-index --all --prefix="$policy_dir/source/"
  "$scanner" dir "${flags[@]}" "$policy_dir/source"
fi
