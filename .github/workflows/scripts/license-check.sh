#!/bin/bash
#
# Adds the license-issue label to issues and pull requests that mention any
# AGPL licensed project. Cortex is Apache 2.0 licensed, so Cortex must not take
# code or ideas from such a project. A maintainer must review every item that
# gets this label.
#
# Usage: license-check.sh <number>...
#        license-check.sh --since <ISO 8601 timestamp>
#
# The script looks for the name of the project (case-insensitive, see
# PATTERN) in:
#   - the title and the body
#   - the issue comments, the review comments and the review bodies
#   - for a pull request: the changed file names and the added lines,
#     except in vendor/ (upstream libraries mention the project in comments)
#
# A link to the GitHub repository of the project also contains the name, so
# the script finds it too.
#
# Environment: GH_TOKEN and GITHUB_REPOSITORY must be set. Set DRY_RUN=true
# to print the result and not change the label.

set -euo pipefail

readonly LABEL="license-issue"
readonly LABEL_COLOR="b60205"
readonly LABEL_DESCRIPTION="Mentions an AGPL project. A maintainer must check for a license issue."
# The brackets keep the literal name out of this file, so that changes to this
# script do not get the label. The regex matches the plain name.
readonly PATTERN="m[i]m[i]r"

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY must be set}"
readonly REPO="${GITHUB_REPOSITORY}"

ensure_label() {
  if ! gh label list --repo "${REPO}" --search "${LABEL}" --json name --jq '.[].name' | grep -qx "${LABEL}"; then
    gh label create "${LABEL}" --repo "${REPO}" --color "${LABEL_COLOR}" --description "${LABEL_DESCRIPTION}"
  fi
}

# Writes all the text of one issue or pull request to stdout.
item_text() {
  local number="$1"
  local is_pr="$2"

  gh api "repos/${REPO}/issues/${number}" --jq '.title, (.body // "")'
  gh api --paginate "repos/${REPO}/issues/${number}/comments" --jq '.[].body // ""'

  if [[ "${is_pr}" == "true" ]]; then
    gh api --paginate "repos/${REPO}/pulls/${number}/reviews" --jq '.[].body // ""'
    gh api --paginate "repos/${REPO}/pulls/${number}/comments" --jq '.[].body // ""'
    # The files API returns a patch for each file. Keep the file name and the
    # added lines only. Context lines and removed lines are old code.
    gh api --paginate "repos/${REPO}/pulls/${number}/files" \
      --jq '.[] | select(.filename | startswith("vendor/") | not) | .filename, (.patch // "")' \
      | grep -v -e '^-' -e '^ ' -e '^@@' || true
  fi
}

check_item() {
  local number="$1"
  local is_pr
  is_pr="$(gh api "repos/${REPO}/issues/${number}" --jq 'has("pull_request")')"

  # Read all the text first. With pipefail, "item_text | grep -q" can fail
  # when grep stops early and gh gets SIGPIPE.
  local text
  text="$(item_text "${number}" "${is_pr}")"

  if grep -qi "${PATTERN}" <<< "${text}"; then
    if [[ "${DRY_RUN:-false}" == "true" ]]; then
      echo "#${number}: found '${PATTERN}', dry run, label ${LABEL} not added"
    else
      echo "#${number}: found '${PATTERN}', adding label ${LABEL}"
      gh api --method POST "repos/${REPO}/issues/${number}/labels" -f "labels[]=${LABEL}" > /dev/null
    fi
  else
    echo "#${number}: no match"
  fi
}

main() {
  if [[ $# -eq 0 ]]; then
    echo "usage: $0 <number>... | --since <timestamp>" >&2
    exit 2
  fi

  local numbers=()
  if [[ "$1" == "--since" ]]; then
    local since="${2:?--since needs a timestamp}"
    local n
    while read -r n; do
      numbers+=("${n}")
    done < <(gh api --paginate "repos/${REPO}/issues?state=all&since=${since}&per_page=100" --jq '.[].number')
    if [[ ${#numbers[@]} -eq 0 ]]; then
      echo "no issues or pull requests changed since ${since}"
      exit 0
    fi
  else
    numbers=("$@")
  fi

  if [[ "${DRY_RUN:-false}" != "true" ]]; then
    ensure_label
  fi

  local number
  for number in "${numbers[@]}"; do
    if [[ ! "${number}" =~ ^[0-9]+$ ]]; then
      echo "not a number: ${number}" >&2
      exit 2
    fi
    check_item "${number}"
  done
}

main "$@"
