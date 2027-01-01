#!/usr/bin/env bash
set -euo pipefail

run_id="$(gh api --paginate "repos/$GITHUB_REPOSITORY/actions/workflows/client-binaries.yml/runs?event=push&head_sha=$GITHUB_SHA&status=success" \
  | jq -ser --arg repo "$GITHUB_REPOSITORY" --arg sha "$GITHUB_SHA" --arg tag "$RELEASE_TAG" '
    [.[].workflow_runs[] | select(
      .repository.full_name == $repo and .head_repository.full_name == $repo
      and .path == ".github/workflows/client-binaries.yml" and .event == "push"
      and .head_branch == $tag and .head_sha == $sha
      and .status == "completed" and .conclusion == "success"
      and (.id | type == "number" and . > 0 and floor == .)
    )] | if length == 1 then .[0].id else error("Expected one successful client tag build") end')"
echo "run_id=$run_id" >> "$GITHUB_OUTPUT"
