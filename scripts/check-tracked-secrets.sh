#!/usr/bin/env bash
set -euo pipefail

# Match the index in Git, before display quoting can obscure non-ASCII names.
# A failed index read must also stop CI. Never print private paths in logs.
prohibited=$(git ls-files -- \
  ':(top,glob)**/.env' \
  ':(top,glob)**/.env.readonly' \
  ':(top,glob)**/.env.write' \
  ':(top,glob)**/.position.env' \
  ':(top,glob)**/.sonar.env' \
  ':(top,glob)**/.sonar-stack.env' \
  ':(top,glob)**/sonar.env' \
  ':(top,glob)**/config/access.json' \
  ':(top,glob)**/config/access.canary.json' \
  ':(top,glob)**/config/access.commercial.json' \
  ':(top,glob)**/config/commercial.json' \
  ':(top,glob)**/deploy/customer/private/**' \
  ':(top,glob)**/*.sealed')
if [[ -n "$prohibited" ]]; then
  echo "Local secret or private configuration files must never be committed." >&2
  exit 1
fi
