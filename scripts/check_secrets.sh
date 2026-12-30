#!/bin/bash
# Pre-commit hook: stop a commit that would leak a secret or a data file.
# Install:  cp scripts/check_secrets.sh .git/hooks/pre-commit && chmod +x .git/hooks/pre-commit
# Git hooks are not copied when someone clones the repo, so every clone must install it.

STAGED=$(git diff --cached --name-only --diff-filter=ACM)
FAILED=0

# 1) Block files that should never be committed, by name or size.
for f in $STAGED; do
  case "$f" in
    .env.example) ;;  # the template with fake values is allowed
    .env|.env.*|*/.env|*/.env.*)
      echo "BLOCKED: $f looks like a secrets file"; FAILED=1 ;;
    dashboard/saved/*.parquet) ;;  # the dashboard's saved results are meant to be public
    *.csv|*.parquet|*.zip|*.gz)
      echo "BLOCKED: $f looks like a data file"; FAILED=1 ;;
  esac
  if [ -f "$f" ] && [ "$(wc -c < "$f")" -gt 5000000 ]; then
    echo "BLOCKED: $f is over 5 MB"; FAILED=1
  fi
done

# 2) Scan only the lines being added for things that look like credentials.
#    This script is skipped, because it contains the patterns themselves.
PATTERNS=(
  'AKIA[0-9A-Z]{16}'                                # AWS access key ID
  '-----BEGIN [A-Z ]*PRIVATE KEY-----'              # private key file (e.g. Snowflake key-pair auth)
  'gh[pousr]_[A-Za-z0-9]{36}'                       # GitHub token
  '(password|passwd|secret|api_key|token)[[:space:]]*[=:][[:space:]]*[^[:space:]]{4,}'  # password, secret, api_key or token = something
)
ADDED=$(git diff --cached -U0 -- . ':(exclude)scripts/check_secrets.sh' | grep '^+' | grep -v '^+++')
for p in "${PATTERNS[@]}"; do
  if echo "$ADDED" | grep -Eiq -e "$p"; then
    echo "BLOCKED: a staged line matches the secret pattern: $p"; FAILED=1
  fi
done

if [ "$FAILED" -ne 0 ]; then
  echo "Commit stopped. Unstage the file (git rm --cached <file>) or remove the secret."
  exit 1
fi
exit 0

