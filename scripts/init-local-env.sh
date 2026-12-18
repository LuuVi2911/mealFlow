#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
if [[ -f .env ]]; then
    echo "Existing .env preserved"
    exit 0
fi
git check-ignore -q .env || { echo ".env must be ignored" >&2; exit 1; }
umask 077
temp=$(mktemp .env.XXXXXX)
trap 'rm -f "$temp"' EXIT
while IFS= read -r line; do
    case "$line" in
        *_DB_ADMIN_USER=)
            prefix=${line%_DB_ADMIN_USER=}
            printf '%s=%s_admin\n' "${line%=}" "$(printf '%s' "$prefix" | tr '[:upper:]' '[:lower:]')" ;;
        *_DB_USER=)
            prefix=${line%_DB_USER=}
            printf '%s=%s_runtime\n' "${line%=}" "$(printf '%s' "$prefix" | tr '[:upper:]' '[:lower:]')" ;;
        *_DB_ADMIN_PASSWORD=|*_DB_PASSWORD=)
            printf '%s=%s\n' "${line%=}" "$(openssl rand -hex 24)" ;;
        *) printf '%s\n' "$line" ;;
    esac
done < .env.example > "$temp"
ln "$temp" .env
echo "Created private .env with separate synthetic database credentials"
