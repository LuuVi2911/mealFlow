#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
directory="${MEALFLOW_JWT_KEY_DIR:-.local/keys}"
umask 077
mkdir -p "$directory"
private="$directory/user-private.pem"
public="$directory/user-public.pem"
if [[ ! -f "$private" ]]; then
    [[ ! -e "$public" ]] || { echo "Existing public key has no private pair" >&2; exit 1; }
    temp=$(mktemp "$directory/private.XXXXXX")
    trap 'rm -f "$temp"' EXIT
    openssl genpkey -algorithm ED25519 -out "$temp"
    ln "$temp" "$private"
fi
if [[ ! -f "$public" ]]; then
    temp_pub=$(mktemp "$directory/public.XXXXXX")
    trap 'rm -f "${temp:-}" "${temp_pub:-}"' EXIT
    openssl pkey -in "$private" -pubout -out "$temp_pub"
    ln "$temp_pub" "$public"
fi
if ! openssl pkey -in "$private" -pubout | cmp -s - "$public"; then
    echo "Existing JWT key files do not match" >&2
    exit 1
fi
echo "Local Ed25519 signing and verification key files are ready"
