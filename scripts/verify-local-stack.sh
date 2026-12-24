#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MEALFLOW_IMAGE_TAG="$(git rev-parse --short HEAD)"
./scripts/verify-images.sh
exec python3 -B scripts/verify_local_stack.py
