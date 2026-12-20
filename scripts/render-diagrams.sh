#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
for source in docs/diagrams/*.dot; do
    dot -Tsvg "$source" -o "${source%.dot}.svg"
done
