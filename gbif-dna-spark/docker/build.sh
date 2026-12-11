#!/bin/bash -e
# Kept for manual use: ./build.sh <is-release> [version] [platform]. See build/docker-build.sh.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec "${SCRIPT_DIR}/../../build/docker-build.sh" gbif-dna-spark "${1:-false}" "${2:-}" "${3:-}"
