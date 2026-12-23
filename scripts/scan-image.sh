#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
trap 'rm -f "$work/image.tar"; rmdir "$work"' EXIT
docker build --pull -t search-service:quality .
docker save -o "$work/image.tar" search-service:quality
docker run --rm -v project-symphony-pr-trivy:/root/.cache/trivy -v "$work:/scan:ro" aquasec/trivy:0.69.3 image \
  --cache-backend memory --timeout 15m --no-progress --input /scan/image.tar --scanners vuln --severity HIGH,CRITICAL --exit-code 1
