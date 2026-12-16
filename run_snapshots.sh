#!/bin/bash
cd "/Users/ishaaq/Uni/Third Year/FYP" || exit 1
set -a; source .env; set +a
echo "=== run started $(date -u +%Y-%m-%dT%H:%M:%SZ) ===" >> snapshots.log
env/bin/python -u log_snapshots.py >> snapshots.log 2>&1
