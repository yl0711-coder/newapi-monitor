#!/bin/bash
# Run one staged release: space check, preflight, switch.
#   monitor_release_go.sh STAGE_DIR UNIT_SUFFIX MONITOR_ID RECON_ID
# RELEASE_URGENT=1, only for an emergency fix the owner approved, accepts that the
# previous release backup is not delivered yet. Room on both hosts is never waived.
set -u
S=$1 U=$2 OLD=$3 R=$4
TOOLS=${RELEASE_TOOLS:-/usr/local/lib/monitor-offsite/delivery-20261227}
CONFIG=${RELEASE_CONFIG:-/etc/nexus-ops/backup-delivery.json}
STEP=${RELEASE_STEP:-5}
stop() { echo "$1"; exit 1; }
[ -e "$S/begin.json" ] && stop ALREADY-BEGUN
[ -e "$S/preflight.log" ] && stop PREFLIGHT-EXISTS
idle() { for u in nexus-offsite-backup nexus-release-backup; do [ "$(systemctl is-active $u.service)" = inactive ] || return 1; done; }
same() { [ "$(docker inspect -f '{{.Id}}' nexusapi-recon)" = "$R" ] && [ "$(docker inspect -f '{{.Id}}' nexusapi-monitor)" = "$OLD" ]; }
# The release must not meet the hourly backup delivery at minute 35.
minute() { local m=$((10#$(date -u +%M))); [ $m -ge 36 ] || [ $m -lt "$1" ]; }
room() { python3 -E -s -B "$TOOLS/monitor_release_space.py" check --config "$CONFIG" ${RELEASE_URGENT:+--urgent}; }
run() { systemd-run --unit="$1" --collect -p StandardOutput=file:"$2" -p StandardError=file:"$2" python3 -IB "${@:3}" 2>&1 | tail -1
  while systemctl is-active -q "$1"; do sleep "$STEP"; done; }

minute 15 || stop BAD-MINUTE
for _ in $(seq 60); do idle && break; sleep "$STEP"; done
idle || stop BACKUP-BUSY
same || stop CONTAINER-CHANGED
room || stop NO-ROOM
date; run "monitor-$U-preflight" "$S/preflight.log" "$S/preflight.py"
date; tail -3 "$S/preflight.log" | cut -c1-260
grep -q '^preflight complete' "$S/preflight.log" || stop PREFLIGHT-NOT-OK
minute 22 || stop TOO-LATE
idle || stop BACKUP-BUSY
same || stop CONTAINER-CHANGED
room || stop NO-ROOM
run "monitor-$U-switch" "$S/switch.log" "$S/image-switch.py" --switch-confirmed
date; grep -v ' probe ' "$S/switch.log" | cut -c1-240 | tail -14
