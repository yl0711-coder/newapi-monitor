#!/usr/bin/env bash
# One bounded, synthetic, network-none PG run; never accepts a user database DSN.
set -euo pipefail
cd "$(dirname "$0")/.."
image='sha256:e5d2edd28b1f8d40a0a6c0c9cdc545b19b56a0d5d88f94bc11a97d970d4700d0'
scratch=$(mktemp -d "${TMPDIR:-/tmp}/monitor-p02-pg.XXXXXX")
container=''
cleanup() {
  result=$?
  if [[ -n "$container" ]]; then
    if [[ "$result" != 0 ]]; then
      docker logs --tail 40 "$container" || true
      docker exec "$container" df -h /var/lib/postgresql/data /tmp || true
    fi
    docker stop -t 10 "$container" >/dev/null || true
    docker rm "$container" >/dev/null || true
  fi
  # Exact task-owned paths only. Source, evidence and shared caches are untouched.
  rm -f "$scratch/current.test" "$scratch/next.test" "$scratch/intake.test" "$scratch/migrate" "$scratch/next.json" "$scratch/next.sql"
  rmdir "$scratch"
}
trap cleanup EXIT
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
arch=$(docker image inspect --format '{{.Architecture}}' "$image")
pkg="$PWD/internal/siteusage/pgstore"
# Next step is a fixture only, never copied into the source tree.
migrations=("$pkg"/migrations/*.sql)
printf -v next_step '%04d_fixture.sql' "$((${#migrations[@]}+1))"
printf 'SELECT 1;\n' > "$scratch/next.sql"
jq -n --arg from "$pkg/migrations/$next_step" --arg to "$scratch/next.sql" '{Replace:{($from):$to}}' > "$scratch/next.json"
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -mod=readonly -c -tags=siteusage_pgtest -o "$scratch/current.test" ./internal/siteusage/pgstore
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -mod=readonly -c -tags=siteusage_pgtest -overlay="$scratch/next.json" -o "$scratch/next.test" ./internal/siteusage/pgstore
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go build -mod=readonly -o "$scratch/migrate" ./cmd/siteusagemigrate
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -mod=readonly -c -tags=siteusage_pgtest -o "$scratch/intake.test" ./internal/siteusage/intake
container=$(docker run -d --pull=never --name "monitor-p02-pg-$(date +%Y%m%d)-$$" \
 --label ai.task=monitor-p02-pg --label ai.expires="$(date +%Y-%m-%d)" \
 --network none --read-only --user 70:70 --cpus 1 --memory 768m --pids-limit 128 --shm-size 16m \
 --tmpfs /var/lib/postgresql/data:rw,noexec,nosuid,nodev,size=512m,uid=70,gid=70,mode=0700 \
 --tmpfs /tmp:rw,exec,nosuid,nodev,size=80m,uid=70,gid=70,mode=0700 \
 --tmpfs /var/run/postgresql:rw,noexec,nosuid,nodev,size=2m,uid=70,gid=70,mode=0700 \
 --log-driver json-file --log-opt max-size=1m --log-opt max-file=1 \
 -e POSTGRES_DB=p02 -e POSTGRES_USER=p02 -e POSTGRES_PASSWORD=p02-local-synthetic "$image" \
 -c shared_buffers=16MB -c max_connections=10 -c work_mem=1MB -c max_wal_size=64MB -c min_wal_size=32MB -c log_min_messages=warning -c listen_addresses=127.0.0.1)
ready=false
for ((i=0;i<50;i++)); do
 # initdb's temporary server only accepts Unix sockets. Check the same TCP
 # endpoint as the tests, not that temporary server.
 if docker exec "$container" pg_isready -h 127.0.0.1 -U p02 -d p02 >/dev/null 2>&1; then ready=true;break;fi
 sleep 0.1
done
if [[ "$ready" != true ]]; then docker logs --tail 30 "$container";exit 1;fi
COPYFILE_DISABLE=1 tar -C "$scratch" -cf - current.test next.test migrate | docker exec -i "$container" tar -C /tmp -xf -
docker exec -e 'SITE_USAGE_TEST_DSN=postgres://p02:p02-local-synthetic@127.0.0.1:5432/p02?sslmode=disable' \
 -e SITE_USAGE_PG_TEST_CONFIRM=LOCAL_SYNTHETIC_ONLY -e SITE_USAGE_NEXT_TEST_BINARY=/tmp/next.test \
 -e SITE_USAGE_MIGRATE_BINARY=/tmp/migrate \
 "$container" /tmp/current.test -test.v -test.timeout=120s
# Replace the foundation executables before copying the larger SDK intake test
# binary. /tmp has an explicit 80 MiB cap; source/data are never mounted here.
docker exec "$container" rm -f /tmp/current.test /tmp/next.test /tmp/migrate
COPYFILE_DISABLE=1 tar -C "$scratch" -cf - intake.test | docker exec -i "$container" tar -C /tmp -xf -
docker exec -e 'SITE_USAGE_TEST_DSN=postgres://p02:p02-local-synthetic@127.0.0.1:5432/p02?sslmode=disable' \
 -e SITE_USAGE_PG_TEST_CONFIRM=LOCAL_SYNTHETIC_ONLY \
 "$container" /tmp/intake.test -test.run='^TestPG' -test.v -test.timeout=60s
docker exec "$container" psql -X -U p02 -d p02 -Atc \
 "SELECT current_setting('server_version'),(SELECT count(*) FROM pg_namespace WHERE nspname='site_usage'),(SELECT count(*) FROM pg_roles WHERE rolname LIKE 'site_usage_test_%' OR rolname='p02_maint')"
