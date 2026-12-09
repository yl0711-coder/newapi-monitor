#!/bin/sh
# Builds the Lambda zip for provided.al2023 / arm64 into the given directory
# and prints its SHA-256. Same source and toolchain give the same zip.
set -eu
out=${1:?usage: build.sh <output-dir>}
here=$(cd "$(dirname "$0")/.." && pwd)
if [ -n "$(git -C "$here/../.." status --porcelain -- cmd/siteusagereceiver internal/siteusage go.mod go.sum)" ]; then
	echo "refusing to build: uncommitted changes in the receiver or its shared rules" >&2
	exit 1
fi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
(cd "$here" && CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -buildvcs=false \
	-tags lambda.norpc -ldflags='-s -w' -o "$work/bootstrap" .)
touch -t 198001010000 "$work/bootstrap"
chmod 0755 "$work/bootstrap"
mkdir -p "$out"
rev=$(git -C "$here" rev-parse --short=12 HEAD)
zip_path="$out/siteusage-receiver-$rev.zip"
rm -f "$zip_path"
(cd "$work" && zip -q -X "$zip_path" bootstrap)
shasum -a 256 "$zip_path"
