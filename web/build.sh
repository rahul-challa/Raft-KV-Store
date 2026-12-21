#!/bin/sh
# Builds the browser demo into ./site. Serve that folder with any static server.
set -e
cd "$(dirname "$0")/.."
mkdir -p site
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o site/raft.wasm ./cmd/demo
gzip -9 -n -f site/raft.wasm
cp web/index.html "$(go env GOROOT)/lib/wasm/wasm_exec.js" site/
