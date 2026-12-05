#!/usr/bin/env bash
# Builds a static, server-less version of the visualizer into ./docs
# (GitHub Pages can serve it directly from the docs/ folder).
set -euo pipefail
cd "$(dirname "$0")/.."
rm -rf docs && mkdir -p docs
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o docs/raftkv.wasm ./cmd/wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" docs/ 2>/dev/null || cp "$(go env GOROOT)/misc/wasm/wasm_exec.js" docs/
cp web/index.html web/app.js web/style.css docs/
# Static build: skip probing for the demo server's /api.
sed -i.bak 's|<script src="app.js"></script>|<script>window.RAFTKV_STATIC = true;</script>\n<script src="app.js"></script>|' docs/index.html && rm docs/index.html.bak
touch docs/.nojekyll
echo "docs/ ready ($(du -h docs/raftkv.wasm | cut -f1) wasm). Preview: python3 -m http.server -d docs 8000"
