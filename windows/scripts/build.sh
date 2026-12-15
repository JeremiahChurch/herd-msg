#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ -z "${GO_BIN:-}" ]; then
  GO_BIN=/home/jchurch/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.26.10.linux-amd64/bin/go
fi
mkdir -p dist
CGO_ENABLED=0 "$GO_BIN" build -trimpath -o dist/herd-windows-bridge ./cmd/herd-windows-bridge
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 "$GO_BIN" build -trimpath -o dist/herd-windows-receiver.exe ./cmd/herd-windows-receiver
python3 scripts/package.py
sha256sum dist/herd-windows-bridge dist/herd-windows-receiver.exe dist/herd-windows-claude-code.zip dist/herd-windows-desktop*.mcpb > dist/SHA256SUMS
