#!/usr/bin/env bash
# Build official-style otelcontribcol static binaries for multiple architectures
# (defaults to linux/amd64 and linux/arm64).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"
cd "$ROOT_DIR"

TARGETS="linux/amd64 linux/arm64"
LDFLAGS="-s -w"
MAKE_TAR=0
SKIP_GEN=0

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Options:
  --targets "<os/arch ...>"  Space-separated target list (default: "linux/amd64 linux/arm64")
  --debug                    Keep symbol table and DWARF debug info (omit -s -w)
  --tar                      Package each binary as bin/otelcontribcol_<os>_<arch>.tar.gz
  --skip-gen                 Reuse existing cmd/otelcontribcol generated sources
  -h, --help                 Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --targets)  TARGETS="$2"; shift 2 ;;
    --debug)    LDFLAGS=""; shift ;;
    --tar)      MAKE_TAR=1; shift ;;
    --skip-gen) SKIP_GEN=1; shift ;;
    -h|--help)  usage; exit 0 ;;
    *)          echo "Unknown option: $1" >&2; usage; exit 1 ;;
  esac
done

mkdir -p "$ROOT_DIR/bin"

if [[ "$SKIP_GEN" -eq 0 ]]; then
  echo "==> Generating OCB sources (make genotelcontribcol)..."
  make genotelcontribcol
fi

BUILT=()
for target in $TARGETS; do
  os="${target%/*}"
  arch="${target#*/}"
  ext=""
  [[ "$os" == "windows" ]] && ext=".exe"
  out="bin/otelcontribcol_${os}_${arch}${ext}"

  echo "==> Building ${out} (GOOS=${os} GOARCH=${arch} CGO_ENABLED=0)..."
  (
    cd "$ROOT_DIR/cmd/otelcontribcol"
    if [[ -n "$LDFLAGS" ]]; then
      GO111MODULE=on CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" \
        go build -trimpath -ldflags="$LDFLAGS" -o "../../${out}" .
    else
      GO111MODULE=on CGO_ENABLED=0 GOOS="$os" GOARCH="$arch" \
        go build -trimpath -o "../../${out}" .
    fi
  )
  BUILT+=("$out")
done

echo "==> Verifying artifacts..."
ls -lh "${BUILT[@]}"
file "${BUILT[@]}"

if command -v sha256sum >/dev/null 2>&1; then
  SHA_CMD=(sha256sum)
else
  SHA_CMD=(shasum -a 256)
fi

if [[ "$MAKE_TAR" -eq 1 ]]; then
  TARS=()
  for b in "${BUILT[@]}"; do
    base="$(basename "$b")"
    tar_path="bin/${base}.tar.gz"
    tar -C "$ROOT_DIR/bin" -czf "$ROOT_DIR/$tar_path" "$base"
    TARS+=("$tar_path")
  done
  (cd "$ROOT_DIR/bin" && "${SHA_CMD[@]}" "${BUILT[@]#bin/}" "${TARS[@]#bin/}" > SHA256SUMS.txt)
else
  (cd "$ROOT_DIR/bin" && "${SHA_CMD[@]}" "${BUILT[@]#bin/}" > SHA256SUMS.txt)
fi

echo "==> SHA256SUMS (bin/SHA256SUMS.txt):"
cat "$ROOT_DIR/bin/SHA256SUMS.txt"
