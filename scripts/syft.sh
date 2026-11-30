#!/usr/bin/env bash
set -euo pipefail

if command -v syft >/dev/null 2>&1; then
  exec syft "$@"
fi

version=1.57.2
case "$(uname -sm)" in
  'Linux x86_64')
    arch=amd64
    checksum=ad92bd3ec1b94a3df01d4d0aec199afa9c42b72e86da436ff5f837914d32706b
    ;;
  'Linux aarch64')
    arch=arm64
    checksum=8efe605309c98798e1ee0cffdcf8c05ca26819b4cd44c0b03650f1e963e9bdb6
    ;;
  *)
    printf 'Install Syft and add it to PATH.\n' >&2
    exit 1
    ;;
esac

if [[ ! -x .syft/syft ]]; then
  download=$(mktemp -d)
  trap 'rm -rf "$download"' EXIT
  archive="syft_${version}_linux_${arch}.tar.gz"
  curl -fsSL "https://github.com/anchore/syft/releases/download/v${version}/${archive}" -o "$download/$archive"
  printf '%s  %s\n' "$checksum" "$download/$archive" | sha256sum --check --status
  tar -xzf "$download/$archive" -C "$download" syft
  mkdir -p .syft
  cp "$download/syft" .syft/syft
  rm -rf "$download"
  trap - EXIT
fi

exec .syft/syft "$@"
