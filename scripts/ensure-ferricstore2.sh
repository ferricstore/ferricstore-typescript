#!/usr/bin/env bash
set -euo pipefail

VERSION="0.2.18"

if [ -n "${FERRICSTORE_BINARY:-}" ]; then
  if [ -x "${FERRICSTORE_BINARY}" ]; then
    printf '%s\n' "${FERRICSTORE_BINARY}"
    exit 0
  fi
  echo "FERRICSTORE_BINARY is set but not executable: ${FERRICSTORE_BINARY}" >&2
  exit 1
fi

os="$(uname -s)"
arch="$(uname -m)"

case "${os}:${arch}" in
  Linux:x86_64|Linux:amd64)
    platform="linux-x64"
    expected_sha256="1f449163c59319009c25c954e3423054a566e8f7dda78babc8de8909a4e04c8f"
    ;;
  Linux:aarch64|Linux:arm64)
    platform="linux-arm64"
    expected_sha256="086a38b4b6a617616622cc5a0e29df852d7de63277d9c4199b7637f6b612b4f6"
    ;;
  Darwin:arm64)
    platform="darwin-arm64"
    expected_sha256="8f6d7c9275af33820c7b7114ee5f01e990eb3c36a37e7f568ebf6cd5e53524aa"
    ;;
  Darwin:x86_64)
    platform="darwin-x64"
    expected_sha256="807edc74bd1a634d4aa0c3ac1ace9e0cff81513aa2ae1108861305c1c7fdbe6c"
    ;;
  *)
    echo "Unsupported platform for ferricstore2 v${VERSION}: ${os}/${arch}" >&2
    exit 1
    ;;
esac

cache_root="${FERRICSTORE_CACHE_DIR:-${XDG_CACHE_HOME:-${HOME}/.cache}/ferricstore2}"
install_dir="${cache_root}/v${VERSION}/${platform}"
binary_path="${install_dir}/ferricstore2"

if [ -x "${binary_path}" ]; then
  printf '%s\n' "${binary_path}"
  exit 0
fi

for command in curl tar; do
  command -v "${command}" >/dev/null || {
    echo "${command} is required to download ferricstore2" >&2
    exit 1
  }
done

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "sha256sum or shasum is required to verify ferricstore2" >&2
    exit 1
  fi
}

tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore2-download.XXXXXX")"
cleanup() {
  rm -rf "${tmp_dir}"
}
trap cleanup EXIT

archive_name="ferricstore2-v${VERSION}-${platform}.tar.gz"
archive_path="${tmp_dir}/${archive_name}"
url="https://github.com/ferricstore/ferricstore2/releases/download/v${VERSION}/${archive_name}"

curl --fail --silent --show-error --location --output "${archive_path}" "${url}"

actual_sha256="$(sha256_file "${archive_path}")"
if [ "${actual_sha256}" != "${expected_sha256}" ]; then
  echo "SHA-256 mismatch for ${archive_name}: expected ${expected_sha256}, got ${actual_sha256}" >&2
  exit 1
fi

tar -xzf "${archive_path}" -C "${tmp_dir}"
extracted="${tmp_dir}/ferricstore2-v${VERSION}-${platform}/ferricstore2"
if [ ! -f "${extracted}" ]; then
  echo "Expected ferricstore2 binary not found in ${archive_name}" >&2
  exit 1
fi

mkdir -p "${install_dir}"
staged="${install_dir}/.ferricstore2.$$"
cp "${extracted}" "${staged}"
chmod 755 "${staged}"
mv -f "${staged}" "${binary_path}"

printf '%s\n' "${binary_path}"
