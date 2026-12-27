#!/usr/bin/env bash
set -euo pipefail

VERSION="0.2.15"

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
    expected_sha256="37864f9cf8dec43e931d04624c9edc54a7e101d4903fa6eb7cfab01432f4b28d"
    ;;
  Linux:aarch64|Linux:arm64)
    platform="linux-arm64"
    expected_sha256="73c6ad5743bb9d234676bb400e32ca4fb057ee30ae1a4fdafb022389b0da961e"
    ;;
  Darwin:arm64)
    platform="darwin-arm64"
    expected_sha256="7caf21a2be2e09e9835d9aafe0f8ec8573987328b1c97f9ad93987b098742f6f"
    ;;
  Darwin:x86_64)
    platform="darwin-x64"
    expected_sha256="2576d1b453067dd47c78660c6e69a24f8ba109789d875fabe064433bf86aa061"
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
