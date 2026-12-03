#!/usr/bin/env bash
# Acquire exact source packages from the same signed APT indexes as the binary
# installation. Downstream build layers must not refresh these indexes.
set -euo pipefail

static_system_packages=(libbz2-dev libzstd-dev libevent-dev libicu-dev libxml2-dev)

installed_source_reference() {
  local reference
  reference=$(dpkg-query -W -f='${source:Package}=${source:Version}' "$1") || return "$?"
  [[ "$reference" =~ ^[a-z0-9][a-z0-9+.-]*=[^[:space:]]+$ ]] || {
    echo "Missing exact installed source identity for $1" >&2
    return 1
  }
  printf '%s\n' "$reference"
}

download_source_archive() (
  local package="$1" root="$2" reference
  reference=$(installed_source_reference "$package") || return "$?"
  mkdir "$root/$package" || return "$?"
  cd "$root/$package" || return "$?"
  chown _apt . || return "$?"
  # APT authenticates the source indexes and verifies the downloaded bytes.
  apt-get source --download-only --only-source "$reference" >&2 || return "$?"
  shopt -s nullglob
  local dscs=(*.dsc) archives=(*)
  [[ ${#dscs[@]} == 1 && -f "${dscs[0]}" ]] || {
    echo "Expected one exact source descriptor for $reference" >&2
    return 1
  }
  local archive
  for archive in "${archives[@]}"; do
    [[ -f "$archive" ]] || return 1
  done
  sha256sum -- "${archives[@]}" > SHA256SUMS || return "$?"
  printf '%s\n' "$reference" > source-reference
)

prepare_static_system_sources() {
  local root="$1" package
  mkdir "$root" || return "$?"
  for package in "${static_system_packages[@]}"; do
    download_source_archive "$package" "$root" || return "$?"
  done
}

extract_static_system_source() (
  local package="$1" root="$2" destination="$3" reference actual
  reference=$(installed_source_reference "$package") || return "$?"
  cd "$root/$package" || return "$?"
  [[ "$(cat source-reference)" == "$reference" ]] || {
    echo "Staged source identity differs from installed package: $package" >&2
    return 1
  }
  sha256sum -c SHA256SUMS >&2 || return "$?"
  shopt -s nullglob
  local dscs=(*.dsc)
  [[ ${#dscs[@]} == 1 && -f "${dscs[0]}" ]] || return 1
  dpkg-source -x "${dscs[0]}" "$destination" >&2 || return "$?"
  actual="$(dpkg-parsechangelog -l "$destination/debian/changelog" -S Source)=$(dpkg-parsechangelog -l "$destination/debian/changelog" -S Version)" || return "$?"
  [[ "$actual" == "$reference" ]] || {
    echo "Extracted source identity differs from installed package: $package" >&2
    return 1
  }
  printf '%s\n' "$destination"
)

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  [[ $# == 1 ]] || { echo "Usage: $0 SOURCE_ROOT" >&2; exit 1; }
  prepare_static_system_sources "$1"
fi
