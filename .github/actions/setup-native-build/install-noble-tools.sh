#!/usr/bin/env bash
# Recover only the Noble amd64 archive fetches reported by the original APT transaction.
set -euo pipefail

errors=$(mktemp)
trap 'rm -f "$errors"' EXIT
if apt-get "$@" 2>"$errors"; then
    cat "$errors" >&2
    exit 0
else
    status=$?
    cat "$errors" >&2
    (( status == 100 )) || exit "$status"
fi

origin='https?://([[:alnum:]-]+\.)*(archive|security)\.ubuntu\.com/ubuntu'
archive='(pool/universe/g/gflags/(libgflags-dev|libgflags2\.2)_[[:alnum:].+~-]+_amd64\.deb)'
reason='(503[[:space:]]+Service Unavailable|Connection failed)([[:space:]]+\[IP: [^]]+\])?'
failure="^E: Failed to fetch $origin/$archive[[:space:]]+$reason[[:space:]]*$"
paths=()
while IFS= read -r line; do
    if [[ "$line" =~ $failure ]]; then
        paths+=("${BASH_REMATCH[3]}")
    elif [[ "$line" == 'E: Unable to fetch some archives, maybe run apt-get update or try with --fix-missing?' ]]; then
        continue
    elif [[ "$line" == E:* || "$line" == W:* ]]; then
        exit "$status"
    fi
done < "$errors"
(( ${#paths[@]} )) || exit "$status"

# APT supplies a quoted shell assignment with its configured absolute cache path.
eval "$(apt-config shell archives Dir::Cache::archives/d)"
staging=$(mktemp -d "$archives/partial/pangrova-gflags.XXXXXXXX")
trap 'rm -f "$errors"; rm -rf "$staging"' EXIT
for path in "${paths[@]}"; do
    filename=${path##*/}
    package=${filename%%_*}
    version=${filename#*_}
    version=${version%_amd64.deb}
    # --no-all-versions selects the candidate from the original apt-get update.
    record=$(apt-cache --no-all-versions show "$package:amd64")
    if ! grep -Fxq "Filename: $path" <<<"$record" || ! grep -Fxq "Version: $version" <<<"$record"; then
        echo "APT candidate no longer matches the failed archive $filename" >&2
        exit 1
    fi
    digest=$(sed -n 's/^SHA256: //p' <<<"$record")
    [[ "$digest" =~ ^[[:xdigit:]]{64}$ ]] || { echo "Missing candidate SHA256 for $filename" >&2; exit 1; }
    url="https://azure.archive.ubuntu.com/ubuntu/$path"
    echo "Fetching $url for APT candidate $package:amd64=$version" >&2
    curl --fail --silent --show-error --output "$staging/$filename" "$url"
    printf '%s  %s\n' "$digest" "$staging/$filename" | sha256sum --check
    identity=$(dpkg-deb --show --showformat='${Package}:${Architecture}=${Version}' "$staging/$filename")
    [[ "$identity" == "$package:amd64=$version" ]] || { echo "Unexpected archive identity: $identity" >&2; exit 1; }
done
# Publish verified files on the cache filesystem before the unchanged install runs.
for verified in "$staging"/*.deb; do
    mv -f "$verified" "$archives/"
done
apt-get "$@"
