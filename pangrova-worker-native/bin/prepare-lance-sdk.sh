#!/usr/bin/env bash
# Materialize the reviewed Lance or object_store sources outside Cargo's registry.
# All files in each prepared crate are checked against its pinned digest.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
patch_file="$script_dir/../patches/lance-writer-drain.patch"
version=0.20.0
crates=(lance-io lance-file lance-encoding lance)
archives=(
  c17e6739ec725950dbe77814d34b03bd29a03c1807c1406994fcf57ff87f94ef
  b2f5a12060b6a1626a52fc7821d53a9f1e9c7d0b87cfaa4a9b08e5a7762ed98a
  8057c9ca7f3d84640514531c5dfe81fb288a24e414f086284c8bac8b3539e650
  cceab54ac337e206bab80de6438f036fa26c84b4721a45efdbd08be0bd2f9e30
)
trees=(
  4d37b8acef263e71a0bcbf2e376f7348c8874cdff64bf92a5cc880a19f54b421
  58b5cfa12fbf3b84c6deee0162df110cd95cbbf9aa149bebf0538d74c9d59749
  f545f27491068ce3d20107ccd894b6a467f7bd49f947bd8e21411ee52fc9d36c
  dbbd123c62934e6531e6ff1359ff402ecd07b13f6b020622d1623eae6a10522a
)
sources=(
  lance-io-0.20.0/src/object_writer.rs
  lance-file-0.20.0/src/v2/writer.rs
  lance-encoding-0.20.0/src/encodings/logical/primitive.rs
  lance-encoding-0.20.0/src/encodings/logical/list.rs
  lance-io-0.20.0/src/object_store.rs
  lance-io-0.20.0/src/scheduler.rs
  lance-encoding-0.20.0/src/compression_algo/fastlanes.rs
  lance-encoding-0.20.0/src/decoder.rs
  lance-encoding-0.20.0/src/encodings/logical/binary.rs
  lance-encoding-0.20.0/src/encodings/logical/blob.rs
  lance-encoding-0.20.0/src/encodings/logical/struct.rs
  lance-0.20.0/src/dataset.rs
  lance-0.20.0/src/dataset/write.rs
  lance-0.20.0/src/dataset/updater.rs
  lance-0.20.0/src/dataset/write/merge_insert.rs
  lance-0.20.0/src/dataset/fragment/write.rs
  lance-file-0.20.0/src/writer.rs
  lance-0.20.0/src/datafusion/logical_plan.rs
  lance-0.20.0/src/index/vector/ivf/v2.rs
)
before=(
  7c8a296cafe7ad6a13d6aca5d3bc230aecc723c64329b9e0b6e0f56f3dd57a20
  b15c4652e2c1a85360dd446b4eecbd7a06c0b972ae9bf871998727c223e0193e
  5e7f11feff373990928cce75375747b349026695f6a5b1ca6bf8af7654e13baf
  7d8aaf1410a5500abe398670f14d2d4b4c0570537481e3c7814b96b6ccaa52d6
  a7eb96a086820647d21f9efb2d9bb58fd056e06c7c5c8139270d6621470b5914
  11c1b92026a65e91b2dca868fea7faf35dd067065d93e481d1858d4aa5dfea53
  eb73f4de47ae3fc692eacdb6246682bf5a49835b459a18fb0922291088df170e
  d83b6d13fc0a761039b15a2d67fe887691010c229e2ca6e53277d36fdae369a0
  372b4ddbc5c8436386c9e2127ae34b134d8a8098584ba80977bc68729d70861a
  ebad2dc088224f5a59ce9c7b8908b01a4ddfbdd17c9c5d6c12b330b731008fcc
  5d1e7e7d05110a0004a22d4f6f33ecbdd94471c7ad8571ace97979880708bc63
  92aefb2c8fcab3e8f17232922028b40a007658246c81da1a8e45fb0b9294e2b4
  455193cc60b1070c2c63ff5f82f8d2e62e3c9537341e1c1a3de9a13f679d8542
  81a43f28eaf90b4d19dfbd8d37f48532c3036c92153e60d52786553e844c9193
  e6b26dd13eb622d8ade372add1952b8413b326c0d745264bbb0defa3d756dc1a
  5024d0c90447741b701118fa3fbddcb7dfccca71750f98f32a934d8b67438092
  af1f96325077d8a201f3ffb6def8965db8f23a012e8bec06ff0d79c801d52608
  a7e69cc8032586c7cb295f50cabd5ad0322978d3f917b61b70e1a07c3fb9a056
  0a9ea2ae987adf10890c6ab202ca60dc4355f49d20116c9c7235411eef58e041
)
after=(
  4cd56afd12a57380b753ce829978f837d63e30961af2c14cf459b1e084efffc6
  09e11e9bd2d02bc48623c6a0bef8a64e96dbe2238a76bec85785a2f9962ca354
  39ccca78ecf3d19822393a77add39585dec2624f741b7e653b88082c3e4a25cb
  5a11c0de38039711face1e551242e9c02200bbc79a3a89143dc205740431a3f4
  d1cac8fc7b0ca21368bd0b4d8bebcf27cbb27eeb5434dcff28ae5854080e60d6
  b6f902dd65305c056955b04d99cba6b4da8b172a23b64f22559a7eb54493b624
  2b59609139aabd6507b42a0c6b00aa05bfab1d3d5eecdace36d49fdafcb3a659
  7bd6e9e70de01b0cfcc9baf437732874868c230d93a81280340ea9bb456fabf9
  dade4ca0eeca83079c5ec09c1061b9b54a59e4a88890813df64d1e083c5dd0f8
  8ebffa42a7d884a3b2b2f2479896f7c29e6afc6f471824666aeb26af2dfe265f
  d5c0a72b227e9bf21cd48cfcee6e438b4ed6f295ceeb3db23bb927e09f82c612
  13d23fdbf44648a97318c4da25c88ef615ffe3a433cc791283ccc5135ee00cb7
  701acd68ecdf37c7e0ae546499720e3f5df0bac041de300d14cd6811eb85b167
  6746fb627f9605cfda176289ae61f182ac72bf8cfc37c355aa6edb6b1bfa3fff
  4694896caab147347fcee1ac4c42c3465bafefc61f3510b776afca0e65be2b52
  99822feec4959a8f54502334ca30cf5078f5c7d3242be80dcf6845d9f8cec5ce
  1af8724e2a1a441f342e5620023eabf63e0b3c4068b69d0a26c05fcb973e27df
  fd80fae3276db604fd77b36eb7522e6efd23c4e5e4972e6983e585c3293a23ce
  17aa4cd381dbbd1170abe5c95d2645820390fec94b64a863e56c0d6d461ae1e5
)

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
digest() { openssl dgst -sha256 "$1" | awk '{print $NF}'; }
tree_digest() {
  (
    cd "$1"
    LC_ALL=C rg --files --hidden --no-ignore | LC_ALL=C sort |
      while IFS= read -r source; do printf '%s %s\n' "$(digest "$source")" "$source"; done
  ) | openssl dgst -sha256 | awk '{print $NF}'
}
apply_patch_file() {
  local source_dir="$1"
  shift
  # Prevent discovering the containing application checkout as this SDK's root.
  GIT_CEILING_DIRECTORIES="$(dirname "$source_dir")" git -C "$source_dir" apply "$@" "$patch_file"
}
verify_source() {
  local source_dir="$1" index
  for index in "${!sources[@]}"; do
    [[ -f "$source_dir/${sources[$index]}" &&
       "$(digest "$source_dir/${sources[$index]}")" == "${after[$index]}" ]] ||
      die "Reviewed SDK source differs: ${sources[$index]}"
  done
  for index in "${!crates[@]}"; do
    [[ "$(tree_digest "$source_dir/${crates[$index]}-$version")" == "${trees[$index]}" ]] ||
      die "SDK crate includes an unreviewed modification: ${crates[$index]}"
  done
  apply_patch_file "$source_dir" --reverse --check
}
# Retry only classified transport failures. A successful transfer is verified by
# obtain_archive exactly once; a checksum or local filesystem error never retries.
download_archive() {
  local url="$1" output="$2" attempt status http_status delay
  # At most 3 transfers of 120 seconds and 2/4 second backoff: 366 seconds.
  local max_attempts=3
  for ((attempt=1; attempt<=max_attempts; attempt++)); do
    if http_status="$(curl --fail --location --silent --show-error \
        --connect-timeout 30 --max-time 120 --write-out '%{http_code}' \
        "$url" --output "$output")"; then
      return 0
    else
      status=$?
    fi
    # This is a private staging file; never reuse a partial failed transfer.
    rm -f -- "$output" || return "$?"
    if (( attempt == max_attempts )); then
      return "$status"
    fi
    case "$status" in
      # Proxy/host DNS, connection, partial transfer, timeout, empty reply,
      # send/receive interruption, or HTTP/2 stream interruption.
      5|6|7|18|28|52|55|56|92) ;;
      22)
        case "$http_status" in
          408|429|500|502|503|504) ;;
          *) return "$status" ;;
        esac
        ;;
      *) return "$status" ;;
    esac
    delay=$((2 ** attempt))
    printf 'WARN: SDK archive transport failed (curl %s, HTTP %s); retry %s/%s in %ss\n' \
      "$status" "${http_status:-000}" "$((attempt + 1))" "$max_attempts" "$delay" >&2
    sleep "$delay" || return "$?"
  done
}

# Patched path dependencies bypass Cargo's registry downloader. Keep verified
# original archives independently of the extracted, repository-patched SDK.
obtain_archive() {
  local crate="$1" expected="$2" output="$3" cached temporary
  local cache_root="${CARGO_HOME:-$HOME/.cargo}/registry/cache"
  local owned_root="${PANGROVA_HOME:-$HOME/.pangrova}/lance-sdk-archives"
  local owned_archive="$owned_root/$expected.crate"
  [[ ! -e "$output" ]] || die "SDK archive staging output already exists: $crate"
  mkdir -p "$owned_root" || return "$?"
  [[ ! -e "$owned_archive" || -f "$owned_archive" ]] || die "SDK cache entry is not a file: $crate"
  if [[ -f "$owned_archive" && "$(digest "$owned_archive")" == "$expected" ]]; then
    cp "$owned_archive" "$output" || return "$?"
    [[ "$(digest "$output")" == "$expected" ]] || die "Pinned SDK cache copy differs: $crate"
    return 0
  fi
  for cached in "$cache_root"/*/"$crate-$version.crate"; do
    if [[ -f "$cached" && "$(digest "$cached")" == "$expected" ]]; then
      cp "$cached" "$output" || return "$?"
      break
    fi
  done
  if [[ ! -f "$output" ]]; then
    download_archive "https://static.crates.io/crates/$crate/$crate-$version.crate" "$output" || return "$?"
  fi
  if [[ "$(digest "$output")" != "$expected" ]]; then
    rm -f -- "$output" || return "$?"
    die "Pinned SDK archive checksum differs: $crate"
  fi
  # Publish only verified bytes, with a same-directory atomic rename. Concurrent
  # preparations may publish the same digest; either verified copy is identical.
  temporary="$(mktemp "$owned_root/.archive.XXXXXX")" || return "$?"
  if ! cp "$output" "$temporary" || [[ "$(digest "$temporary")" != "$expected" ]] ||
      ! mv -f -- "$temporary" "$owned_archive"; then
    rm -f -- "$temporary"
    die "Could not publish verified SDK archive cache: $crate"
  fi
}

verify_upgrade_base() {
  local source_dir="$1" index expected_entries=8
  local prior_trees=(
    4d37b8acef263e71a0bcbf2e376f7348c8874cdff64bf92a5cc880a19f54b421
    58b5cfa12fbf3b84c6deee0162df110cd95cbbf9aa149bebf0538d74c9d59749
    f545f27491068ce3d20107ccd894b6a467f7bd49f947bd8e21411ee52fc9d36c
    7c7ced7068ba8d4c51e9c453d05ff0757e618f29dda4966e47abd2e617c7c68d
  )
  if [[ ${crates[0]} == object_store ]]; then
    prior_trees=(0194e9e54c1af705ba17be31bed6edc902b0d2821a7ce1a2313d1e7b9f18cfc7)
    expected_entries=2
    if [[ -e "$source_dir/Cargo.lock" ]]; then
      [[ -f "$source_dir/Cargo.lock" && "$(digest "$source_dir/Cargo.lock")" == 41b82e4e41b53847d290fa98ec33363fbfc592a84e6006ad5ab88b54e4a83b76 ]] ||
        die "SDK upgrade refuses an unreviewed derived Cargo.lock"
      expected_entries=3
    fi
  fi
  [[ "$(find "$source_dir" -mindepth 1 -maxdepth 1 | wc -l | tr -d ' ')" == "$expected_entries" ]] ||
    die "SDK upgrade base has additional or missing entries"
  for index in "${!prior_trees[@]}"; do
    [[ "$(tree_digest "$source_dir/${crates[$index]}-$version")" == "${prior_trees[$index]}" &&
       "$(digest "$source_dir/${crates[$index]}-$version.crate")" == "${archives[$index]}" ]] ||
      die "SDK upgrade refuses unreviewed prior source: ${crates[$index]}"
  done
}

# Allow the offline transport regression to source these exact helpers without
# running the SDK materialization CLI.
if [[ "${BASH_SOURCE[0]}" != "$0" ]]; then
  return 0
fi

if [[ $# == 3 && $3 == object-store ]]; then
  [[ $1 == prepare || $1 == verify || $1 == upgrade ]] || die "Unknown object-store SDK operation: $1"
  version=0.10.2
  crates=(object_store)
  archives=(e6da452820c715ce78221e8202ccc599b4a52f3e1eb3eedb487b680c81a8e3f3)
  trees=(68c56637fdda28d5b1f1c98294ec9f03b7e88d103826871eefefb6a4ab769851)
  sources=(object_store-0.10.2/src/aws/mod.rs object_store-0.10.2/src/azure/credential.rs)
  before=(72f1a5a1cc30ab54b6ed90899e01cabf5d7e1fcbabbe0a609c026a9846648e5a c85fddb0c9f197dfad250049a5bc20bbc3e2f3fa11fa887400c0f8fbbd91134b)
  after=(1fccac53bd39afad62b33aaee75aa0a8253ba6fa66a62e2ba7c7bffe96e52940 4b6a37b6bb2915092a9dc1c3ca1be88022b544b0a9f88090baf9334e62d4e562)
  patch_file="$script_dir/../patches/object-store-s3-delete-version.patch"
elif [[ $# != 2 ]]; then
  die "Usage: prepare-lance-sdk.sh prepare|verify|upgrade DESTINATION [object-store]"
fi
action="$1"
destination="$2"
[[ "$destination" == /* && "$destination" != / ]] || die "SDK destination must be an explicit absolute directory"
[[ -f "$patch_file" ]] || die "Repository-owned SDK patch is missing"
for required in git openssl rg tar; do command -v "$required" >/dev/null || die "Required tool is missing: $required"; done

case "$action" in
  verify) verify_source "$destination" ;;
  prepare|upgrade)
    if [[ -e "$destination" ]]; then
      [[ -d "$destination" ]] || die "SDK destination already exists and is not a directory"
      if [[ ${crates[0]} == object_store && -f "$destination/${sources[1]}" &&
            "$(digest "$destination/${sources[1]}")" == "${before[1]}" ]]; then
        action=upgrade
      fi
      if [[ "$action" == prepare ]]; then
        verify_source "$destination"
        exit 0
      fi
      verify_upgrade_base "$destination"
      if [[ ${crates[0]} == object_store ]]; then
        backup="$destination.0194e9e54c1af705"
      else
        backup="$destination.sdk4-b0f2587f4bb1ae0e"
      fi
      [[ ! -e "$backup" ]] || die "Validated upgrade backup already exists; refusing overwrite"
    fi
    mkdir -p "$(dirname "$destination")"
    staging="$(mktemp -d "$destination.prepare.XXXXXX")"
    trap 'rm -rf "$staging"' EXIT
    for index in "${!crates[@]}"; do
      archive="$staging/${crates[$index]}-$version.crate"
      obtain_archive "${crates[$index]}" "${archives[$index]}" "$archive"
      LC_ALL=C tar -xzf "$archive" -C "$staging"
    done
    for index in "${!sources[@]}"; do
      [[ "$(digest "$staging/${sources[$index]}")" == "${before[$index]}" ]] ||
        die "Pinned SDK source does not match reviewed patch base: ${sources[$index]}"
    done
    apply_patch_file "$staging" --check
    apply_patch_file "$staging"
    verify_source "$staging"
    # Preserve the exact verified historical input for recovery. No consumer
    # uses it; the only live path is the newly verified canonical destination.
    if [[ -e "$destination" ]]; then
      verify_upgrade_base "$destination"
      mv "$destination" "$backup"
      if ! mv "$staging" "$destination"; then
        mv "$backup" "$destination"
        die "SDK publication failed; restored its verified prior source"
      fi
    else
      [[ ! -e "$destination" ]] || die "SDK destination appeared concurrently"
      mv "$staging" "$destination"
    fi
    verify_source "$destination"
    ;;
  *) die "Unknown SDK operation: $action" ;;
esac
