#!/usr/bin/env bash
# Apply/verify the pinned SDK execution and observability patch.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
patch_dir="$(mktemp -d "${TMPDIR:-/tmp}/pangrova-velox-patch.XXXXXXXX")"
trap 'rm -f "$patch_dir/runtime.patch"; rmdir "$patch_dir"' EXIT
patch_file="$patch_dir/runtime.patch"
"${PANGROVA_FUNCTION_PYTHON:-python3}" "$script_dir/materialize-velox-patch.py" "$patch_file"
pinned_commit=3da0390118fa4b0addbfbdeb03f438ec1b1237a6
proof_version=pangrova-function-provenance-v2
contract_tools="$script_dir/../../pangrova-protocol/tools/function-contracts"
contract_declaration="$script_dir/../../pangrova-protocol/src/main/resources/function-contracts/execution-selection.json"
s3_sources="velox/connectors/hive/storage_adapters/s3fs"
source_files=(\
  velox/expression/SimpleFunctionRegistry.h
  velox/expression/SimpleFunctionRegistry.cpp
  velox/vector/BaseVector.h
  velox/vector/BaseVector.cpp
  velox/vector/arrow/Bridge.cpp
  velox/exec/RowContainer.cpp
  velox/core/PlanNode.h
  velox/core/PlanNode.cpp
  velox/exec/NestedLoopJoinProbe.h
  velox/exec/NestedLoopJoinProbe.cpp
  velox/exec/PartitionedOutput.cpp
  velox/vector/VectorStream.h
  velox/vector/VectorStream.cpp
  velox/expression/SpecialFormRegistry.h
  velox/expression/SpecialFormRegistry.cpp
  velox/expression/VectorFunction.cpp
  velox/core/QueryConfig.h
  velox/core/QueryConfig.cpp
  velox/expression/ExprCompiler.cpp
  velox/expression/FunctionCallToSpecialForm.cpp
  velox/exec/Aggregate.cpp
  velox/exec/WindowFunction.cpp
  velox/exec/WindowFunction.h
  velox/exec/Window.cpp
  velox/expression/CMakeLists.txt
  velox/exec/CMakeLists.txt
  velox/expression/FunctionRegistrySnapshot.h
  velox/expression/FunctionRegistryMutation.h
  velox/expression/FunctionRegistrySnapshot.cpp
  velox/exec/FunctionRegistrySnapshot.cpp
  velox/exec/Exchange.cpp
  velox/functions/FunctionRegistry.cpp
  velox/exec/Aggregate.h
  velox/exec/AggregateCompanionAdapter.cpp
  velox/exec/AggregateCompanionAdapter.h
  velox/exec/AggregateWindow.cpp
  velox/exec/AggregateWindow.h
  velox/exec/FunctionRegistrySnapshotBindings.cpp
  velox/expression/CastExpr.cpp
  velox/expression/CastExpr.h
  velox/expression/CoalesceExpr.cpp
  velox/expression/CoalesceExpr.h
  velox/expression/ConjunctExpr.cpp
  velox/expression/ConjunctExpr.h
  velox/expression/FunctionCallToSpecialForm.h
  velox/expression/RowConstructor.cpp
  velox/expression/RowConstructor.h
  velox/expression/SwitchExpr.cpp
  velox/expression/SwitchExpr.h
  velox/expression/TryExpr.cpp
  velox/expression/TryExpr.h
  velox/expression/VectorFunction.h
  velox/expression/FunctionRegistryIdentity.cpp
  velox/expression/FunctionRegistryIdentity.h
  velox/exec/OperatorUtils.h
  velox/exec/OperatorUtils.cpp
  velox/exec/Merge.cpp
  velox/vector/arrow/Bridge.h
  CMake/resolve_dependency_modules/duckdb.cmake
  scripts/setup-macos.sh
  velox/exec/AggregateInfo.cpp
  velox/exec/ColumnStatsCollector.cpp
  velox/exec/AggregateFunctionRegistry.cpp
  velox/exec/AggregateFunctionRegistry.h
  velox/functions/prestosql/types/UuidType.h
  velox/functions/prestosql/types/UuidRegistration.cpp
  "$s3_sources/S3ReadFile.cpp"
  "$s3_sources/S3Config.h"
  "$s3_sources/S3FileSystem.cpp"
  velox/common/memory/MemoryManagerLifecycle.h
  velox/common/memory/Memory.cpp)
base_blobs=(\
  77a3acb529dda19faf155e3e277956b5ce52faa7
  2fa36c309dec1fd30ff18f5ec9df54bc1bc9b82d
  16fb99fc09d3deb28d8a2b7c6515a1fda38d5d70
  454e72bf2aa1559d0b8e194abda4a8ee20766e53
  f980599e79a709e50941156f3398f75c43d1c96a
  5a3e8e291e05bfa52f8b0c2bedc4bcf069ffa7d7
  4a1ba1579cde2cf7619fa6378ad7ae8f5533112a
  ac399190e815639816e3130cd93fe89e6b2b3dd2
  cbec6cc4dae04816040eeca784360cad0e8da7df
  868e8088920b242d1c6ef6a2a6821412e303a6a6
  ba4e23d738b1e70a7b6541e694e8ea11d2febd24
  7da701b1a9e7d68f8512fd6ff8a9d0d3ec416922
  b257436dfd5be7ebc10331a4fad8a042e70b05b0
  167d37981750bc2178c1942c7b0f73ef0dbdab2a
  dbfeb4b2c6bac8b5b46ce27fcc1b0a55ad37df4a
  08cf3c5c31e599d5719542d0bf2ff009a2454f11
  772015daa1f5886423365a1c174de6dad3a51077
  4a31862590ad4014e147fe2c58582d6c7738fe9d
  9a8e96f7089c3a45c328c3db73498a0efca127ce
  c23fbd8ba75f36d00db1b38fab9077dcd3e21761
  c48cfe47a9169912e1bd81b3afca893f45f008b7
  3c2d31cf62c31a0bd96c1e526612b0ae2191a805
  7f997dfc911831c924218bd9830b86f502c9472d
  f9107522f0a3bdf32ba675510050a5e80b7e08b5
  5983d146b628949a2f29d170acc0e83049be47e5
  3a5bec7e6e8760e9a041640a7e85f3cf3eabdfbb
  ABSENT
  ABSENT
  ABSENT
  ABSENT
  c72cfeada07c9e0e6e448cfd78a9782cf954c6cd
  a76b738eb6e21192f186eb055ab85dc65d4f76fc
  d38f91bc3af027bc128e9048b5b681d7446b0c1c
  9aab4fbac9b0ec815ea98b7ed3e76f3b6b4af991
  fc0a5909f8a69813808bd10cebabfb4534b9c0bc
  6c90a4fd1d5a6af07b3e84ae35e6f2879b5fa37e
  09bb55f06199c45acea6f073dfd068e83f74dfd2
  ABSENT
  1fa4dd7e14cc090938f2df7eb3645314a99f6fbb
  9a08ceaba41f82f348ffff3f7963b562ff7ca186
  4f7023aee328e871b456e1405fea0a8221ecdc3c
  8afbcdfffb6baf7f7761540ea032b7e82348bc53
  1dd98b46120750d0a1a5736a886008be72b8c111
  ba3135f11103cb4dc22998956e9049724a0b9308
  9da39b70edd6358ba9e43394797b65cbaeae03d9
  323acac23666899922f3dac1fbb87726d73aceee
  dd84d26ca973c1c5981f165e742633c00b2a9d10
  500ea7c665bf11a5976713183397c7aa9a87544f
  15ac6ca0514c2587b9448bfece2913db382807c1
  174947c3abd2a952f90a99b38e827d3d8772a64b
  d248f9dcef87174ecbe301406c8bf8f218b27515
  cbe213947ede61339db7371212bbb7d6993e01d6
  ABSENT
  ABSENT
  909a208611d496cce513ae3b571f82f0d17ffb3e
  c4ed55d7716c9c9f13e461984ff6cca8accc27e7
  0f42d3dcac42aafa3de1f84142ef61e5750378ff
  278d82d0122cd2723df3173456b4e9c700109328
  bd3fbd7e14f8afc7f7377a3efd7142a49c495fe7
  aded94e0fb4ca19fab31ce8e9c819cf61cfa60d6
  044a510e848c7587c74215dcd45ad355ef0a25d6
  1ec85678924b640fc18cd83c015c799bdc1ed4fa
  1122218c3600f0976b6f0d82de7f693227ba53a9
  4adea534887b43e4a12f74b1f08647eba42d8e07
  c6bd305434a5dd78322fab7d646aea6c25f7f47b
  39797eeef29429ab0976a8b35299822b497283f2
  f19587114ebcb234542f308401cb60581d4aacda
  cd094a59832294e5f96a8cc2c4642d01f7b1fd59
  d96fd7707dc2383ade8941d990d21daa314fe9a4
  ABSENT
  7c1f9d8dc577576dc9f8731f6edf76400829e084)
prior_blobs=(\
  08c31f1bd17085dd98c8a986ff046a660b6893db
  650df1062c638a358291060fc634c2ace82af533
  f8d7e9600c182955a9b13fff2845348072c4d28b
  26ca432896b1aa049be643062d49cb65994964b2
  53d51844e9b1f8097ef5cc197fba2191c4f823bb
  ae843dcab73e3918ef9f8820c979b238710b2f61
  2585c367f6da90bc4bb232da48fa31da0da3ab85
  be770ab32470268a7d803becd4a6b6d1324dca25
  682197119052d3c37fdb1a3107f43faec5ef4f7c
  de710ca54e747ffaea22d8fa0118675103546723
  2b6b2f26ee9390364ee596d3d718ed9c073dd40c
  f6bca6e8ad2e1a751433b85236fbcb532a0b50bd
  9674307c95af9a08ba47b2af3d4d1381cf40c620
  3032d1783035b34ecf06fcc8daddfb5d68b476fd
  7e7e53501baa67233c88de429cf309e8d22ed7f6
  d6abd93b9d1768eb49658e1ad2adc7c9956b53c0
  272fde3930aabee45f50ca5c74c133dc9e93e4e5
  ff1f8c7b28e234ff5e1d504916c7952f46305f0a
  17b58aeec67e501662396e1803471a262b74fae6
  1beac39936d5c0cc6e0015635cb77202b293222a
  ab59a62db58f437c4f540e4f3c5217f4259c3480
  a6e95694650c79e7b958a976d16d5bb5eb6ec24a
  c4c1ee246cfe80d2623c921cc5db2e31ec594c5b
  04b2d3c87f9dfeb3fe665bef1e45fe74f766bf82
  a70edf476d9d9e8acea5de30ef5d040d3e73b20f
  41b70e6439f91a902327b5d0ea73928e4b38b30b
  fe0dc974cbcf4b047a29cfae1ce2a29480ecad2f
  559a593f1cc977e4ef8d5ea71235f16863fc0a7c
  2ff089bd70c7ae6f7eda7190b797f254c6ee9c31
  2250fe6d85ab5309895afe58d60c8e9b73542346
  92a3c8d96710c49fbe1810b5f4cd5df17d2a3c0e
  d86a5434a749972c146567708cf66dd5231811c8
  5b10a60a47a66591adc4e7aa08432778c05dbfb1
  ea7d56a551c1c5919c496895310e1102181255a1
  2251ee3ca370c8b0d6d637970c8df7e1d54a157c
  97f6e9324c11f6dc107ac00f5b0b1294cf8ce883
  c3252547b2892a8fe01a4a92aca75f3c36e1df46
  dc4991ad52266798de66eac75649825b69de58c2
  ae849762bd3a0964d9cde69f6551e716153bf687
  426f8fa7049f7fb5fd55c653a65c3ed4fce993ce
  6534182e2fd9026fde8dd0e74bdd547cc5c3eda0
  7331a29d5065bd610998e5a4109a138009a8dc53
  c680ccdc2e7e1c25546b9854ee69a8d239f0cac4
  0002bcd35ffae82de81ed6cb81cca6ecf92fdcb9
  9c2d1466a9d4e31da4e9683002564e749f6598dd
  afab5d76ddcca3ea18291454fd7224e6fb949978
  0d8bce648a4275797e9ccc3b703667b2f6bf09aa
  c57b144bc15ed2e74d11ad6e48af54551b84f00f
  c06be0a386dc9b1c200753ee98a3b7b3cab7f043
  7350defbf51d7a9f82caa3061230c823a7f52f59
  a1f6c07696510b4b7d303a39fe29a26ed0a979ff
  7d380506175f1622ccb293e9d0a759e0cfc43f23
  3afa5fabc310e11ba77ee3effbdaaa7baf3522bd
  27ca5c805461591bb7d0618c471b213c0ffefe71
  7ab49db75e49f73ca4d2b7ba39f1f2180684cfe3
  bd763da3678e28d0a0ed4970fdd20ee7e412c827
  a1955e70aa55d5b641a432fec0f504bd3b867042
  1175121782d19a2dc5fabfa3625de2db0c989543
  3a2b866cf71205f9fb0c994db7dcc6d39365bce4
  c910e8dde2fda95285767e4ff4d2d9012fc345a2
  7020e357610a2c91b42c0308afc65e47c756b6b0
  6e8bc195e5bfaf39af9a9151d6dd1c796dece931
  a73329db62f250a96866865bce653bc8a373b8d7
  24150367534e6636e7cb56dcd23cca44b1188e21
  0d622555a73c5c587c6253e5714d592031780e50
  820e77cbcc4abe8236ec0ba7e028a45880eece23
  f19587114ebcb234542f308401cb60581d4aacda
  cd094a59832294e5f96a8cc2c4642d01f7b1fd59
  d96fd7707dc2383ade8941d990d21daa314fe9a4
  0c0b965801a5fae1ce528ab9034f5dd7f024e04d
  f3d75b24e9dfc7bf6b0b5ae519122881cd8a959c)
patched_blobs=(\
  dcc6536dfe816128ea1614d46a348b6d4ae39730
  753b3709026e39fe6f3173d61d73e965091b7510
  f8d7e9600c182955a9b13fff2845348072c4d28b
  26ca432896b1aa049be643062d49cb65994964b2
  5a691d8f48f88c20e1ce35b4b483eef2d2a9b385
  ae843dcab73e3918ef9f8820c979b238710b2f61
  2585c367f6da90bc4bb232da48fa31da0da3ab85
  be770ab32470268a7d803becd4a6b6d1324dca25
  682197119052d3c37fdb1a3107f43faec5ef4f7c
  de710ca54e747ffaea22d8fa0118675103546723
  2b6b2f26ee9390364ee596d3d718ed9c073dd40c
  f6bca6e8ad2e1a751433b85236fbcb532a0b50bd
  9674307c95af9a08ba47b2af3d4d1381cf40c620
  3032d1783035b34ecf06fcc8daddfb5d68b476fd
  7e7e53501baa67233c88de429cf309e8d22ed7f6
  d6abd93b9d1768eb49658e1ad2adc7c9956b53c0
  272fde3930aabee45f50ca5c74c133dc9e93e4e5
  ff1f8c7b28e234ff5e1d504916c7952f46305f0a
  17b58aeec67e501662396e1803471a262b74fae6
  1beac39936d5c0cc6e0015635cb77202b293222a
  ab59a62db58f437c4f540e4f3c5217f4259c3480
  a6e95694650c79e7b958a976d16d5bb5eb6ec24a
  c4c1ee246cfe80d2623c921cc5db2e31ec594c5b
  04b2d3c87f9dfeb3fe665bef1e45fe74f766bf82
  a70edf476d9d9e8acea5de30ef5d040d3e73b20f
  41b70e6439f91a902327b5d0ea73928e4b38b30b
  fe0dc974cbcf4b047a29cfae1ce2a29480ecad2f
  559a593f1cc977e4ef8d5ea71235f16863fc0a7c
  2ff089bd70c7ae6f7eda7190b797f254c6ee9c31
  2250fe6d85ab5309895afe58d60c8e9b73542346
  92a3c8d96710c49fbe1810b5f4cd5df17d2a3c0e
  d86a5434a749972c146567708cf66dd5231811c8
  5b10a60a47a66591adc4e7aa08432778c05dbfb1
  ea7d56a551c1c5919c496895310e1102181255a1
  2251ee3ca370c8b0d6d637970c8df7e1d54a157c
  97f6e9324c11f6dc107ac00f5b0b1294cf8ce883
  c3252547b2892a8fe01a4a92aca75f3c36e1df46
  dc4991ad52266798de66eac75649825b69de58c2
  ae849762bd3a0964d9cde69f6551e716153bf687
  426f8fa7049f7fb5fd55c653a65c3ed4fce993ce
  6534182e2fd9026fde8dd0e74bdd547cc5c3eda0
  7331a29d5065bd610998e5a4109a138009a8dc53
  c680ccdc2e7e1c25546b9854ee69a8d239f0cac4
  0002bcd35ffae82de81ed6cb81cca6ecf92fdcb9
  9c2d1466a9d4e31da4e9683002564e749f6598dd
  afab5d76ddcca3ea18291454fd7224e6fb949978
  0d8bce648a4275797e9ccc3b703667b2f6bf09aa
  c57b144bc15ed2e74d11ad6e48af54551b84f00f
  c06be0a386dc9b1c200753ee98a3b7b3cab7f043
  7350defbf51d7a9f82caa3061230c823a7f52f59
  a1f6c07696510b4b7d303a39fe29a26ed0a979ff
  7d380506175f1622ccb293e9d0a759e0cfc43f23
  3afa5fabc310e11ba77ee3effbdaaa7baf3522bd
  27ca5c805461591bb7d0618c471b213c0ffefe71
  7ab49db75e49f73ca4d2b7ba39f1f2180684cfe3
  bd763da3678e28d0a0ed4970fdd20ee7e412c827
  a1955e70aa55d5b641a432fec0f504bd3b867042
  1175121782d19a2dc5fabfa3625de2db0c989543
  3a2b866cf71205f9fb0c994db7dcc6d39365bce4
  c910e8dde2fda95285767e4ff4d2d9012fc345a2
  7020e357610a2c91b42c0308afc65e47c756b6b0
  6e8bc195e5bfaf39af9a9151d6dd1c796dece931
  a73329db62f250a96866865bce653bc8a373b8d7
  24150367534e6636e7cb56dcd23cca44b1188e21
  0d622555a73c5c587c6253e5714d592031780e50
  820e77cbcc4abe8236ec0ba7e028a45880eece23
  5be035f90260a4b2f4b99dc0a2b50cf363094db1
  1016ab8f435d110dd1d9f5afceed20307fac84ad
  2be39f7c4c558c7486ae38a72fbffb665c293485
  0c0b965801a5fae1ce528ab9034f5dd7f024e04d
  f3d75b24e9dfc7bf6b0b5ae519122881cd8a959c)

die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }
digest() { openssl dgst -sha256 "$1" | awk '{print $NF}'; }

[[ $# -ge 2 ]] || die "Usage: apply-velox-patches.sh apply|verify|record SOURCE [ARCHIVE IDENTITY_INSPECTOR]"
action="$1"
source_dir="$2"
[[ ${#source_files[@]} == ${#base_blobs[@]} &&
   ${#source_files[@]} == ${#patched_blobs[@]} &&
   ${#source_files[@]} == ${#prior_blobs[@]} ]] || \
  die "Reviewed SDK source and checkpoint blob tables must have identical cardinality"
[[ -d "$source_dir/.git" && -f "$patch_file" ]] || die "Pinned source or patch is missing"
[[ "$(git -C "$source_dir" rev-parse HEAD)" == "$pinned_commit" ]] || \
  die "Velox patch requires the exact pinned source commit"
for index in "${!source_files[@]}"; do
  if [[ "${base_blobs[$index]}" == ABSENT ]]; then
    [[ -z "$(git -C "$source_dir" ls-tree HEAD -- "${source_files[$index]}")" ]] || \
      die "New owned SDK source unexpectedly exists in the pinned base"
  else
    [[ "$(git -C "$source_dir" rev-parse "HEAD:${source_files[$index]}")" == "${base_blobs[$index]}" ]] || \
      die "Pinned source blob differs from reviewed base: ${source_files[$index]}"
  fi
done

matches_blob() {
  local file="$1" expected="$2"
  [[ ! -L "$source_dir/$file" ]] || return 1
  if [[ "$expected" != ABSENT ]]; then
    if [[ "$file" == scripts/setup-macos.sh ]]; then
      [[ -x "$source_dir/$file" ]] || return 1
    else
      [[ ! -x "$source_dir/$file" ]] || return 1
    fi
  fi
  if [[ "$expected" == ABSENT ]]; then
    [[ ! -e "$source_dir/$file" ]]
  else
    [[ -f "$source_dir/$file" && "$(git -C "$source_dir" hash-object "$file")" == "$expected" ]]
  fi
}

has_blobs() {
  local state="$1" index expected
  for index in "${!source_files[@]}"; do
    case "$state" in
      base) expected="${base_blobs[$index]}" ;;
      prior) expected="${prior_blobs[$index]}" ;;
      previous)
        expected="${patched_blobs[$index]}"
        if [[ "${source_files[$index]}" == velox/vector/arrow/Bridge.cpp ]]; then
          expected=919d2c73025eb535124c1c9a4c7895ee9a151bcc
        elif [[ "${source_files[$index]}" == "$s3_sources/"* ]]; then
          expected="${base_blobs[$index]}"
        fi
        ;;
      patched) expected="${patched_blobs[$index]}" ;;
      before_s3_stats)
        expected="${patched_blobs[$index]}"
        if [[ "${source_files[$index]}" == "$s3_sources/"* ]]; then
          expected="${base_blobs[$index]}"
        fi
        ;;
      before_registry_ordering) expected="${patched_blobs[$index]}" ;;
      *) die "Unknown reviewed SDK source state: $state" ;;
    esac
    if [[ "$state" == previous || "$state" == before_s3_stats || "$state" == before_registry_ordering ]]; then
      case "${source_files[$index]}" in
        velox/expression/SimpleFunctionRegistry.h) expected=08c31f1bd17085dd98c8a986ff046a660b6893db ;;
        velox/expression/SimpleFunctionRegistry.cpp) expected=650df1062c638a358291060fc634c2ace82af533 ;;
      esac
    fi
    matches_blob "${source_files[$index]}" "$expected" || return 1
  done
}

verify_source() {
  has_blobs patched || die "SDK source lacks the complete patch or has unreviewed drift"
  git -C "$source_dir" apply --unidiff-zero --reverse --check "$patch_file"
}

prior_upgrade_patch() {
  # Upgrade only the complete, reviewed source checkpoint immediately preceding
  # the timestamp range fix. Reject partial or unknown drift.
  cat <<'PANGROVA_PRIOR_UPGRADE'
diff --git a/velox/vector/arrow/Bridge.cpp b/velox/vector/arrow/Bridge.cpp
index 53d5184..5a691d8 100644
--- a/velox/vector/arrow/Bridge.cpp
+++ b/velox/vector/arrow/Bridge.cpp
@@ -548,0 +549,14 @@ void gatherFromTimeBuffer(
+// Signed seconds may overflow int64 before the positive subsecond remainder
+// brings the result back into range (for example, INT64_MIN nanoseconds).
+int64_t timestampNanosForArrow(const Timestamp& timestamp) {
+  const __int128_t nanos = static_cast<__int128_t>(timestamp.getSeconds()) *
+          1'000'000'000 +
+      timestamp.getNanos();
+  VELOX_USER_CHECK(
+      nanos >= INT64_MIN && nanos <= INT64_MAX,
+      "Timestamp({}, {}) is outside the Arrow nanosecond range",
+      timestamp.getSeconds(),
+      timestamp.getNanos());
+  return static_cast<int64_t>(nanos);
+}
+
@@ -557,17 +571,5 @@ void gatherFromTimestampBuffer(
-  vector_size_t j = 0; // index into dst
-  if (!vec.mayHaveNulls() || vec.getNullCount() == 0) {
-    switch (unit) {
-      case TimestampUnit::kSecond:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].getSeconds(); });
-        break;
-      case TimestampUnit::kMilli:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].toMillis(); });
-        break;
-      case TimestampUnit::kMicro:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].toMicros(); });
-        break;
-      case TimestampUnit::kNano:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].toNanos(); });
-        break;
-      default:
-        VELOX_UNREACHABLE();
+  const auto gather = [&](const auto& convert) {
+    vector_size_t ordinal = 0;
+    if (!rows.masked() && (!vec.mayHaveNulls() || vec.getNullCount() == 0)) {
+      rows.apply([&](vector_size_t row) { dst[ordinal++] = convert(src[row]); });
+      return;
@@ -575,2 +577,5 @@ void gatherFromTimestampBuffer(
-    return;
-  }
+    rows.applyWithVisibility([&](vector_size_t row, bool hidden) {
+      // A null parent may have left this child's value uninitialized.
+      dst[ordinal++] = hidden || vec.isNullAt(row) ? 0 : convert(src[row]);
+    });
+  };
@@ -579,6 +584 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].getSeconds();
-        }
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.getSeconds(); });
@@ -587,6 +587 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].toMillis();
-        }
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.toMillis(); });
@@ -595,6 +590 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].toMicros();
-        };
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.toMicros(); });
@@ -603,6 +593 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].toNanos();
-        }
-        j++;
-      });
+      gather(timestampNanosForArrow);
PANGROVA_PRIOR_UPGRADE
}

previous_upgrade_patch() {
  cat <<'PANGROVA_PREVIOUS_UPGRADE'
diff --git a/velox/vector/arrow/Bridge.cpp b/velox/vector/arrow/Bridge.cpp
index 919d2c7..5a691d8 100644
--- a/velox/vector/arrow/Bridge.cpp
+++ b/velox/vector/arrow/Bridge.cpp
@@ -571,17 +571,5 @@ void gatherFromTimestampBuffer(
-  vector_size_t j = 0; // index into dst
-  if (!vec.mayHaveNulls() || vec.getNullCount() == 0) {
-    switch (unit) {
-      case TimestampUnit::kSecond:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].getSeconds(); });
-        break;
-      case TimestampUnit::kMilli:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].toMillis(); });
-        break;
-      case TimestampUnit::kMicro:
-        rows.apply([&](vector_size_t i) { dst[j++] = src[i].toMicros(); });
-        break;
-      case TimestampUnit::kNano:
-        rows.apply([&](vector_size_t i) { dst[j++] = timestampNanosForArrow(src[i]); });
-        break;
-      default:
-        VELOX_UNREACHABLE();
+  const auto gather = [&](const auto& convert) {
+    vector_size_t ordinal = 0;
+    if (!rows.masked() && (!vec.mayHaveNulls() || vec.getNullCount() == 0)) {
+      rows.apply([&](vector_size_t row) { dst[ordinal++] = convert(src[row]); });
+      return;
@@ -589,2 +577,5 @@ void gatherFromTimestampBuffer(
-    return;
-  }
+    rows.applyWithVisibility([&](vector_size_t row, bool hidden) {
+      // A null parent may have left this child's value uninitialized.
+      dst[ordinal++] = hidden || vec.isNullAt(row) ? 0 : convert(src[row]);
+    });
+  };
@@ -593,6 +584 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].getSeconds();
-        }
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.getSeconds(); });
@@ -601,6 +587 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].toMillis();
-        }
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.toMillis(); });
@@ -609,6 +590 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = src[i].toMicros();
-        };
-        j++;
-      });
+      gather([](const Timestamp& value) { return value.toMicros(); });
@@ -617,6 +593 @@ void gatherFromTimestampBuffer(
-      rows.apply([&](vector_size_t i) {
-        if (!vec.isNullAt(i)) {
-          dst[j] = timestampNanosForArrow(src[i]);
-        }
-        j++;
-      });
+      gather(timestampNanosForArrow);
PANGROVA_PREVIOUS_UPGRADE
}

registry_ordering_upgrade_patch() {
  # Accept only a complete previously reviewed checkpoint before this delta.
  cat <<'PANGROVA_REGISTRY_ORDERING_UPGRADE'
--- a/velox/expression/SimpleFunctionRegistry.h
+++ b/velox/expression/SimpleFunctionRegistry.h
@@ -19,0 +20 @@
+#include <map>
@@ -63,3 +64,8 @@
-using SignatureMap = std::unordered_map<
-    FunctionSignature,
-    std::vector<std::shared_ptr<const FunctionEntry>>>;
+struct SimpleFunctionSignatureLess {
+  bool operator()(const FunctionSignature& left, const FunctionSignature& right) const;
+};
+
+// Both runtime selection and registry snapshots traverse the same cross-platform
+// logical buckets. A bucket retains its existing physical implementation order.
+using SignatureMap = std::map<FunctionSignature,
+    std::vector<std::shared_ptr<const FunctionEntry>>, SimpleFunctionSignatureLess>;
@@ -132 +138 @@
-  /// Actual entries in original registry traversal order. Owns both metadata
+  /// Actual entries in live resolver traversal order. Owns both metadata
--- a/velox/expression/SimpleFunctionRegistry.cpp
+++ b/velox/expression/SimpleFunctionRegistry.cpp
@@ -17,0 +18,3 @@
+#include <algorithm>
+#include <compare>
+#include <tuple>
@@ -33,0 +37,61 @@
+}
+
+namespace {
+
+std::strong_ordering compareTypeSignature(
+    const TypeSignature& left, const TypeSignature& right);
+
+std::strong_ordering compareTypeSignatures(
+    const std::vector<TypeSignature>& left,
+    const std::vector<TypeSignature>& right) {
+  return std::lexicographical_compare_three_way(
+      left.begin(), left.end(), right.begin(), right.end(), compareTypeSignature);
+}
+
+std::strong_ordering compareTypeSignature(
+    const TypeSignature& left, const TypeSignature& right) {
+  const auto first = std::forward_as_tuple(std::string_view(left.baseName()),
+                                left.rowFieldName(),
+                                left.variableArity()) <=>
+      std::forward_as_tuple(std::string_view(right.baseName()),
+                 right.rowFieldName(),
+                 right.variableArity());
+  return first != 0 ? first
+                    : compareTypeSignatures(left.parameters(), right.parameters());
+}
+
+using VariableKey = std::tuple<std::string_view, std::string_view,
+    std::string_view, unsigned, bool, bool, bool>;
+
+std::vector<VariableKey> variableKeys(const FunctionSignature& signature) {
+  std::vector<VariableKey> keys;
+  keys.reserve(signature.variables().size());
+  for (const auto& [name, variable] : signature.variables()) {
+    const auto typed = variable.isTypeParameter();
+    const auto kind = typed ? 0u : variable.isIntegerParameter() ? 1u : 2u;
+    keys.emplace_back(name, variable.name(), variable.constraint(), kind,
+        typed && variable.knownTypesOnly(), typed && variable.orderableTypesOnly(),
+        typed && variable.comparableTypesOnly());
+  }
+  std::sort(keys.begin(), keys.end());
+  return keys;
+}
+
+} // namespace
+
+bool SimpleFunctionSignatureLess::operator()(
+    const FunctionSignature& left, const FunctionSignature& right) const {
+  if (auto order = compareTypeSignatures(left.argumentTypes(), right.argumentTypes());
+      order != 0) {
+    return order < 0;
+  }
+  if (auto order = compareTypeSignature(left.returnType(), right.returnType());
+      order != 0) {
+    return order < 0;
+  }
+  if (left.variableArity() != right.variableArity()) {
+    return left.variableArity() < right.variableArity();
+  }
+  // The comparator's equivalence must be exactly Velox signature equality.
+  // In particular the constant-argument bits are not part of that identity.
+  return variableKeys(left) < variableKeys(right);
PANGROVA_REGISTRY_ORDERING_UPGRADE
}

apply_registry_ordering() {
  registry_ordering_upgrade_patch | git -C "$source_dir" apply --unidiff-zero --check
  registry_ordering_upgrade_patch | git -C "$source_dir" apply --unidiff-zero
}

apply_s3_changes() {
  git -C "$source_dir" apply --unidiff-zero --check --include="$s3_sources/*" "$patch_file"
  git -C "$source_dir" apply --unidiff-zero --include="$s3_sources/*" "$patch_file"
}

case "$action" in
  apply)
    if has_blobs base; then
      git -C "$source_dir" apply --unidiff-zero --check "$patch_file"
      git -C "$source_dir" apply --unidiff-zero "$patch_file"
    elif has_blobs prior; then
      prior_upgrade_patch | git -C "$source_dir" apply --unidiff-zero --check
      prior_upgrade_patch | git -C "$source_dir" apply --unidiff-zero
      apply_s3_changes
      apply_registry_ordering
    elif has_blobs previous; then
      previous_upgrade_patch | git -C "$source_dir" apply --unidiff-zero --check
      previous_upgrade_patch | git -C "$source_dir" apply --unidiff-zero
      apply_s3_changes
      apply_registry_ordering
    elif has_blobs before_s3_stats; then
      apply_s3_changes
      apply_registry_ordering
    elif has_blobs before_registry_ordering; then
      apply_registry_ordering
    elif ! has_blobs patched; then
      die "Unsupported partial SDK patch or unreviewed drift; use the exact pinned base or reviewed source checkpoint"
    fi
    verify_source
    ;;
  verify) verify_source ;;
  record)
    verify_source
    [[ $# == 4 && -f "$3" && -x "$4" ]] || die "Recording requires the actual rebuilt archive and its linked identity inspector"
    input_digest="$("${PANGROVA_FUNCTION_PYTHON:-python3}" "$contract_tools/generate_execution_selection.py" \
      --declaration "$contract_declaration" --input-digest-only)"
    [[ "$input_digest" =~ ^[0-9a-f]{64}$ ]] || die "Malformed current generation input identity"
    patch_digest="$(digest "$patch_file")"
    archive_digest="$(digest "$3")"
    provenance_file="$3.pangrova-provenance"
    if [[ -e "$provenance_file" ]]; then
      [[ -f "$provenance_file" ]] || die "Existing provenance is not a regular file"
      {
        IFS= read -r recorded_version || die "Missing provenance format version"
        IFS= read -r recorded_commit || die "Missing provenance commit"
        IFS= read -r recorded_patch || die "Missing provenance patch digest"
        IFS= read -r recorded_inputs || die "Missing provenance generator input digest"
        IFS= read -r recorded_archive || die "Missing provenance archive digest"
        extra_line=""
        if IFS= read -r extra_line || [[ -n "$extra_line" ]]; then
          die "Existing provenance must contain exactly five lines"
        fi
      } < "$provenance_file"
      [[ "$recorded_version" == "$proof_version" && "$recorded_commit" == "$pinned_commit" &&
         "$recorded_patch" =~ ^[0-9a-f]{64}$ &&
         "$recorded_inputs" =~ ^[0-9a-f]{64}$ &&
         "$recorded_archive" =~ ^[0-9a-f]{64}$ ]] || die "Malformed existing provenance"
      # A known identical old archive cannot become a new-patch build merely
      # by changing its record. This is not authentication or behavior proof.
      if [[ ( "$recorded_patch" != "$patch_digest" || "$recorded_inputs" != "$input_digest" ) &&
            "$recorded_archive" == "$archive_digest" ]]; then
        die "Archive is unchanged from the recorded prior patch; rebuild it"
      fi
    fi
    inspection="$("$4")" || die "Actual archive identity inspector failed"
    [[ "$inspection" == "$(printf '%s\n%s\n%s' "$input_digest" "$patch_digest" "$archive_digest")" ]] || \
      die "Actual archive generation inputs, compiled patch or linked archive identity differ; rebuild it"
    nm -g "$3" | awk 'NF >= 2 && $(NF-1) ~ /^[TW]$/ && $NF ~ /getFunctionMetadataSnapshot/ { found=1 } END { exit !found }' || \
      die "Archive does not define the actual registration snapshot API; rebuild it"
    nm -g "$3" | awk 'NF >= 2 && $(NF-1) ~ /^[TW]$/ && $NF ~ /FunctionRegistrySnapshot.*capture/ { found=1 } END { exit !found }' || \
      die "Archive does not define the owned full registry snapshot; rebuild it"
    nm -g "$3" | awk 'NF >= 2 && $(NF-1) ~ /^[TW]$/ && $NF ~ /ownsMemoryPool/ { found=1 } END { exit !found }' || \
      die "Archive does not define Vector pool ownership; rebuild it"
    printf '%s\n%s\n%s\n%s\n%s\n' "$proof_version" "$pinned_commit" "$patch_digest" "$input_digest" "$archive_digest" \
      > "$3.pangrova-provenance"
    ;;
  *) die "Unknown patch operation: $action" ;;
esac
