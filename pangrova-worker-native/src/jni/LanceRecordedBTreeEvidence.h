#pragma once

#include <jni.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>

#include "engine/resource/OrdinaryMaintenancePlanner.h"

namespace pangrova::jni {

// The same retained contributor evidence opens planning and finalization.
// This decoder alone cannot grant Worker authority or choose a spill route.
inline std::optional<resource::RecordedBTreePlanningSource> readRecordedIndexRoster(
    JNIEnv* env, jbyteArray input) {
  if (!input) throw std::invalid_argument("Missing original recorded index roster");
  constexpr jsize kHeader = 2;
  constexpr jsize kContributorBytes = 16;
  constexpr jsize kFieldEnd = kContributorBytes + 4;
  constexpr jsize kEvidenceBytes = kFieldEnd + 32;
  const auto size = env->GetArrayLength(input);
  if (size != kHeader && size != kHeader + kEvidenceBytes) {
    throw std::invalid_argument("Invalid original recorded BTree scope");
  }
  std::array<uint8_t, kHeader + kEvidenceBytes> bytes{};
  env->GetByteArrayRegion(input, 0, size, reinterpret_cast<jbyte*>(bytes.data()));
  if (env->ExceptionCheck()) throw std::invalid_argument("Cannot read original recorded BTree scope");
  if (bytes[0] != 1) throw std::invalid_argument("Invalid original recorded index roster version");
  if (bytes[1] == 0 && size == kHeader) return std::nullopt;
  if (bytes[1] != 1 || size != kHeader + kEvidenceBytes) {
    throw std::invalid_argument("Invalid original recorded index roster count");
  }
  uint32_t field = 0;
  for (jsize i = kContributorBytes; i < kFieldEnd; ++i) field = (field << 8) | bytes[kHeader + i];
  if (field > static_cast<uint32_t>(std::numeric_limits<int32_t>::max())) {
    throw std::invalid_argument("Invalid original BTree field ID");
  }
  resource::RecordedBTreePlanningSource proof{};
  proof.field_id = static_cast<int32_t>(field);
  std::copy_n(bytes.begin() + kHeader, proof.contributor.size(), proof.contributor.begin());
  std::copy_n(bytes.begin() + kHeader + kFieldEnd, proof.membership_sha256.size(), proof.membership_sha256.begin());
  return proof;
}

}  // namespace pangrova::jni
