// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <string_view>

#include "capabilities/artifact/RowLocatorIndex.h"
#include "engine/resource/OwnerMemoryResource.h"

namespace pangrova::artifact {

/** Identity supplied by the already admitted immutable generation/source owner. */
struct ArtifactGenerationScope final {
  std::string artifact_id;
  std::string generation;
  std::string source_identity;
  std::string source_id;
  std::string source_snapshot;
  bool operator==(const ArtifactGenerationScope&) const = default;
};

struct ArtifactSourceScope final {
  ArtifactGenerationScope generation;
  std::string source_object_id;
  std::string locator_object_id;
};

/** Actual selected SQL row identity. Views are borrowed only for add(). */
struct EligibleSourceRow final {
  std::string_view source_identity;
  std::string_view source_id;
  std::string_view source_snapshot;
  std::string_view source_object_id;
  uint64_t position;
};

/**
 * One exact immutable source object's ordinal eligibility, charged to the
 * same task memory owner as its existing locator index. It is not an artifact
 * admission or policy evaluator: the caller must bring the validated immutable
 * generation, materialized locator receipt and actual SQL-eligible rows.
 * Collection is single-owner; sealing makes the borrowed arrays immutable.
 * The resource owner outlives this object; returned spans borrow its storage
 * and must not escape this object's lifetime.
 */
class ArtifactRowEligibility final {
 public:
  ArtifactRowEligibility(ArtifactSourceScope scope, const std::string& locator_path,
      uint64_t expected_count, resource::OwnerMemoryResource& owner,
      const std::function<void()>& checkpoint);

  ArtifactRowEligibility(const ArtifactRowEligibility&) = delete;
  ArtifactRowEligibility& operator=(const ArtifactRowEligibility&) = delete;

  void add(const EligibleSourceRow& row);
  void seal() noexcept { sealed_ = true; }
  uint64_t eligibleCount() const noexcept { return eligible_count_; }
  uint64_t rowCount() const noexcept { return locators_.size(); }
  const ArtifactSourceScope& scope() const noexcept { return scope_; }
  std::span<const uint8_t> mask() const;
  std::span<const uint64_t> positions() const;

 private:
  void requireSealed() const;
  const ArtifactSourceScope scope_;
  RowLocatorIndex locators_;
  resource::OwnerVector<uint8_t> mask_;
  uint64_t eligible_count_{0};
  bool sealed_{false};
};

}  // namespace pangrova::artifact
