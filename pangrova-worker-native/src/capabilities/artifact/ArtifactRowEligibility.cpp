// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#include "capabilities/artifact/ArtifactRowEligibility.h"

#include <stdexcept>
#include <utility>

namespace pangrova::artifact {

ArtifactRowEligibility::ArtifactRowEligibility(ArtifactSourceScope scope,
    const std::string& locator_path, uint64_t expected_count,
    resource::OwnerMemoryResource& owner, const std::function<void()>& checkpoint)
    : scope_(std::move(scope)), locators_(owner), mask_(&owner) {
  const auto& generation = scope_.generation;
  if (generation.artifact_id.empty() || generation.generation.empty()
      || generation.source_identity.empty() || generation.source_id.empty()
      || generation.source_snapshot.empty() || scope_.source_object_id.empty()
      || scope_.locator_object_id.empty() || expected_count == 0 || !checkpoint) {
    throw std::invalid_argument("Artifact eligibility requires an admitted non-empty immutable source");
  }
  // Empty source partitions use the existing durable EMPTY receipt and have
  // no locator artifact; never manufacture an empty sidecar to stand for it.
  locators_.load(locator_path, expected_count, RowLocatorIndex::Lookup::BIDIRECTIONAL, checkpoint);
  mask_.resize(locators_.size(), 0);
  checkpoint();
}

void ArtifactRowEligibility::add(const EligibleSourceRow& row) {
  if (sealed_) throw std::logic_error("Artifact eligibility is sealed");
  const auto& generation = scope_.generation;
  if (row.source_identity != generation.source_identity || row.source_id != generation.source_id
      || row.source_snapshot != generation.source_snapshot || row.source_object_id != scope_.source_object_id) {
    throw std::invalid_argument("Eligible row differs from the exact selected source object");
  }
  const auto ordinal = locators_.nodeForPosition(row.position);
  if (!ordinal || mask_.at(*ordinal) != 0) {
    throw std::runtime_error("Artifact eligibility locator is unknown or duplicated");
  }
  mask_[*ordinal] = 1;
  ++eligible_count_;
}

void ArtifactRowEligibility::requireSealed() const {
  if (!sealed_) throw std::logic_error("Artifact eligibility has not been sealed");
}

std::span<const uint8_t> ArtifactRowEligibility::mask() const {
  requireSealed();
  return mask_;
}

std::span<const uint64_t> ArtifactRowEligibility::positions() const {
  requireSealed();
  return locators_.positions();
}

}  // namespace pangrova::artifact
