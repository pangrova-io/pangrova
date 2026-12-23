// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <functional>
#include <span>
#include <string>
#include <vector>

#include "engine/resource/SelectedVectorBatchRead.h"

namespace pangrova::artifact {

/**
 * Deterministic single-object representation of one source object's generated
 * VECTOR values. Row identity deliberately remains in the separately signed
 * ROW_LOCATORS object so the two roles can be validated independently.
 */
struct GeneratedValueSegmentData final {
  uint32_t dimension{0};
  uint64_t row_count{0};
  std::vector<float> values;
  // One exact 0/1 flag per physical row. NULL rows retain their locator and
  // have canonical positive-zero payload, never an invented embedding.
  std::vector<uint8_t> validity;
};

/** Input evidence from the same model argument, in the original physical row order.
 * The digest is SHA-256 of exact UTF-8 logical model input bytes, before any
 * provider-specific prefix. NULL carries no digest and is distinct from empty text.
 * This describes observed bytes, not a Stage identity or a successful model call. */
struct GeneratedValueInputWitness final {
  uint8_t present{0};
  std::array<uint8_t, 32> sha256{};
  bool operator==(const GeneratedValueInputWitness&) const = default;
};

/** Bounded row attestation after the original Worker has pinned both artifact objects.
 * This carries no model payload or credential. A valid input may have no output. */
struct GeneratedValueRowWitness final {
  uint64_t physical_row_position{0};
  GeneratedValueInputWitness input{};
  bool output_present{false};
  bool operator==(const GeneratedValueRowWitness&) const = default;
};

// Driver-local, seekable access to a checksum-pinned local companion.
// No full vector payload or validity bitmap is retained. Validation and
// each selected read use the existing exact layout and bounded scratch.
class GeneratedValueSegmentReader final : public resource::SelectedFloatVectorReader {
 public:
  GeneratedValueSegmentReader(const std::string& path, uint64_t expected_rows,
      uint32_t expected_dimension, uint64_t max_bytes,
      uint32_t expected_schema_version = 2);

  uint32_t dimension() const noexcept override { return dimension_; }
  uint64_t rowCount() const noexcept { return rows_; }

  // Preserve the complete segment validation before publishing a shared
  // task plan, but use bounded local windows rather than a resident matrix.
  void validateAll(const std::function<void()>& checkpoint = {});

  // The caller supplies exactly one admitted output row. NULL still fills
  // its canonical positive-zero payload and returns false.
  bool readRow(uint64_t ordinal, std::span<float> destination,
      const std::function<void()>& checkpoint = {});

  // Only an explicitly admitted v3 file can expose its original input witness.
  GeneratedValueInputWitness readInputWitness(uint64_t ordinal,
      const std::function<void()>& checkpoint = {});

  // Exact complete source-object roster, not a sampled or untrusted caller declaration.
  // The original task owner must first materialize both immutable objects, verify
  // their signed identities and debit their exact bytes from its read grant.
  static constexpr size_t kMaximumWitnessRows = 4096;
  void readInputRoster(const std::string& pinned_locator_path,
      std::span<GeneratedValueRowWitness> destination,
      const std::function<void()>& checkpoint);

  // A single adjacent run uses at most 64 KiB (or one naturally wider
  // vector) and writes directly to the caller's admitted output rows.
  size_t maxRowsPerRead() const noexcept override;
  void readRows(uint64_t first, size_t count, std::span<float> destination,
      const std::function<void(size_t, bool)>& validity,
      const std::function<void()>& checkpoint = {}) override;

 private:
  GeneratedValueInputWitness readInputWitnessWithValidity(uint64_t ordinal,
      bool& output_present, const std::function<void()>& checkpoint);
  std::ifstream input_;
  uint32_t dimension_{0};
  uint64_t rows_{0};
  uint64_t bitmap_bytes_{0};
  uint64_t witness_offset_{0};
};

class GeneratedValueSegment final {
 public:
  static constexpr uint32_t kSchemaVersion = 2;
  static constexpr uint32_t kInputWitnessSchemaVersion = 3;
  static constexpr uint32_t kFloatVectorKind = 1;
  static constexpr uint32_t kMaxDimension = 65'536;

  static void write(const std::string& path, std::span<const float> values,
                    std::span<const uint8_t> validity, uint64_t row_count,
                    uint32_t dimension,
                    const std::function<void()>& checkpoint = {});

  // Explicit v3 writer. The old writer and its existing immutable v2 ABI
  // remain unchanged; callers must authorize the v3 format before using it.
  static void writeWithInputWitnesses(const std::string& path, std::span<const float> values,
                    std::span<const uint8_t> validity, uint64_t row_count,
                    uint32_t dimension, std::span<const GeneratedValueInputWitness> input_witnesses,
                    const std::function<void()>& checkpoint = {});

  static GeneratedValueSegmentData read(const std::string& path,
                                        uint64_t expected_rows,
                                        uint32_t expected_dimension,
                                        uint64_t max_bytes);
};

}  // namespace pangrova::artifact
