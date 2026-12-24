// Copyright (c) Pangrova contributors. All rights reserved.
// Licensed under the Apache License, Version 2.0.

#pragma once

#include <openssl/evp.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <span>
#include <stdexcept>
#include <string_view>
#include <unordered_map>

namespace pangrova::artifact {

/**
 * One task, one physical source. Compare values actually returned by the
 * immutable sidecar against the values the existing ANN sink actually takes.
 * No row payload is retained. Only read-ahead digests occupy bounded memory.
 */
class GeneratedAnnConsumption final {
 public:
  static constexpr uint64_t kPendingRowCharge = 128;
  using Digest = std::array<unsigned char, 32>;

  explicit GeneratedAnnConsumption(uint64_t memoryBytes)
      : max_pending_(memoryBytes / kPendingRowCharge),
        ordered_(EVP_MD_CTX_new(), EVP_MD_CTX_free) {
    if (max_pending_ == 0 || !ordered_ || EVP_DigestInit_ex(ordered_.get(), EVP_sha256(), nullptr) != 1) {
      throw std::runtime_error("Cannot allocate bounded generated ANN evidence");
    }
  }

  void configure(std::string_view source, std::string_view binding, uint64_t rows, uint32_t dimension) {
    std::scoped_lock lock(mutex_);
    if (expected_rows_ != 0 || rows == 0 || dimension == 0 || source.empty() || binding.size() != 32) {
      throw std::runtime_error("Generated ANN evidence requires one exact sidecar input");
    }
    expected_rows_ = rows;
    dimension_ = dimension;
    append(ordered_.get(), "pangrova.generated-ann.consumption.v1");
    integer(ordered_.get(), source.size());
    append(ordered_.get(), source);
    append(ordered_.get(), binding);
    integer(ordered_.get(), rows);
    integer(ordered_.get(), dimension);
  }

  void observe(uint64_t position, std::span<const float> coordinates, bool present) {
    std::scoped_lock lock(mutex_);
    if (sealed_ || !present || coordinates.size() != dimension_ || expected_rows_ == 0
        || read_rows_ >= expected_rows_ || pending_.size() >= max_pending_
        || !pending_.emplace(position, rowDigest(position, coordinates)).second) {
      throw std::runtime_error("Generated ANN sidecar observation is incomplete, duplicate or exceeds its grant");
    }
    ++read_rows_;
  }

  void consume(uint64_t position, std::span<const float> coordinates) {
    std::scoped_lock lock(mutex_);
    auto row = pending_.find(position);
    if (sealed_ || coordinates.size() != dimension_ || row == pending_.end()
        || row->second != rowDigest(position, coordinates)) {
      throw std::runtime_error("Generated ANN sink did not consume the original measured vector and row position");
    }
    append(ordered_.get(), std::string_view(reinterpret_cast<const char*>(row->second.data()), row->second.size()));
    pending_.erase(row);
    ++consumed_rows_;
  }

  Digest seal(uint64_t indexedRows) {
    std::scoped_lock lock(mutex_);
    if (sealed_ || expected_rows_ == 0 || !pending_.empty() || read_rows_ != expected_rows_
        || consumed_rows_ != expected_rows_ || indexedRows != expected_rows_) {
      throw std::runtime_error("Generated ANN index does not cover its original sidecar rows");
    }
    sealed_ = true;
    return finish(ordered_.get());
  }

 private:
  static void append(EVP_MD_CTX* hash, std::string_view text) {
    if (EVP_DigestUpdate(hash, text.data(), text.size()) != 1) {
      throw std::runtime_error("Cannot update generated ANN evidence");
    }
  }

  static void integer(EVP_MD_CTX* hash, uint64_t number) {
    std::array<char, 8> bytes{};
    for (size_t i = 0; i < bytes.size(); ++i) {
      bytes[bytes.size() - i - 1] = static_cast<char>((number >> (i * 8)) & 0xff);
    }
    append(hash, {bytes.data(), bytes.size()});
  }

  static Digest finish(EVP_MD_CTX* hash) {
    Digest output{};
    unsigned int size = 0;
    if (EVP_DigestFinal_ex(hash, output.data(), &size) != 1 || size != output.size()) {
      throw std::runtime_error("Cannot seal generated ANN evidence");
    }
    return output;
  }

  static Digest rowDigest(uint64_t position, std::span<const float> coordinates) {
    static_assert(sizeof(float) == 4 && std::numeric_limits<float>::is_iec559);
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> hash(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!hash || EVP_DigestInit_ex(hash.get(), EVP_sha256(), nullptr) != 1) {
      throw std::runtime_error("Cannot initialize generated ANN row evidence");
    }
    append(hash.get(), "pangrova.generated-ann.row.v1");
    integer(hash.get(), position);
    integer(hash.get(), coordinates.size());
    for (float value : coordinates) {
      if (!std::isfinite(value)) throw std::runtime_error("Generated ANN input value is non-finite");
      integer(hash.get(), std::bit_cast<uint32_t>(value));
    }
    return finish(hash.get());
  }

  const uint64_t max_pending_;
  std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ordered_;
  std::mutex mutex_;
  std::unordered_map<uint64_t, Digest> pending_;
  uint64_t expected_rows_{0};
  uint64_t read_rows_{0};
  uint64_t consumed_rows_{0};
  uint32_t dimension_{0};
  bool sealed_{false};
};

}  // namespace pangrova::artifact
