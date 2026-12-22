#pragma once

#include <cstddef>
#include <stdexcept>

namespace pangrova::delete_filter {

// The explicit projected-key admission is separate from bytes read from storage.
// Charge every decoded row, including duplicates, before retaining its key.
class EqualityDeleteKeyBudget final {
 public:
  EqualityDeleteKeyBudget(size_t rows, size_t encodedBytes)
      : rows_(rows), bytes_(encodedBytes) {
    if (rows == 0 || encodedBytes == 0) {
      throw std::invalid_argument("Iceberg equality delete requires positive key admission bounds");
    }
  }

  void beginRow() {
    if (rows_ == 0) {
      throw std::length_error("Iceberg equality delete key row budget exceeded");
    }
    --rows_;
  }

  size_t remainingBytes() const {
    return bytes_;
  }

  void charge(size_t encodedBytes) {
    if (encodedBytes > bytes_) {
      throw std::length_error("Iceberg equality delete key byte budget exceeded");
    }
    bytes_ -= encodedBytes;
  }

 private:
  size_t rows_;
  size_t bytes_;
};

}  // namespace pangrova::delete_filter
