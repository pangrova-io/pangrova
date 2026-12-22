#pragma once

#include <arrow/c/abi.h>

namespace pangrova::columnar {

// Owns any live C Data slots from the first producer call through the final
// consumer. Successful C Data moves clear the release callback in the source
// slot; partial failures and unconsumed slots still need exactly one release.
struct ArrowCData final {
  ArrowArray array{};
  ArrowSchema schema{};

  ArrowCData() = default;
  ArrowCData(const ArrowCData&) = delete;
  ArrowCData& operator=(const ArrowCData&) = delete;
  ArrowCData(ArrowCData&&) = delete;
  ArrowCData& operator=(ArrowCData&&) = delete;

  ~ArrowCData() noexcept {
    if (array.release) array.release(&array);
    if (schema.release) schema.release(&schema);
  }
};

} // namespace pangrova::columnar
