#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace pangrova::resource {

inline constexpr size_t kOrdinaryMaintenanceReadChunkBytes = 64 * 1024;

// Joined original maintenance output, without a format SDK handle or provider
// reference escaping its format-owned execution.
class OrdinaryMaintenanceRewrite {
 public:
  struct Output {
    std::string path;
    uint64_t bytes;
    std::string sha256;
  };

  virtual ~OrdinaryMaintenanceRewrite() = default;
  virtual void prepare() = 0;
  virtual size_t outputCount() const = 0;
  virtual Output output(size_t index) const = 0;
  virtual void read(size_t index, uint64_t offset, std::span<uint8_t> destination) const = 0;
  virtual void cancel() const = 0;
  virtual void close() = 0;
};

std::unique_ptr<OrdinaryMaintenanceRewrite> openLanceOrdinaryMaintenanceRewrite(
    std::string original, std::string accepted, std::vector<std::string> receipts,
    std::string complete, std::string storage, std::string spill);

}  // namespace pangrova::resource
