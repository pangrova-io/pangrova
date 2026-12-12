#pragma once

#include <arrow/io/interfaces.h>
#include <arrow/result.h>

#include <cstdint>
#include <memory>

namespace pangrova::resource {

// A hard serialized-byte fence: the writer never submits a write crossing its
// spill or object-store limit (including Arrow framing/schema/footer bytes).
class BoundedTabularOutputStream final : public arrow::io::OutputStream {
 public:
  BoundedTabularOutputStream(std::shared_ptr<arrow::io::OutputStream> sink,
                             uint64_t maximum_bytes);
  arrow::Status Close() override;
  arrow::Status Flush() override;
  bool closed() const override;
  arrow::Result<int64_t> Tell() const override;
  arrow::Status Write(const void* data, int64_t bytes) override;

 private:
  std::shared_ptr<arrow::io::OutputStream> sink_;
  const uint64_t maximum_bytes_;
  uint64_t written_{0};
  bool failed_{false};
};

}  // namespace pangrova::resource
