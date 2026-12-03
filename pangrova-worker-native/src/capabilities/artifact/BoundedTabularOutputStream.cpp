#include "capabilities/artifact/BoundedTabularOutputStream.h"

#include <limits>
#include <stdexcept>
#include <utility>

namespace pangrova::artifact {

BoundedTabularOutputStream::BoundedTabularOutputStream(
    std::shared_ptr<arrow::io::OutputStream> sink, uint64_t maximum_bytes)
    : sink_(std::move(sink)), maximum_bytes_(maximum_bytes) {
  if (!sink_ || maximum_bytes_ == 0 ||
      maximum_bytes_ > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
    throw std::invalid_argument("Tabular export requires an exact positive serialized-byte grant");
  }
}

arrow::Status BoundedTabularOutputStream::Close() { return sink_->Close(); }
arrow::Status BoundedTabularOutputStream::Flush() { return sink_->Flush(); }
bool BoundedTabularOutputStream::closed() const { return sink_->closed(); }
arrow::Result<int64_t> BoundedTabularOutputStream::Tell() const {
  return static_cast<int64_t>(written_);
}

arrow::Status BoundedTabularOutputStream::Write(const void* data, int64_t bytes) {
  if (failed_ || closed() || bytes < 0 || (bytes != 0 && data == nullptr)) {
    failed_ = true;
    return arrow::Status::Invalid("Tabular export output is closed or failed");
  }
  if (static_cast<uint64_t>(bytes) > maximum_bytes_ - written_) {
    failed_ = true;
    return arrow::Status::CapacityError(
        "Tabular export exceeds its admitted serialized-byte bound; repartition the export");
  }
  const auto result = sink_->Write(data, bytes);
  if (!result.ok()) {
    failed_ = true;
    return result;
  }
  written_ += static_cast<uint64_t>(bytes);
  return arrow::Status::OK();
}

}  // namespace pangrova::artifact
