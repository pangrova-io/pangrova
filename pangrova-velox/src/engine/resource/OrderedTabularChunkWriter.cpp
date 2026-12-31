#include "engine/resource/OrderedTabularChunkWriter.h"

#include "engine/resource/BoundedTabularOutputStream.h"

#include <arrow/io/file.h>
#include <arrow/array.h>
#include <arrow/ipc/dictionary.h>
#include <arrow/type.h>

#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

namespace pangrova::resource {
namespace {
constexpr std::array<uint8_t, 8> kEnd{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0};

void check(const arrow::Status& status) {
  if (!status.ok()) throw std::runtime_error("Tabular chunk IPC serialization failed: " + status.ToString());
}
uint64_t payloadSize(const arrow::ipc::IpcPayload& payload, const arrow::ipc::IpcWriteOptions& options) {
  const auto size = arrow::ipc::GetPayloadSize(payload, options);
  if (size <= 0) throw std::runtime_error("Invalid Arrow IPC payload extent");
  return static_cast<uint64_t>(size);
}
}  // namespace

OrderedTabularChunkWriter::OrderedTabularChunkWriter(std::filesystem::path directory,
    std::shared_ptr<arrow::Schema> schema, arrow::MemoryPool* pool,
    uint64_t maximum_object_bytes, uint64_t maximum_total_bytes,
    uint32_t maximum_objects, std::function<bool()> cancelled,
    std::vector<int> required_source_fields)
    : directory_(std::move(directory)), schema_(std::move(schema)),
      maximum_object_bytes_(maximum_object_bytes), maximum_total_bytes_(maximum_total_bytes),
      maximum_objects_(maximum_objects), cancelled_(std::move(cancelled)),
      required_source_fields_(std::move(required_source_fields)),
      options_(arrow::ipc::IpcWriteOptions::Defaults()) {
  if (!schema_ || !pool || directory_.empty() || maximum_object_bytes_ == 0 ||
      maximum_object_bytes_ > kTabularChunkMaximumBytes || maximum_total_bytes_ == 0 ||
      maximum_total_bytes_ > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
      maximum_objects_ == 0 || maximum_objects_ > kTabularCohortMaximumObjects) {
    throw std::invalid_argument("Tabular chunk cohort requires bounded storage, schema and allocator");
  }
  std::sort(required_source_fields_.begin(), required_source_fields_.end());
  if ((!required_source_fields_.empty() &&
      (required_source_fields_.front() < 0 || required_source_fields_.back() >= schema_->num_fields())) ||
      std::adjacent_find(required_source_fields_.begin(), required_source_fields_.end()) !=
          required_source_fields_.end()) {
    throw std::invalid_argument("Invalid required tabular output fields");
  }
  options_.memory_pool = pool;
  options_.use_threads = false;
  const arrow::ipc::DictionaryFieldMapper dictionaries(*schema_);
  if (dictionaries.num_fields() != 0) {
    throw std::invalid_argument("Tabular cohort requires flattened Arrow dictionary fields");
  }
  check(arrow::ipc::GetSchemaPayload(*schema_, options_, dictionaries, &schema_payload_));
  const auto framing = payloadSize(schema_payload_, options_) + kEnd.size();
  if (framing > maximum_object_bytes_ || framing > maximum_total_bytes_) {
    throw std::runtime_error("Tabular chunk schema alone exceeds its admitted byte grant");
  }
}

OrderedTabularChunkWriter::~OrderedTabularChunkWriter() {
  if (sink_) (void)sink_->Close();
}

void OrderedTabularChunkWriter::requireLive() const {
  if (failed_ || finished_ || (cancelled_ && cancelled_())) {
    throw std::runtime_error("Tabular chunk cohort is expired, cancelled or closed");
  }
}

void OrderedTabularChunkWriter::openChunk() {
  requireLive();
  if (sink_ || chunks_.size() >= maximum_objects_) {
    throw std::runtime_error("Tabular export chunk count exceeds its admitted cohort bound");
  }
  const auto limit = std::min(maximum_object_bytes_, maximum_total_bytes_ - completed_bytes_);
  if (limit < payloadSize(schema_payload_, options_) + kEnd.size()) {
    throw std::runtime_error("Tabular export exhausted its total spill/write byte grant");
  }
  current_path_ = directory_ / ("segment-" + std::to_string(chunks_.size()) + ".arrow");
  if (std::filesystem::exists(current_path_)) {
    throw std::runtime_error("Tabular chunk private scratch already exists");
  }
  auto file = arrow::io::FileOutputStream::Open(current_path_.string());
  check(file.status());
  sink_ = std::make_shared<BoundedTabularOutputStream>(*file, limit);
  current_rows_ = 0;
  current_bytes_ = 0;
  writePayload(schema_payload_);
}

uint64_t OrderedTabularChunkWriter::availablePayloadBytes() const {
  const auto limit = std::min(maximum_object_bytes_, maximum_total_bytes_ - completed_bytes_);
  return limit - current_bytes_ - kEnd.size();
}

void OrderedTabularChunkWriter::writePayload(const arrow::ipc::IpcPayload& payload) {
  const auto size = payloadSize(payload, options_);
  if (!sink_ || size > availablePayloadBytes()) {
    throw std::runtime_error("Tabular export exceeded its exact serialized-byte grant");
  }
  int32_t metadata_bytes = 0;
  check(arrow::ipc::WriteIpcPayload(payload, options_, sink_.get(), &metadata_bytes));
  current_bytes_ += size;
  const auto actual = sink_->Tell();
  check(actual.status());
  if (static_cast<uint64_t>(*actual) != current_bytes_) {
    throw std::runtime_error("Arrow chunk serialized extent differs from its admitted payload");
  }
}

void OrderedTabularChunkWriter::closeChunk() {
  requireLive();
  if (!sink_) throw std::logic_error("No tabular chunk is open");
  check(sink_->Write(kEnd.data(), kEnd.size()));
  current_bytes_ += kEnd.size();
  check(sink_->Close());
  if (std::filesystem::file_size(current_path_) != current_bytes_) {
    throw std::runtime_error("Tabular chunk file differs from its exact serialized extent");
  }
  chunks_.push_back({current_path_.string(), current_bytes_, current_rows_,
      static_cast<uint32_t>(chunks_.size())});
  completed_bytes_ += current_bytes_;
  sink_.reset();
  current_path_.clear();
  current_bytes_ = 0;
  current_rows_ = 0;
}

void OrderedTabularChunkWriter::append(const std::shared_ptr<arrow::RecordBatch>& batch) {
  requireLive();
  try {
    if (!batch || batch->num_rows() <= 0 || !batch->schema()->Equals(*schema_, true)) {
      throw std::invalid_argument("Tabular chunk batch differs from its declared physical schema");
    }
    check(batch->ValidateFull());
    for (int column : required_source_fields_) {
      if (batch->column(column)->null_count() != 0) {
        throw std::invalid_argument("Tabular export contains null in a required column");
      }
    }
    int64_t position = 0;
    // Attempt the whole batch once. After it spans an object, the previous
    // fitting prefix is a better starting rank than the entire unread tail.
    int64_t next_probe = batch->num_rows();
    bool after_split = false;
    while (position < batch->num_rows()) {
      requireLive();
      if (!sink_) openChunk();
      const auto remaining = batch->num_rows() - position;
      const auto available = availablePayloadBytes();
      if (after_split) {
        after_split = false;
        // We just wrote a maximal prefix as a single IPC message. Do not
        // serialize progressively smaller copies of its tail to rediscover
        // that a fresh message does not fit. Check the actual next one-row
        // payload; it may be narrower than the preceding rows.
        bool next_fits = false;
        if (available != 0) {
          arrow::ipc::IpcPayload first;
          check(arrow::ipc::GetRecordBatchPayload(*batch->Slice(position, 1), options_, &first));
          next_fits = payloadSize(first, options_) <= available;
        }
        if (!next_fits) {
          closeChunk();
          continue;
        }
      }
      int64_t fitting = 0;
      int64_t high;
      // Bracket the new boundary before the exact binary search. Media rows
      // vary in width, so the hint is never used as a byte estimate or a cut.
      // Release each trial before constructing the next one.
      for (int64_t probe = std::min(next_probe, remaining);;) {
        requireLive();
        arrow::ipc::IpcPayload trial;
        check(arrow::ipc::GetRecordBatchPayload(*batch->Slice(position, probe), options_, &trial));
        if (payloadSize(trial, options_) > available) {
          high = probe - 1;
          break;
        }
        if (probe == remaining) {
          writePayload(trial);
          current_rows_ += static_cast<uint64_t>(remaining);
          return;
        }
        fitting = probe;
        probe += std::min(probe, remaining - probe);
      }
      int64_t low = fitting + 1;
      while (low <= high) {
        requireLive();
        const auto count = low + (high - low) / 2;
        arrow::ipc::IpcPayload trial;
        check(arrow::ipc::GetRecordBatchPayload(*batch->Slice(position, count), options_, &trial));
        if (payloadSize(trial, options_) <= available) {
          fitting = count;
          low = count + 1;
        } else {
          high = count - 1;
        }
      }
      if (fitting == 0) {
        if (current_rows_ == 0) {
          throw std::runtime_error("A single training row exceeds its immutable chunk byte grant");
        }
        // No positive prefix fits the current stream. Only now seal it and
        // retry the identical remaining slice in a freshly budgeted object.
        closeChunk();
        continue;
      }
      requireLive();
      arrow::ipc::IpcPayload payload;
      check(arrow::ipc::GetRecordBatchPayload(*batch->Slice(position, fitting), options_, &payload));
      writePayload(payload);
      current_rows_ += static_cast<uint64_t>(fitting);
      position += fitting;
      next_probe = fitting;
      after_split = true;
    }
  } catch (...) {
    failed_ = true;
    throw;
  }
}

const std::vector<TabularChunk>& OrderedTabularChunkWriter::finish() {
  requireLive();
  try {
    // A genuine zero-row work unit still produces exactly one schema-bearing IPC stream.
    if (!sink_) openChunk();
    closeChunk();
    finished_ = true;
    return chunks_;
  } catch (...) {
    failed_ = true;
    throw;
  }
}

}  // namespace pangrova::resource
