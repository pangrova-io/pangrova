#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include "lance_c_ffi.h"

namespace pangrova::lance {

// One unpublished private SDK output, owned by the Worker invocation. The
// maintenance owner still controls reservation, transfer and catalog adoption.
class LanceRealtimeMergeStage final {
 public:
  using Receipts = std::array<std::string_view, 3>;

  LanceRealtimeMergeStage(LanceCSelectedReadTask& task, const LanceCRealtimeMergeInput& request,
      std::span<LanceCJoinedReadOwner> owners, const std::string& spillParent) {
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION ||
        spillParent.empty() || spillParent.find('\0') != std::string::npos) {
      throw std::invalid_argument("Invalid original realtime merge allocation");
    }
    stage_.reset(lance_ffi_realtime_merge_prepare(&task, &request, owners.data(), owners.size(),
        spillParent.c_str(), &summary_));
    if (!stage_) fail("prepare");
    if (!summary_.data_bytes || summary_.data_bytes > request.data_bytes || !relative().starts_with("data/") ||
        !relative().ends_with(".lance") || manifest().empty() || transaction().empty()) {
      throw std::runtime_error("Incomplete original realtime merge output");
    }
  }

  LanceRealtimeMergeStage(const LanceRealtimeMergeStage&) = delete;
  LanceRealtimeMergeStage& operator=(const LanceRealtimeMergeStage&) = delete;

  // All views expire at close. Only control metadata leaves the stage.
  std::string_view manifest() const { return view(summary_.manifest); }
  std::string_view transaction() const { return view(summary_.transaction); }
  std::string_view relative() const { return view(summary_.relative); }
  std::span<const uint8_t, 32> digest() const {
    requireLive();
    return summary_.data_sha256;
  }
  uint64_t size() const {
    requireLive();
    return summary_.data_bytes;
  }

  void read(uint64_t offset, std::span<uint8_t> destination) {
    requireLive();
    if (destination.empty() || destination.size() > 64 * 1024 ||
        offset > size() || destination.size() > size() - offset) {
      throw std::invalid_argument("Invalid realtime merge transfer extent");
    }
    if (lance_ffi_realtime_merge_read(stage_.get(), offset, destination.data(), destination.size()) != 0) {
      fail("read");
    }
  }

  void beginTransfer() {
    requireLive();
    if (lance_ffi_realtime_merge_begin_transfer(stage_.get(), size(), &summary_.data_sha256) != 0) {
      fail("begin transfer");
    }
  }

  void close() {
    requireLive();
    if (lance_ffi_realtime_merge_close(stage_.get()) != 0) fail("close");
    (void)stage_.release();
  }

  static void observe(LanceCSelectedReadTask& task, const LanceCRealtimeMergeInput& request,
      std::span<LanceCJoinedReadOwner> owners, const Receipts& receipts) {
    LanceCRealtimeMergeSlice outputs[3]{};
    std::transform(receipts.begin(), receipts.end(), outputs, slice);
    if (lance_ffi_abi_version() != PANGROVA_LANCE_C_FFI_ABI_VERSION ||
        lance_ffi_realtime_merge_observe(&task, &request, owners.data(), owners.size(), &outputs) != 0) {
      fail("observe");
    }
  }

  static LanceCRealtimeMergeSlice slice(std::string_view bytes) {
    if (bytes.empty()) throw std::invalid_argument("Missing realtime merge input");
    return {reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()};
  }

 private:
  [[noreturn]] static void fail(const char* operation) {
    throw std::runtime_error(std::string("Original realtime merge ") + operation + " is unconfirmed");
  }
  void requireLive() const {
    if (!stage_) throw std::logic_error("Realtime merge stage has been retired");
  }
  std::string_view view(const LanceCRealtimeMergeSlice& bytes) const {
    requireLive();
    if (!bytes.bytes || !bytes.length) fail("metadata");
    return {reinterpret_cast<const char*>(bytes.bytes), bytes.length};
  }
  struct Retire {
    void operator()(LanceCRealtimeMergeStage* stage) const noexcept {
      if (stage && lance_ffi_realtime_merge_close(stage) != 0) std::terminate();
    }
  };
  std::unique_ptr<LanceCRealtimeMergeStage, Retire> stage_;
  LanceCRealtimeMergeSummary summary_{};
};

}  // namespace pangrova::lance
