#pragma once

#include "lance_c_ffi.h"
#include "engine/resource/FileContentIdentity.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <istream>
#include <memory>
#include <span>
#include <vector>
#include <stdexcept>
#include <streambuf>
#include <string>
#include <string_view>

// Private ordinary Dataset encoder. The governing Worker retains this owner
// through explicit successful close, alongside its real admission, grants,
// and durable output custody. It grants no storage or publication rights.
namespace pangrova::lance {

class LanceOrdinaryFileStage final {
 public:
  LanceOrdinaryFileStage(const LanceCOrdinaryFileOptions& options, const ArrowSchema& schema)
      : originalBinding_(bindingDigest(options.binding, options.binding_len)),
        stage_(lance_ffi_ordinary_file_open(&options, &schema)) {
    if (!stage_) fail("Open original ordinary Dataset stage");
  }

  LanceOrdinaryFileStage(const LanceOrdinaryFileStage&) = delete;
  LanceOrdinaryFileStage& operator=(const LanceOrdinaryFileStage&) = delete;

  // Exact immutable binding bytes used by this SDK encoder; the delivery
  // owner must not accept an unrelated task's staged bytes.
  bool matchesOriginalBinding(std::string_view binding) const {
    return bindingDigest(reinterpret_cast<const uint8_t*>(binding.data()), binding.size()) == originalBinding_;
  }

  void write(ArrowArray& array, const ArrowSchema& schema) {
    if (lance_ffi_ordinary_file_write(stage_, &array, &schema) != 0) {
      fail("Write original ordinary Dataset stage");
    }
  }

  LanceCOrdinaryStageFacts finish() {
    LanceCOrdinaryStageFacts facts{};
    if (lance_ffi_ordinary_file_finish(stage_, &facts) != 0) {
      fail("Seal original ordinary Dataset stage");
    }
    return facts;
  }

  LanceCOrdinaryFileFacts fileFacts(uint32_t ordinal) {
    LanceCOrdinaryFileFacts facts{};
    if (lance_ffi_ordinary_file_facts(stage_, ordinal, &facts) != 0 || !facts.bytes || !facts.rows) {
      fail("Observe original ordinary closed ordinal");
    }
    return facts;
  }

  struct VerifiedData { std::string revision; std::string sha256; };

  // The actual independent receipt for each original closed file is passed
  // exactly once in ordinal order. Empty stage passes no DATA evidence.
  std::string prepareTransaction(std::span<const VerifiedData> verified) {
    std::vector<LanceCOrdinaryVerifiedData> receipts;
    receipts.reserve(verified.size());
    for (const auto& item : verified) {
      if (item.revision.empty() || item.sha256.size() != 32) {
        throw std::invalid_argument("Expected independent ordinal DATA evidence");
      }
      receipts.push_back({reinterpret_cast<const uint8_t*>(item.revision.data()), item.revision.size(),
          reinterpret_cast<const uint8_t*>(item.sha256.data())});
    }
    LanceCBuffer buffer{};
    if (lance_ffi_ordinary_file_prepare_transaction(stage_, receipts.empty() ? nullptr : receipts.data(),
          receipts.size(), &buffer) != 0) {
      fail("Prepare original ordinary SDK transaction");
    }
    struct Release {
      LanceCBuffer value;
      ~Release() { lance_ffi_buffer_free(value); }
    } release{buffer};
    if (!buffer.data || !buffer.len || buffer.len > 1024 * 1024) {
      throw std::runtime_error("Ordinary SDK returned an invalid transaction extent");
    }
    return {reinterpret_cast<const char*>(buffer.data), buffer.len};
  }

  // Exactly one ordinal is streamed at a time, and its bounded retained
  // reader can be rewound by the existing provider's digest/PUT owner.
  std::istream& stream(uint32_t ordinal) {
    const auto facts = fileFacts(ordinal);
    stream_.reset();
    buffer_ = std::make_unique<StageBuffer>(stage_, ordinal, facts.bytes);
    stream_ = std::make_unique<std::istream>(buffer_.get());
    stream_->exceptions(std::ios::badbit);
    return *stream_;
  }

  // On failure retain the real stage for retry by the original task owner.
  // Never infer provider completion or durable retirement from this close.
  void close() {
    if (!stage_) return;
    stream_.reset();
    buffer_.reset();
    if (lance_ffi_ordinary_file_close(stage_) != 0) {
      fail("Close original ordinary Dataset stage");
    }
    stage_ = nullptr;
  }

 private:
  [[noreturn]] static void fail(const char* operation) {
    const auto* detail = lance_ffi_last_error();
    throw std::runtime_error(std::string(operation) + (detail ? std::string(": ") + detail : ""));
  }

  // Direct bounded synchronous reads into the consumer's existing window.
  // The only lookahead is one byte for stream EOF. A seek never opens a path.
  class StageBuffer final : public std::streambuf {
   public:
    StageBuffer(LanceCOrdinaryFileStage* stage, uint32_t ordinal, uint64_t size) : stage_(stage), ordinal_(ordinal), size_(size) {}

   protected:
    int_type underflow() override {
      if (gptr() && gptr() < egptr()) return traits_type::to_int_type(*gptr());
      if (next_ == size_) return traits_type::eof();
      read(next_, &peek_, 1);
      ++next_;
      setg(&peek_, &peek_, &peek_ + 1);
      return traits_type::to_int_type(peek_);
    }

    std::streamsize xsgetn(char* output, std::streamsize count) override {
      if (count <= 0) return 0;
      std::streamsize done = 0;
      if (gptr() && gptr() < egptr()) {
        *output++ = *gptr();
        gbump(1);
        --count;
        ++done;
      }
      while (count > 0 && next_ < size_) {
        const auto window = std::min({static_cast<uint64_t>(count), size_ - next_,
            static_cast<uint64_t>(PANGROVA_LANCE_ORDINARY_FILE_CHUNK_BYTES)});
        read(next_, output, static_cast<size_t>(window));
        next_ += window;
        output += window;
        count -= static_cast<std::streamsize>(window);
        done += static_cast<std::streamsize>(window);
      }
      return done;
    }

    pos_type seekoff(off_type offset, std::ios_base::seekdir direction,
        std::ios_base::openmode mode) override {
      if (!(mode & std::ios_base::in) || (mode & std::ios_base::out)) return pos_type(off_type(-1));
      uint64_t base = 0;
      if (direction == std::ios_base::cur) {
        base = next_ - (gptr() && gptr() < egptr() ? 1u : 0u);
      } else if (direction == std::ios_base::end) {
        base = size_;
      } else if (direction != std::ios_base::beg) {
        return pos_type(off_type(-1));
      }
      // size is bounded by the immutable ordinary slot (64MiB).
      const auto signedBase = static_cast<off_type>(base);
      if (offset < -signedBase || offset > static_cast<off_type>(size_ - base)) {
        return pos_type(off_type(-1));
      }
      next_ = static_cast<uint64_t>(signedBase + offset);
      setg(nullptr, nullptr, nullptr);
      return pos_type(static_cast<off_type>(next_));
    }

    pos_type seekpos(pos_type position, std::ios_base::openmode mode) override {
      return seekoff(static_cast<off_type>(position), std::ios_base::beg, mode);
    }

   private:
    void read(uint64_t offset, char* output, size_t count) {
      if (lance_ffi_ordinary_file_read(stage_, ordinal_, offset, reinterpret_cast<uint8_t*>(output), count) != 0) {
        fail("Read original completed ordinary Dataset stage");
      }
    }

    LanceCOrdinaryFileStage* stage_;
    uint32_t ordinal_;
    uint64_t size_;
    uint64_t next_ = 0;
    char peek_ = 0;
  };

  static std::string bindingDigest(const uint8_t* bytes, size_t size) {
    constexpr size_t kMaximumBindingBytes = 64ULL * 1024 * 1024;
    if (!bytes || !size || size > kMaximumBindingBytes) {
      throw std::invalid_argument("Invalid original ordinary stage allocation");
    }
    resource::FileContentDigest digest;
    digest.append({reinterpret_cast<const char*>(bytes), size});
    return digest.finish().sha256;
  }

  const std::string originalBinding_;
  LanceCOrdinaryFileStage* stage_;
  std::unique_ptr<StageBuffer> buffer_;
  std::unique_ptr<std::istream> stream_;
};

}  // namespace pangrova::lance
