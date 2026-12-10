#pragma once

#include "lance_c_ffi.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <istream>
#include <memory>
#include <stdexcept>
#include <streambuf>
#include <string>

// Private ordinary Dataset encoder. The governing Worker retains this owner
// through explicit successful close, alongside its real admission, grants,
// and durable output custody. It grants no storage or publication rights.
namespace pangrova::lance {

class LanceOrdinaryFileStage final {
 public:
  LanceOrdinaryFileStage(const LanceCOrdinaryFileOptions& options, const ArrowSchema& schema)
      : stage_(lance_ffi_ordinary_file_open(&options, &schema)) {
    if (!stage_) fail("Open original ordinary Dataset stage");
  }

  LanceOrdinaryFileStage(const LanceOrdinaryFileStage&) = delete;
  LanceOrdinaryFileStage& operator=(const LanceOrdinaryFileStage&) = delete;

  void write(ArrowArray& array, const ArrowSchema& schema) {
    if (lance_ffi_ordinary_file_write(stage_, &array, &schema) != 0) {
      fail("Write original ordinary Dataset stage");
    }
  }

  LanceCOrdinaryFileFacts finish() {
    LanceCOrdinaryFileFacts facts{};
    if (lance_ffi_ordinary_file_finish(stage_, &facts) != 0) {
      fail("Seal original ordinary Dataset stage");
    }
    if (facts.bytes != 0 && !stream_) {
      buffer_ = std::make_unique<StageBuffer>(stage_, facts.bytes);
      stream_ = std::make_unique<std::istream>(buffer_.get());
      stream_->exceptions(std::ios::badbit);
    }
    return facts;
  }

  // One opened original stage, with no additional file-sized spill or
  // payload. The existing provider's two-pass SHA/MD5 reader can rewind it.
  std::istream& stream() {
    if (!stream_) throw std::logic_error("No completed ordinary file to transfer");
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
    StageBuffer(LanceCOrdinaryFileStage* stage, uint64_t size) : stage_(stage), size_(size) {}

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
      if (lance_ffi_ordinary_file_read(stage_, offset, reinterpret_cast<uint8_t*>(output), count) != 0) {
        fail("Read original completed ordinary Dataset stage");
      }
    }

    LanceCOrdinaryFileStage* stage_;
    uint64_t size_;
    uint64_t next_ = 0;
    char peek_ = 0;
  };

  LanceCOrdinaryFileStage* stage_;
  std::unique_ptr<StageBuffer> buffer_;
  std::unique_ptr<std::istream> stream_;
};

}  // namespace pangrova::lance
