#pragma once

#include <arrow/flight/types.h>
#include <arrow/ipc/writer.h>

#include "engine/result/ResultFrameSource.h"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>

namespace pangrova::result {

class ResultOwnershipState;
namespace detail { struct ResultDelivery; }

// One window covers reserved serialization, ready frames and transport owners.
// A suspended producer retains its source, never a list of pre-encoded frames.
class ResultPayloadQueue final : public std::enable_shared_from_this<ResultPayloadQueue> {
 public:
  class Frame {
   public:
    Frame() = default;
    Frame(arrow::ipc::IpcPayload payload, int64_t bytes,
        std::shared_ptr<arrow::MemoryPool> memory, std::shared_ptr<ResultOwnershipState> ownership,
        std::shared_ptr<void> source = {});
    // The schema has to precede data even if the data credit window is full.
    static arrow::Result<Frame> encodeSchema(const arrow::Schema& schema, int64_t maximumBytes,
        std::shared_ptr<arrow::MemoryPool> memory, std::shared_ptr<ResultOwnershipState> ownership);
    Frame(Frame&&) noexcept = default;
    Frame& operator=(Frame&&) noexcept = default;
    explicit operator bool() const { return owner_ != nullptr; }
    int64_t wireBytes() const;
    arrow::flight::FlightPayload flightPayload() const;

   private:
    friend class ResultPayloadQueue;
    std::shared_ptr<detail::ResultDelivery> owner_;
  };
  struct Step {
    Frame frame;
    bool finished;
    // Reservation needed to retry an unsplittable next row; strictly larger
    // than current credit and <= maximum_frame_bytes. No payload is retained.
    int64_t required_bytes = 0;
  };
  using FrameSource = ResultFrameSource<arrow::Result<Step>>;
  using WakeProducer = std::function<void(const arrow::Status&)>;
  using Schedule = std::function<void(std::function<void()>)>;

  // Actual worker passes its existing driver executor. Inline scheduling is
  // useful for an isolated queue without an execution engine.
  explicit ResultPayloadQueue(int64_t windowBytes, Schedule schedule = {});

  arrow::Status submit(int64_t maximumFrameBytes, FrameSource source, WakeProducer wake);
  arrow::Result<Frame> next(std::chrono::steady_clock::time_point deadline,
      const std::function<bool()>& cancelled);
  arrow::Status seal();
  void abort(const arrow::Status& failure);
  int64_t retainedBytes() const;
  int64_t windowBytes() const { return window_bytes_; }
  // Frames this queue has handed to a reader, across every stream of its attempt. A resume starts
  // after them, so the count is also the delivery position a detached reader left behind.
  uint64_t deliveredFrames() const;
  int64_t deliveredBytes() const;
  // True once the producer admitted EOF through seal() and no failure aborted it afterwards.
  bool sealed() const;

 private:
  friend struct detail::ResultDelivery;

  struct PendingSource {
    int64_t maximum_frame_bytes;
    int64_t minimum_required_bytes;
    FrameSource source;
    WakeProducer wake;
  };

  bool hasCredit(int64_t bytes) const;
  void release(int64_t bytes);
  void requestPump();
  void pump();

  const int64_t window_bytes_;
  const Schedule schedule_;
  mutable std::mutex mutex_;
  std::condition_variable available_;
  std::list<Frame> ready_;
  std::list<PendingSource> pending_;
  int64_t retained_bytes_ = 0;
  uint64_t delivered_frames_ = 0;
  int64_t delivered_bytes_ = 0;
  bool running_ = false;
  bool preparing_ = false;
  bool sealed_ = false;
  arrow::Status failure_;
};

}  // namespace pangrova::result
