#include <arrow/api.h>
#include <arrow/flight/api.h>
#include <arrow/ipc/api.h>
#include <cassert>
#include <condition_variable>
#include <mutex>
#include <deque>
#include <atomic>
#include <array>
#include <vector>
#include <chrono>
#include <future>
#include <iostream>
#include <thread>
#include "engine/result/ResultOwnershipState.h"
#include "engine/result/ResultBatchCursor.h"
#include "engine/result/ResultPayloadQueue.h"
using namespace pangrova::result;
namespace fl = arrow::flight;

// A small transport adapter intentionally links only the production queue and schema encoder.
// It does not construct a Velox task or replace a packaged Worker test.
using namespace std::chrono_literals;
using Frame = ResultPayloadQueue::Frame;
struct Shared {
  std::shared_ptr<arrow::ProxyMemoryPool> memory =
      std::make_shared<arrow::ProxyMemoryPool>(arrow::default_memory_pool());
  std::shared_ptr<ResultOwnershipState> state = std::make_shared<ResultOwnershipState>();
  std::shared_ptr<arrow::Schema> schema = arrow::schema({arrow::field("file_chunk", arrow::binary())});
  std::shared_ptr<ResultPayloadQueue> queue;
  std::shared_ptr<arrow::RecordBatch> recordBatch(int start, int count) {
    arrow::BinaryBuilder b(memory.get());
    for (int i = start; i < start + count; ++i) {
      assert(b.Append(std::string(256 * 1024, static_cast<char>(i))).ok());
    }
    return arrow::RecordBatch::Make(schema, count, {b.Finish().ValueOrDie()});
  }
  int64_t oneRowWireSize() {
    auto batch = recordBatch(0, 1);
    auto o = arrow::ipc::IpcWriteOptions::Defaults();
    o.memory_pool = memory.get();
    o.use_threads = false;
    arrow::ipc::IpcPayload ipc;
    assert(arrow::ipc::GetRecordBatchPayload(*batch, o, &ipc).ok());
    auto bytes = arrow::ipc::GetPayloadSize(ipc, o);
    return bytes;
  }
};
// A bounded-thread scheduler exercises the same asynchronous dispatch contract
// used by the actual existing Worker executor (not an inline mock dispatch).
class SerialExecutor {
 public:
  SerialExecutor()
      : thread_([this] {
          for (;;) {
            std::function<void()> work;
            {
              std::unique_lock<std::mutex> lock(mutex_);
              ready_.wait(lock, [this] { return stopping_ || !pending_.empty(); });
              if (pending_.empty()) return;
              work = std::move(pending_.front());
              pending_.pop_front();
            }
            work();
          }
        }) {}
  ~SerialExecutor() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      stopping_ = true;
    }
    ready_.notify_one();
    thread_.join();
  }
  void add(std::function<void()> work) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      assert(!stopping_);
      pending_.push_back(std::move(work));
    }
    ready_.notify_one();
  }

 private:
  std::mutex mutex_;
  std::condition_variable ready_;
  std::deque<std::function<void()>> pending_;
  bool stopping_ = false;
  std::thread thread_;
};

void checkPreparationAndCancellation() {
  Shared s;
  const auto frameBytes = s.oneRowWireSize();
  auto q = std::make_shared<ResultPayloadQueue>(frameBytes);
  auto first =
      ResultBatchCursor::makeSource([&] { return s.recordBatch(0, 1); }, frameBytes, s.memory, s.state, {})
          .ValueOrDie();
  assert(q->submit(frameBytes, std::move(first), [](const auto& status) { assert(status.ok()); }).ok());
  auto transport =
      q->next(std::chrono::steady_clock::now() + 2s, [] { return false; }).ValueOrDie().flightPayload();
  int preparations = 0;
  int wakes = 0;
  auto witness = std::make_shared<int>(42);
  std::weak_ptr<int> retained = witness;
  auto waiting = ResultBatchCursor::makeSource(
                     [&] {
                       ++preparations;
                       return s.recordBatch(1, 1);
                     },
                     frameBytes, s.memory, s.state, witness)
                     .ValueOrDie();
  witness.reset();
  assert(q->submit(frameBytes, std::move(waiting), [&](const auto& status) {
            assert(status.IsCancelled() && retained.expired());
            ++wakes;
          }).ok());
  assert(preparations == 0 && wakes == 0 && !retained.expired());
  s.state->revokeAuthority();
  q->abort(arrow::Status::Cancelled("transport cancelled"));
  s.state->stopProducer();
  s.state->revokeAndClearQueue();
  assert(preparations == 0 && wakes == 1 && !s.state->evidence().drained());
  transport = {};
  assert(s.state->evidence().drained() && q->retainedBytes() == 0 && s.memory->bytes_allocated() == 0);

  Shared active;
  SerialExecutor executor;
  auto aq = std::make_shared<ResultPayloadQueue>(frameBytes,
                                                 [&executor](auto work) { executor.add(std::move(work)); });
  std::promise<void> entered;
  auto enteredFuture = entered.get_future();
  std::promise<void> resume;
  auto resumeFuture = resume.get_future();
  std::promise<arrow::Status> woken;
  auto wokenFuture = woken.get_future();
  auto blocked = ResultBatchCursor::makeSource(
                     [&]() -> arrow::Result<std::shared_ptr<arrow::RecordBatch>> {
                       entered.set_value();
                       resumeFuture.wait();
                       return active.recordBatch(0, 1);
                     },
                     frameBytes, active.memory, active.state, {})
                     .ValueOrDie();
  assert(
      aq->submit(frameBytes, std::move(blocked), [&](const auto& status) { woken.set_value(status); }).ok());
  assert(enteredFuture.wait_for(5s) == std::future_status::ready);
  assert(aq->retainedBytes() == frameBytes && active.state->evidence().retained_batch_owners == 1);
  active.state->revokeAuthority();
  aq->abort(arrow::Status::Cancelled("active preparation cancelled"));
  active.state->stopProducer();
  active.state->revokeAndClearQueue();
  assert(!active.state->evidence().drained() && wokenFuture.wait_for(0ms) == std::future_status::timeout);
  resume.set_value();
  assert(wokenFuture.wait_for(5s) == std::future_status::ready && wokenFuture.get().IsCancelled());
  assert(active.state->evidence().drained() && aq->retainedBytes() == 0 &&
         active.memory->bytes_allocated() == 0);
  std::cout << "PASS deferred source not encoded without credit; active cancelled preparation retained until "
               "actual exit.\n";
}

void checkLargerWindowAndLateOversizedRow() {
  Shared s;
  const auto frameBytes = s.oneRowWireSize();
  auto q = std::make_shared<ResultPayloadQueue>(frameBytes * 2 + 1);
  auto source =
      ResultBatchCursor::makeSource([&] { return s.recordBatch(0, 4); }, frameBytes, s.memory, s.state, {})
          .ValueOrDie();
  int wakeups = 0;
  assert(q->submit(frameBytes, std::move(source), [&](const auto& status) {
            assert(status.ok());
            ++wakeups;
          }).ok());
  // Two ready frames coexist; one byte of residual credit cannot cause a
  // retry loop or queueing an oversized frame.
  assert(q->retainedBytes() == frameBytes * 2 && wakeups == 0);
  auto take = [&] {
    return q->next(std::chrono::steady_clock::now() + 2s, [] { return false; }).ValueOrDie();
  };
  for (int i = 0; i < 4; ++i) {
    assert(take());
  }
  assert(wakeups == 1 && q->seal().ok() && !take());
  assert(q->retainedBytes() == 0 && s.memory->bytes_allocated() == 0);

  Shared wide;
  auto wq = std::make_shared<ResultPayloadQueue>(frameBytes);
  auto tooWide = ResultBatchCursor::makeSource(
                     [&] {
                       arrow::BinaryBuilder b(wide.memory.get());
                       assert(b.Append(std::string(256 * 1024, 'v')).ok());
                       assert(b.Append(std::string(1024 * 1024, 'x')).ok());
                       return arrow::RecordBatch::Make(wide.schema, 2, {b.Finish().ValueOrDie()});
                     },
                     frameBytes, wide.memory, wide.state, {})
                     .ValueOrDie();
  int failures = 0;
  assert(wq->submit(frameBytes, std::move(tooWide), [&](const auto& status) {
             assert(status.IsCapacityError());
             ++failures;
           }).ok());
  {
    auto data = wq->next(std::chrono::steady_clock::now() + 2s, [] { return false; }).ValueOrDie();
    assert(data && failures == 0);
  }
  assert(failures == 1 && wq->seal().IsCapacityError());
  assert(wq->next(std::chrono::steady_clock::now() + 2s, [] { return false; }).status().IsCapacityError());
  assert(wq->retainedBytes() == 0 && wide.memory->bytes_allocated() == 0);
  std::cout
      << "PASS multiple frames per window, exact no-fit deferral, oversized late row aborts without EOF.\n";
}

void checkConcurrentDrivers() {
  constexpr int drivers = 16;
  constexpr int rows = 4;
  Shared s;
  SerialExecutor executor;
  const auto frameBytes = s.oneRowWireSize();
  auto queue = std::make_shared<ResultPayloadQueue>(
      frameBytes * 2 + 1, [&executor](auto work) { executor.add(std::move(work)); });
  std::atomic<int> entered{0};
  std::atomic<int> completed{0};
  std::vector<std::thread> tasks;
  for (int driver = 0; driver < drivers; ++driver) {
    tasks.emplace_back([&, driver] {
      auto batch = s.recordBatch(driver * rows, rows);
      auto source = ResultBatchCursor::makeSource(
                        [&, batch = std::move(batch)] {
                          assert(queue->retainedBytes() <= queue->windowBytes());
                          assert(entered.fetch_add(1) == 0);
                          auto output = batch;
                          assert(entered.fetch_sub(1) == 1);
                          return output;
                        },
                        frameBytes, s.memory, s.state, {})
                        .ValueOrDie();
      std::promise<bool> admitted;
      auto wake = admitted.get_future();
      assert(queue
                 ->submit(frameBytes, std::move(source),
                          [&](const auto& status) { admitted.set_value(status.ok()); })
                 .ok());
      assert(wake.wait_for(10s) == std::future_status::ready && wake.get());
      ++completed;
    });
  }
  std::array<bool, drivers * rows> seen{};
  for (int i = 0; i < drivers * rows; ++i) {
    auto f = queue->next(std::chrono::steady_clock::now() + 10s, [] { return false; })
                 .ValueOrDie()
                 .flightPayload();
    assert(f.ipc_message.metadata && f.ipc_message.body_buffers.back()->size() >= 256 * 1024);
    const auto value = f.ipc_message.body_buffers.back()->data()[0];
    assert(value < seen.size() && !seen[value]);
    seen[value] = true;
    std::this_thread::sleep_for(1ms);
  }
  for (auto& t : tasks) t.join();
  assert(completed == drivers && queue->seal().ok());
  assert(!queue->next(std::chrono::steady_clock::now() + 2s, [] { return false; }).ValueOrDie());
  s.state->stopProducer();
  s.state->revokeAndClearQueue();
  assert(queue->retainedBytes() == 0 && s.memory->bytes_allocated() == 0 && s.state->evidence().drained());
  std::cout
      << "PASS 16 concurrent Arrow source producers, 64 unique 256 KiB rows, two-frame serialized window, "
      << "task-backed source pool high water " << s.memory->max_memory()
      << " bytes; all source/transport owners drained.\n";
}

struct Stream final : fl::FlightDataStream {
  std::shared_ptr<Shared> s;
  explicit Stream(std::shared_ptr<Shared> ss) : s(std::move(ss)) {}
  std::shared_ptr<arrow::Schema> schema() override { return s->schema; }
  arrow::Result<fl::FlightPayload> GetSchemaPayload() override {
    ARROW_ASSIGN_OR_RAISE(auto f,
                          Frame::encodeSchema(*s->schema, s->queue->windowBytes(), s->memory, s->state));
    return f.flightPayload();
  }
  arrow::Result<fl::FlightPayload> Next() override {
    ARROW_ASSIGN_OR_RAISE(auto f,
                          s->queue->next(std::chrono::steady_clock::now() + 15s, [] { return false; }));
    return f.flightPayload();
  }
};
struct Server final : fl::FlightServerBase {
  std::shared_ptr<Shared> s;
  explicit Server(std::shared_ptr<Shared> ss) : s(std::move(ss)) {}
  arrow::Status DoGet(const fl::ServerCallContext&, const fl::Ticket& ticket,
                      std::unique_ptr<fl::FlightDataStream>* output) override {
    if (ticket.ticket != "chunks") return arrow::Status::KeyError("ticket");
    *output = std::make_unique<Stream>(s);
    return arrow::Status::OK();
  }
};
int main() {
  checkPreparationAndCancellation();
  checkLargerWindowAndLateOversizedRow();
  checkConcurrentDrivers();
  auto s = std::make_shared<Shared>();
  SerialExecutor executor;
  s->queue = std::make_shared<ResultPayloadQueue>(s->oneRowWireSize(),
                                                  [&executor](auto work) { executor.add(std::move(work)); });
  Server server{s};
  auto location = fl::Location::ForGrpcTcp("127.0.0.1", 0).ValueOrDie();
  auto setup = server.Init(fl::FlightServerOptions(location));
  if (!setup.ok()) {
    std::cerr << setup << "\n";
    return 1;
  }
  std::thread serving([&] { assert(server.Serve().ok()); });
  constexpr int count = 192;
  std::thread producer([&] {
    constexpr int rowsPerSource = 16;
    for (int i = 0; i < count; i += rowsPerSource) {
      auto batch = s->recordBatch(i, rowsPerSource);
      auto source = ResultBatchCursor::makeSource([batch = std::move(batch)] { return batch; },
                                                  s->queue->windowBytes(), s->memory, s->state, {})
                        .ValueOrDie();
      std::promise<bool> admitted;
      auto f = admitted.get_future();
      assert(s->queue
                 ->submit(s->queue->windowBytes(), std::move(source),
                          [&](const auto& r) { admitted.set_value(r.ok()); })
                 .ok());
      assert(f.wait_for(15s) == std::future_status::ready && f.get());
      assert(s->queue->retainedBytes() <= s->queue->windowBytes());
    }
    assert(s->queue->seal().ok());
    s->state->stopProducer();
  });
  auto client = fl::FlightClient::Connect(fl::Location::ForGrpcTcp("127.0.0.1", server.port()).ValueOrDie())
                    .ValueOrDie();
  auto reader = client->DoGet(fl::Ticket("chunks")).ValueOrDie();
  assert(reader->GetSchema().ValueOrDie()->Equals(*s->schema));
  int countSeen = 0;
  std::this_thread::sleep_for(100ms);
  for (;;) {
    auto c = reader->Next().ValueOrDie();
    if (!c.data) break;
    assert(c.data->num_rows() == 1);
    auto a = std::static_pointer_cast<arrow::BinaryArray>(c.data->column(0))->GetView(0);
    assert(a.size() == 256 * 1024 && a.front() == static_cast<char>(countSeen) && a.back() == a.front());
    ++countSeen;
    std::this_thread::sleep_for(1ms);
  }
  assert(countSeen == count);
  producer.join();
  assert(client->Close().ok());
  assert(server.Shutdown().ok());
  serving.join();
  s->state->revokeAndClearQueue();
  assert(s->state->evidence().drained() && s->queue->retainedBytes() == 0 &&
         s->memory->bytes_allocated() == 0);
  std::cout << "PASS real Arrow Flight gRPC localhost slow client: " << count << " ordered batches ("
            << (count * 256 / 1024)
            << " MiB), 16-row source batches, one data frame credit, validated EOF/owner drain, Arrow "
               "producer pool high water "
            << s->memory->max_memory()
            << " bytes; actual queue/schema code, test transport adapter (not full Pangrova/Velox).\n";
}
