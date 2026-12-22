#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <type_traits>
#include <utility>

namespace pangrova::result {

// Exactly one deferred serialization owner. Moving transfers the callable and
// leaves the old source empty, independently of std::function's unspecified
// moved-from state. A source may be invoked repeatedly until the queue finishes it.
template <typename Result>
class ResultFrameSource final {
 public:
  ResultFrameSource() = default;

  template <typename Operation>
    requires(!std::is_lvalue_reference_v<Operation> &&
             !std::is_same_v<std::remove_cvref_t<Operation>, ResultFrameSource> &&
             std::is_invocable_r_v<Result, std::decay_t<Operation>&, int64_t>)
  ResultFrameSource(Operation&& operation)
      : call_(std::make_unique<StoredCall<std::decay_t<Operation>>>(std::forward<Operation>(operation))) {}

  ResultFrameSource(const ResultFrameSource&) = delete;
  ResultFrameSource& operator=(const ResultFrameSource&) = delete;
  ResultFrameSource(ResultFrameSource&&) noexcept = default;
  ResultFrameSource& operator=(ResultFrameSource&&) noexcept = default;

  explicit operator bool() const noexcept { return call_ != nullptr; }

  Result operator()(int64_t availableBytes) {
    if (!call_) throw std::bad_function_call();
    return call_->invoke(availableBytes);
  }

 private:
  struct Call {
    virtual ~Call() = default;
    virtual Result invoke(int64_t availableBytes) = 0;
  };

  template <typename Operation>
  struct StoredCall final : Call {
    template <typename Input>
    explicit StoredCall(Input&& input) : operation_(std::forward<Input>(input)) {}

    Result invoke(int64_t availableBytes) override {
      return std::invoke(operation_, availableBytes);
    }

    Operation operation_;
  };

  std::unique_ptr<Call> call_;
};

}  // namespace pangrova::result
