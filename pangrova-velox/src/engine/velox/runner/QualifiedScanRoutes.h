#pragma once

#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

namespace pangrova::velox {

// Index scan occurrences once. Overridden occurrences are represented, but ordinary
// splits cannot be delivered there a second time. This index carries no read grants.
class QualifiedScanRoutes {
 public:
  void add(const std::string& name, const std::string& node, bool overridden) {
    qualified_ |= name.find('.') != std::string::npos;
    auto& occurrences = routes_[name];
    if (!overridden) occurrences.push_back(node);
  }

  // Locally constructed single-name plans retain their own routing convention.
  bool qualified() const { return qualified_; }

  const std::vector<std::string>& occurrences(const std::string& source) const {
    const auto found = routes_.find(source);
    if (found == routes_.end()) {
      throw std::invalid_argument("Task split has no matching named scan in its qualified plan");
    }
    return found->second;
  }

 private:
  bool qualified_{false};
  std::unordered_map<std::string, std::vector<std::string>> routes_;
};

}  // namespace pangrova::velox
