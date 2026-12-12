#pragma once

namespace pangrova::resource {

// One process-wide owner for the official OSS SDK initialization and shutdown.
// Hold a lease for the entire lifetime of each provider's SDK client. The client
// must be destroyed before its lease, including on failed construction.
class OssSdkLease final {
 public:
  OssSdkLease();
  OssSdkLease(const OssSdkLease&) = delete;
  OssSdkLease& operator=(const OssSdkLease&) = delete;
  ~OssSdkLease();
};

}  // namespace pangrova::resource
