#pragma once
#include <stdexcept>
#include <string>
#include "pangrova/protocol/v2/connector.pb.h"

namespace pangrova::lance {
// Positive SQL-read purpose. Enrichment is local to one independently verified worker task.
// Only the shared immutable object transport is generic; neither grant implies the other.
using SqlFragment = protocol::v2::ScanPartitionDetail;
inline bool hasSqlRead(const SqlFragment& f) {
  return f.has_protected_lance_scalar_read() || !f.protected_lance_sql_pin().empty() ||
      f.has_ordinary_lance_scalar_read() || !f.ordinary_lance_scalar_pin().empty();
}
inline bool ordinarySqlRead(const SqlFragment& f) {
  const bool p = f.has_protected_lance_scalar_read(), s = f.has_ordinary_lance_scalar_read();
  if (p == s || p != !f.protected_lance_sql_pin().empty() || s != !f.ordinary_lance_scalar_pin().empty())
    throw std::invalid_argument("Incomplete or mixed private Lance SQL task");
  const auto& pin = s ? f.ordinary_lance_scalar_pin() : f.protected_lance_sql_pin();
  if (pin.size() != 125 || (s ? !pin.starts_with("LSN1") || pin[4] != 3 :
      !pin.starts_with("LPN1") || (pin[4] != 1 && pin[4] != 2)))
    throw std::invalid_argument("Wrong private Lance SQL source");
  return s;
}
inline const std::string& sqlReadPin(const SqlFragment& f) {
  return ordinarySqlRead(f) ? f.ordinary_lance_scalar_pin() : f.protected_lance_sql_pin();
}
template<class F> decltype(auto) visitSqlRead(const SqlFragment& f,F&& fn) {
  if (ordinarySqlRead(f)) return fn(f.ordinary_lance_scalar_read());
  return fn(f.protected_lance_scalar_read());
}
}
