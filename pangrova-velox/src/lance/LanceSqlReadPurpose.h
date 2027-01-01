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
      f.has_ordinary_lance_scalar_read() || !f.ordinary_lance_scalar_pin().empty() ||
      f.has_lance_quality_read() || !f.lance_quality_pin().empty();
}
enum class SqlReadPurpose { Protected, Ordinary, Quality };
inline SqlReadPurpose sqlReadPurpose(const SqlFragment& f) {
  const bool p=f.has_protected_lance_scalar_read(), s=f.has_ordinary_lance_scalar_read(), q=f.has_lance_quality_read();
  if (static_cast<int>(p)+static_cast<int>(s)+static_cast<int>(q)!=1 ||
      p!=!f.protected_lance_sql_pin().empty() || s!=!f.ordinary_lance_scalar_pin().empty() || q!=!f.lance_quality_pin().empty())
    throw std::invalid_argument("Incomplete or mixed private Lance task");
  const auto& pin=q?f.lance_quality_pin():s?f.ordinary_lance_scalar_pin():f.protected_lance_sql_pin();
  if (pin.size()!=125 || (q? !pin.starts_with("LQN1") || (pin[4]!=4 && pin[4]!=5) : s? !pin.starts_with("LSN1") || pin[4]!=3 :
      !pin.starts_with("LPN1") || (pin[4]!=1 && pin[4]!=2)))
    throw std::invalid_argument("Wrong private Lance task purpose");
  return q?SqlReadPurpose::Quality:s?SqlReadPurpose::Ordinary:SqlReadPurpose::Protected;
}
inline bool ordinarySqlRead(const SqlFragment& f){return sqlReadPurpose(f)==SqlReadPurpose::Ordinary;}
inline const std::string& sqlReadPin(const SqlFragment& f) {
  switch(sqlReadPurpose(f)){
    case SqlReadPurpose::Quality:return f.lance_quality_pin();
    case SqlReadPurpose::Ordinary:return f.ordinary_lance_scalar_pin();
    case SqlReadPurpose::Protected:return f.protected_lance_sql_pin();
  }
  throw std::invalid_argument("Invalid private Lance read");
}
template<class F> decltype(auto) visitSqlRead(const SqlFragment& f,F&& fn){
  switch(sqlReadPurpose(f)){
    case SqlReadPurpose::Quality:return fn(f.lance_quality_read());
    case SqlReadPurpose::Ordinary:return fn(f.ordinary_lance_scalar_read());
    case SqlReadPurpose::Protected:return fn(f.protected_lance_scalar_read());
  }
  throw std::invalid_argument("Invalid private Lance read");
}
}
