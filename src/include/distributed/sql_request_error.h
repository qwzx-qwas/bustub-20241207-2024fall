//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// sql_request_error.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdexcept>

#include "common/exception.h"

namespace bustub {

/** Deterministic SQL refusal, distinct from storage/executor failures. */
class SqlRequestError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

/** Explicit user-data errors only; INVALID, EXECUTION and OOM stay internal. */
inline auto IsSqlClientException(const Exception &error) -> bool {
  switch (error.GetType()) {
    case ExceptionType::SQL_INPUT:
    case ExceptionType::DIVIDE_BY_ZERO:
    case ExceptionType::CONVERSION:
    case ExceptionType::OUT_OF_RANGE:
    case ExceptionType::DECIMAL:
    case ExceptionType::MISMATCH_TYPE:
    case ExceptionType::INCOMPATIBLE_TYPE:
    case ExceptionType::NOT_IMPLEMENTED:
      return true;
    default:
      return false;
  }
}

}  // namespace bustub
