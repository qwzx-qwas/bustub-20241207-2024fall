//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// sql_request_error.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <stdexcept>

namespace bustub {

/** Deterministic SQL refusal, distinct from storage/executor failures. */
class SqlRequestError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

}  // namespace bustub
