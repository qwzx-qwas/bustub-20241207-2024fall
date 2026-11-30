#pragma once

#include <exception>

namespace bustub {

/** Temporary admission/ownership contention, never an untyped resource limit. */
auto IsTransientStorageBusy(const std::exception_ptr &error) -> bool;
/** Reclaimable space pressure, excluding fixed request/search/layout limits. */
auto IsTransientSpaceError(const std::exception_ptr &error) -> bool;
/** Cancellation is expected only after the owner has begun stopping. */
auto IsExpectedShutdownError(const std::exception_ptr &error, bool stopping) -> bool;
/** Reads/background work may abandon contention or confirmed cancellation.
 * Space backoff is deliberately separate: writers must choose a retry policy. */
auto IsNonFatalStorageOutcome(const std::exception_ptr &error, bool stopping) -> bool;

}  // namespace bustub
