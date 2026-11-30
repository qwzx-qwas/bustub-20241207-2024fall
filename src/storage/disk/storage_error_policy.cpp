#include "storage/disk/storage_error_policy.h"

#include "raft/object_storage.h"
#include "storage/disk/data_allocator.h"
#include "storage/disk/journal_service.h"
#include "storage/disk/object_io.h"
#include "storage/disk/object_mapping.h"
#include "storage/disk/object_reference.h"
#include "storage/disk/object_transaction.h"

namespace bustub {

auto IsTransientStorageBusy(const std::exception_ptr &error) -> bool {
  if (!error) return false;
  try {
    std::rethrow_exception(error);
  } catch (const MetadataCommitBusy &) {
    return true;
  } catch (const MetadataViewConflict &) {
    return true;
  } catch (const ObjectIOBusy &) {
    return true;
  } catch (const ObjectOwnershipQuotaBusy &) {
    return true;
  } catch (const ObjectReferenceError &e) {
    return e.Code() == ObjectReferenceErrorCode::Busy;
  } catch (const AllocationError &e) {
    return e.Code() == AllocationErrorCode::Busy && !e.IsLayoutRejected();
  } catch (...) {
    return false;
  }
}

auto IsTransientSpaceError(const std::exception_ptr &error) -> bool {
  if (!error) return false;
  try {
    std::rethrow_exception(error);
  } catch (const MetadataError &e) {
    return e.Code() == MetadataErrorCode::ResourceUnavailable && e.IsTransientSpace();
  } catch (const AllocationError &e) {
    return e.Code() == AllocationErrorCode::NoSpace && !e.IsLayoutRejected();
  } catch (...) {
    return false;
  }
}

auto IsExpectedShutdownError(const std::exception_ptr &error, bool stopping) -> bool {
  if (!stopping || !error) return false;
  try {
    std::rethrow_exception(error);
  } catch (const ObjectRetryCancelled &) {
    return true;
  } catch (const MetadataError &e) {
    return e.Code() == MetadataErrorCode::NotReady;
  } catch (const AllocationError &e) {
    return e.Code() == AllocationErrorCode::NotReady;
  } catch (const ObjectMappingError &e) {
    return e.Code() == ObjectMappingErrorCode::NotReady;
  } catch (const JournalError &e) {
    return e.Code() == JournalErrorCode::ExecutorStopped;
  } catch (...) {
    return false;
  }
}

auto IsNonFatalStorageOutcome(const std::exception_ptr &error, bool stopping) -> bool {
  return IsTransientStorageBusy(error) || IsExpectedShutdownError(error, stopping);
}

}  // namespace bustub
