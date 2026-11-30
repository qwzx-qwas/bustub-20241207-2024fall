//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// row_validation.h
//
//===----------------------------------------------------------------------===//

#pragma once

#include <vector>

#include "catalog/catalog_snapshot.h"
#include "distributed/sql_request_error.h"

namespace bustub {

/** Validate the physical heap tuple, never its canonical wire representation. */
void ValidateRowSize(const Tuple &tuple);
void ValidateNoNullVectors(const std::vector<Value> &values, const Schema &schema);
void ValidateRowForWrite(const Tuple &tuple, const Schema &schema,
                         const std::vector<std::shared_ptr<IndexInfo>> &indexes);
void ValidateIndexBuildRows(const TableInfo &table, const CatalogSnapshotIndex &index);

}  // namespace bustub
