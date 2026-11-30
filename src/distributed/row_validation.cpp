//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// row_validation.cpp
//
//===----------------------------------------------------------------------===//

#include "distributed/row_validation.h"

#include "storage/page/table_page.h"

namespace bustub {

void ValidateRowSize(const Tuple &tuple) {
  if (tuple.GetLength() > TABLE_PAGE_MAX_TUPLE_SIZE) {
    throw SqlRequestError("row exceeds TablePage tuple capacity");
  }
}

void ValidateNoNullVectors(const std::vector<Value> &values, const Schema &schema) {
  for (uint32_t column = 0; column < schema.GetColumnCount(); ++column) {
    if (schema.GetColumn(column).GetType() == TypeId::VECTOR && values[column].IsNull()) {
      throw SqlRequestError("NULL VECTOR value is not supported");
    }
  }
}

namespace {
void ValidateIndexKey(const Tuple &tuple, const Schema &schema, const Schema &key_schema,
                      const std::vector<uint32_t> &attrs, size_t capacity) {
  if (tuple.KeyFromTuple(schema, key_schema, attrs).GetLength() > capacity) {
    throw SqlRequestError("index key exceeds scalar index capacity");
  }
}
}  // namespace

void ValidateRowForWrite(const Tuple &tuple, const Schema &schema,
                         const std::vector<std::shared_ptr<IndexInfo>> &indexes) {
  ValidateRowSize(tuple);
  for (uint32_t column = 0; column < schema.GetColumnCount(); ++column) {
    if (schema.GetColumn(column).GetType() == TypeId::VECTOR && tuple.GetValue(&schema, column).IsNull()) {
      throw SqlRequestError("NULL VECTOR value is not supported");
    }
  }
  for (const auto &index : indexes) {
    if (!index->index_->GetVectorDistanceMetric().has_value()) {
      ValidateIndexKey(tuple, schema, index->key_schema_, index->key_attrs_, index->key_size_);
    }
  }
}

void ValidateIndexBuildRows(const TableInfo &table, const CatalogSnapshotIndex &index) {
  if (index.index_type_ == IndexType::IVFFlatIndex || index.index_type_ == IndexType::HNSWIndex) {
    return;
  }
  const auto key_schema = Schema::CopySchema(&table.schema_, index.key_attrs_);
  const auto capacity = ScalarIndexKeyCapacityV1(key_schema);
  for (auto iter = table.table_->MakeIterator(); !iter.IsEnd(); ++iter) {
    const auto [meta, tuple] = iter.GetTuple();
    if (!meta.is_deleted_) {
      ValidateIndexKey(tuple, table.schema_, key_schema, index.key_attrs_, capacity);
    }
  }
}

}  // namespace bustub
