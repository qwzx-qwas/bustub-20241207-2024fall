#include <algorithm>
#include <memory>
#include <unordered_map>

#include "binder/bound_expression.h"
#include "binder/statement/delete_statement.h"
#include "binder/statement/insert_statement.h"
#include "binder/statement/select_statement.h"
#include "binder/statement/update_statement.h"
#include "binder/tokens.h"
#include "catalog/column.h"
#include "catalog/schema.h"
#include "common/exception.h"
#include "execution/expressions/abstract_expression.h"
#include "execution/expressions/column_value_expression.h"
#include "execution/expressions/type_cast_expression.h"
#include "execution/plans/abstract_plan.h"
#include "execution/plans/delete_plan.h"
#include "execution/plans/filter_plan.h"
#include "execution/plans/insert_plan.h"
#include "execution/plans/projection_plan.h"
#include "execution/plans/update_plan.h"
#include "execution/plans/values_plan.h"
#include "planner/planner.h"
#include "type/type_id.h"

namespace bustub {

auto Planner::PlanInsert(const InsertStatement &statement) -> AbstractPlanNodeRef {
  auto select = PlanSelect(*statement.select_);

  const auto &table_schema = statement.table_->schema_.GetColumns();
  const auto &child_schema = select->OutputSchema().GetColumns();
  if (table_schema.size() != child_schema.size()) {
    throw bustub::Exception(ExceptionType::SQL_INPUT, "table schema mismatch");
  }

  std::vector<AbstractExpressionRef> coerced_columns;
  coerced_columns.reserve(table_schema.size());
  bool needs_coercion = false;
  for (size_t column_idx = 0; column_idx < table_schema.size(); column_idx++) {
    const auto &target = table_schema[column_idx];
    const auto &source = child_schema[column_idx];
    AbstractExpressionRef value = std::make_shared<ColumnValueExpression>(0, column_idx, source);
    if (target.GetType() != source.GetType()) {
      if (!Type::GetInstance(target.GetType())->IsCoercableFrom(source.GetType())) {
        throw bustub::Exception(ExceptionType::SQL_INPUT, "table schema mismatch");
      }
      value = std::make_shared<TypeCastExpression>(std::move(value), target);
      needs_coercion = true;
    }
    coerced_columns.push_back(std::move(value));
  }
  if (needs_coercion) {
    select = std::make_shared<ProjectionPlanNode>(std::make_shared<Schema>(statement.table_->schema_),
                                                  std::move(coerced_columns), std::move(select));
  }

  auto insert_schema = std::make_shared<Schema>(std::vector{Column("__bustub_internal.insert_rows", TypeId::INTEGER)});

  return std::make_shared<InsertPlanNode>(std::move(insert_schema), std::move(select), statement.table_->oid_);
}

auto Planner::PlanDelete(const DeleteStatement &statement) -> AbstractPlanNodeRef {
  auto table = PlanTableRef(*statement.table_);
  auto [_, condition] = PlanExpression(*statement.expr_, {table});
  auto filter = std::make_shared<FilterPlanNode>(table->output_schema_, std::move(condition), std::move(table));
  auto delete_schema = std::make_shared<Schema>(std::vector{Column("__bustub_internal.delete_rows", TypeId::INTEGER)});

  return std::make_shared<DeletePlanNode>(std::move(delete_schema), std::move(filter), statement.table_->oid_);
}

auto Planner::PlanUpdate(const UpdateStatement &statement) -> AbstractPlanNodeRef {
  auto table = PlanTableRef(*statement.table_);
  auto [_, condition] = PlanExpression(*statement.filter_expr_, {table});
  AbstractPlanNodeRef filter =
      std::make_shared<FilterPlanNode>(table->output_schema_, std::move(condition), std::move(table));

  auto scope = std::vector{filter};

  std::vector<AbstractExpressionRef> target_exprs;
  target_exprs.resize(filter->output_schema_->GetColumnCount());

  for (const auto &[col, target_expr] : statement.target_expr_) {
    auto [_1, target_abstract_expr] = PlanExpression(*target_expr, scope);
    auto [_2, col_abstract_expr] = PlanColumnRef(*col, scope);
    const auto &target = filter->OutputSchema().GetColumn(col_abstract_expr->GetColIdx());
    const auto source_type = target_abstract_expr->GetReturnType().GetType();
    if (target.GetType() != source_type) {
      if (!Type::GetInstance(target.GetType())->IsCoercableFrom(source_type)) {
        throw bustub::Exception(ExceptionType::SQL_INPUT, "table schema mismatch");
      }
      target_abstract_expr = std::make_shared<TypeCastExpression>(std::move(target_abstract_expr), target);
    }
    target_exprs[col_abstract_expr->GetColIdx()] = std::move(target_abstract_expr);
  }

  for (size_t idx = 0; idx < target_exprs.size(); idx++) {
    if (target_exprs[idx] == nullptr) {
      target_exprs[idx] = std::make_shared<ColumnValueExpression>(0, idx, filter->output_schema_->GetColumn(idx));
    }
  }

  auto update_schema = std::make_shared<Schema>(std::vector{Column("__bustub_internal.update_rows", TypeId::INTEGER)});

  return std::make_shared<UpdatePlanNode>(std::move(update_schema), std::move(filter), statement.table_->oid_,
                                          std::move(target_exprs));
}

}  // namespace bustub
