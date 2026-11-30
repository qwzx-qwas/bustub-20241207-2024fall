//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// integer_parent_type.h
//
// Identification: src/include/type/integer_parent_type.h
//
// Copyright (c) 2015-2019, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once
#include <limits>
#include <string>
#include <type_traits>
#include "common/exception.h"
#include "type/numeric_type.h"

namespace bustub {
// An integer value of the common sizes.
class IntegerParentType : public NumericType {
 public:
  ~IntegerParentType() override = default;

  explicit IntegerParentType(TypeId type);

  // Other mathematical functions
  auto Add(const Value &left, const Value &right) const -> Value override = 0;
  auto Subtract(const Value &left, const Value &right) const -> Value override = 0;
  auto Multiply(const Value &left, const Value &right) const -> Value override = 0;
  auto Divide(const Value &left, const Value &right) const -> Value override = 0;
  auto Modulo(const Value &left, const Value &right) const -> Value override = 0;
  auto Min(const Value &left, const Value &right) const -> Value override;
  auto Max(const Value &left, const Value &right) const -> Value override;
  auto Sqrt(const Value &val) const -> Value override = 0;

  // Comparison functions
  auto CompareEquals(const Value &left, const Value &right) const -> CmpBool override = 0;
  auto CompareNotEquals(const Value &left, const Value &right) const -> CmpBool override = 0;
  auto CompareLessThan(const Value &left, const Value &right) const -> CmpBool override = 0;
  auto CompareLessThanEquals(const Value &left, const Value &right) const -> CmpBool override = 0;
  auto CompareGreaterThan(const Value &left, const Value &right) const -> CmpBool override = 0;
  auto CompareGreaterThanEquals(const Value &left, const Value &right) const -> CmpBool override = 0;

  auto CastAs(const Value &val, TypeId type_id) const -> Value override = 0;

  // Integer types are always inlined
  auto IsInlined(const Value &val) const -> bool override { return true; }

  // Debug
  auto ToString(const Value &val) const -> std::string override = 0;

  // Serialize this value into the given storage space
  void SerializeTo(const Value &val, char *storage) const override = 0;

  // Deserialize a value of the given type from the given storage space.
  auto DeserializeFrom(const char *storage) const -> Value override = 0;

  // Create a copy of this value
  auto Copy(const Value &val) const -> Value override = 0;

 protected:
  template <class T1, class T2>
  auto AddValue(const Value &left, const Value &right) const -> Value;
  template <class T1, class T2>
  auto SubtractValue(const Value &left, const Value &right) const -> Value;
  template <class T1, class T2>
  auto MultiplyValue(const Value &left, const Value &right) const -> Value;
  template <class T1, class T2>
  auto DivideValue(const Value &left, const Value &right) const -> Value;
  template <class T1, class T2>
  auto ModuloValue(const Value &left, const Value &right) const -> Value;

  auto OperateNull(const Value &left, const Value &right) const -> Value override = 0;

  auto IsZero(const Value &val) const -> bool override = 0;
};

template <class T1, class T2>
auto IntegerParentType::AddValue(const Value &left, const Value &right) const -> Value {
  using Result = std::conditional_t<(sizeof(T1) >= sizeof(T2)), T1, T2>;
  Result result;
  if (__builtin_add_overflow(left.GetAs<T1>(), right.GetAs<T2>(), &result) ||
      result == std::numeric_limits<Result>::min()) {
    throw Exception(ExceptionType::OUT_OF_RANGE, "Numeric value out of range.");
  }
  return Value(sizeof(T1) >= sizeof(T2) ? left.GetTypeId() : right.GetTypeId(), result);
}

template <class T1, class T2>
auto IntegerParentType::SubtractValue(const Value &left, const Value &right) const -> Value {
  using Result = std::conditional_t<(sizeof(T1) >= sizeof(T2)), T1, T2>;
  Result result;
  if (__builtin_sub_overflow(left.GetAs<T1>(), right.GetAs<T2>(), &result) ||
      result == std::numeric_limits<Result>::min()) {
    throw Exception(ExceptionType::OUT_OF_RANGE, "Numeric value out of range.");
  }
  return Value(sizeof(T1) >= sizeof(T2) ? left.GetTypeId() : right.GetTypeId(), result);
}

template <class T1, class T2>
auto IntegerParentType::MultiplyValue(const Value &left, const Value &right) const -> Value {
  using Result = std::conditional_t<(sizeof(T1) >= sizeof(T2)), T1, T2>;
  Result result;
  if (__builtin_mul_overflow(left.GetAs<T1>(), right.GetAs<T2>(), &result) ||
      result == std::numeric_limits<Result>::min()) {
    throw Exception(ExceptionType::OUT_OF_RANGE, "Numeric value out of range.");
  }
  return Value(sizeof(T1) >= sizeof(T2) ? left.GetTypeId() : right.GetTypeId(), result);
}

template <class T1, class T2>
auto IntegerParentType::DivideValue(const Value &left, const Value &right) const -> Value {
  auto x = left.GetAs<T1>();
  auto y = right.GetAs<T2>();
  if (y == 0) {
    throw Exception(ExceptionType::DIVIDE_BY_ZERO, "Division by zero.");
  }
  auto quot1 = static_cast<T1>(x / y);
  auto quot2 = static_cast<T2>(x / y);
  if (sizeof(x) >= sizeof(y)) {
    return Value(left.GetTypeId(), quot1);
  }
  return Value(right.GetTypeId(), quot2);
}

template <class T1, class T2>
auto IntegerParentType::ModuloValue(const Value &left, const Value &right) const -> Value {
  auto x = left.GetAs<T1>();
  auto y = right.GetAs<T2>();
  if (y == 0) {
    throw Exception(ExceptionType::DIVIDE_BY_ZERO, "Division by zero.");
  }
  auto quot1 = static_cast<T1>(x % y);
  auto quot2 = static_cast<T2>(x % y);
  if (sizeof(x) >= sizeof(y)) {
    return Value(left.GetTypeId(), quot1);
  }
  return Value(right.GetTypeId(), quot2);
}

}  // namespace bustub
