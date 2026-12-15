// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
#ifndef AROLLA_QEXPR_OPERATORS_BOOTSTRAP_MAKE_TUPLE_OPERATOR_H_
#define AROLLA_QEXPR_OPERATORS_BOOTSTRAP_MAKE_TUPLE_OPERATOR_H_

#include <type_traits>
#include <utility>

#include "absl/base/nullability.h"
#include "absl/status/statusor.h"
#include "absl/types/span.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_value.h"

namespace arolla {

// MakeTuple operator constructs a tuple from the provided arguments.
class MakeTupleOperatorFamily : public OperatorFamily {
 public:
  using uses_incremental_builder = std::true_type;
  using incremental_builder_pass_output_qtype = std::true_type;

  // Incremental builder used by codegen that wraps CompoundValueBuilder and
  // enforces invariants via out-of-line helpers.
  class Builder {
   public:
    explicit Builder(QTypePtr absl_nonnull tuple_qtype)
        : builder_(tuple_qtype) {}

    template <typename T>
    void AddArg(const T& arg) {
      if constexpr (std::is_same_v<T, TypedRef>) {
        AddFieldOrDie(builder_, arg);
      } else if constexpr (std::is_same_v<T, TypedValue>) {
        AddFieldOrDie(builder_, arg.AsRef());
      } else {
        AddFieldOrDie(builder_, TypedRef::FromValue(arg));
      }
    }

    TypedValue Build() && { return BuildOrDie(std::move(builder_)); }

   private:
    CompoundValueBuilder builder_;
  };

  // Creates a Builder for a tuple of the given QType.
  template <typename OutputT>
  static Builder CreateBuilder(QTypePtr absl_nonnull output_qtype) {
    static_assert(std::is_same_v<OutputT, TypedValue>);
    return Builder(output_qtype);
  }

  // C++ implementation of the operator for Codegen.
  // Codegen interpret Tuple as TypedValue.
  template <typename... Ts>
  TypedValue operator()(const Ts&... fields) const {
    return MakeTupleFromFields(fields...);
  }

 private:
  static void AddFieldOrDie(CompoundValueBuilder& builder, TypedRef field);
  static TypedValue BuildOrDie(CompoundValueBuilder&& builder);

  absl::StatusOr<OperatorPtr> DoGetOperator(
      absl::Span<const QTypePtr> input_types, QTypePtr output_type) const final;
};

}  // namespace arolla

#endif  // AROLLA_QEXPR_OPERATORS_BOOTSTRAP_MAKE_TUPLE_OPERATOR_H_
