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
#ifndef AROLLA_QEXPR_OPERATORS_STRINGS_JOIN_H_
#define AROLLA_QEXPR_OPERATORS_STRINGS_JOIN_H_

#include <string>
#include <type_traits>
#include <utility>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qtype/qtype.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"

namespace arolla {

// Templates related to this operator expect either Text or Bytes.
inline constexpr absl::string_view kJoinOperatorName =
    "strings._join_with_separator";

class JoinOperatorFamily : public OperatorFamily {
 public:
  using uses_incremental_builder = std::true_type;

  // Incremental builder used by codegen to append parts one by one.
  template <typename OutputT>
  class Builder {
   public:
    using StringType = strip_optional_t<OutputT>;
    static_assert(std::is_same_v<StringType, Bytes> ||
                      std::is_same_v<StringType, Text>,
                  "output must be Bytes, Text, or OptionalValue thereof");

    void AddArg(const StringType& arg) {
      if (state_ == State::kMissing) {
        return;
      }
      absl::string_view view = arg;
      if (state_ == State::kNeedDelimiter) {
        delimiter_.assign(view.data(), view.size());
        state_ = State::kFirstPart;
        return;
      }
      if (state_ == State::kNextPart) {
        result_.append(delimiter_);
      } else {
        state_ = State::kNextPart;
      }
      result_.append(view.data(), view.size());
    }

    void AddArg(const OptionalValue<StringType>& arg) {
      static_assert(is_optional_v<OutputT>,
                    "optional argument requires optional output");
      if (!arg.present) {
        state_ = State::kMissing;
        result_.clear();
        return;
      }
      AddArg(arg.value);
    }

    OutputT Build() && {
      if constexpr (is_optional_v<OutputT>) {
        if (state_ == State::kMissing) {
          return OutputT();
        }
      }
      return OutputT(StringType(std::move(result_)));
    }

   private:
    enum class State { kNeedDelimiter, kFirstPart, kNextPart, kMissing };
    State state_ = State::kNeedDelimiter;
    std::string delimiter_;
    std::string result_;
  };

  template <typename OutputT>
  static Builder<OutputT> CreateBuilder() {
    return Builder<OutputT>();
  }

  // C++ functor that performs join operation.
  template <class Delimiter, class... Args>
  auto operator()(const Delimiter& delimiter, const Args&... args) const {
    static_assert(sizeof...(Args) > 0, "expected at least 2 arguments");
    static_assert(
        std::is_same_v<Delimiter, Bytes> || std::is_same_v<Delimiter, Text>,
        "delimiter must be either Bytes or Text");
    using OutputT = std::conditional_t<(::arolla::is_optional_v<Args> || ...),
                                       OptionalValue<Delimiter>, Delimiter>;
    auto builder = CreateBuilder<OutputT>();
    builder.AddArg(delimiter);
    (builder.AddArg(args), ...);
    return std::move(builder).Build();
  }

 private:
  // Get join operator for the given parameter types. First parameter is
  // delimiter, which must be TEXT or BYTES. The remaining parameters are
  // the parameters to be joined and must be either the same type as the
  // delimiter, the corresponding optional type, or the corresponding DenseArray
  // type.
  //
  // The result type will be the corresponding DenseArray type if any joined
  // part is a DenseArray, otherwise optional if any part is optional, otherwise
  // the delimiter type.
  absl::StatusOr<OperatorPtr> DoGetOperator(
      absl::Span<const QTypePtr> input_types, QTypePtr output_type) const final;
};

}  // namespace arolla

#endif  // AROLLA_QEXPR_OPERATORS_STRINGS_JOIN_H_
