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
// This test only covers specific behavior of the QExpr-operator. See also a
// full coverage test in
// py/arolla/operator_tests/strings_format_test.py.

#include "arolla/qexpr/operators/strings/format.h"

#include <cstdint>
#include <optional>
#include <string>
#include <type_traits>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/status/statusor.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qtype/base_types.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"

namespace arolla {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::testing::HasSubstr;

namespace {

template <typename EvalAsFunctor>
class PrintfTest : public ::testing::Test {
 public:
  template <typename... Args>
  absl::StatusOr<Bytes> InvokeOperator(const Args&... args) {
    if constexpr (EvalAsFunctor::value) {
      auto result = PrintfOperatorFamily{}(args...);
      static_assert(std::is_same_v<decltype(result), absl::StatusOr<Bytes>>);
      return result;
    } else {
      return ::arolla::InvokeOperator<Bytes>("strings._printf_bytes", args...);
    }
  }

  template <typename... Args>
  absl::StatusOr<OptionalValue<Bytes>> InvokeOperatorOptional(
      const Args&... args) {
    if constexpr (EvalAsFunctor::value) {
      auto result = PrintfOperatorFamily{}(args...);
      static_assert(std::is_same_v<decltype(result),
                                   absl::StatusOr<OptionalValue<Bytes>>>);
      return result;
    } else {
      return ::arolla::InvokeOperator<OptionalValue<Bytes>>(
          "strings._printf_bytes", args...);
    }
  }
};

TYPED_TEST_SUITE_P(PrintfTest);

TYPED_TEST_P(PrintfTest, FormatFloats) {
  Bytes format_spec("a=%0.2f b=%0.3f");

  // Format float types.
  float a = 20.5f;
  double b = 3.75;
  EXPECT_THAT(this->InvokeOperator(format_spec, a, b),
              IsOkAndHolds(Bytes("a=20.50 b=3.750")));
}

TYPED_TEST_P(PrintfTest, FormatIntegers) {
  Bytes format_spec("c=%02d, d=%d");

  // Format integers.
  int32_t c = 3;
  int64_t d = 4;
  EXPECT_THAT(this->InvokeOperator(format_spec, c, d),
              IsOkAndHolds(Bytes("c=03, d=4")));
}

TYPED_TEST_P(PrintfTest, FormatText) {
  Bytes format_spec("%s is %d years older than %s.");
  EXPECT_THAT(
      this->InvokeOperator(format_spec, Bytes("Sophie"), 2, Bytes("Katie")),
      IsOkAndHolds(Bytes("Sophie is 2 years older than Katie.")));
}

TYPED_TEST_P(PrintfTest, FormatOptional) {
  Bytes format_spec("The atomic weight of %s is %0.3f");
  // All values present
  EXPECT_THAT(
      this->InvokeOperatorOptional(format_spec, OptionalValue<Bytes>("Iron"),
                                   OptionalValue<float>(55.845)),
      IsOkAndHolds(
          OptionalValue<Bytes>("The atomic weight of Iron is 55.845")));
  EXPECT_THAT(this->InvokeOperatorOptional(OptionalValue<Bytes>(format_spec),
                                           OptionalValue<Bytes>("Iron"),
                                           OptionalValue<float>(55.845)),
              IsOkAndHolds(
                  OptionalValue<Bytes>("The atomic weight of Iron is 55.845")));

  // One or more values missing
  EXPECT_THAT(this->InvokeOperatorOptional(format_spec,
                                           OptionalValue<Bytes>("Unobtainium"),
                                           OptionalValue<float>{}),
              IsOkAndHolds(OptionalValue<Bytes>{}));
  EXPECT_THAT(this->InvokeOperatorOptional(OptionalValue<Bytes>(),
                                           OptionalValue<Bytes>("Unobtainium"),
                                           OptionalValue<float>{0}),
              IsOkAndHolds(OptionalValue<Bytes>{}));
}

TYPED_TEST_P(PrintfTest, FormatMismatchedTypes) {
  Bytes format_spec("%s's atomic weight is %f");
  EXPECT_THAT(this->InvokeOperator(format_spec, 1.0079, Bytes("Hydrogen")),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("doesn't match format arguments")));
}

TYPED_TEST_P(PrintfTest, FormatUnsupportedType) {
  Bytes format_spec("Payload is %s.");
  EXPECT_THAT(
      this->InvokeOperator(format_spec, Text("abc")),
      StatusIs(absl::StatusCode::kInvalidArgument,
               HasSubstr("TEXT is not a supported format argument type")));
}

REGISTER_TYPED_TEST_SUITE_P(PrintfTest, FormatFloats, FormatIntegers,
                            FormatText, FormatOptional, FormatMismatchedTypes,
                            FormatUnsupportedType);

INSTANTIATE_TYPED_TEST_SUITE_P(Operator, PrintfTest, std::bool_constant<false>);
INSTANTIATE_TYPED_TEST_SUITE_P(Functor, PrintfTest, std::bool_constant<true>);

TEST(PrintfDenseArrayTest, MixedAndSlicedAndEdgeCases) {
  auto nums = CreateDenseArray<int32_t>({1, std::nullopt, 3});
  auto names = CreateDenseArray<Bytes>({Bytes("a"), Bytes("b"), std::nullopt});
  EXPECT_THAT(InvokeOperator<DenseArray<Bytes>>(
                  "strings._printf_bytes", Bytes("%s=%d/%v/%.1f"), names, nums,
                  true, OptionalValue<float>(2.5f)),
              IsOkAndHolds(::testing::ElementsAre("a=1/true/2.5", std::nullopt,
                                                  std::nullopt)));

  auto sliced_fmt = CreateDenseArray<Bytes>({Bytes("skip"), Bytes("[%d]"),
                                             std::nullopt, Bytes("(%d)")})
                        .Slice(1, 3);
  auto sliced_nums = CreateDenseArray<int64_t>({99, 10, 20, 30}).Slice(1, 3);
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes", sliced_fmt,
                                        sliced_nums),
      IsOkAndHolds(::testing::ElementsAre("[10]", std::nullopt, "(30)")));

  // Optional format spec, missing scalar, and invalid format on empty/missing.
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>(
          "strings._printf_bytes", OptionalValue<Bytes>(Bytes("%d")), nums),
      IsOkAndHolds(::testing::ElementsAre("1", std::nullopt, "3")));
  EXPECT_THAT(InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes",
                                                OptionalValue<Bytes>{}, nums),
              IsOkAndHolds(::testing::ElementsAre(std::nullopt, std::nullopt,
                                                  std::nullopt)));
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes", Bytes("%d %d"),
                                        OptionalValue<int32_t>{}, nums),
      IsOkAndHolds(
          ::testing::ElementsAre(std::nullopt, std::nullopt, std::nullopt)));
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes", Bytes("%d %d"),
                                        DenseArray<int32_t>{}),
      IsOkAndHolds(::testing::ElementsAre()));

  // Errors: format mismatch and size mismatch (including empty & missing).
  EXPECT_THAT(InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes",
                                                Bytes("%d %d"), nums),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       HasSubstr("doesn't match format arguments")));
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes", Bytes("%d %d"),
                                        DenseArray<int32_t>{}, nums),
      StatusIs(absl::StatusCode::kInvalidArgument));
  EXPECT_THAT(
      InvokeOperator<DenseArray<Bytes>>("strings._printf_bytes", Bytes("%d %d"),
                                        OptionalValue<int32_t>{}, nums,
                                        CreateDenseArray<int32_t>({1})),
      StatusIs(absl::StatusCode::kInvalidArgument));
}

class FormatTest : public ::testing::Test {
 public:
  template <typename... Args>
  absl::StatusOr<Bytes> InvokeOperator(const Args&... args) {
    return ::arolla::InvokeOperator<Bytes>("strings._format_bytes", args...);
  }

  template <typename... Args>
  absl::StatusOr<OptionalValue<Bytes>> InvokeOperatorOptional(
      const Args&... args) {
    return ::arolla::InvokeOperator<OptionalValue<Bytes>>(
        "strings._format_bytes", args...);
  }
};

TEST_F(FormatTest, FormatNumeric) {
  Bytes format_spec("a={a} b={b}");

  float a = 20.5f;
  int b = 37;
  EXPECT_THAT(this->InvokeOperator(format_spec, Text("a,b"), a, b),
              IsOkAndHolds(Bytes("a=20.5 b=37")));
}

TEST_F(FormatTest, FormatBytes) {
  Bytes format_spec("a={a0} b={_b}");

  Bytes a = "AAA";
  Bytes b = "BBB";
  EXPECT_THAT(this->InvokeOperator(format_spec, Text("a0,_b"), a, b),
              IsOkAndHolds(Bytes("a=AAA b=BBB")));
}

TEST_F(FormatTest, NoEscape) {
  Bytes format_spec("a\\\\={a}");

  float a = 20.5f;
  EXPECT_THAT(this->InvokeOperator(format_spec, Text("a"), a),
              IsOkAndHolds(Bytes("a\\\\=20.5")));
}

TEST_F(FormatTest, Escape) {
  Bytes format_spec("a={{a}}");

  float a = 20.5f;
  EXPECT_THAT(this->InvokeOperator(format_spec, Text("a"), a),
              IsOkAndHolds(Bytes("a={a}")));
}

TEST_F(FormatTest, IncorrectSpec) {
  for (auto format_spec : {"{x{a}y}", "}{a}"}) {
    float a = 20.5f;
    EXPECT_THAT(this->InvokeOperator(Bytes(format_spec), Text("a"), a),
                StatusIs(absl::StatusCode::kInvalidArgument,
                         HasSubstr("incorrect format specification")))
        << format_spec;
  }
}

TEST_F(FormatTest, InvalidArgName) {
  for (std::string arg_name :
       {"0a", "0_a", "7b", "a+a", "\\{a", "^", "a{"}) {
    float a = 20.5f;
    EXPECT_THAT(
        this->InvokeOperator(Bytes("{" + arg_name + "}"), Text(arg_name), a),
        StatusIs(absl::StatusCode::kInvalidArgument,
                 HasSubstr("incorrect arg")))
        << arg_name;
  }
}

}  // namespace
}  // namespace arolla
