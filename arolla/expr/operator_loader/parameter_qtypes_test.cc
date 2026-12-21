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
#include "arolla/expr/operator_loader/parameter_qtypes.h"

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "arolla/expr/expr_operator_signature.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/sequence/sequence.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"

namespace arolla::operator_loader {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::testing::Pair;
using ::testing::UnorderedElementsAre;

using ::arolla::expr::ExprOperatorSignature;

template <typename... QTypePtrs>
Sequence MakeInputQTypeSequence(QTypePtrs... input_qtypes) {
  std::initializer_list<QTypePtr> tmp = {input_qtypes...};
  auto buffer = std::make_shared<QTypePtr[]>(tmp.size());
  std::replace_copy(tmp.begin(), tmp.end(), buffer.get(), QTypePtr{nullptr},
                    GetNothingQType());
  return Sequence(GetQTypeQType(), tmp.size(), std::move(buffer));
}

TEST(ParameterQTypesTest, ExtractParameterQTypes_NonVariadicSignature) {
  ASSERT_OK_AND_ASSIGN(auto sig,
                       ExprOperatorSignature::Make("first, second=", kUnit));
  EXPECT_THAT(
      ExtractParameterQTypes(
          sig, MakeInputQTypeSequence(GetQType<int32_t>(), GetQType<float>())),
      IsOkAndHolds(UnorderedElementsAre(Pair("first", GetQType<int32_t>()),
                                        Pair("second", GetQType<float>()))));
  EXPECT_THAT(ExtractParameterQTypes(sig, MakeInputQTypeSequence()),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "unexpected number of inputs"));
  EXPECT_THAT(ExtractParameterQTypes(sig, MakeInputQTypeSequence(nullptr)),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "unexpected number of inputs"));
  EXPECT_THAT(ExtractParameterQTypes(
                  sig, MakeInputQTypeSequence(nullptr, nullptr, nullptr)),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "unexpected number of inputs"));
  EXPECT_THAT(ExtractParameterQTypes(sig, Sequence()),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "expected a sequence of QTYPEs, got SEQUENCE[NOTHING]"));
}

TEST(ParameterQTypesTest, ExtractParameterQTypes_VariadicSignature) {
  ASSERT_OK_AND_ASSIGN(
      auto sig, ExprOperatorSignature::Make("first, second=, *args", kUnit));
  EXPECT_THAT(
      ExtractParameterQTypes(
          sig, MakeInputQTypeSequence(GetQType<int32_t>(), GetQType<float>())),
      IsOkAndHolds(UnorderedElementsAre(Pair("first", GetQType<int32_t>()),
                                        Pair("second", GetQType<float>()),
                                        Pair("args", MakeTupleQType({})))));
  EXPECT_THAT(
      ExtractParameterQTypes(
          sig, MakeInputQTypeSequence(GetQType<int32_t>(), GetQType<float>(),
                                      GetQType<Bytes>())),
      IsOkAndHolds(UnorderedElementsAre(
          Pair("first", GetQType<int32_t>()), Pair("second", GetQType<float>()),
          Pair("args", MakeTupleQType({GetQType<Bytes>()})))));
  EXPECT_THAT(
      ExtractParameterQTypes(
          sig, MakeInputQTypeSequence(GetQType<int32_t>(), GetQType<float>(),
                                      GetQType<Bytes>(), GetQType<Text>())),
      IsOkAndHolds(UnorderedElementsAre(
          Pair("first", GetQType<int32_t>()), Pair("second", GetQType<float>()),
          Pair("args",
               MakeTupleQType({GetQType<Bytes>(), GetQType<Text>()})))));
  EXPECT_THAT(ExtractParameterQTypes(sig, MakeInputQTypeSequence()),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "unexpected number of inputs"));
  EXPECT_THAT(ExtractParameterQTypes(sig, MakeInputQTypeSequence(nullptr)),
              StatusIs(absl::StatusCode::kFailedPrecondition,
                       "unexpected number of inputs"));
}

TEST(ParameterQTypesTest, FormatParameterQTypes_Simple) {
  EXPECT_EQ(FormatParameterQTypes("x is {x}, y is {y}",
                                  {
                                      {"x", GetQType<int32_t>()},
                                      {"y", GetQType<float>()},
                                  }),
            "x is INT32, y is FLOAT32");
}

TEST(ParameterQTypesTest, FormatParameterQTypes_Tuple) {
  EXPECT_EQ(
      FormatParameterQTypes(
          "args: {args}, *args: ({*args})",
          {{"args", MakeTupleQType({GetQType<int32_t>(), GetQType<float>()})}}),
      "args: tuple<INT32,FLOAT32>, *args: (INT32, FLOAT32)");
}

TEST(ParameterQTypesTest, FormatParameterQTypes_NamedTuple) {
  ASSERT_OK_AND_ASSIGN(
      auto named_tuple_qtype,
      MakeNamedTupleQType({"a", "b"}, MakeTupleQType({GetQType<int32_t>(),
                                                      GetQType<float>()})));
  ParameterQTypes param_qtypes;
  param_qtypes["kwargs"] = named_tuple_qtype;
  EXPECT_EQ(FormatParameterQTypes("kwargs: {kwargs}, **kwargs: {{**kwargs}}",
                                   param_qtypes),
            "kwargs: namedtuple<a=INT32,b=FLOAT32>, **kwargs: "
            "{a: INT32, b: FLOAT32}");
  EXPECT_EQ(FormatParameterQTypes("**kwargs!INT32: {{**kwargs!INT32}}",
                                  param_qtypes),
            "**kwargs!INT32: {b: FLOAT32}");
  EXPECT_EQ(FormatParameterQTypes("**kwargs!FLOAT32: {{**kwargs!FLOAT32}}",
                                  param_qtypes),
            "**kwargs!FLOAT32: {a: INT32}");
}

TEST(ParameterQTypesTest, FormatParameterQTypes_TypeMismatchAndUnrecognized) {
  ASSERT_OK_AND_ASSIGN(
      auto named_tuple_qtype,
      MakeNamedTupleQType({"a", "b"}, MakeTupleQType({GetQType<int32_t>(),
                                                      GetQType<float>()})));
  ParameterQTypes param_qtypes;
  param_qtypes["kwargs"] = named_tuple_qtype;
  param_qtypes["args"] = MakeTupleQType({GetQType<int32_t>()});

  EXPECT_EQ(FormatParameterQTypes("{*kwargs}", param_qtypes),
            "{*kwargs}");
  EXPECT_EQ(FormatParameterQTypes("{**args}", param_qtypes),
            "{**args}");
  EXPECT_EQ(FormatParameterQTypes("{unrecognized}", param_qtypes),
            "{unrecognized}");
}

TEST(ParameterQTypesTest, FormatParameterQTypes_EdgeCases) {
  ASSERT_OK_AND_ASSIGN(
      auto named_tuple_qtype,
      MakeNamedTupleQType({"a", "b"}, MakeTupleQType({GetQType<int32_t>(),
                                                      GetQType<float>()})));
  ParameterQTypes param_qtypes;
  param_qtypes["kwargs"] = named_tuple_qtype;
  param_qtypes["x"] = GetQType<int32_t>();

  // Unbalanced brackets.
  EXPECT_EQ(FormatParameterQTypes("x is {x", param_qtypes), "x is {x");
  EXPECT_EQ(FormatParameterQTypes("x is x}", param_qtypes), "x is x}");
  EXPECT_EQ(FormatParameterQTypes("x is {{x}", param_qtypes), "x is {INT32");
  EXPECT_EQ(FormatParameterQTypes("x is {x}}", param_qtypes), "x is INT32}");

  // Multiple '!' in exclusion filter.
  // The first '!' is treated as the exclusion separator, the rest as part of
  // the filter name (which won't match any type, so nothing is filtered).
  EXPECT_EQ(
      FormatParameterQTypes("{{**kwargs!DATA_SLICE!INT32}}", param_qtypes),
      "{a: INT32, b: FLOAT32}");
}

TEST(ParameterQTypesTest, FormatInputQTypes_InvalidSequence) {
  ASSERT_OK_AND_ASSIGN(auto sig, ExprOperatorSignature::Make("x"));
  EXPECT_EQ(FormatInputQTypes(sig, Sequence()),
            "<invalid input_qtype_sequence>");
}

TEST(ParameterQTypesTest, FormatInputQTypes_NonVariadic) {
  ASSERT_OK_AND_ASSIGN(auto sig, ExprOperatorSignature::Make("first, second"));
  EXPECT_EQ(FormatInputQTypes(sig, MakeInputQTypeSequence(GetQType<int32_t>(),
                                                          GetQType<float>())),
            "first: INT32, second: FLOAT32");
  EXPECT_EQ(FormatInputQTypes(
                sig, MakeInputQTypeSequence(GetQType<int32_t>(), nullptr)),
            "first: INT32, second: NOTHING");
}

TEST(ParameterQTypesTest, FormatInputQTypes_Variadic) {
  ASSERT_OK_AND_ASSIGN(auto sig, ExprOperatorSignature::Make("first, *args"));
  EXPECT_EQ(FormatInputQTypes(sig, MakeInputQTypeSequence(GetQType<int32_t>())),
            "first: INT32, *args: ()");
  EXPECT_EQ(FormatInputQTypes(sig, MakeInputQTypeSequence(GetQType<int32_t>(),
                                                          GetQType<float>(),
                                                          GetQType<Bytes>())),
            "first: INT32, *args: (FLOAT32, BYTES)");
  EXPECT_EQ(FormatInputQTypes(
                sig, MakeInputQTypeSequence(GetQType<int32_t>(), nullptr,
                                            GetQType<Bytes>())),
            "first: INT32, *args: (NOTHING, BYTES)");
}

}  // namespace
}  // namespace arolla::operator_loader
