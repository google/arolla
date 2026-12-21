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
#include "arolla/codegen/expr/types.h"

#include <cstdint>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status_matchers.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/simple_qtype.h"
#include "arolla/qtype/tuple_qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/util/fingerprint.h"

namespace arolla {

namespace {
struct NonExistentFake {};
}  // namespace

AROLLA_DECLARE_FINGERPRINT_HASHER_TRAITS(NonExistentFake);
void FingerprintHasherTraits<NonExistentFake>::operator()(
    FingerprintHasher* hasher, const NonExistentFake&) const {
  hasher->Combine(7);
}

AROLLA_DECLARE_SIMPLE_QTYPE(FAKE_TEST, NonExistentFake);
AROLLA_DEFINE_SIMPLE_QTYPE(FAKE_TEST, NonExistentFake);
}  // namespace arolla

namespace arolla::codegen {
namespace {

using ::absl_testing::IsOk;
using ::absl_testing::IsOkAndHolds;

TEST(CppTypeName, Sanity) {
  EXPECT_THAT(CppTypeName(GetQType<float>()), IsOkAndHolds("float"));
}

TEST(CppLiteralRepr, Sanity) {
  EXPECT_THAT(CppLiteralRepr(TypedRef::FromValue(1)),
              IsOkAndHolds("int32_t{1}"));
}

TEST(CppQTypeConstruction, Sanity) {
  EXPECT_THAT(CppQTypeConstruction(GetQType<float>()),
              IsOkAndHolds("::arolla::GetQType<float>()"));
  EXPECT_THAT(CppQTypeConstruction(MakeTupleQType({})),
              IsOkAndHolds("::arolla::MakeTupleQType({})"));
  EXPECT_THAT(
      CppQTypeConstruction(
          MakeTupleQType({GetQType<int32_t>(), GetQType<float>()})),
      IsOkAndHolds("([]() { static constexpr ::arolla::QTypePtr (*kQTypes[])() "
                   "= {&::arolla::GetQType<int32_t>, "
                   "&::arolla::GetQType<float>}; return "
                   "::arolla::MakeTupleQTypeFromGetters(kQTypes); })()"));
  EXPECT_THAT(
      CppQTypeConstruction(MakeTupleQType(
          {MakeTupleQType({}), MakeTupleQType({GetQType<int32_t>()})})),
      IsOkAndHolds(
          "([]() { static constexpr ::arolla::QTypePtr (*kQTypes[])() = {[]() "
          "{ return ::arolla::MakeTupleQType({}); }, ([]() { static constexpr "
          "::arolla::QTypePtr (*kQTypes[])() = {&::arolla::GetQType<int32_t>}; "
          "return ::arolla::MakeTupleQTypeFromGetters(kQTypes); })}; return "
          "::arolla::MakeTupleQTypeFromGetters(kQTypes); })()"));
}

TEST(RegisterCppType, Sanity) {
  EXPECT_THAT(
      RegisterCppType(GetQType<NonExistentFake>(), "::arolla::NonExistentFake",
                      [](TypedRef) { return "::arolla::NonExistentFake{}"; }),
      IsOk());
  EXPECT_THAT(CppTypeName(GetQType<NonExistentFake>()),
              IsOkAndHolds("::arolla::NonExistentFake"));
  EXPECT_THAT(CppLiteralRepr(TypedRef::FromValue(NonExistentFake{})),
              IsOkAndHolds("::arolla::NonExistentFake{}"));
}

}  // namespace
}  // namespace arolla::codegen
