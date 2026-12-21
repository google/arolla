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
#include "arolla/qexpr/operators/strings/dense_array_variadic_util.h"

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/strings/str_cat.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/presence_combiner.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/frame.h"
#include "arolla/memory/memory_allocation.h"
#include "arolla/memory/optional_value.h"
#include "arolla/memory/raw_buffer_factory.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/typed_slot.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"

namespace arolla {
namespace {

using ::absl_testing::IsOkAndHolds;
using ::absl_testing::StatusIs;
using ::testing::ElementsAre;

TEST(DenseArrayVariadicUtilTest, BindReadAndBuildStrings) {
  FrameLayout::Builder layout_builder;
  auto scalar_slot = layout_builder.AddSlot<Text>();
  auto opt_slot = layout_builder.AddSlot<OptionalValue<Text>>();
  auto array_slot = layout_builder.AddSlot<DenseArray<Text>>();
  auto weak_float_array_slot =
      AddSlot(GetDenseArrayWeakFloatQType(), &layout_builder);
  auto int_slot = layout_builder.AddSlot<int32_t>();
  FrameLayout layout = std::move(layout_builder).Build();

  ASSERT_OK_AND_ASSIGN(
      ScalarOrDenseArraySlot<Text> bound_scalar,
      BindScalarOrDenseArraySlot<Text>(TypedSlot::FromSlot(scalar_slot)));
  ASSERT_OK_AND_ASSIGN(
      ScalarOrDenseArraySlot<Text> bound_opt,
      BindScalarOrDenseArraySlot<Text>(TypedSlot::FromSlot(opt_slot)));
  ASSERT_OK_AND_ASSIGN(
      ScalarOrDenseArraySlot<Text> bound_array,
      BindScalarOrDenseArraySlot<Text>(TypedSlot::FromSlot(array_slot)));
  EXPECT_OK(BindScalarOrDenseArraySlot<double>(weak_float_array_slot));
  EXPECT_THAT(BindScalarOrDenseArraySlot<Text>(TypedSlot::FromSlot(int_slot)),
              StatusIs(absl::StatusCode::kInvalidArgument));

  MemoryAllocation alloc(&layout);
  FramePtr frame = alloc.frame();
  frame.Set(scalar_slot, Text("s"));
  frame.Set(opt_slot, OptionalValue<Text>(Text("o")));
  frame.Set(array_slot,
            CreateDenseArray<Text>({Text("a"), std::nullopt, Text("c")}));

  {
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK_AND_ASSIGN(ScalarOrDenseArray<Text> s,
                         ReadScalarOrDenseArray(bound_scalar, frame, combiner));
    ASSERT_OK_AND_ASSIGN(ScalarOrDenseArray<Text> o,
                         ReadScalarOrDenseArray(bound_opt, frame, combiner));
    ASSERT_OK_AND_ASSIGN(ScalarOrDenseArray<Text> a,
                         ReadScalarOrDenseArray(bound_array, frame, combiner));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result presence,
                         combiner.Build());
    EXPECT_THAT(BuildStringDenseArray<Text>(
                    std::move(presence), GetHeapBufferFactory(),
                    [&](int64_t row, std::string& out) {
                      absl::StrAppend(&out, s[row], ":", o[row], ":", a[row]);
                    }),
                IsOkAndHolds(ElementsAre("s:o:a", std::nullopt, "s:o:c")));
  }
  // Missing optional marks output all-missing and skips row_fn.
  {
    frame.Set(opt_slot, OptionalValue<Text>{});
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(ReadScalarOrDenseArray(bound_opt, frame, combiner).status());
    ASSERT_OK(ReadScalarOrDenseArray(bound_array, frame, combiner).status());
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result presence,
                         combiner.Build());
    EXPECT_THAT(
        BuildStringDenseArray<Text>(
            std::move(presence), GetHeapBufferFactory(),
            [](int64_t, std::string&) { ADD_FAILURE(); }),
        IsOkAndHolds(ElementsAre(std::nullopt, std::nullopt, std::nullopt)));
  }
}

TEST(DenseArrayVariadicUtilTest, BuildEmptyAndRowError) {
  {
    DenseArray<Bytes> empty;
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(empty));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result presence,
                         combiner.Build());
    EXPECT_THAT(BuildStringDenseArray<Bytes>(
                    std::move(presence), GetHeapBufferFactory(),
                    [](int64_t, std::string&) { ADD_FAILURE(); }),
                IsOkAndHolds(ElementsAre()));
  }
  {
    DenseArray<Bytes> single = CreateFullDenseArray<Bytes>({Bytes("a")});
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(single));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result presence,
                         combiner.Build());
    EXPECT_THAT(BuildStringDenseArray<Bytes>(
                    std::move(presence), GetHeapBufferFactory(),
                    [](int64_t, std::string&) {
                      return absl::InvalidArgumentError("boom");
                    }),
                StatusIs(absl::StatusCode::kInvalidArgument, "boom"));
  }
}

}  // namespace
}  // namespace arolla
