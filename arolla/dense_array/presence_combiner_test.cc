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
#include "arolla/dense_array/presence_combiner.h"

#include <cstdint>
#include <optional>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/util/unit.h"

namespace arolla {
namespace {

using ::absl_testing::StatusIs;
using ::testing::ElementsAre;

TEST(DenseArrayPresenceCombinerTest, FullAndSingleSparseBitmapReuse) {
  DenseArray<int32_t> full = CreateFullDenseArray<int32_t>({1, 2, 3});
  DenseArray<int32_t> sparse =
      CreateDenseArray<int32_t>({10, std::nullopt, 30});

  {
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(full));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_FALSE(result.all_missing);
    EXPECT_TRUE(result.mask.bitmap.empty());
    EXPECT_THAT(result.mask, ElementsAre(kUnit, kUnit, kUnit));
  }
  {
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(full));
    ASSERT_OK(combiner.Add(sparse));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_FALSE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(kUnit, std::nullopt, kUnit));
    EXPECT_EQ(result.mask.bitmap.begin(), sparse.bitmap.begin());
  }
  {
    DenseArray<int32_t> sliced_partial =
        CreateDenseArray<int32_t>({1, std::nullopt, 2, std::nullopt, 3})
            .Slice(1, 3);
    ASSERT_NE(sliced_partial.bitmap_bit_offset, 0);
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(sliced_partial));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_FALSE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(std::nullopt, kUnit, std::nullopt));
    EXPECT_EQ(result.mask.bitmap.begin(), sliced_partial.bitmap.begin());
    EXPECT_EQ(result.mask.bitmap_bit_offset, sliced_partial.bitmap_bit_offset);
  }
  {
    // All-missing slice with set bits before and after the slice range.
    DenseArray<int32_t> sliced_empty =
        CreateDenseArray<int32_t>({1, std::nullopt, std::nullopt, 2})
            .Slice(1, 2);
    ASSERT_NE(sliced_empty.bitmap_bit_offset, 0);
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(sliced_empty));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_TRUE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(std::nullopt, std::nullopt));
    EXPECT_EQ(result.mask.bitmap.begin(), sliced_empty.bitmap.begin());
    EXPECT_EQ(result.mask.bitmap_bit_offset, sliced_empty.bitmap_bit_offset);
  }
}

TEST(DenseArrayPresenceCombinerTest, SlicedMultiBitmapIntersection) {
  DenseArray<int32_t> a =
      CreateDenseArray<int32_t>({0, 1, std::nullopt, 3, 4}).Slice(1, 4);
  DenseArray<int32_t> b =
      CreateDenseArray<int32_t>({0, 0, 1, 2, std::nullopt, 4}).Slice(2, 4);
  ASSERT_NE(a.bitmap_bit_offset, 0);
  ASSERT_NE(b.bitmap_bit_offset, 0);

  DenseArrayPresenceCombiner combiner;
  ASSERT_OK(combiner.Add(a));
  ASSERT_OK(combiner.Add(b));

  ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                       combiner.Build());
  EXPECT_FALSE(result.all_missing);
  EXPECT_THAT(result.mask,
              ElementsAre(kUnit, std::nullopt, std::nullopt, kUnit));
}

TEST(DenseArrayPresenceCombinerTest, AllMissingAndEmptyAndErrors) {
  DenseArray<int32_t> a = CreateDenseArray<int32_t>({1, std::nullopt});
  DenseArray<int32_t> b = CreateDenseArray<int32_t>({std::nullopt, 2});
  DenseArray<int32_t> all_missing =
      CreateDenseArray<int32_t>({std::nullopt, std::nullopt});

  // Disjoint multi-bitmap intersection.
  {
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(a));
    ASSERT_OK(combiner.Add(b));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_TRUE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(std::nullopt, std::nullopt));
  }
  // Single all-missing bitmap.
  {
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(all_missing));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_TRUE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(std::nullopt, std::nullopt));
  }
  // MarkAllMissing with size mismatch check still active.
  {
    DenseArray<int32_t> single = CreateFullDenseArray<int32_t>({1});
    DenseArrayPresenceCombiner combiner;
    combiner.MarkAllMissing();
    ASSERT_OK(combiner.Add(a));
    EXPECT_THAT(combiner.Add(single),
                StatusIs(absl::StatusCode::kInvalidArgument));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_TRUE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre(std::nullopt, std::nullopt));
  }
  // Empty array.
  {
    DenseArray<int32_t> empty;
    DenseArrayPresenceCombiner combiner;
    ASSERT_OK(combiner.Add(empty));
    ASSERT_OK_AND_ASSIGN(DenseArrayPresenceCombiner::Result result,
                         combiner.Build());
    EXPECT_TRUE(result.all_missing);
    EXPECT_THAT(result.mask, ElementsAre());
  }
  // Build without any array.
  {
    DenseArrayPresenceCombiner combiner;
    EXPECT_THAT(combiner.Build(),
                StatusIs(absl::StatusCode::kFailedPrecondition));
  }
}

}  // namespace
}  // namespace arolla
