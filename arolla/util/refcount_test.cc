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
#include "arolla/util/refcount.h"

#include <type_traits>

#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"

namespace arolla {
namespace {

TEST(RefcountTest, Copyable) {
  EXPECT_FALSE(std::is_copy_constructible_v<Refcount>);
  EXPECT_FALSE(std::is_move_constructible_v<Refcount>);
  EXPECT_FALSE(std::is_copy_assignable_v<Refcount>);
  EXPECT_FALSE(std::is_move_assignable_v<Refcount>);
}

TEST(RefcountTest, Decrement) {
  {
    Refcount refcount;
    EXPECT_FALSE(refcount.decrement());
  }
  {
    Refcount refcount;
    EXPECT_FALSE(refcount.skewed_decrement());
  }
}

TEST(RefcountTest, IncrementDecrement) {
  constexpr int N = 10;
  {
    Refcount refcount;
    for (int i = 0; i < N; ++i) {
      refcount.increment();
    }
    for (int i = 0; i < N; ++i) {
      ASSERT_TRUE(refcount.decrement());
    }
    ASSERT_FALSE(refcount.decrement());
  }
  {
    Refcount refcount;
    for (int i = 0; i < N; ++i) {
      refcount.increment();
    }
    for (int i = 0; i < N; ++i) {
      ASSERT_TRUE(refcount.skewed_decrement());
    }
    ASSERT_FALSE(refcount.skewed_decrement());
  }
}

TEST(RefcountTest, TryIncrement) {
  Refcount refcount;
  ASSERT_TRUE(refcount.try_increment());
  ASSERT_TRUE(refcount.decrement());
  ASSERT_FALSE(refcount.decrement());
  // The reference count has dropped to zero; it cannot be incremented anymore.
  ASSERT_FALSE(refcount.try_increment());
}

TEST(RefcountTest, IsUnique) {
  Refcount refcount;
  EXPECT_TRUE(refcount.is_unique());

  refcount.increment();
  EXPECT_FALSE(refcount.is_unique());

  EXPECT_TRUE(refcount.decrement());
  EXPECT_TRUE(refcount.is_unique());

  EXPECT_FALSE(refcount.decrement());
  EXPECT_FALSE(refcount.is_unique());
}

TEST(RefcountTest, DecrementIfNotUnique) {
  Refcount refcount;
  EXPECT_FALSE(refcount.decrement_if_not_unique());

  refcount.increment();
  refcount.increment();
  EXPECT_TRUE(refcount.decrement_if_not_unique());
  EXPECT_TRUE(refcount.decrement_if_not_unique());
  EXPECT_FALSE(refcount.decrement_if_not_unique());

  EXPECT_FALSE(refcount.decrement());
  EXPECT_FALSE(refcount.decrement_if_not_unique());
}

}  // namespace
}  // namespace arolla
