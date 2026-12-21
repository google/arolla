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
#include "arolla/util/memory.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <new>
#include <vector>

#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"

namespace arolla {
namespace {

TEST(Memory, IsAlignedPtr) {
  std::vector<char> range(128, 0);
  for (auto& ref : range) {
    EXPECT_EQ(IsAlignedPtr(32, &ref),
              reinterpret_cast<uintptr_t>(&ref) % 32 == 0);
  }
}

TEST(Memory, AlignedAlloc) {
  std::vector<AlignedPtr> ptrs;
  for (int i = 0; i < 100; ++i) {
    ptrs.push_back(AlignedAlloc(std::align_val_t{64}, 64));
  }
  for (const auto& ptr : ptrs) {
    EXPECT_TRUE(IsAlignedPtr(64, ptr.get()));
  }
  EXPECT_NE(AlignedAlloc(std::align_val_t{1}, 0).get(), nullptr);
  EXPECT_NE(AlignedAlloc(std::align_val_t{1}, 64).get(), nullptr);
}

TEST(Memory, AlignedAllocN) {
  auto ptr = AlignedAllocN(std::align_val_t{16}, 16, 10);
  ASSERT_NE(ptr.get(), nullptr);
  EXPECT_TRUE(IsAlignedPtr(16, ptr.get()));
}

TEST(Memory, AlignedAllocNOverflow) {
  const size_t huge_n = std::numeric_limits<size_t>::max() / 4 + 1;
  EXPECT_EQ(AlignedAllocN(std::align_val_t{4}, 4, huge_n).get(), nullptr);
}

}  // namespace
}  // namespace arolla

