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

#include <cstddef>
#include <cstdint>
#include <utility>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/memory/buffer.h"
#include "arolla/memory/raw_buffer_factory.h"
#include "arolla/util/bits.h"
#include "arolla/util/status.h"
#include "arolla/util/unit.h"

namespace arolla {

absl::Status DenseArrayPresenceCombiner::AddSizeAndBitmap(
    size_t size, const bitmap::Bitmap& bitmap, int bit_offset) {
  if (row_count_ == -1) {
    row_count_ = static_cast<int64_t>(size);
  } else if (size != static_cast<size_t>(row_count_)) {
    return SizeMismatchError({static_cast<size_t>(row_count_), size});
  }
  if (!any_missing_ && !bitmap.empty()) {
    if (bitmaps_.empty()) {
      single_bitmap_ = &bitmap;
    }
    bitmaps_.push_back({.bitmap = bitmap.begin(), .bit_offset = bit_offset});
  }
  return absl::OkStatus();
}

absl::StatusOr<DenseArrayPresenceCombiner::Result>
DenseArrayPresenceCombiner::Build(RawBufferFactory* factory) const {
  if (row_count_ < 0) {
    return absl::FailedPreconditionError(
        "DenseArrayPresenceCombiner requires at least one DenseArray input");
  }
  if (row_count_ == 0) {
    return Result{.mask = DenseArray<Unit>{VoidBuffer(0)}, .all_missing = true};
  }
  if (any_missing_) {
    return Result{.mask = CreateEmptyDenseArray<Unit>(row_count_, factory),
                  .all_missing = true};
  }
  if (bitmaps_.empty()) {
    return Result{.mask = DenseArray<Unit>{VoidBuffer(row_count_)},
                  .all_missing = false};
  }
  if (bitmaps_.size() == 1) {
    const int offset = bitmaps_[0].bit_offset;
    const size_t limit =
        static_cast<size_t>(offset) + static_cast<size_t>(row_count_);
    const bool all_missing =
        FindNextSetBitInVector(bitmaps_[0].bitmap, offset, limit) == limit;
    return Result{.mask = DenseArray<Unit>{VoidBuffer(row_count_),
                                           *single_bitmap_, offset},
                  .all_missing = all_missing};
  }
  bitmap::IntersectedBitmap combined =
      bitmap::Intersect(bitmaps_, row_count_, factory);
  return Result{.mask = DenseArray<Unit>{VoidBuffer(row_count_),
                                         std::move(combined.bitmap)},
                .all_missing = combined.all_missing};
}

}  // namespace arolla
