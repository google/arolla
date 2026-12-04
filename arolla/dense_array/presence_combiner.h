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
#ifndef AROLLA_DENSE_ARRAY_PRESENCE_COMBINER_H_
#define AROLLA_DENSE_ARRAY_PRESENCE_COMBINER_H_

#include <cstddef>
#include <cstdint>

#include "absl/container/inlined_vector.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/memory/raw_buffer_factory.h"
#include "arolla/util/unit.h"

namespace arolla {

// Combines sizes and presence bitmaps across multiple DenseArrays into a single
// presence mask.
class DenseArrayPresenceCombiner {
 public:
  struct Result {
    DenseArray<Unit> mask;
    bool all_missing = false;
  };

  // Marks the combined output as all-missing, for example when a scalar
  // optional input is missing. Subsequent arrays are still size-checked.
  void MarkAllMissing() { any_missing_ = true; }

  // Validates that the array size matches previously added arrays and records
  // its presence bitmap. Callers must keep the array alive until Build returns.
  template <typename T>
  absl::Status Add(const DenseArray<T>& arr) {
    return AddSizeAndBitmap(arr.size(), arr.bitmap, arr.bitmap_bit_offset);
  }
  template <typename T>
  absl::Status Add(const DenseArray<T>&&) = delete;

  // Builds the combined presence mask. Returns FailedPreconditionError if no
  // DenseArray was added.
  absl::StatusOr<Result> Build(
      RawBufferFactory* factory = GetHeapBufferFactory()) const;

 private:
  absl::Status AddSizeAndBitmap(size_t size, const bitmap::Bitmap& bitmap,
                                int bit_offset);

  int64_t row_count_ = -1;
  bool any_missing_ = false;
  const bitmap::Bitmap* single_bitmap_ = nullptr;
  absl::InlinedVector<bitmap::BitmapView, 8> bitmaps_;
};

}  // namespace arolla

#endif  // AROLLA_DENSE_ARRAY_PRESENCE_COMBINER_H_
