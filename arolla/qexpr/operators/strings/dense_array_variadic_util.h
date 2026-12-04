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
#ifndef AROLLA_QEXPR_OPERATORS_STRINGS_DENSE_ARRAY_VARIADIC_UTIL_H_
#define AROLLA_QEXPR_OPERATORS_STRINGS_DENSE_ARRAY_VARIADIC_UTIL_H_

#include <cstdint>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>

#include "absl/base/attributes.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/presence_combiner.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/buffer.h"
#include "arolla/memory/frame.h"
#include "arolla/memory/optional_value.h"
#include "arolla/memory/raw_buffer_factory.h"
#include "arolla/qtype/optional_qtype.h"
#include "arolla/qtype/typed_slot.h"
#include "arolla/util/view_types.h"

namespace arolla {

// Typed slot bound at operator bind time for scalar, optional, or DenseArray
// inputs.
template <typename T>
using ScalarOrDenseArraySlot =
    std::variant<FrameLayout::Slot<T>, FrameLayout::Slot<OptionalValue<T>>,
                 FrameLayout::Slot<DenseArray<T>>>;

// Binds a scalar, optional, or DenseArray slot to a typed slot variant.
template <typename T>
absl::StatusOr<ScalarOrDenseArraySlot<T>> BindScalarOrDenseArraySlot(
    TypedSlot slot) {
  if (IsDenseArrayQType(slot.GetType())) {
    ASSIGN_OR_RETURN(FrameLayout::Slot<DenseArray<T>> typed,
                     slot.ToSlot<DenseArray<T>>());
    return ScalarOrDenseArraySlot<T>(typed);
  }
  if (IsOptionalQType(slot.GetType())) {
    ASSIGN_OR_RETURN(FrameLayout::Slot<OptionalValue<T>> typed,
                     slot.ToSlot<OptionalValue<T>>());
    return ScalarOrDenseArraySlot<T>(typed);
  }
  ASSIGN_OR_RETURN(FrameLayout::Slot<T> typed, slot.ToSlot<T>());
  return ScalarOrDenseArraySlot<T>(typed);
}

// Non-owning view of a scalar or DenseArray value for row-wise evaluation.
template <typename T>
struct ScalarOrDenseArray {
  const Buffer<T>* values = nullptr;
  view_type_t<T> scalar{};

  view_type_t<T> operator[](int64_t row) const {
    return values != nullptr ? (*values)[row] : scalar;
  }
};

// Reads a bound scalar, optional, or DenseArray slot from frame and records its
// size and presence in combiner.
template <typename T>
absl::StatusOr<ScalarOrDenseArray<T>> ReadScalarOrDenseArray(
    const ScalarOrDenseArraySlot<T>& slot, FramePtr frame,
    DenseArrayPresenceCombiner& combiner) {
  return std::visit(
      [&](const auto& typed_slot) -> absl::StatusOr<ScalarOrDenseArray<T>> {
        using SlotT = std::decay_t<decltype(typed_slot)>;
        if constexpr (std::is_same_v<SlotT, FrameLayout::Slot<DenseArray<T>>>) {
          const DenseArray<T>& arr = frame.Get(typed_slot);
          RETURN_IF_ERROR(combiner.Add(arr));
          return ScalarOrDenseArray<T>{.values = &arr.values};
        } else if constexpr (std::is_same_v<
                                 SlotT, FrameLayout::Slot<OptionalValue<T>>>) {
          const OptionalValue<T>& opt = frame.Get(typed_slot);
          if (opt.present) {
            return ScalarOrDenseArray<T>{.scalar = opt.value};
          }
          combiner.MarkAllMissing();
          return ScalarOrDenseArray<T>{};
        } else {
          return ScalarOrDenseArray<T>{.scalar = frame.Get(typed_slot)};
        }
      },
      slot);
}

// Invokes row_fn on every present row of presence and builds a string
// DenseArray with the same presence mask. The callback receives the row index
// and a reusable scratch string buffer, and may return void or absl::Status.
template <typename OutT, typename RowFn>
absl::StatusOr<DenseArray<OutT>> BuildStringDenseArray(
    DenseArrayPresenceCombiner::Result presence, RawBufferFactory* factory,
    RowFn&& row_fn) {
  static_assert(std::is_same_v<Buffer<OutT>, StringsBuffer>);
  if (presence.mask.empty()) {
    return DenseArray<OutT>{};
  }
  if (presence.all_missing) {
    return DenseArray<OutT>{
        Buffer<OutT>::CreateUninitialized(presence.mask.size(), factory),
        std::move(presence.mask.bitmap), presence.mask.bitmap_bit_offset};
  }
  StringsBuffer::Builder values_builder(presence.mask.size(), factory);
  std::string scratch;
  constexpr bool kReturnsVoid =
      std::is_void_v<decltype(row_fn(int64_t{0}, scratch))>;
  auto emit = [&](int64_t row) ABSL_ATTRIBUTE_ALWAYS_INLINE
      -> std::conditional_t<kReturnsVoid, void, absl::Status> {
    scratch.clear();
    if constexpr (kReturnsVoid) {
      row_fn(row, scratch);
      values_builder.Set(row, scratch);
    } else {
      RETURN_IF_ERROR(row_fn(row, scratch));
      values_builder.Set(row, scratch);
      return absl::OkStatus();
    }
  };
  if constexpr (kReturnsVoid) {
    bitmap::ForEachPresent(presence.mask.bitmap,
                           presence.mask.bitmap_bit_offset,
                           presence.mask.size(), emit);
  } else {
    RETURN_IF_ERROR(bitmap::ForEachPresent(presence.mask.bitmap,
                                           presence.mask.bitmap_bit_offset,
                                           presence.mask.size(), emit));
  }
  return DenseArray<OutT>{std::move(values_builder).Build(),
                          std::move(presence.mask.bitmap),
                          presence.mask.bitmap_bit_offset};
}

}  // namespace arolla

#endif  // AROLLA_QEXPR_OPERATORS_STRINGS_DENSE_ARRAY_VARIADIC_UTIL_H_
