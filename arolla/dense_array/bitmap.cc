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
#include "arolla/dense_array/bitmap.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/log/check.h"
#include "absl/types/span.h"
#include "arolla/memory/raw_buffer_factory.h"
#include "arolla/util/bits.h"
#include "arolla/util/preallocated_buffers.h"

namespace arolla::bitmap {
namespace {

// Reads a 32-bit word spanning two consecutive words at the given bit offset.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline Word ShiftWord(const Word* data, int64_t w, int bit_offset) {
  return (data[w] >> bit_offset) |
         (data[w + 1] << (kWordBitCount - bit_offset));
}

// Copies a shifted bitmap into a disjoint output buffer.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline void CopyShiftedBitmap(const Word* data, int bit_offset,
                              Word* __restrict out, int64_t num_words,
                              bool has_extra_word) {
  if (bit_offset == 0) {
    std::memcpy(out, data, num_words * sizeof(Word));
    return;
  }
  const int64_t last = num_words - 1;
  for (int64_t w = 0; w < last; ++w) {
    out[w] = ShiftWord(data, w, bit_offset);
  }
  out[last] = has_extra_word ? ShiftWord(data, last, bit_offset)
                             : (data[last] >> bit_offset);
}

// Copies a shifted bitmap into a disjoint output buffer, masks unused trailing
// bits in the final word, and returns whether any valid bit is set.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline bool CopyShiftedBitmapCheckNonEmpty(const Word* data, int bit_offset,
                                           Word* __restrict out,
                                           int64_t num_words,
                                           bool has_extra_word,
                                           Word tail_mask) {
  Word any_bit = 0;
  const int64_t last = num_words - 1;
  if (bit_offset == 0) {
    for (int64_t w = 0; w < last; ++w) {
      Word word = data[w];
      out[w] = word;
      any_bit |= word;
    }
    Word last_word = data[last] & tail_mask;
    out[last] = last_word;
    return (any_bit | last_word) != 0;
  }
  for (int64_t w = 0; w < last; ++w) {
    Word word = ShiftWord(data, w, bit_offset);
    out[w] = word;
    any_bit |= word;
  }
  Word last_word = (has_extra_word ? ShiftWord(data, last, bit_offset)
                                   : (data[last] >> bit_offset)) &
                   tail_mask;
  out[last] = last_word;
  return (any_bit | last_word) != 0;
}

// Intersects two aligned bitmaps into a disjoint output buffer.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline void IntersectTwoBitmaps(const Word* a, const Word* b,
                                Word* __restrict out, int64_t num_words) {
  for (int64_t w = 0; w < num_words; ++w) {
    out[w] = a[w] & b[w];
  }
}

// Intersects two aligned bitmaps into a disjoint output buffer, masks unused
// trailing bits in the final word, and returns whether any valid bit is set.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline bool IntersectTwoBitmapsCheckNonEmpty(const Word* a, const Word* b,
                                             Word* __restrict out,
                                             int64_t num_words,
                                             Word tail_mask) {
  Word any_bit = 0;
  const int64_t last = num_words - 1;
  for (int64_t w = 0; w < last; ++w) {
    Word word = a[w] & b[w];
    out[w] = word;
    any_bit |= word;
  }
  Word last_word = (a[last] & b[last]) & tail_mask;
  out[last] = last_word;
  return (any_bit | last_word) != 0;
}

// Intersects a shifted bitmap into a disjoint output buffer in place.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline void IntersectShiftedBitmapInPlace(const Word* data, int bit_offset,
                                          Word* __restrict out,
                                          int64_t num_words,
                                          bool has_extra_word) {
  if (bit_offset == 0) {
    for (int64_t w = 0; w < num_words; ++w) {
      out[w] &= data[w];
    }
    return;
  }
  const int64_t last = num_words - 1;
  for (int64_t w = 0; w < last; ++w) {
    out[w] &= ShiftWord(data, w, bit_offset);
  }
  out[last] &= has_extra_word ? ShiftWord(data, last, bit_offset)
                              : (data[last] >> bit_offset);
}

// Intersects a shifted bitmap into a disjoint output buffer in place, masks
// unused trailing bits in the final word, and returns whether any valid bit is
// set.
ABSL_ATTRIBUTE_ALWAYS_INLINE
inline bool IntersectShiftedBitmapInPlaceCheckNonEmpty(const Word* data,
                                                       int bit_offset,
                                                       Word* __restrict out,
                                                       int64_t num_words,
                                                       bool has_extra_word,
                                                       Word tail_mask) {
  Word any_bit = 0;
  const int64_t last = num_words - 1;
  if (bit_offset == 0) {
    for (int64_t w = 0; w < last; ++w) {
      Word word = out[w] & data[w];
      out[w] = word;
      any_bit |= word;
    }
    Word last_word = (out[last] & data[last]) & tail_mask;
    out[last] = last_word;
    return (any_bit | last_word) != 0;
  }
  for (int64_t w = 0; w < last; ++w) {
    Word word = out[w] & ShiftWord(data, w, bit_offset);
    out[w] = word;
    any_bit |= word;
  }
  Word last_src = has_extra_word ? ShiftWord(data, last, bit_offset)
                                 : (data[last] >> bit_offset);
  Word last_word = (out[last] & last_src) & tail_mask;
  out[last] = last_word;
  return (any_bit | last_word) != 0;
}

}  // namespace

IntersectedBitmap Intersect(absl::Span<const BitmapView> bitmaps,
                            int64_t bit_count, RawBufferFactory* factory) {
  DCHECK_GE(bit_count, 0);
  DCHECK(factory != nullptr);
  int64_t non_empty_count = 0;
  const Word* first_bitmap = nullptr;
  int first_offset = 0;
  const Word* second_bitmap = nullptr;
  int second_offset = 0;
  size_t second_index = 0;
  size_t last_index = 0;
  for (size_t i = 0; i < bitmaps.size(); ++i) {
    const BitmapView& view = bitmaps[i];
    DCHECK_GE(view.bit_offset, 0);
    DCHECK_LT(view.bit_offset, kWordBitCount);
    if (view.bitmap == nullptr) {
      continue;
    }
    if (first_bitmap == nullptr) {
      first_bitmap = view.bitmap;
      first_offset = view.bit_offset;
    } else if (second_bitmap == nullptr) {
      second_bitmap = view.bitmap;
      second_offset = view.bit_offset;
      second_index = i;
    }
    last_index = i;
    ++non_empty_count;
  }
  if (bit_count <= 0 || first_bitmap == nullptr) {
    return {};
  }
  const int64_t num_words = BitmapSize(bit_count);
  const Word tail_mask =
      MaskTailBits(kFullWord, bit_count - (num_words - 1) * kWordBitCount);
  auto has_extra_word = [&](int bit_offset) {
    return BitmapSize(bit_count + bit_offset) > num_words;
  };
  RawBuilder bldr(num_words, factory);
  Word* out = bldr.GetMutableSpan().data();
  bool has_any_bit = false;
  if (non_empty_count == 1) {
    has_any_bit = CopyShiftedBitmapCheckNonEmpty(
        first_bitmap, first_offset, out, num_words,
        has_extra_word(first_offset), tail_mask);
  } else if (non_empty_count == 2) {
    if (first_offset == 0 && second_offset == 0) {
      has_any_bit = IntersectTwoBitmapsCheckNonEmpty(
          first_bitmap, second_bitmap, out, num_words, tail_mask);
    } else {
      CopyShiftedBitmap(first_bitmap, first_offset, out, num_words,
                        has_extra_word(first_offset));
      has_any_bit = IntersectShiftedBitmapInPlaceCheckNonEmpty(
          second_bitmap, second_offset, out, num_words,
          has_extra_word(second_offset), tail_mask);
    }
  } else {
    if (first_offset == 0 && second_offset == 0) {
      IntersectTwoBitmaps(first_bitmap, second_bitmap, out, num_words);
    } else {
      CopyShiftedBitmap(first_bitmap, first_offset, out, num_words,
                        has_extra_word(first_offset));
      IntersectShiftedBitmapInPlace(second_bitmap, second_offset, out,
                                    num_words, has_extra_word(second_offset));
    }
    for (size_t i = second_index + 1; i < last_index; ++i) {
      const BitmapView& view = bitmaps[i];
      if (view.bitmap != nullptr) {
        IntersectShiftedBitmapInPlace(view.bitmap, view.bit_offset, out,
                                      num_words,
                                      has_extra_word(view.bit_offset));
      }
    }
    const BitmapView& last_view = bitmaps[last_index];
    has_any_bit = IntersectShiftedBitmapInPlaceCheckNonEmpty(
        last_view.bitmap, last_view.bit_offset, out, num_words,
        has_extra_word(last_view.bit_offset), tail_mask);
  }
  if (!has_any_bit) {
    Bitmap empty_bitmap = bit_count <= kZeroInitializedBufferSize * 8
                              ? CreateEmptyBitmap(bit_count, factory)
                              : std::move(bldr).Build();
    return {.bitmap = std::move(empty_bitmap), .all_missing = true};
  }
  return {.bitmap = std::move(bldr).Build()};
}

bool AreAllBitsSet(const Word* bitmap, int64_t bitCount) {
  while (bitCount >= kWordBitCount) {
    if (*bitmap != kFullWord) return false;
    bitmap++;
    bitCount -= kWordBitCount;
  }
  if (bitCount > 0) {
    auto mask = kFullWord >> (kWordBitCount - bitCount);
    return (*bitmap & mask) == mask;
  }
  return true;
}

int64_t CountBits(const Bitmap& bitmap, int64_t offset, int64_t size) {
  DCHECK_GE(size, 0);
  const int64_t begin = std::max<int64_t>(
      0, std::min<int64_t>(bitmap.size() * kWordBitCount, offset));
  const int64_t end = std::max<int64_t>(
      begin, std::min<int64_t>(bitmap.size() * kWordBitCount, offset + size));
  return size - (end - begin) +
         GetOnesCountInRange(bitmap.span().data(), begin, end);
}

AlmostFullBuilder::~AlmostFullBuilder() = default;

void AlmostFullBuilder::CreateFullBitmap() {
  Bitmap::Builder bldr(BitmapSize(bit_count_), factory_);
  auto span = bldr.GetMutableSpan();
  bitmap_ = span.begin();
  std::memset(bitmap_, 0xff, span.size() * sizeof(Word));
  int64_t last_bits = bit_count_ & (kWordBitCount - 1);
  if (last_bits != 0) {
    // Clear unused bits in the final word.
    span.back() = MaskTailBits(span.back(), last_bits);
  }
  bitmap_buffer_ = std::move(bldr).Build();
}

}  // namespace arolla::bitmap
