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
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "benchmark/benchmark.h"
#include "arolla/dense_array/bitmap.h"
#include "arolla/memory/buffer.h"
#include "arolla/memory/raw_buffer_factory.h"

namespace arolla::bitmap {
namespace {

void BM_CreateAlmostFullFullBitmap(::benchmark::State& state) {
  int64_t size = state.range(0);
  for (auto _ : state) {
    ::benchmark::DoNotOptimize(size);
    AlmostFullBuilder builder(size);
    Bitmap bitmap = std::move(builder).Build();
    ::benchmark::DoNotOptimize(bitmap);
  }
}

BENCHMARK(BM_CreateAlmostFullFullBitmap)->Range(0, 1000);

void BM_CreateAlmostFullEmptyBitmap(::benchmark::State& state) {
  int64_t size = state.range(0);
  for (auto _ : state) {
    ::benchmark::DoNotOptimize(size);
    AlmostFullBuilder builder(size);
    for (int64_t i = 0; i < size; ++i) {
      builder.AddMissed(i);
    }
    Bitmap bitmap = std::move(builder).Build();
    ::benchmark::DoNotOptimize(bitmap);
  }
}

BENCHMARK(BM_CreateAlmostFullEmptyBitmap)->Range(0, 1000);

void BM_CreateAlmostFullSparseBitmap(::benchmark::State& state) {
  int64_t size = state.range(0);
  int64_t step = size / 3 + 1;
  for (auto _ : state) {
    ::benchmark::DoNotOptimize(size);
    AlmostFullBuilder builder(size);
    for (int64_t i = 0; i < size; i += step) {
      builder.AddMissed(i);
    }
    Bitmap bitmap = std::move(builder).Build();
    ::benchmark::DoNotOptimize(bitmap);
  }
}

BENCHMARK(BM_CreateAlmostFullSparseBitmap)->Range(0, 1000);

Bitmap MakeBitmap(int64_t word_count, Word pattern) {
  return CreateBuffer<Word>(std::vector<Word>(word_count, pattern));
}

void RunIntersectBenchmark(::benchmark::State& state,
                           const std::vector<BitmapView>& views) {
  const int64_t bit_count = state.range(0);
  constexpr size_t kBatchSize = 100;
  const size_t arena_bytes =
      static_cast<size_t>(BitmapSize(bit_count)) * sizeof(Word) * kBatchSize +
      4096;
  UnsafeArenaBufferFactory factory(arena_bytes);
  while (state.KeepRunningBatch(kBatchSize)) {
    factory.Reset();
    for (size_t i = 0; i < kBatchSize; ++i) {
      IntersectedBitmap res = Intersect(views, bit_count, &factory);
      ::benchmark::DoNotOptimize(res);
    }
  }
  state.SetItemsProcessed(bit_count * state.iterations());
}

void BM_IntersectSingleShifted(::benchmark::State& state) {
  const int64_t words = BitmapSize(state.range(0) + 5);
  Bitmap a = MakeBitmap(words, 0x55555555u);
  RunIntersectBenchmark(state, {{a.begin(), 5}});
}

void BM_IntersectAligned2(::benchmark::State& state) {
  const int64_t words = BitmapSize(state.range(0));
  Bitmap a = MakeBitmap(words, 0x55555555u);
  Bitmap b = MakeBitmap(words, 0x77777777u);
  RunIntersectBenchmark(state, {{a.begin(), 0}, {b.begin(), 0}});
}

void BM_IntersectShifted2(::benchmark::State& state) {
  const int64_t words = BitmapSize(state.range(0) + 7);
  Bitmap a = MakeBitmap(words, 0x55555555u);
  Bitmap b = MakeBitmap(words, 0x77777777u);
  RunIntersectBenchmark(state, {{a.begin(), 5}, {b.begin(), 7}});
}

void BM_IntersectAligned3(::benchmark::State& state) {
  const int64_t words = BitmapSize(state.range(0));
  Bitmap a = MakeBitmap(words, 0x55555555u);
  Bitmap b = MakeBitmap(words, 0x77777777u);
  Bitmap c = MakeBitmap(words, 0x33333333u);
  RunIntersectBenchmark(state,
                        {{a.begin(), 0}, {b.begin(), 0}, {c.begin(), 0}});
}

void BM_IntersectAllMissing(::benchmark::State& state) {
  const int64_t words = BitmapSize(state.range(0));
  Bitmap a = MakeBitmap(words, 0x55555555u);
  Bitmap b = MakeBitmap(words, 0xaaaaaaaau);
  RunIntersectBenchmark(state, {{a.begin(), 0}, {b.begin(), 0}});
}

#define INTERSECT_SIZES Arg(32)->Arg(320)->Arg(3200)

BENCHMARK(BM_IntersectSingleShifted)->INTERSECT_SIZES;
BENCHMARK(BM_IntersectAligned2)->INTERSECT_SIZES;
BENCHMARK(BM_IntersectShifted2)->INTERSECT_SIZES;
BENCHMARK(BM_IntersectAligned3)->INTERSECT_SIZES;
BENCHMARK(BM_IntersectAllMissing)->INTERSECT_SIZES;

#undef INTERSECT_SIZES

}  // namespace
}  // namespace arolla::bitmap
