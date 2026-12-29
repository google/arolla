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
#include "arolla/decision_forest/pointwise_evaluation/bitmask_eval.h"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <utility>
#include <vector>

#include "absl/base/optimization.h"
#include "absl/container/fixed_array.h"
#include "absl/log/check.h"
#include "absl/types/span.h"
#include "arolla/memory/frame.h"
#include "arolla/memory/optional_value.h"
#include "arolla/util/bits.h"

namespace arolla {

namespace {

template <typename Iter, typename TreeMask>
void ApplyMaskForRange(Iter from, Iter to,
                       absl::FixedArray<TreeMask>& tree_masks) {
  // It is performance critical place.
  // Loop with iterators is 30% faster than iterating by index.
  //
  // Manually hoisting the base of the tree_masks array avoids redundant
  // memory loads in this loop, improving performance by ~33%.
  TreeMask* base = tree_masks.data();
  for (Iter it = from; it != to; ++it) {
    auto [it_mask, it_tree_id] = it->GetFieldsWithMinimalLoadInstructions();
    base[it_tree_id] |= it_mask;
  }
}

constexpr size_t kBatchTile = 16;
constexpr size_t kMinBatchTile = 4;

template <typename TreeMask>
struct alignas(64) TileMasks {
  TreeMask v[kBatchTile];
  TreeMask& operator[](size_t i) { return v[i]; }
  const TreeMask* data() const { return v; }
};

// A present non-NaN feature value paired with its row index inside a tile.
struct TileRowValue {
  float value;
  uint8_t row;
};

// Collects present non-NaN feature values for the tile, marks active lanes in
// lane_mask, and insertion-sorts valid entries in split comparison order.
// Returns the number of valid rows.
template <typename Compare, typename TreeMask>
size_t CollectSortedTileValues(FrameLayout::Slot<OptionalValue<float>> slot,
                               absl::Span<const FramePtr> tile, Compare cmp,
                               TileRowValue (&items)[kBatchTile],
                               TileMasks<TreeMask>& lane_mask) {
  size_t valid_count = 0;
  const size_t num_rows = std::min(tile.size(), kBatchTile);
  for (size_t row = 0; row < num_rows; ++row) {
    const OptionalValue<float> opt = tile[row].Get(slot);
    if (!opt.present || std::isnan(opt.value)) continue;
    lane_mask[row] = ~TreeMask{0};
    size_t pos = valid_count++;
    while (pos > 0 && cmp(opt.value, items[pos - 1].value)) {
      items[pos] = items[pos - 1];
      --pos;
    }
    items[pos] = {opt.value, static_cast<uint8_t>(row)};
  }
  return valid_count;
}

// Applies split masks in [from, to) to a single active tile row.
template <typename Iter, typename TreeMask>
void ApplyMaskForRangeSingleLane(
    Iter metas, size_t from, size_t to,
    absl::FixedArray<TileMasks<TreeMask>>& tree_masks, size_t row) {
  TileMasks<TreeMask>* base = tree_masks.data();
  for (size_t i = from; i < to; ++i) {
    auto [mask, tree_id] = metas[i].GetFieldsWithMinimalLoadInstructions();
    base[tree_id][row] |= mask;
  }
}

template <typename TreeMask>
struct SimdVec;

template <>
struct SimdVec<uint32_t> {
  using Type = uint32_t __attribute__((vector_size(32)));
};

template <>
struct SimdVec<uint64_t> {
  using Type = uint64_t __attribute__((vector_size(32)));
};

// Applies split masks in [from, to) across all tile lanes enabled in lane_mask.
template <size_t kActiveLanes = kBatchTile, typename Iter, typename TreeMask>
void ApplyMaskForRangeAllLanes(
    Iter metas, size_t from, size_t to,
    absl::FixedArray<TileMasks<TreeMask>>& tree_masks,
    const TileMasks<TreeMask>& lane_mask) {
  if (from == to) return;
  using Vec = typename SimdVec<TreeMask>::Type;
  constexpr size_t kLanes = sizeof(Vec) / sizeof(TreeMask);
  constexpr size_t kVecs = kActiveLanes / kLanes;
  TileMasks<TreeMask>* base = tree_masks.data();
  Vec lm[kVecs];
  std::memcpy(lm, lane_mask.v, sizeof(lm));
  for (size_t i = from; i < to; ++i) {
    const TreeMask mask = metas[i].mask;
    Vec m;
    for (size_t j = 0; j < kLanes; ++j) m[j] = mask;
    TreeMask* dst = base[metas[i].tree_id].v;
    for (size_t v = 0; v < kVecs; ++v) {
      Vec cur;
      std::memcpy(&cur, dst + v * kLanes, sizeof(Vec));
      cur |= m & lm[v];
      std::memcpy(dst + v * kLanes, &cur, sizeof(Vec));
    }
  }
}

// Sorts present non-NaN tile values in split order and advances one upper_bound
// cursor across distinct groups so the inner loop needs no threshold loads or
// float comparisons.
template <typename Compare, typename TreeMask, typename Splits>
void ProcessSplitsBatch(const Splits& splits, absl::Span<const FramePtr> tile,
                        absl::FixedArray<TileMasks<TreeMask>>& tree_masks,
                        Compare cmp) {
  TileRowValue items[kBatchTile];
  TileMasks<TreeMask> lane_mask = {};
  const size_t valid_count =
      CollectSortedTileValues(splits.slot, tile, cmp, items, lane_mask);
  const auto metas = splits.metas.begin();
  const size_t num_splits = splits.thresholds.size();
  for (size_t k = 0, prev = 0; k < valid_count && prev < num_splits;) {
    const size_t group_start = k;
    const float value = items[k].value;
    ++k;
    while (k < valid_count && items[k].value == value) ++k;
    const size_t end = std::upper_bound(splits.thresholds.begin() + prev,
                                        splits.thresholds.end(), value, cmp) -
                       splits.thresholds.begin();
    if (valid_count - group_start == 1) {
      ApplyMaskForRangeSingleLane(metas, prev, end, tree_masks,
                                  items[group_start].row);
    } else if (tile.size() <= 8) {
      ApplyMaskForRangeAllLanes<8>(metas, prev, end, tree_masks, lane_mask);
    } else {
      ApplyMaskForRangeAllLanes(metas, prev, end, tree_masks, lane_mask);
    }
    prev = end;
    for (size_t i = group_start; i < k; ++i) lane_mask[items[i].row] = 0;
  }
}

// Sums tree adjustments for a range across a tile in exact odd-first 2-way
// double order matching IncrementalEval.
template <typename TreeMask, typename TreeMeta, typename LeafFn>
void AccumulateTreeRangeBatch(
    std::pair<int, int> range, const std::vector<TreeMeta>& trees_metadata,
    const std::vector<float>& adjustments,
    const absl::FixedArray<TileMasks<TreeMask>>& tree_masks, LeafFn leaf_fn,
    size_t num_rows, double (&out)[kBatchTile]) {
  if (range.first == range.second) return;
  const auto trees_meta = trees_metadata.begin();
  const auto adj_begin = adjustments.begin();
  const TileMasks<TreeMask>* base = tree_masks.data();
  double acc0[kBatchTile] = {};
  double acc1[kBatchTile] = {};
  const size_t active = num_rows <= 8 ? 8 : kBatchTile;
  auto step = [&](int tree_id, double (&acc)[kBatchTile]) {
    const auto adj = adj_begin + trees_meta[tree_id].adjustments_offset;
    const TreeMask* masks = base[tree_id].data();
    for (size_t r = 0; r < active; ++r) {
      acc[r] += adj[leaf_fn(masks[r])];
    }
  };
  int tree_id = range.first;
  if ((range.second - tree_id) % 2 == 1) step(tree_id++, acc1);
  while (tree_id != range.second) {
    step(tree_id++, acc0);
    step(tree_id++, acc1);
  }
  for (size_t r = 0; r < active; ++r) out[r] += acc0[r] + acc1[r];
}

}  // namespace

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::ProcessLeftSplits(
    const LeftOrRightSplits& splits, const ConstFramePtr ctx,
    absl::FixedArray<TreeMask>& tree_masks) const {
  OptionalValue<float> v = ctx.Get(splits.slot);
  if (!v.present || std::isnan(v.value)) return;
  auto new_end =
      std::upper_bound(splits.thresholds.begin(), splits.thresholds.end(),
                       v.value, std::greater<float>());
  ApplyMaskForRange(
      splits.metas.begin(),
      splits.metas.begin() + (new_end - splits.thresholds.begin()), tree_masks);
}

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::ProcessRightSplits(
    const LeftOrRightSplits& splits, const ConstFramePtr ctx,
    absl::FixedArray<TreeMask>& tree_masks) const {
  OptionalValue<float> v = ctx.Get(splits.slot);
  if (!v.present || std::isnan(v.value)) return;
  auto new_end =
      std::upper_bound(splits.thresholds.begin(), splits.thresholds.end(),
                       v.value, std::less<float>());
  ApplyMaskForRange(
      splits.metas.begin(),
      splits.metas.begin() + (new_end - splits.thresholds.begin()), tree_masks);
}

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::ProcessEqSplits(
    const EqSplits& eq_splits, const ConstFramePtr ctx,
    absl::FixedArray<TreeMask>& tree_masks) const {
  OptionalValue<float> v = ctx.Get(eq_splits.slot);
  if (!v.present || std::isnan(v.value)) return;
  auto range_it = eq_splits.value2range.find(v.value);
  if (range_it != eq_splits.value2range.end()) {
    auto beg_end = range_it->second;
    ApplyMaskForRange(eq_splits.metas.begin() + beg_end.first,
                      eq_splits.metas.begin() + beg_end.second, tree_masks);
  }
}

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::ProcessRangeSplits(
    const RangeSplits& splits, const ConstFramePtr ctx,
    absl::FixedArray<TreeMask>& tree_masks) const {
  OptionalValue<float> v = ctx.Get(splits.slot);
  if (!v.present || std::isnan(v.value)) return;
  for (const auto& range_split : splits.range_splits) {
    if (range_split.left > v.value) break;
    if (ABSL_PREDICT_TRUE(v.value <= range_split.right)) {
      tree_masks[range_split.meta.tree_id] |= range_split.meta.mask;
    }
  }
}

template <typename TreeMask>
template <typename T>
void BitmaskEvalImpl<TreeMask>::ProcessSetOfValuesSplits(
    const std::vector<SetOfValuesSplits<T>>& splits, const ConstFramePtr ctx,
    absl::FixedArray<TreeMask>& tree_masks) const {
  for (const auto& splits_grouped_by_input : splits) {
    OptionalValue<T> v = ctx.Get(splits_grouped_by_input.slot);
    if (v.present) {
      auto it = splits_grouped_by_input.metas.find(v.value);
      if (it == splits_grouped_by_input.metas.end()) continue;
      for (const SplitMeta& split : it->second) {
        tree_masks[split.tree_id] |= split.mask;
      }
    } else {
      for (const SplitMeta& split :
           splits_grouped_by_input.metas_with_default_true) {
        tree_masks[split.tree_id] |= split.mask;
      }
    }
  }
}

template <typename TreeMask>
absl::FixedArray<TreeMask> BitmaskEvalImpl<TreeMask>::FindTreeMasks(
    const ConstFramePtr ctx) const {
  absl::FixedArray<TreeMask> tree_masks(trees_metadata_.size(), 0);
  for (const auto& left_splits : splits_.left_splits_grouped_by_input) {
    ProcessLeftSplits(left_splits, ctx, tree_masks);
  }
  for (const auto& right_splits : splits_.right_splits_grouped_by_input) {
    ProcessRightSplits(right_splits, ctx, tree_masks);
  }
  for (const auto& eq_splits : splits_.eq_splits_grouped_by_input) {
    ProcessEqSplits(eq_splits, ctx, tree_masks);
  }
  for (const auto& range_splits : splits_.range_splits_grouped_by_input) {
    ProcessRangeSplits(range_splits, ctx, tree_masks);
  }
  ProcessSetOfValuesSplits<int64_t>(
      splits_.set_of_values_int64_grouped_by_input, ctx, tree_masks);
  return tree_masks;
}

template <typename TreeMask>
template <typename ProcessFn>
void BitmaskEvalImpl<TreeMask>::InternalEval(const ConstFramePtr input_ctx,
                                             FramePtr output_ctx,
                                             ProcessFn process_fn) const {
  absl::FixedArray<TreeMask> tree_masks = FindTreeMasks(input_ctx);
  for (const auto& group : groups_) {
    *output_ctx.GetMutable(group.output_slot) +=
        process_fn(tree_masks, group.regular_tree_range,
                   [](TreeMask mask) {
                     DCHECK_NE(~mask, 0);
                     return FindLSBSetNonZero(~mask);
                   }) +
        process_fn(tree_masks, group.oblivious_tree_range,
                   [](TreeMask mask) { return mask; });
  }
}

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::IncrementalEval(const ConstFramePtr input_ctx,
                                                FramePtr output_ctx) const {
  auto process_fn = [&](const absl::FixedArray<TreeMask>& tree_masks,
                        std::pair<int, int> range, auto leaf_id_fn) {
    const auto LoopIter = [&](size_t tree_id, double& accumulator) {
      const auto& tree = trees_metadata_[tree_id];
      auto leaf_id = leaf_id_fn(tree_masks[tree_id]);
      accumulator += adjustments_[tree.adjustments_offset + leaf_id];
    };

    // Accumulate the results into two separate counters. This avoids
    // register data dependencies between the two calculations in the
    // unrolled loop and allows for instruction-level parallelism.
    //
    // NOTE: Even though we are summing floats and the eventual result is a
    // float, accumulating into doubles avoids accumulation of floating point
    // errors.
    double res[2] = {0, 0};
    size_t tree_id = range.first;
    // If we are iterating over an odd number of trees, do the first
    // iteration here, so that we can do the rest unrolled-by-two.
    if ((range.second - range.first) % 2 == 1) {
      LoopIter(tree_id++, res[1]);
    }
    // Manually unroll by two, summing into separate accumulators.
    while (tree_id != range.second) {
      LoopIter(tree_id++, res[0]);
      LoopIter(tree_id++, res[1]);
    }
    return res[0] + res[1];
  };
  InternalEval(input_ctx, output_ctx, process_fn);
}

template <typename TreeMask>
void BitmaskEvalImpl<TreeMask>::IncrementalEvalBatch(
    absl::Span<const FramePtr> ctxs) const {
  const bool pure_interval =
      splits_.eq_splits_grouped_by_input.empty() &&
      splits_.range_splits_grouped_by_input.empty() &&
      splits_.set_of_values_int64_grouped_by_input.empty();
  if (!pure_interval || ctxs.size() < kMinBatchTile) {
    for (FramePtr ctx : ctxs) IncrementalEval(ctx, ctx);
    return;
  }
  absl::FixedArray<TileMasks<TreeMask>> tree_masks(trees_metadata_.size());
  size_t offset = 0;
  for (; offset + kMinBatchTile <= ctxs.size(); offset += kBatchTile) {
    const absl::Span<const FramePtr> tile =
        ctxs.subspan(offset, std::min(kBatchTile, ctxs.size() - offset));
    tree_masks.fill({});
    for (const LeftOrRightSplits& s : splits_.left_splits_grouped_by_input) {
      ProcessSplitsBatch(s, tile, tree_masks, std::greater<float>{});
    }
    for (const LeftOrRightSplits& s : splits_.right_splits_grouped_by_input) {
      ProcessSplitsBatch(s, tile, tree_masks, std::less<float>{});
    }
    for (const GroupMetadata& group : groups_) {
      double sum[kBatchTile] = {};
      AccumulateTreeRangeBatch(
          group.regular_tree_range, trees_metadata_, adjustments_, tree_masks,
          [](TreeMask mask) {
            DCHECK_NE(~mask, 0);
            return FindLSBSetNonZero(~mask);
          },
          tile.size(), sum);
      AccumulateTreeRangeBatch(
          group.oblivious_tree_range, trees_metadata_, adjustments_, tree_masks,
          [](TreeMask mask) { return mask; }, tile.size(), sum);
      for (size_t r = 0; r < tile.size(); ++r) {
        *tile[r].GetMutable(group.output_slot) += sum[r];
      }
    }
  }
  for (; offset < ctxs.size(); ++offset) {
    IncrementalEval(ctxs[offset], ctxs[offset]);
  }
}

template class BitmaskEvalImpl<uint32_t>;
template class BitmaskEvalImpl<uint64_t>;

}  // namespace arolla
