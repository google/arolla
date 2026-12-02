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
#ifndef AROLLA_UTIL_LRU_CACHE_H_
#define AROLLA_UTIL_LRU_CACHE_H_

#include <cstddef>
#include <functional>
#include <list>
#include <utility>

#include "absl/base/nullability.h"
#include "absl/container/flat_hash_set.h"
#include "absl/hash/hash.h"
#include "absl/log/check.h"

namespace arolla {

// A simple LRU Cache implementation.
//
// This class is not thread-safe. If you need to use it from multiple threads,
// you must synchronize access to it yourself.
//
template <typename Key, typename Value, typename KeyHash = absl::Hash<Key>,
          typename KeyEq = std::equal_to<>>
class LruCache {
 public:
  // Initializes the cache with the specified `capacity`.
  //
  // NOTE: `capacity=0` is unsupported.
  explicit LruCache(size_t capacity) : capacity_(capacity) {
    DCHECK_GT(capacity, 0);
    index_.reserve(32);
  }

  // Non-copyable, non-movable.
  LruCache(const LruCache&) = delete;
  LruCache& operator=(const LruCache&) = delete;

  // Returns a pointer to the value stored in cache under `key`; or nullptr if
  // the value is not present.
  //
  // The resulting pointer remains valid until the next 'Put' call.
  template <typename K>
  [[nodiscard]] const Value* absl_nullable LookupOrNull(K&& key) {
    if (auto it = index_.find(std::forward<K>(key)); it != index_.end()) {
      entries_.splice(entries_.begin(), entries_, it->entry);
      return &it->entry->value;
    }
    return nullptr;
  }

  // Puts a value to the cache under `key` and returns a pointer to it. It
  // replaces the old value with the new value if the entry is already present
  // in the cache. If the cache contains more than one item and the total weight
  // of all stored items exceeds capacity, then we remove values with the oldest
  // access time.
  template <typename K, typename V>
  const Value* absl_nonnull Put(K&& key, V&& value, size_t weight = 1) {
    entries_.emplace_front(std::forward<K>(key), std::forward<V>(value),
                           weight);
    used_capacity_ += weight;
    const auto& [it, ok] = index_.emplace(IndexEntry{entries_.begin()});
    if (!ok) {
      // Replace old value with the new value.
      used_capacity_ -= it->entry->weight;
      it->entry->value = std::move(entries_.front().value);
      it->entry->weight = weight;
      entries_.pop_front();
      entries_.splice(entries_.begin(), entries_, it->entry);
    }
    while (used_capacity_ > capacity_ && entries_.size() > 1) {
      index_.erase(entries_.back().key);
      used_capacity_ -= entries_.back().weight;
      entries_.pop_back();
    }
    DCHECK_EQ(entries_.size(), index_.size());
    return &entries_.front().value;
  }

  // Clears the cache.
  void Clear() {
    entries_.clear();
    index_.clear();
    used_capacity_ = 0;
  }

  // Returns the number of entries currently stored in the cache.
  size_t size() const { return entries_.size(); }

  // Returns the total weight of entries currently stored in the cache.
  size_t used_capacity() const { return used_capacity_; }

  // Returns the configured capacity of the cache.
  size_t capacity() const { return capacity_; }

 private:
  // The key-value-weight entry; stored within the `records_` linked-list.
  struct Entry {
    const Key key;
    Value value;
    size_t weight;

    template <class K, class V>
    Entry(K&& k, V&& v, size_t w)
        : key(std::forward<K>(k)), value(std::forward<V>(v)), weight(w) {}
  };

  // A table entry; stored within the `index_` hash-table and points to an
  // element of `records_`.
  struct IndexEntry {
    typename std::list<Entry>::iterator entry;
  };

  // A hash-function for the index records.
  struct IndexRecordHash {
    using is_transparent = void;

    size_t operator()(const IndexEntry& index_record) const {
      return KeyHash()(index_record.entry->key);
    }
    template <typename K>
    size_t operator()(K&& key) const {
      return KeyHash()(std::forward<K>(key));
    }
  };

  // An equality predicate the index records.
  struct IndexRecordEq {
    using is_transparent = void;

    bool operator()(const IndexEntry& lhs, const IndexEntry& rhs) const {
      return KeyEq()(lhs.entry->key, rhs.entry->key);
    }
    template <typename K>
    bool operator()(const IndexEntry& lhs, K&& rhs) const {
      return KeyEq()(lhs.entry->key, std::forward<K>(rhs));
    }
  };

  using Index = absl::flat_hash_set<IndexEntry, IndexRecordHash, IndexRecordEq>;

  size_t capacity_;
  size_t used_capacity_ = 0;

  // A linked-list that stores key-value entries in order from most recently
  // used (at the beginning) to least recently used (at the end).
  //
  // We use std::list because it has O(1) time complexity for moving elements to
  // the front and its iterators remain valid during insertion and deletion.
  std::list<Entry> entries_;
  Index index_;
};

}  // namespace arolla

#endif  // AROLLA_UTIL_LRU_CACHE_H_
