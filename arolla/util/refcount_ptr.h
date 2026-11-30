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
#ifndef AROLLA_UTIL_REFCOUNT_PTR_H_
#define AROLLA_UTIL_REFCOUNT_PTR_H_

#include <cstddef>
#include <iosfwd>
#include <memory>
#include <type_traits>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/nullability.h"
#include "arolla/util/fast_dynamic_downcast_final.h"
#include "arolla/util/refcount.h"

namespace arolla {

template <typename T>
class RefcountPtr;

template <typename T, typename U>
RefcountPtr<T> dynamic_pointer_cast(RefcountPtr<U>&& ptr) noexcept;

// The base class for the refcounted object.
class RefcountedBase {
  mutable Refcount refcount_;

  template <typename T>
  friend class RefcountPtr;

  template <typename T>
  friend RefcountPtr<T> UnsafeTryMakeRefcountPtr(T* ptr) noexcept;

  template <typename T>
  friend bool UnsafeIsUnique(const RefcountPtr<T>& ptr) noexcept;

  template <typename T>
  friend bool UnsafeResetIfNotUnique(RefcountPtr<T>& ptr) noexcept;
};

// A smart-pointer designed for objects that inherit from RefcountedBase.
//
template <typename T>
class ABSL_NULLABILITY_COMPATIBLE ABSL_ATTRIBUTE_TRIVIAL_ABI RefcountPtr {
 public:
  using element_type = T;

  // Returns a `RefcountPtr<T>` to a new instance of subclass `S`, constructed
  // with the given arguments.
  template <typename S = T, typename... Args>
  static constexpr std::enable_if_t<
      std::is_base_of_v<T, S> && std::is_convertible_v<S*, T*>, RefcountPtr<T>>
  Make(Args&&... args) noexcept {
    return RefcountPtr(
        std::make_unique<S>(std::forward<Args>(args)...).release());
  }

  // Constructs a refcount-ptr from the given unique pointer *without*
  // incrementing the refcounter.
  //
  // Note: It's expected that the given unique pointer has exclusive ownership
  // of the object.
  [[nodiscard]] static constexpr RefcountPtr<T> Own(
      std::unique_ptr<T>&& ptr) noexcept {
    return RefcountPtr(ptr.release());
  }

  // Constructs a refcount-ptr from the given raw pointer and increments
  // the refcounter. This provides a functionality that is similar to
  // `shared_from_this()` for `std::shared_ptr`.
  [[nodiscard]] static RefcountPtr<T> NewRef(T* ptr) noexcept {
    if (ptr != nullptr) {
      ptr->refcount_.increment();
    }
    return RefcountPtr(ptr);
  }

  constexpr RefcountPtr() noexcept = default;

  constexpr /*implicit*/ RefcountPtr(  // NOLINT(google-explicit-constructor)
      std::nullptr_t) noexcept {}

  RefcountPtr(const RefcountPtr& rhs) noexcept : ptr_(rhs.ptr_) {
    if (ptr_ != nullptr) {
      ptr_->refcount_.increment();
    }
  }

  RefcountPtr(RefcountPtr&& rhs) noexcept : ptr_(rhs.ptr_) {
    rhs.ptr_ = nullptr;
  }

  // Converts from a compatible `RefcountPtr<S>` (e.g. a subclass or non-const
  // `T`) to allow upcasting `RefcountPtr<Derived>` to `RefcountPtr<const
  // Base>`.
  template <typename S>
    requires(std::is_convertible_v<S*, T*>)
  /*implicit*/ RefcountPtr(const RefcountPtr<S>& rhs) noexcept  // NOLINT
      : ptr_(rhs.ptr_) {
    if (ptr_ != nullptr) {
      ptr_->refcount_.increment();
    }
  }

  // Moves from a compatible `RefcountPtr<S>` without incrementing the refcount.
  template <typename S>
    requires(std::is_convertible_v<S*, T*>)
  /*implicit*/ RefcountPtr(RefcountPtr<S>&& rhs) noexcept  // NOLINT
      : ptr_(rhs.ptr_) {
    rhs.ptr_ = nullptr;
  }

  ~RefcountPtr() noexcept { reset(); }

  RefcountPtr& operator=(const RefcountPtr& rhs) noexcept {
    if (ptr_ != rhs.ptr_) {
      // NOTE: Hold the ownership of the old entity during the assignment
      // because it may indirectly own `rhs`.
      const auto tmp = std::move(*this);
      ptr_ = rhs.ptr_;
      if (ptr_ != nullptr) {
        ptr_->refcount_.increment();
      }
    }
    return *this;
  }

  RefcountPtr& operator=(RefcountPtr&& rhs) noexcept {
    T* const tmp = ptr_;  // We avoid using std::swap because we need this
    ptr_ = rhs.ptr_;      // method to be noexcept, and we do not control
    rhs.ptr_ = tmp;       // the std::swap implementation.
    return *this;
  }

  // Copy-assigns from a compatible `RefcountPtr<S>`.
  template <typename S>
    requires(std::is_convertible_v<S*, T*>)
  RefcountPtr& operator=(const RefcountPtr<S>& rhs) noexcept {
    if (ptr_ != rhs.ptr_) {
      // NOTE: Hold the ownership of the old entity during the assignment
      // because it may indirectly own `rhs`.
      const auto tmp = std::move(*this);
      ptr_ = rhs.ptr_;
      if (ptr_ != nullptr) {
        ptr_->refcount_.increment();
      }
    }
    return *this;
  }

  // Move-assigns from a compatible `RefcountPtr<S>` without incrementing the
  // refcount.
  template <typename S>
    requires(std::is_convertible_v<S*, T*>)
  RefcountPtr& operator=(RefcountPtr<S>&& rhs) noexcept {
    const auto tmp = std::move(*this);
    ptr_ = rhs.ptr_;
    rhs.ptr_ = nullptr;
    return *this;
  }

  ABSL_ATTRIBUTE_REINITIALIZES void reset() noexcept {
    T* const tmp = ptr_;
    ptr_ = nullptr;
    // TODO: Investigate the performance implications of using
    // `skewed_decrement()` here.
    if (tmp != nullptr && !tmp->refcount_.decrement()) {
      delete tmp;
    }
  }

  constexpr bool operator==(std::nullptr_t) const noexcept {
    return ptr_ == nullptr;
  }
  constexpr bool operator==(const RefcountPtr& rhs) const noexcept {
    return ptr_ == rhs.ptr_;
  }

  constexpr T* get() const noexcept { return ptr_; }

  T& operator*() const noexcept { return *ptr_; }

  T* operator->() const noexcept { return ptr_; }

  friend void swap(RefcountPtr& lhs, RefcountPtr& rhs) noexcept {
    T* const tmp = lhs.ptr_;  // We avoid using std::swap because we need this
    lhs.ptr_ = rhs.ptr_;      // method to be noexcept, and we do not control
    rhs.ptr_ = tmp;           // the std::swap implementation.
  }

  using absl_nullability_compatible = void;

 private:
  template <typename S>
  friend class RefcountPtr;

  template <typename U, typename V>
  friend RefcountPtr<U> dynamic_pointer_cast(RefcountPtr<V>&& ptr) noexcept;

  template <typename U>
  friend bool UnsafeResetIfNotUnique(RefcountPtr<U>& ptr) noexcept;

  // Initializes the current instance without increasing the reference count.
  explicit constexpr RefcountPtr(T* ptr) noexcept : ptr_(ptr) {}

  T* ptr_ = nullptr;
};

namespace refcount_ptr_internal {

template <typename T, typename U>
ABSL_ATTRIBUTE_ALWAYS_INLINE T* DynamicCast(U* ptr) noexcept {
  if constexpr (requires { fast_dynamic_downcast_final<T*>(ptr); }) {
    return fast_dynamic_downcast_final<T*>(ptr);
  } else {
    return dynamic_cast<T*>(ptr);
  }
}

}  // namespace refcount_ptr_internal

// Casts `ptr` dynamically to `RefcountPtr<T>`, returning `nullptr` if the cast
// fails (analogous to `std::dynamic_pointer_cast`). Automatically uses
// `fast_dynamic_downcast_final` when `T` is a `final` non-virtual subclass.
template <typename T, typename U>
[[nodiscard]] RefcountPtr<T> dynamic_pointer_cast(
    const RefcountPtr<U>& ptr) noexcept {
  return RefcountPtr<T>::NewRef(
      refcount_ptr_internal::DynamicCast<T>(ptr.get()));
}

template <typename T, typename U>
[[nodiscard]] RefcountPtr<T> dynamic_pointer_cast(
    RefcountPtr<U>&& ptr) noexcept {
  if (auto* casted = refcount_ptr_internal::DynamicCast<T>(ptr.get())) {
    ptr.ptr_ = nullptr;
    return RefcountPtr<T>(casted);
  }
  return nullptr;
}

// Returns a RefcountPtr to an existing object if its reference count has not
// dropped to zero; otherwise, returns nullptr.
//
// This is intended as a building block for implementing "weak" references.
//
// IMPORTANT: This function is marked "unsafe" because it is designed for edge
// cases where the object may have initiated destruction (refcount hit zero),
// but the caller can guarantee that the object's memory remains valid for
// the duration of this call.
template <typename T>
[[nodiscard]] RefcountPtr<T> UnsafeTryMakeRefcountPtr(T* ptr) noexcept {
  if (ptr != nullptr && ptr->refcount_.try_increment()) {
    return RefcountPtr<T>::Own(std::unique_ptr<T>(ptr));
  }
  return nullptr;
}

// Returns true if `ptr` is non-null and its reference count is currently 1.
//
// IMPORTANT: Marked "unsafe" because in concurrent code a `false` result can
// become stale if other threads drop their references concurrently, and
// a `true` result can still race with `UnsafeTryMakeRefcountPtr`. Intended for
// advisory performance heuristics rather than synchronisation invariants.
template <typename T>
[[nodiscard]] bool UnsafeIsUnique(const RefcountPtr<T>& ptr) noexcept {
  return ptr != nullptr && ptr.get()->refcount_.is_unique();
}

// Resets `ptr` to nullptr if doing so does not lead to destroying the pointee
// (i.e. other references exist, or `ptr` is already nullptr). Returns true if
// `ptr` was reset; otherwise leaves `ptr` unchanged and returns false.
//
// IMPORTANT: This function is marked "unsafe" because it is a low-level
// primitive not intended for general use.
template <typename T>
[[nodiscard]] bool UnsafeResetIfNotUnique(RefcountPtr<T>& ptr) noexcept {
  if (ptr.ptr_ == nullptr) {
    return true;
  }
  if (ptr.ptr_->refcount_.decrement_if_not_unique()) {
    ptr.ptr_ = nullptr;
    return true;
  }
  return false;
}

// Integration with [D]CHECK_{EQ,NE}.
template <typename T>
std::ostream& operator<<(std::ostream& ostream, const RefcountPtr<T>& ptr) {
  return ostream << static_cast<T*>(ptr.get());
}

// Integration with ::testing::Pointer.
template <typename T>
T* GetRawPointer(const RefcountPtr<T>& ptr) {
  return ptr.get();
}

}  // namespace arolla

#endif  // AROLLA_UTIL_REFCOUNT_PTR_H_
