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
#ifndef AROLLA_QTYPE_TYPED_VALUE_H_
#define AROLLA_QTYPE_TYPED_VALUE_H_

#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>  // IWYU pragma: keep
#include <string>
#include <type_traits>
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/call_once.h"
#include "absl/base/nullability.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/types/span.h"
#include "arolla/memory/frame.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_slot.h"
#include "arolla/util/fingerprint.h"
#include "arolla/util/refcount.h"
#include "arolla/util/repr.h"

namespace arolla {

// Container for a single immutable value of a given QType. Allows values
// to be read from and written to TypedSlots generically.
class ABSL_ATTRIBUTE_TRIVIAL_ABI TypedValue {
 public:
  // Creates a TypedValue containing `value`. Requires that `value`'s
  // QType can be inferred from `T`.
  template <typename... NoArgGuard, typename T>
  [[nodiscard]] static TypedValue FromValue(T&& value);

  // Creates a TypedValue containing `value`. Requires that `value`'s
  // QType can be inferred from `T`.
  template <typename... NoArgGuard, typename T>
  [[nodiscard]] static TypedValue FromValue(const T& value);

  // Creates a TypedValue containing `value`. Returns an error if `value`
  // does not match `qtype`.
  template <typename... NoArgGuard, typename T>
  static absl::StatusOr<TypedValue> FromValueWithQType(  // clang-format hint
      T&& value, QTypePtr absl_nonnull qtype);

  // Creates a TypedValue containing `value`. Returns an error if `value`
  // does not match `qtype`.
  template <typename... NoArgGuard, typename T>
  static absl::StatusOr<TypedValue> FromValueWithQType(  // clang-format hint
      const T& value, QTypePtr absl_nonnull qtype);

  // Returns default constructed value of the given type.
  // NOTE: The function is marked "unsafe" because the default-constructed
  // object can violate some implicitly assumed properties of the QType. For
  // example, our code generally assumes that the pointer types like OperatorPtr
  // or QTypePtr are not null, but the function fills them with nullptr.
  [[nodiscard]] static TypedValue UnsafeFromTypeDefaultConstructed(
      QTypePtr absl_nonnull type);

  // Creates a TypedValue from a value in the provided `slot` within `frame`.
  [[nodiscard]] static TypedValue FromSlot(TypedSlot slot, ConstFramePtr frame);

  // Constructs a TypedValue from the fields' values. Most users can use
  // MakeTuple(), defined in tuple_qtype.h, as a more convenient mechanism for
  // creating compound TypedValues instead of these methods.
  static absl::StatusOr<TypedValue> FromFields(
      QTypePtr absl_nonnull compound_qtype, absl::Span<const TypedRef> fields);
  static absl::StatusOr<TypedValue> FromFields(
      QTypePtr absl_nonnull compound_qtype,
      absl::Span<const TypedValue> fields);

  // Creates a TypedValue from the given `value_ref`.
  explicit TypedValue(TypedRef value_ref);
  ~TypedValue() noexcept;

  // Movable.
  TypedValue(TypedValue&& rhs) noexcept;
  TypedValue& operator=(TypedValue&& rhs) noexcept;

  // Copyable.
  TypedValue(const TypedValue& rhs) noexcept;
  TypedValue& operator=(const TypedValue& rhs) noexcept;

  // Returns the type of the stored value.
  QTypePtr absl_nonnull GetType() const;

  // Returns a pointer to the value stored inside of the instance.
  const void* absl_nonnull GetRawPointer() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns a typed reference to the value stored within this object.
  TypedRef AsRef() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns fingerprint of the stored value.
  const Fingerprint& GetFingerprint() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns the number of fields in the type.
  int64_t GetFieldCount() const;

  // Returns references to the values from the corresponding to the
  // QType::SubSlot(i)
  TypedRef GetField(int64_t index) const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Copy of this value into the provided `slot` within `frame`.
  absl::Status CopyToSlot(TypedSlot slot, FramePtr frame) const;

  // Returns value as given type. Returns an error if type does not match
  // the given type `T` exactly.
  template <typename T>
  absl::StatusOr<const T&> As() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Casts the pointer to the given type T. It's safe to use this method only if
  // you have just checked that value's qtype is GetQType<T>().
  template <typename T>
  const T& UnsafeAs() const ABSL_ATTRIBUTE_LIFETIME_BOUND;

  // Returns the "official" string representation of the value.
  std::string Repr() const;

  // Returns the "official" string representation of the value.
  ReprToken GenReprToken() const;

  // Returns a qvalue-specialisation-key, that helps to choose a specialised
  // wrapper for the value.
  absl::string_view PyQValueSpecializationKey() const
      ABSL_ATTRIBUTE_LIFETIME_BOUND;

 private:
  struct Impl {
    Refcount refcount;
    absl::once_flag fingerprint_once;
    QTypePtr qtype;
    void* data;
    Fingerprint fingerprint;
  };

  explicit TypedValue(Impl* absl_nullable impl) noexcept : impl_(impl) {}

  // Returns a instance with uninitialized data.
  static Impl* absl_nonnull AllocRawImpl(QTypePtr absl_nonnull qtype);

  // Returns a instance with initialized data.
  static Impl* absl_nonnull AllocImpl(QTypePtr absl_nonnull qtype,
                                      const void* absl_nonnull value);

  // Releases the reference to the data.
  static void FreeImpl(Impl* absl_nonnull impl);

  friend bool UnsafeIsUnique(const TypedValue& value) noexcept;
  friend bool UnsafeResetIfNotUnique(TypedValue& value) noexcept;

  Impl* absl_nullable impl_;

  friend class CompoundValueBuilder;
};

// Incremental builder for compound TypedValues, mirroring
// TypedValue::FromFields. Writes fields sequentially into allocated storage so
// callers do not need all field values live at once.
class CompoundValueBuilder {
 public:
  explicit CompoundValueBuilder(QTypePtr absl_nonnull compound_qtype);

  // Writes the next field in order. Returns an error if the builder has already
  // been built or moved from, too many fields are added, or the field QType
  // does not match the expected slot QType.
  absl::Status AddField(TypedRef field);
  absl::Status AddField(const TypedValue& field);
  template <typename T>
  absl::Status AddField(T&& field);

  // Finalizes and returns the built compound TypedValue. Returns an error if
  // the builder has already been built or moved from, or if any fields are
  // missing.
  absl::StatusOr<TypedValue> Build() &&;

 private:
  struct ImplDeleter {
    void operator()(TypedValue::Impl* absl_nonnull impl) const noexcept;
  };

  // Infers and returns the appropriate error status for a failed AddField call
  // based on the current builder state and the given field QType.
  ABSL_ATTRIBUTE_COLD absl::Status AddFieldError(
      QTypePtr absl_nonnull field_qtype) const;

  std::unique_ptr<TypedValue::Impl, ImplDeleter> impl_;
  size_t next_field_ = 0;
};

//
// Implementations.
//

template <typename... NoArgGuard, typename T>
TypedValue TypedValue::FromValue(T&& value) {
  static_assert(
      sizeof...(NoArgGuard) == 0,
      "TypedValue::FromValue does not take explicit template arguments. "
      "To force a specific type, cast the argument directly: "
      "FromValue(T{...}).");
  using V = std::decay_t<T>;
  static const QTypePtr qtype = GetQType<V>();
  if constexpr (std::is_copy_constructible_v<V> ||
                std::is_move_constructible_v<V>) {
    // We assume that the copy/move constructor leads to the same state as
    // qtype->UnsafeCopy().
    auto* raw_impl = AllocRawImpl(qtype);
    new (raw_impl->data) V(std::forward<T>(value));
    return TypedValue(raw_impl);
  } else {
    return TypedValue(AllocImpl(qtype, &value));
  }
}

template <typename... NoArgGuard, typename T>
TypedValue TypedValue::FromValue(const T& value) {
  static_assert(
      sizeof...(NoArgGuard) == 0,
      "TypedValue::FromValue does not take explicit template arguments. "
      "To force a specific type, cast the argument directly: "
      "FromValue(T{...}).");
  static const QTypePtr qtype = GetQType<T>();
  if constexpr (std::is_copy_constructible_v<T>) {
    // We assume that the copy constructor leads to the same state as
    // qtype->UnsafeCopy().
    auto* raw_impl = AllocRawImpl(qtype);
    new (raw_impl->data) T(value);
    return TypedValue(raw_impl);
  } else {
    return TypedValue(AllocImpl(qtype, &value));
  }
}

template <typename... NoArgGuard, typename T>
absl::StatusOr<TypedValue> TypedValue::FromValueWithQType(T&& value,
                                                          QTypePtr qtype) {
  static_assert(
      sizeof...(NoArgGuard) == 0,
      "TypedValue::FromValueWithQType does not take explicit template "
      "arguments. To force a specific type, cast the argument directly: "
      "FromValueWithQType(T{...}, qtype).");
  using V = std::decay_t<T>;
  if (auto status = VerifyQTypeTypeInfo(qtype, typeid(V)); !status.ok()) {
    return status;
  }
  if constexpr (std::is_copy_constructible_v<V> ||
                std::is_move_constructible_v<V>) {
    // We assume that the copy/move constructor leads to the same state as
    // qtype->UnsafeCopy().
    auto* raw_impl = AllocRawImpl(qtype);
    new (raw_impl->data) V(std::forward<T>(value));
    return TypedValue(raw_impl);
  } else {
    return TypedValue(AllocImpl(qtype, &value));
  }
}

template <typename... NoArgGuard, typename T>
absl::StatusOr<TypedValue> TypedValue::FromValueWithQType(const T& value,
                                                          QTypePtr qtype) {
  static_assert(
      sizeof...(NoArgGuard) == 0,
      "TypedValue::FromValueWithQType does not take explicit template "
      "arguments. To force a specific type, cast the argument directly: "
      "FromValueWithQType(T{...}, qtype).");
  if (auto status = VerifyQTypeTypeInfo(qtype, typeid(T)); !status.ok()) {
    return status;
  }
  if constexpr (std::is_copy_constructible_v<T>) {
    // We assume that the copy constructor leads to the same state as
    // qtype->UnsafeCopy().
    auto* raw_impl = AllocRawImpl(qtype);
    new (raw_impl->data) T(value);
    return TypedValue(raw_impl);
  } else {
    return TypedValue(AllocImpl(qtype, &value));
  }
}

inline TypedValue TypedValue::FromSlot(TypedSlot slot, ConstFramePtr frame) {
  return TypedValue(TypedRef::FromSlot(slot, frame));
}

inline TypedValue::TypedValue(TypedRef value_ref)
    : impl_(AllocImpl(value_ref.GetType(), value_ref.GetRawPointer())) {}

inline TypedValue::~TypedValue() noexcept {
  // TODO: Investigate the performance implications of using
  // `decrement()` here.
  if (impl_ != nullptr) {
    FreeImpl(impl_);
  }
}

inline TypedValue::TypedValue(TypedValue&& rhs) noexcept : impl_(rhs.impl_) {
  rhs.impl_ = nullptr;
}

inline TypedValue& TypedValue::operator=(TypedValue&& rhs) noexcept {
  // NOTE: While TypedValue is implemented as a smart pointer, it has a semantic
  // of a value: no well-defined "nullptr" state, it has no default constructor,
  // no reset() method, etc. It is not expected to be in a "nullptr"
  // state.
  if (impl_ != nullptr) [[likely]] {
    FreeImpl(impl_);
  }
  impl_ = std::exchange(rhs.impl_, nullptr);
  return *this;
}

inline TypedValue::TypedValue(const TypedValue& rhs) noexcept
    : impl_(rhs.impl_) {
  if (impl_ != nullptr) [[likely]] {
    impl_->refcount.increment();
  }
}

inline TypedValue& TypedValue::operator=(const TypedValue& rhs) noexcept {
  auto* old_impl = std::exchange(impl_, rhs.impl_);
  if (impl_ != nullptr) [[likely]] {
    impl_->refcount.increment();
  }
  // NOTE: While TypedValue is implemented as a smart pointer, it has a semantic
  // of a value: no well-defined "nullptr" state, it has no default constructor,
  // no reset() method, etc. It is not expected to be in a "nullptr"
  // state.
  if (old_impl != nullptr) [[likely]] {
    FreeImpl(old_impl);
  }
  return *this;
}

inline QTypePtr absl_nonnull TypedValue::GetType() const {
  return impl_->qtype;
}

inline const void* absl_nonnull TypedValue::GetRawPointer() const {
  return impl_->data;
}

inline TypedRef TypedValue::AsRef() const {
  return TypedRef::UnsafeFromRawPointer(impl_->qtype, impl_->data);
}

inline int64_t TypedValue::GetFieldCount() const {
  return impl_->qtype->type_fields().size();
}

inline TypedRef TypedValue::GetField(int64_t index) const {
  return AsRef().GetField(index);
}

inline absl::Status TypedValue::CopyToSlot(TypedSlot slot,
                                           FramePtr frame) const {
  return AsRef().CopyToSlot(slot, frame);
}

template <typename T>
absl::StatusOr<const T&> TypedValue::As() const {
  return AsRef().As<T>();
}

template <typename T>
const T& TypedValue::UnsafeAs() const {
  return AsRef().UnsafeAs<T>();
}

inline std::string TypedValue::Repr() const {
  return std::move(AsRef().GenReprToken().str);
}

inline ReprToken TypedValue::GenReprToken() const {
  return AsRef().GenReprToken();
}

inline absl::string_view TypedValue::PyQValueSpecializationKey() const {
  return AsRef().PyQValueSpecializationKey();
}

ABSL_ATTRIBUTE_ALWAYS_INLINE inline void TypedValue::FreeImpl(
    Impl* absl_nonnull impl) {
  if (!impl->refcount.skewed_decrement()) {
    impl->qtype->type_layout().DestroyAlloc(impl->data);
    impl->~Impl();
    ::operator delete(impl);
  }
}

// Returns true if `value` is the sole owner of its underlying storage.
//
// IMPORTANT: This function is marked "unsafe" because it is a low-level
// primitive not intended for general use, and in concurrent code the result
// can become stale if other references are created or dropped concurrently.
// Intended for advisory performance heuristics rather than synchronisation
// invariants; prefer `UnsafeResetIfNotUnique` when dropping a reference
// without destroying the stored value.
[[nodiscard]] inline bool UnsafeIsUnique(const TypedValue& value) noexcept {
  return value.impl_ != nullptr && value.impl_->refcount.is_unique();
}

// Resets `value` to a moved-from state if doing so does not lead to destroying
// the stored value (i.e. another `TypedValue` shares its underlying storage, or
// `value` is already moved-from). Returns true if `value` was reset; otherwise
// leaves `value` unchanged and returns false.
//
// IMPORTANT: This function is marked "unsafe" because it is a low-level
// primitive not intended for general use, and leaving `TypedValue` in
// a moved-from state breaks its normal non-null value invariant (it may only
// be destroyed or assigned to).
[[nodiscard]] inline bool UnsafeResetIfNotUnique(TypedValue& value) noexcept {
  if (value.impl_ == nullptr) [[unlikely]] {
    return true;
  }
  if (value.impl_->refcount.decrement_if_not_unique()) {
    value.impl_ = nullptr;
    return true;
  }
  return false;
}

inline void CompoundValueBuilder::ImplDeleter::operator()(
    TypedValue::Impl* absl_nonnull impl) const noexcept {
  TypedValue::FreeImpl(impl);
}

inline absl::Status CompoundValueBuilder::AddField(const TypedValue& field) {
  return AddField(field.AsRef());
}

template <typename T>
absl::Status CompoundValueBuilder::AddField(T&& field) {
  using V = std::decay_t<T>;
  if constexpr (std::is_same_v<V, TypedRef>) {
    return AddField(static_cast<TypedRef>(field));
  } else if constexpr (std::is_same_v<V, TypedValue>) {
    return AddField(field.AsRef());
  } else if constexpr (std::is_assignable_v<V&, T&&>) {
    static const QTypePtr field_qtype = GetQType<V>();
    if (impl_ != nullptr) [[likely]] {
      const auto& field_slots = impl_->qtype->type_fields();
      if (next_field_ < field_slots.size()) [[likely]] {
        const TypedSlot& slot = field_slots[next_field_];
        if (field_qtype == slot.GetType()) [[likely]] {
          ++next_field_;
          *reinterpret_cast<V*>(static_cast<char*>(impl_->data) +
                                slot.byte_offset()) = std::forward<T>(field);
          return absl::OkStatus();
        }
      }
    }
    return AddFieldError(field_qtype);
  } else {
    return AddField(TypedRef::FromValue(field));
  }
}
}  // namespace arolla

#endif  // AROLLA_QTYPE_TYPED_VALUE_H_
