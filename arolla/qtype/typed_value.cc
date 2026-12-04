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
#include "arolla/qtype/typed_value.h"

#include <cstddef>
#include <memory>
#include <new>  // IWYU pragma: keep
#include <utility>

#include "absl/base/attributes.h"
#include "absl/base/call_once.h"
#include "absl/base/nullability.h"
#include "absl/log/check.h"
#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/types/span.h"
#include "arolla/memory/frame.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/util/fingerprint.h"

namespace arolla {
namespace {

template <typename TypedRef /* = TypedRef | TypedValue*/>
absl::Status CheckPreconditionsForInitCompound(
    QTypePtr compound_qtype, absl::Span<const TypedRef> field_refs) {
  const auto& field_slots = compound_qtype->type_fields();
  if (field_slots.size() != field_refs.size()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "expected %d values, got %d; compound_qtype=%s", field_slots.size(),
        field_refs.size(), compound_qtype->name()));
  }
  for (size_t i = 0; i < field_refs.size(); ++i) {
    if (field_refs[i].GetType() != field_slots[i].GetType()) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "expected fields[%d]: %s, got %s; compound_qtype=%s", i,
          field_slots[i].GetType()->name(), field_refs[i].GetType()->name(),
          compound_qtype->name()));
    }
  }
  return absl::OkStatus();
}

template <typename TypedRef /* = TypedRef | TypedValue*/>
void InitCompound(QTypePtr compound_qtype,
                  absl::Span<const TypedRef> field_refs, void* destination) {
  compound_qtype->type_layout().InitializeAlignedAlloc(destination);
  const auto& field_slots = compound_qtype->type_fields();
  FramePtr frame(destination, &compound_qtype->type_layout());
  for (size_t i = 0; i < field_refs.size(); ++i) {
    const auto& field_ref = field_refs[i];
    field_ref.GetType()->UnsafeCopy(
        field_ref.GetRawPointer(),
        frame.GetRawPointer(field_slots[i].byte_offset()));
  }
}

}  // namespace

TypedValue::Impl* absl_nonnull TypedValue::AllocRawImpl(  // clang-format hint
    QTypePtr absl_nonnull qtype) {
  const auto& type_layout = qtype->type_layout();
  const auto alignment = type_layout.AllocAlignment();
  size_t extra_space = type_layout.AllocSize() + alignment;
  void* buffer = ::operator new(sizeof(Impl) + extra_space);
  Impl* impl = new (buffer) Impl;
  impl->qtype = qtype;
  impl->data = static_cast<char*>(buffer) + sizeof(Impl);
  void* tmp = std::align(alignment, extra_space, impl->data, extra_space);
  DCHECK_NE(tmp, nullptr);
  return impl;
}

TypedValue::Impl* absl_nonnull TypedValue::AllocImpl(
    QTypePtr absl_nonnull qtype, const void* absl_nonnull value) {
  auto* impl = AllocRawImpl(qtype);
  qtype->type_layout().InitializeAlignedAlloc(impl->data);
  qtype->UnsafeCopy(value, impl->data);
  return impl;
}

TypedValue TypedValue::UnsafeFromTypeDefaultConstructed(  // clang-format hint
    QTypePtr absl_nonnull qtype) {
  auto* impl = AllocRawImpl(qtype);
  qtype->type_layout().InitializeAlignedAlloc(impl->data);
  return TypedValue(impl);
}

absl::StatusOr<TypedValue> TypedValue::FromFields(
    QTypePtr absl_nonnull compound_qtype, absl::Span<const TypedRef> fields) {
  if (auto status = CheckPreconditionsForInitCompound(compound_qtype, fields);
      !status.ok()) {
    return status;
  }
  auto* impl = AllocRawImpl(compound_qtype);
  InitCompound(compound_qtype, fields, impl->data);
  return TypedValue(impl);
}

absl::StatusOr<TypedValue> TypedValue::FromFields(
    QTypePtr absl_nonnull compound_qtype, absl::Span<const TypedValue> fields) {
  if (auto status = CheckPreconditionsForInitCompound(compound_qtype, fields);
      !status.ok()) {
    return status;
  }
  auto* impl = AllocRawImpl(compound_qtype);
  InitCompound(compound_qtype, fields, impl->data);
  return TypedValue(impl);
}

const Fingerprint& TypedValue::GetFingerprint() const {
  // The fingerprint computation is expensive.
  // We compute it only on-demand, and do cache the result.
  absl::call_once(impl_->fingerprint_once, [impl = impl_] {
    FingerprintHasher hasher("TypedValue");
    hasher.Combine(impl->qtype);
    impl->qtype->UnsafeCombineToFingerprintHasher(impl->data, &hasher);
    impl->fingerprint = std::move(hasher).Finish();
  });
  return impl_->fingerprint;
}

CompoundValueBuilder::CompoundValueBuilder(QTypePtr absl_nonnull compound_qtype)
    : impl_(TypedValue::AllocRawImpl(compound_qtype)) {
  compound_qtype->type_layout().InitializeAlignedAlloc(impl_->data);
}

absl::Status CompoundValueBuilder::AddField(TypedRef field) {
  if (impl_ != nullptr) [[likely]] {
    const auto& field_slots = impl_->qtype->type_fields();
    if (next_field_ < field_slots.size()) [[likely]] {
      const TypedSlot& slot = field_slots[next_field_];
      if (field.GetType() == slot.GetType()) [[likely]] {
        ++next_field_;
        slot.GetType()->UnsafeCopy(
            field.GetRawPointer(),
            static_cast<char*>(impl_->data) + slot.byte_offset());
        return absl::OkStatus();
      }
    }
  }
  return AddFieldError(field.GetType());
}

absl::StatusOr<TypedValue> CompoundValueBuilder::Build() && {
  if (impl_ == nullptr) [[unlikely]] {
    return absl::FailedPreconditionError(
        "CompoundValueBuilder has already been built or moved from");
  }
  const auto& field_slots = impl_->qtype->type_fields();
  if (next_field_ != field_slots.size()) [[unlikely]] {
    return absl::InvalidArgumentError(
        absl::StrFormat("expected %d values, got %d; compound_qtype=%s",
                        field_slots.size(), next_field_, impl_->qtype->name()));
  }
  return TypedValue(impl_.release());
}

ABSL_ATTRIBUTE_COLD absl::Status CompoundValueBuilder::AddFieldError(
    QTypePtr absl_nonnull field_qtype) const {
  if (impl_ == nullptr) {
    return absl::FailedPreconditionError(
        "CompoundValueBuilder has already been built or moved from");
  }
  const auto& field_slots = impl_->qtype->type_fields();
  if (next_field_ >= field_slots.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("expected %d values, got more; compound_qtype=%s",
                        field_slots.size(), impl_->qtype->name()));
  }
  const TypedSlot& slot = field_slots[next_field_];
  DCHECK_NE(field_qtype, slot.GetType());
  return absl::InvalidArgumentError(absl::StrFormat(
      "expected fields[%d]: %s, got %s; compound_qtype=%s", next_field_,
      slot.GetType()->name(), field_qtype->name(), impl_->qtype->name()));
}

}  // namespace arolla
