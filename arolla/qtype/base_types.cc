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
#include "arolla/qtype/base_types.h"

#include <array>
#include <cstddef>
#include <cstdint>

#include "absl/base/nullability.h"
#include "arolla/qtype/optional_qtype.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/simple_qtype.h"
#include "arolla/qtype/weak_qtype.h"
#include "arolla/util/bytes.h"
#include "arolla/util/text.h"
#include "arolla/util/unit.h"

namespace arolla {

AROLLA_FOREACH_BASE_TYPE(AROLLA_DEFINE_SIMPLE_QTYPE);
AROLLA_FOREACH_BASE_TYPE(AROLLA_DEFINE_OPTIONAL_QTYPE);
AROLLA_DEFINE_SIMPLE_QTYPE(UNIT, Unit);
AROLLA_DEFINE_OPTIONAL_QTYPE(UNIT, Unit);

namespace {

// NOTE: A branchless scan over a fixed-size array.
template <size_t N>
bool ContainsQType(const std::array<const QType*, N>& qtypes,
                   const QType* absl_nullable qtype) {
  bool result = false;
  for (const QType* x : qtypes) {
    result |= (x == qtype);
  }
  return result;
}

}  // namespace

bool IsScalarQType(const QType* absl_nullable qtype) {
  static const std::array kScalarQTypes = {
      GetQType<Unit>(),    GetQType<bool>(),     GetQType<int32_t>(),
      GetQType<int64_t>(), GetQType<uint64_t>(), GetQType<float>(),
      GetQType<double>(),  GetWeakFloatQType(),  GetQType<Bytes>(),
      GetQType<Text>(),
  };
  return ContainsQType(kScalarQTypes, qtype);
}

bool IsIntegralScalarQType(const QType* absl_nullable qtype) {
  static const std::array kIntegralScalarQTypes = {GetQType<int32_t>(),
                                                   GetQType<int64_t>()};
  return ContainsQType(kIntegralScalarQTypes, qtype);
}

bool IsFloatingPointScalarQType(const QType* absl_nullable qtype) {
  static const std::array kFloatingPointScalarQTypes = {
      GetQType<float>(), GetQType<double>(), GetWeakFloatQType()};
  return ContainsQType(kFloatingPointScalarQTypes, qtype);
}

bool IsNumericScalarQType(const QType* absl_nullable qtype) {
  static const std::array kNumericScalarQTypes = {
      GetQType<int32_t>(), GetQType<int64_t>(), GetQType<float>(),
      GetQType<double>(),  GetWeakFloatQType(),
  };
  return ContainsQType(kNumericScalarQTypes, qtype);
}

}  // namespace arolla
