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
#include "arolla/qexpr/operators/strings/format.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include "absl/base/nullability.h"
#include "absl/base/optimization.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/inlined_vector.h"
#include "absl/log/check.h"
#include "absl/status/status.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "absl/types/span.h"
#include "arolla/array/qtype/types.h"
#include "arolla/dense_array/dense_array.h"
#include "arolla/dense_array/presence_combiner.h"
#include "arolla/dense_array/qtype/types.h"
#include "arolla/memory/buffer.h"
#include "arolla/memory/frame.h"
#include "arolla/memory/optional_value.h"
#include "arolla/qexpr/bound_operators.h"
#include "arolla/qexpr/eval_context.h"
#include "arolla/qexpr/operator_errors.h"
#include "arolla/qexpr/operators.h"
#include "arolla/qexpr/operators/strings/dense_array_variadic_util.h"
#include "arolla/qtype/base_types.h"
#include "arolla/qtype/optional_qtype.h"
#include "arolla/qtype/qtype.h"
#include "arolla/qtype/qtype_traits.h"
#include "arolla/qtype/standard_type_properties/common_qtype.h"
#include "arolla/qtype/standard_type_properties/properties.h"
#include "arolla/qtype/typed_ref.h"
#include "arolla/qtype/typed_slot.h"
#include "arolla/qtype/weak_qtype.h"
#include "arolla/util/bytes.h"
#include "arolla/util/meta.h"
#include "arolla/util/string.h"
#include "arolla/util/text.h"

namespace arolla {
namespace {

constexpr absl::string_view kPrintfOperatorName = "strings.printf";
constexpr absl::string_view kFormatOperatorName = "strings.format";

template <typename T>
using Slot = FrameLayout::Slot<T>;

enum class PrintfArgType : uint8_t {
  kInt32,
  kInt64,
  kFloat,
  kDouble,
  kBytes,
  kBool,
};

template <typename Fn>
auto DispatchPrintfType(PrintfArgType type, Fn&& fn) {
  switch (type) {
    case PrintfArgType::kInt32:
      return fn(meta::type<int32_t>{});
    case PrintfArgType::kInt64:
      return fn(meta::type<int64_t>{});
    case PrintfArgType::kFloat:
      return fn(meta::type<float>{});
    case PrintfArgType::kDouble:
      return fn(meta::type<double>{});
    case PrintfArgType::kBytes:
      return fn(meta::type<Bytes>{});
    case PrintfArgType::kBool:
      return fn(meta::type<bool>{});
  }
  ABSL_UNREACHABLE();
}

absl::StatusOr<PrintfArgType> GetPrintfArgType(QTypePtr absl_nullable qtype) {
  if (qtype == GetQType<int32_t>()) return PrintfArgType::kInt32;
  if (qtype == GetQType<int64_t>()) return PrintfArgType::kInt64;
  if (qtype == GetQType<float>()) return PrintfArgType::kFloat;
  if (qtype == GetQType<double>() || qtype == GetWeakFloatQType()) {
    return PrintfArgType::kDouble;
  }
  if (qtype == GetQType<Bytes>()) return PrintfArgType::kBytes;
  if (qtype == GetQType<bool>()) return PrintfArgType::kBool;
  return absl::InvalidArgumentError(
      absl::StrFormat("%s is not a supported format argument type",
                      qtype != nullptr ? qtype->name() : "nullptr"));
}

absl::StatusOr<Slot<Bytes>> ReadFormatSpecSlot(
    const TypedSlot& slot, std::vector<Slot<bool>>& presence_slots) {
  if (IsOptionalQType(slot.GetType())) {
    DCHECK_EQ(slot.SubSlotCount(), 2);
    ASSIGN_OR_RETURN(auto presence_slot, slot.SubSlot(0).ToSlot<bool>());
    presence_slots.push_back(presence_slot);
    return slot.SubSlot(1).ToSlot<Bytes>();
  } else {
    return slot.ToSlot<Bytes>();
  }
}

absl::StatusOr<std::vector<TypedSlot>> ReadValueArgSlots(
    absl::Span<const TypedSlot> arg_slots,
    std::vector<Slot<bool>>& presence_slots) {
  std::vector<TypedSlot> value_arg_slots;
  value_arg_slots.reserve(arg_slots.size());
  for (auto arg_slot : arg_slots) {
    TypedSlot value_slot = arg_slot;
    if (IsOptionalQType(arg_slot.GetType())) {
      ASSIGN_OR_RETURN(Slot<bool> presence_slot,
                       GetPresenceSubslotFromOptional(arg_slot));
      presence_slots.push_back(presence_slot);
      ASSIGN_OR_RETURN(value_slot, GetValueSubslotFromOptional(arg_slot));
    }
    value_arg_slots.push_back(value_slot);
  }
  return value_arg_slots;
}

class PrintfBoundOperator : public BoundOperator {
 public:
  PrintfBoundOperator(Slot<Bytes> format_spec_slot,
                      std::vector<std::pair<size_t, PrintfArgType>> arg_slots,
                      Slot<Bytes> output_slot)
      : format_spec_slot_(format_spec_slot),
        arg_slots_(std::move(arg_slots)),
        output_slot_(output_slot) {}

  void Run(EvaluationContext* ctx, FramePtr frame) const override {
    absl::string_view fmt_spec = frame.Get(format_spec_slot_);
    absl::InlinedVector<absl::FormatArg, 8> fmt_args;
    fmt_args.reserve(arg_slots_.size());
    for (const auto& [offset, type] : arg_slots_) {
      DispatchPrintfType(type, [&](auto tag) {
        using T = typename decltype(tag)::type;
        fmt_args.push_back(
            absl::FormatArg(frame.Get(Slot<T>::UnsafeSlotFromOffset(offset))));
      });
    }

    std::string out;
    if (absl::FormatUntyped(&out, absl::UntypedFormatSpec(fmt_spec),
                            fmt_args)) {
      frame.Set(output_slot_, Bytes(std::move(out)));
    } else {
      ctx->set_status(absl::InvalidArgumentError(absl::StrFormat(
          "format specification '%s' doesn't match format arguments",
          fmt_spec)));
    }
  }

 private:
  Slot<Bytes> format_spec_slot_;
  std::vector<std::pair<size_t, PrintfArgType>> arg_slots_;
  Slot<Bytes> output_slot_;
};

using PrintfArgSlot =
    std::variant<ScalarOrDenseArraySlot<int32_t>,
                 ScalarOrDenseArraySlot<int64_t>, ScalarOrDenseArraySlot<float>,
                 ScalarOrDenseArraySlot<double>, ScalarOrDenseArraySlot<Bytes>,
                 ScalarOrDenseArraySlot<bool>>;

absl::StatusOr<std::unique_ptr<BoundOperator>> BindDenseArrayPrintf(
    absl::Span<const TypedSlot> input_slots, TypedSlot typed_output_slot) {
  ASSIGN_OR_RETURN(Slot<DenseArray<Bytes>> output_slot,
                   typed_output_slot.ToSlot<DenseArray<Bytes>>());
  ASSIGN_OR_RETURN(ScalarOrDenseArraySlot<Bytes> fmt_slot,
                   BindScalarOrDenseArraySlot<Bytes>(input_slots[0]));
  std::vector<PrintfArgSlot> bound_args;
  bound_args.reserve(input_slots.size() - 1);
  for (const TypedSlot& slot : input_slots.subspan(1)) {
    ASSIGN_OR_RETURN(PrintfArgType type,
                     GetPrintfArgType(GetScalarQTypeOrNull(slot.GetType())));
    ASSIGN_OR_RETURN(PrintfArgSlot bound,
                     DispatchPrintfType(
                         type, [&](auto tag) -> absl::StatusOr<PrintfArgSlot> {
                           using T = typename decltype(tag)::type;
                           return BindScalarOrDenseArraySlot<T>(slot);
                         }));
    bound_args.push_back(bound);
  }

  return MakeBoundOperator([fmt_slot, arg_slots = std::move(bound_args),
                            output_slot](EvaluationContext* ctx,
                                         FramePtr frame) -> absl::Status {
    DenseArrayPresenceCombiner presence;
    ASSIGN_OR_RETURN(ScalarOrDenseArray<Bytes> fmt_arg,
                     ReadScalarOrDenseArray(fmt_slot, frame, presence));

    const size_t n_args = arg_slots.size();
    absl::InlinedVector<absl::FormatArg, 8> fmt_args(n_args,
                                                     absl::FormatArg(0));
    absl::InlinedVector<absl::string_view, 8> string_views(n_args);
    struct DenseArg {
      size_t idx;
      std::variant<const int32_t*, const int64_t*, const float*, const double*,
                   const StringsBuffer*, const bool*>
          values;
    };
    absl::InlinedVector<DenseArg, 8> dense_args;

    for (size_t i = 0; i < n_args; ++i) {
      RETURN_IF_ERROR(std::visit(
          [&](const auto& variant_slot) -> absl::Status {
            return std::visit(
                [&](const auto& typed_slot) -> absl::Status {
                  const auto& value = frame.Get(typed_slot);
                  using ValueT = std::decay_t<decltype(value)>;
                  if constexpr (is_optional_v<ValueT>) {
                    if (value.present) {
                      fmt_args[i] = absl::FormatArg(value.value);
                    } else {
                      presence.MarkAllMissing();
                    }
                  } else if constexpr (std::is_same_v<ValueT,
                                                      DenseArray<Bytes>>) {
                    RETURN_IF_ERROR(presence.Add(value));
                    dense_args.push_back({i, &value.values});
                  } else if constexpr (meta::is_wrapped_with_v<DenseArray,
                                                               ValueT>) {
                    RETURN_IF_ERROR(presence.Add(value));
                    dense_args.push_back({i, value.values.begin()});
                  } else {
                    fmt_args[i] = absl::FormatArg(value);
                  }
                  return absl::OkStatus();
                },
                variant_slot);
          },
          arg_slots[i]));
    }

    ASSIGN_OR_RETURN(DenseArrayPresenceCombiner::Result combined_presence,
                     presence.Build(&ctx->buffer_factory()));
    ASSIGN_OR_RETURN(
        DenseArray<Bytes> result,
        BuildStringDenseArray<Bytes>(
            std::move(combined_presence), &ctx->buffer_factory(),
            [&](int64_t row, std::string& out) -> absl::Status {
              for (const DenseArg& arg : dense_args) {
                std::visit(
                    [&](const auto* values) {
                      if constexpr (std::is_same_v<decltype(values),
                                                   const StringsBuffer*>) {
                        string_views[arg.idx] = (*values)[row];
                        fmt_args[arg.idx] =
                            absl::FormatArg(string_views[arg.idx]);
                      } else {
                        fmt_args[arg.idx] = absl::FormatArg(values[row]);
                      }
                    },
                    arg.values);
              }
              const absl::string_view fmt_spec = fmt_arg[row];
              if (!absl::FormatUntyped(&out, absl::UntypedFormatSpec(fmt_spec),
                                       fmt_args)) {
                return absl::InvalidArgumentError(absl::StrFormat(
                    "format specification '%s' doesn't match format "
                    "arguments",
                    fmt_spec));
              }
              return absl::OkStatus();
            }));
    frame.Set(output_slot, std::move(result));
    return absl::OkStatus();
  });
}

class PrintfOperator : public QExprOperator {
 public:
  using QExprOperator::QExprOperator;

 private:
  absl::StatusOr<std::unique_ptr<BoundOperator>> DoBind(
      absl::Span<const TypedSlot> typed_input_slots,
      TypedSlot typed_output_slot) const override {
    if (IsDenseArrayQType(typed_output_slot.GetType())) {
      return BindDenseArrayPrintf(typed_input_slots, typed_output_slot);
    }
    std::vector<Slot<bool>> presence_slots;

    ASSIGN_OR_RETURN(Slot<Bytes> format_spec_slot,
                     ReadFormatSpecSlot(typed_input_slots[0], presence_slots));

    ASSIGN_OR_RETURN(
        auto arg_value_slots,
        ReadValueArgSlots(typed_input_slots.subspan(1), presence_slots));
    std::vector<std::pair<size_t, PrintfArgType>> arg_slots;
    arg_slots.reserve(arg_value_slots.size());
    for (auto value_slot : arg_value_slots) {
      ASSIGN_OR_RETURN(PrintfArgType type,
                       GetPrintfArgType(value_slot.GetType()));
      arg_slots.emplace_back(value_slot.byte_offset(), type);
    }

    if (presence_slots.empty()) {
      ASSIGN_OR_RETURN(Slot<Bytes> output_slot,
                       typed_output_slot.ToSlot<Bytes>());
      return std::make_unique<PrintfBoundOperator>(
          format_spec_slot, std::move(arg_slots), output_slot);
    } else {
      ASSIGN_OR_RETURN(Slot<OptionalValue<Bytes>> output_slot,
                       typed_output_slot.ToSlot<OptionalValue<Bytes>>());
      PrintfBoundOperator printf_op(format_spec_slot, std::move(arg_slots),
                                    GetValueSubslotFromOptional(output_slot));
      return std::unique_ptr<BoundOperator>(new WhereAllBoundOperator(
          presence_slots, GetPresenceSubslotFromOptional(output_slot),
          std::move(printf_op)));
    }
  }
};

// Very limited Python style `str.format` parser.
class PyFormatParser {
 public:
  // Creates a parser for the given format specification.
  static absl::StatusOr<PyFormatParser> Parse(absl::string_view fmt_spec) {
    const auto incorrect_spec = [&] {
      return absl::InvalidArgumentError(
          absl::StrFormat("incorrect format specification '%s'", fmt_spec));
    };
    const auto incorrect_arg = [&](absl::string_view arg) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "incorrect arg '%s' in format specification '%s'", arg, fmt_spec));
    };

    // Parses the given fmt_spec and yields:
    // 1. regular_texts is the text fragments that surround curlies.
    //    regular_texts interspersed with the pointwise formatting of args.
    //    when concatenated, yield the desired result of the overall
    //    format operation.
    // 2. args is the list of args inside of curlies.

    // E.g., fmt_spec == "foo{bar}baz{{}}{boo:.2f}zoo{n}"
    // regular_texts == {"foo", "baz{}", "zoo", ""}
    // args == {"bar", "boo:.2f", "n"}
    std::vector<std::string> regular_texts = {""};
    std::vector<absl::string_view> args;
    for (absl::string_view spec = fmt_spec; !spec.empty();) {
      if (absl::ConsumePrefix(&spec, "{{")) {
        regular_texts.back().push_back('{');
      } else if (absl::ConsumePrefix(&spec, "{")) {
        size_t n = spec.find('}');
        if (n == absl::string_view::npos) {
          return incorrect_spec();
        }
        args.emplace_back(spec.substr(0, n));
        spec.remove_prefix(n + 1);
        regular_texts.emplace_back();
      } else if (absl::ConsumePrefix(&spec, "}}")) {
        regular_texts.back().push_back('}');
      } else if (absl::ConsumePrefix(&spec, "}")) {
        return incorrect_spec();
      } else {
        regular_texts.back().push_back(spec[0]);
        spec.remove_prefix(1);
      }
    }

    // Parses the args in the format `arg_name` or `arg_name:arg_format` that
    // were collected in the previous stage, and yields arg_names and
    // arg_formats. The arg_formats are not checked for well-formedness here.

    // E.g., args == {"bar", "boo:.2f", "n"}
    // arg_names == {"bar", "boo", "n"}
    // arg_formats == {"", ".2f", ""}
    std::vector<std::string> arg_names;
    std::vector<std::string> arg_formats;
    arg_names.reserve(args.size());
    arg_formats.reserve(args.size());
    for (absl::string_view arg : args) {
      auto name = arg.substr(0, arg.find(':'));
      arg.remove_prefix(name.size());
      if (!arolla::IsIdentifier(name)) {
        return incorrect_arg(arg);
      }
      arg_names.emplace_back(name);
      if (arg.empty()) {
        arg_formats.emplace_back();
      } else {
        arg_formats.emplace_back(arg.begin() + 1, arg.end());  // skip ':'
      }
    }
    return PyFormatParser(std::move(regular_texts), std::move(arg_names),
                          std::move(arg_formats));
  }

  // Processes the format specification for the given argument names and values.
  // arg_names_index maps arg name to its index in arg_value_slots.
  absl::StatusOr<std::string> Process(
      const absl::flat_hash_map<absl::string_view, int64_t>& arg_names_index,
      absl::Span<const TypedSlot> arg_value_slots, FramePtr frame) const {
    DCHECK_EQ(arg_names_.size() + 1, regular_texts_.size());
    std::string result = regular_texts_[0];
    for (size_t i = 0; i < arg_names_.size(); ++i) {
      int64_t index = -1;
      if (auto it = arg_names_index.find(arg_names_[i]);
          it != arg_names_index.end()) {
        index = it->second;
      } else {
        return absl::InvalidArgumentError(
            absl::StrFormat("argument name '%s' is not found", arg_names_[i]));
      }
      TypedRef arg_value_ref =
          TypedRef::FromSlot(arg_value_slots[index], frame);
      ASSIGN_OR_RETURN(std::string txt,
                       FormatTypeReference(arg_value_ref, arg_formats_[i]));
      absl::StrAppend(&result, txt, regular_texts_[i + 1]);
    }
    return result;
  }

 private:
  PyFormatParser(std::vector<std::string> regular_texts,
                 std::vector<std::string> arg_names,
                 std::vector<std::string> arg_formats)
      : regular_texts_(std::move(regular_texts)),
        arg_names_(std::move(arg_names)),
        arg_formats_(std::move(arg_formats)) {}

  absl::StatusOr<std::string> FormatTypeReference(
      TypedRef arg_value_ref, absl::string_view arg_format) const {
    if (arg_format.empty() || arg_format == "v") {
      return FormatTypeReferenceNoFormat(arg_value_ref);
    }
    QTypePtr arg_type = arg_value_ref.GetType();
    std::string result;
    bool success = false;

    auto try_format = [&](absl::string_view spec, const auto& value) {
      success = absl::FormatUntyped(&result, absl::UntypedFormatSpec(spec),
                                    {absl::FormatArg(value)});
    };

    auto get_result = [&]() -> absl::StatusOr<std::string> {
      if (!success) {
        return absl::InvalidArgumentError(absl::StrFormat(
            "failed to format value of type %s with format '%s'",
            arg_type->name(), arg_format));
      }
      return result;
    };

    bool format_has_suffix = absl::ascii_isalpha(arg_format.back());

    if (arg_type == GetQType<float>() || arg_type == GetQType<double>() ||
        arg_type == GetWeakFloatQType()) {
      std::string float_format =
          absl::StrCat("%", arg_format, format_has_suffix ? "" : "f");
      if (arg_type == GetQType<float>()) {
        try_format(float_format, arg_value_ref.UnsafeAs<float>());
      } else {
        try_format(float_format, arg_value_ref.UnsafeAs<double>());
      }
      return get_result();
    }
    if (arg_type == GetQType<int32_t>() || arg_type == GetQType<int64_t>()) {
      std::string integer_format =
          absl::StrCat("%", arg_format, format_has_suffix ? "" : "d");
      if (arg_type == GetQType<int32_t>()) {
        try_format(integer_format, arg_value_ref.UnsafeAs<int32_t>());
      } else {
        try_format(integer_format, arg_value_ref.UnsafeAs<int64_t>());
      }
      return get_result();
    }
    return absl::FailedPreconditionError(absl::StrCat(
        "unsupported format ", arg_format, " for type: ", arg_type->name()));
  }

  absl::StatusOr<std::string> FormatTypeReferenceNoFormat(
      TypedRef arg_value_ref) const {
    if (arg_value_ref.GetType() == GetQType<Bytes>()) {
      return arg_value_ref.UnsafeAs<Bytes>();
    }
    if (arg_value_ref.GetType() == GetQType<int32_t>() ||
        arg_value_ref.GetType() == GetQType<float>() ||
        arg_value_ref.GetType() == GetQType<bool>()) {
      return arg_value_ref.Repr();
    }
    if (arg_value_ref.GetType() == GetQType<int64_t>()) {
      return absl::StrCat(arg_value_ref.UnsafeAs<int64_t>());
    }
    if (arg_value_ref.GetType() == GetQType<double>()) {
      return absl::StrCat(arg_value_ref.UnsafeAs<double>());
    }
    if (arg_value_ref.GetType() == GetWeakFloatQType()) {
      return absl::StrCat(arg_value_ref.UnsafeAs<double>());
    }
    return absl::FailedPreconditionError(
        absl::StrCat("Unknown type: ", arg_value_ref.GetType()->name()));
  }

  // Regular texts before, between and after arg names. Always have
  // arg_names_.size() + 1 elements.
  std::vector<std::string> regular_texts_;
  // Arg names and formats. Always have the same size.
  std::vector<std::string> arg_names_;
  std::vector<std::string> arg_formats_;
};

class FormatBoundOperator : public BoundOperator {
 public:
  FormatBoundOperator(Slot<Bytes> format_spec_slot, Slot<Text> arg_names_slot,
                      std::vector<TypedSlot> arg_value_slots,
                      Slot<Bytes> output_slot)
      : format_spec_slot_(format_spec_slot),
        arg_names_slot_(arg_names_slot),
        arg_value_slots_(std::move(arg_value_slots)),
        output_slot_(output_slot) {}

  void Run(EvaluationContext* ctx, FramePtr frame) const override {
    absl::string_view fmt_spec = frame.Get(format_spec_slot_);
    absl::string_view arg_names = frame.Get(arg_names_slot_);
    absl::flat_hash_map<absl::string_view, int64_t> arg_names_index;
    int64_t arg_name_count = 0;
    if (!arg_names.empty()) {
      for (auto name : absl::StrSplit(arg_names, ',')) {
        if (bool inserted =
                arg_names_index.emplace(name, arg_name_count++).second;
            !inserted) {
          ctx->set_status(absl::InvalidArgumentError(
              absl::StrFormat("arg names specification '%s' contains duplicate "
                              "names",
                              arg_names)));
          return;
        }
      }
    }
    if (arg_name_count != arg_value_slots_.size()) {
      ctx->set_status(absl::InvalidArgumentError(
          absl::StrFormat("arg names specification doesn't match number of "
                          "arguments: %s (expected #%d)",
                          arg_names, arg_value_slots_.size())));
      return;
    }

    absl::StatusOr<PyFormatParser> parser = PyFormatParser::Parse(fmt_spec);
    RETURN_IF_ERROR(parser.status()).With(ctx->set_status());
    absl::StatusOr<std::string> result =
        parser->Process(arg_names_index, arg_value_slots_, frame);
    RETURN_IF_ERROR(result.status()).With(ctx->set_status());
    frame.Set(output_slot_, Bytes(std::move(*result)));
  }

 private:
  Slot<Bytes> format_spec_slot_;
  Slot<Text> arg_names_slot_;
  std::vector<TypedSlot> arg_value_slots_;

  Slot<Bytes> output_slot_;
};

class FormatOperator : public QExprOperator {
 public:
  using QExprOperator::QExprOperator;

 private:
  absl::StatusOr<std::unique_ptr<BoundOperator>> DoBind(
      absl::Span<const TypedSlot> typed_input_slots,
      TypedSlot typed_output_slot) const override {
    std::vector<Slot<bool>> presence_slots;

    ASSIGN_OR_RETURN(auto format_spec_slot,
                     ReadFormatSpecSlot(typed_input_slots[0], presence_slots));
    ASSIGN_OR_RETURN(auto arg_names_slot, typed_input_slots[1].ToSlot<Text>());

    ASSIGN_OR_RETURN(
        auto arg_value_slots,
        ReadValueArgSlots(typed_input_slots.subspan(2), presence_slots));

    if (presence_slots.empty()) {
      ASSIGN_OR_RETURN(Slot<Bytes> output_slot,
                       typed_output_slot.ToSlot<Bytes>());
      return std::make_unique<FormatBoundOperator>(
          format_spec_slot, arg_names_slot, std::move(arg_value_slots),
          output_slot);
    } else {
      ASSIGN_OR_RETURN(Slot<OptionalValue<Bytes>> output_slot,
                       typed_output_slot.ToSlot<OptionalValue<Bytes>>());
      FormatBoundOperator format_op(format_spec_slot, arg_names_slot,
                                    std::move(arg_value_slots),
                                    GetValueSubslotFromOptional(output_slot));
      return std::unique_ptr<BoundOperator>(new WhereAllBoundOperator(
          presence_slots, GetPresenceSubslotFromOptional(output_slot),
          std::move(format_op)));
    }
  }
};

}  // namespace

absl::StatusOr<OperatorPtr> PrintfOperatorFamily::DoGetOperator(
    absl::Span<const QTypePtr> input_types, QTypePtr output_type) const {
  if (input_types.empty()) {
    return OperatorNotDefinedError(kPrintfOperatorName, input_types,
                                   "expected at least 1 argument");
  }
  const QTypePtr result_type = BroadcastQType(input_types, GetQType<Bytes>());
  if (result_type == nullptr || IsArrayQType(result_type)) {
    return OperatorNotDefinedError(kPrintfOperatorName, input_types);
  }
  if (GetScalarQTypeOrNull(input_types[0]) != GetQType<Bytes>()) {
    return OperatorNotDefinedError(kPrintfOperatorName, input_types,
                                   "format_spec must have BYTES QType");
  }

  // Ensure remaining arguments are supported value types.
  for (const QTypePtr arg_type : input_types.subspan(1)) {
    RETURN_IF_ERROR(GetPrintfArgType(GetScalarQTypeOrNull(arg_type)).status());
  }

  return EnsureOutputQTypeMatches(
      OperatorPtr(std::make_unique<PrintfOperator>(input_types, result_type)),
      input_types, output_type);
}

absl::StatusOr<OperatorPtr> FormatOperatorFamily::DoGetOperator(
    absl::Span<const QTypePtr> input_types, QTypePtr output_type) const {
  if (input_types.size() <= 1) {
    return OperatorNotDefinedError(kFormatOperatorName, input_types,
                                   "expected at least 2 argument");
  }
  if (DecayOptionalQType(input_types[0]) != GetQType<Bytes>()) {
    return OperatorNotDefinedError(kFormatOperatorName, input_types,
                                   "format_spec must have BYTES QType");
  }
  if (input_types[1] != GetQType<Text>()) {
    return OperatorNotDefinedError(kFormatOperatorName, input_types,
                                   "arg_names  must have TEXT QType");
  }

  // Ensure remaining arguments are supported value types.
  bool has_optional_arg = IsOptionalQType(input_types[0]);
  for (size_t i = 2; i < input_types.size(); ++i) {
    QTypePtr value_type = input_types[i];
    if (IsOptionalQType(value_type)) {
      has_optional_arg = true;
      value_type = DecayOptionalQType(value_type);
    }
    RETURN_IF_ERROR(GetPrintfArgType(value_type).status());
  }

  // Construct format operator
  QTypePtr result_type =
      has_optional_arg ? GetQType<OptionalValue<Bytes>>() : GetQType<Bytes>();
  return EnsureOutputQTypeMatches(
      OperatorPtr(std::make_unique<FormatOperator>(input_types, result_type)),
      input_types, output_type);
}

}  // namespace arolla
