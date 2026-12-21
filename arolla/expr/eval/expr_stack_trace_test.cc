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
#include "arolla/expr/eval/expr_stack_trace.h"

#include <utility>

#include "gmock/gmock.h"
#include "gtest/gtest.h"
#include "arolla/util/status_macros_backport.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "arolla/expr/annotation_utils.h"
#include "arolla/expr/expr.h"
#include "arolla/expr/testing/testing.h"

namespace arolla::expr {
namespace {

using ::absl_testing::StatusIs;
using ::arolla::testing::WithSourceLocationAnnotation;

TEST(DetailedStackTraceTest, AddTraceWithMultipleOperations) {
  ASSERT_OK_AND_ASSIGN(auto expr_a,
                       CallOp("core.equal", {Leaf("a"), Literal(1)}));
  ASSERT_OK_AND_ASSIGN(auto expr_b,
                       CallOp("core.equal", {Leaf("b"), Literal(1)}));
  ASSERT_OK_AND_ASSIGN(auto expr_c,
                       CallOp("core.equal", {Leaf("c"), Literal(1)}));
  ASSERT_OK_AND_ASSIGN(auto expr_d,
                       CallOp("core.equal", {Leaf("d"), Literal(1)}));
  ASSERT_OK_AND_ASSIGN(auto expr_e,
                       CallOp("core.equal", {Leaf("e"), Literal(1)}));

  ASSERT_OK_AND_ASSIGN(
      auto expr_a_with_location,
      WithSourceLocationAnnotation(expr_a, "aaa", "file.txt", 1, 5, "a"));
  ASSERT_OK_AND_ASSIGN(
      auto expr_b_with_location,
      WithSourceLocationAnnotation(expr_b, "bbb", "file.txt", 2, 5, "b"));
  ASSERT_OK_AND_ASSIGN(
      auto expr_c_with_location,
      WithSourceLocationAnnotation(expr_c, "ccc", "file.txt", 3, 5, "c"));
  ASSERT_OK_AND_ASSIGN(
      auto expr_d_with_location,
      WithSourceLocationAnnotation(expr_d, "ddd", "file.txt", 4, 5, "d"));

  DetailedExprStackTrace stack_trace;
  stack_trace.InitNode(expr_a_with_location);
  stack_trace.InitNode(expr_b_with_location);
  stack_trace.InitNode(expr_c_with_location);
  stack_trace.InitNode(expr_d_with_location);
  stack_trace.AddTrace(expr_b, expr_a);
  // Both expr_c and expr_d originate from expr_b.
  stack_trace.AddTrace(expr_c, expr_b);
  stack_trace.AddTrace(expr_d, expr_b);
  auto bound_stack_trace = stack_trace.StartBinding()();

  // Add more trace after the StartBinding call.
  stack_trace.AddTrace(expr_e, expr_d);

  bound_stack_trace->RegisterIp(11, expr_a);
  bound_stack_trace->RegisterIp(22, expr_b);
  bound_stack_trace->RegisterIp(33, expr_c);
  bound_stack_trace->RegisterIp(44, expr_d);
  bound_stack_trace->RegisterIp(55, expr_e);
  auto annotate_error = std::move(*bound_stack_trace).Finalize();

  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 11),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 22),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:2:5, in bbb\n"
                       "b\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 33),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:3:5, in ccc\n"
                       "c\n"
                       "\n"
                       "file.txt:2:5, in bbb\n"
                       "b\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 44),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:4:5, in ddd\n"
                       "d\n"
                       "\n"
                       "file.txt:2:5, in bbb\n"
                       "b\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 55),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:4:5, in ddd\n"
                       "d\n"
                       "\n"
                       "file.txt:2:5, in bbb\n"
                       "b\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 66),
              StatusIs(absl::StatusCode::kInvalidArgument, "error"));

  // Second binding.
  auto bound_stack_trace2 = stack_trace.StartBinding()();
  bound_stack_trace2->RegisterIp(99, expr_a);
  auto annotate_error2 = std::move(*bound_stack_trace2).Finalize();

  // IP 99 is only known to binding 2
  EXPECT_THAT(annotate_error2(absl::InvalidArgumentError("error"), 99),
              StatusIs(absl::StatusCode::kInvalidArgument,
                       "error\n"
                       "\n"
                       "file.txt:1:5, in aaa\n"
                       "a"));
  EXPECT_THAT(annotate_error(absl::InvalidArgumentError("error"), 99),
              StatusIs(absl::StatusCode::kInvalidArgument, "error"));

  // IP 11 is not known to binding 2
  EXPECT_THAT(annotate_error2(absl::InvalidArgumentError("error"), 11),
              StatusIs(absl::StatusCode::kInvalidArgument, "error"));
}

}  // namespace
}  // namespace arolla::expr
