# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Tests for CompiledExprLib python utilities."""

from absl.testing import absltest
from absl.testing import parameterized
from arolla import arolla
from arolla.codegen import clib
from arolla.codegen import compiled_expr_lib

M = arolla.M
L = arolla.L


class CompiledExprLibTest(parameterized.TestCase):

  @parameterized.parameters([
      (L.x, 'L.x'),
      (L.x + L.y, 'L.x + L.y'),
      (
          M.core.all(arolla.present(), arolla.types.ScalarToScalarEdge()),
          'M.core.all(present, <value of SCALAR_TO_SCALAR_EDGE>)',
      ),
  ])
  def test_get_expr_text(self, expr, expected_str):
    self.assertEqual(compiled_expr_lib.get_expr_text(expr), expected_str)

  def test_uses_incremental_builder(self):
    join_expr = M.strings.join(
        M.annotation.qtype(L.x, arolla.TEXT),
        M.annotation.qtype(L.y, arolla.TEXT),
    )
    join_data = clib.generate_operator_code(join_expr, True)
    join_rvalue = join_data.assignments[join_data.output_id].rvalue
    self.assertTrue(join_rvalue.uses_incremental_builder)
    self.assertFalse(join_rvalue.incremental_builder_pass_output_qtype)
    add_expr = M.annotation.qtype(L.a, arolla.INT32) + M.annotation.qtype(
        L.b, arolla.INT32
    )
    add_data = clib.generate_operator_code(add_expr, True)
    self.assertFalse(
        add_data.assignments[add_data.output_id].rvalue.uses_incremental_builder
    )

  def test_needs_attributes_header(self):
    add_expr = M.annotation.qtype(L.a, arolla.INT32) + M.annotation.qtype(
        L.b, arolla.INT32
    )
    add_data = clib.generate_operator_code(add_expr, True)
    self.assertFalse(compiled_expr_lib.needs_attributes_header([add_data]))

    export_expr = M.annotation.export_value(
        M.annotation.qtype(L.a, arolla.INT32),
        'x',
        M.annotation.qtype(L.b, arolla.INT32),
    )
    export_data = clib.generate_operator_code(export_expr, True)
    self.assertTrue(compiled_expr_lib.needs_attributes_header([export_data]))

  def test_needs_status_header(self):
    add_expr = M.annotation.qtype(L.a, arolla.INT32) + M.annotation.qtype(
        L.b, arolla.INT32
    )
    add_data = clib.generate_operator_code(add_expr, True)
    self.assertFalse(compiled_expr_lib.needs_status_header([add_data]))

    tuple_expr = M.core.make_tuple(
        M.annotation.qtype(L.a, arolla.INT32),
        M.annotation.qtype(L.b, arolla.INT32),
    )
    tuple_data = clib.generate_operator_code(tuple_expr, True)
    self.assertTrue(compiled_expr_lib.needs_status_header([tuple_data]))


if __name__ == '__main__':
  absltest.main()
