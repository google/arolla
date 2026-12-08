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

import base64
import inspect
import re

from absl.testing import absltest
from absl.testing import parameterized
from arolla.abc import abc as arolla_abc
from arolla.s11n import s11n as arolla_s11n

l_x = arolla_abc.leaf('x')
p_x = arolla_abc.placeholder('x')
p_y = arolla_abc.placeholder('y')

unary_op = arolla_abc.unspecified()
binary_op = arolla_abc.make_lambda('x, unused_y', p_x)


class S11nTest(parameterized.TestCase):

  def test_dump_load_proto_many(self):
    container_proto = arolla_s11n.dump_proto_many(
        values=[unary_op, binary_op], exprs=[l_x, p_y]
    )
    self.assertIsInstance(container_proto, arolla_s11n.ContainerProto)
    (v0, v1), (e0, e1) = arolla_s11n.load_proto_many(container_proto)
    self.assertEqual(v0, unary_op)
    self.assertEqual(v1, binary_op)
    self.assertTrue(e0.equals(l_x))
    self.assertTrue(e1.equals(p_y))

  def test_dump_proto_many_signature(self):
    self.assertEqual(
        inspect.signature(arolla_s11n.dump_proto_many),
        inspect.signature(lambda values, exprs: None),
    )

  def test_load_proto_many_signature(self):
    self.assertEqual(
        inspect.signature(arolla_s11n.load_proto_many),
        inspect.signature(lambda container_proto, /: None),
    )

  def test_dump_load_proto_expr_set(self):
    container_proto = arolla_s11n.dump_proto_expr_set(
        dict(name1=l_x, name2=p_y)
    )
    self.assertIsInstance(container_proto, arolla_s11n.ContainerProto)
    expr_set = arolla_s11n.load_proto_expr_set(container_proto)
    self.assertCountEqual(expr_set.keys(), ['name1', 'name2'])
    self.assertTrue(expr_set['name1'].equals(l_x))
    self.assertTrue(expr_set['name2'].equals(p_y))

  def test_dump_load_proto_value(self):
    container_proto = arolla_s11n.dump_proto(unary_op)
    self.assertIsInstance(container_proto, arolla_s11n.ContainerProto)
    v = arolla_s11n.load_proto(container_proto)
    self.assertEqual(v, unary_op)

  def test_dump_load_proto_expr(self):
    container_proto = arolla_s11n.dump_proto(l_x)
    self.assertIsInstance(container_proto, arolla_s11n.ContainerProto)
    e = arolla_s11n.load_proto(container_proto)
    self.assertIsInstance(e, arolla_abc.Expr)
    self.assertTrue(e.equals(l_x))

  def test_dump_load_proto_type_error(self):
    with self.assertRaisesWithLiteralMatch(
        TypeError, 'expected a value or an expression, got x: object'
    ):
      arolla_s11n.dump_proto(object())  # pyrefly: ignore[bad-argument-type]

  def test_dump_load_proto_bad_count(self):
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 0 values and 0 expressions',
    ):
      arolla_s11n.load_proto(arolla_s11n.dump_proto_many([], []))
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 1 value and 2 expressions',
    ):
      arolla_s11n.load_proto(
          arolla_s11n.dump_proto_many([unary_op], [l_x, p_y])
      )

  def test_dumps_loads_many(self):
    data = arolla_s11n.dumps_many(
        values=[unary_op, binary_op], exprs=[l_x, p_y]
    )
    self.assertIsInstance(data, bytes)
    (v0, v1), (e0, e1) = arolla_s11n.loads_many(data)
    self.assertEqual(v0, unary_op)
    self.assertEqual(v1, binary_op)
    self.assertTrue(e0.equals(l_x))
    self.assertTrue(e1.equals(p_y))

  def test_dumps_loads_expr_set(self):
    data = arolla_s11n.dumps_expr_set(dict(name1=l_x, name2=p_y))
    self.assertIsInstance(data, bytes)
    expr_set = arolla_s11n.loads_expr_set(data)
    self.assertCountEqual(expr_set.keys(), ['name1', 'name2'])
    self.assertTrue(expr_set['name1'].equals(l_x))
    self.assertTrue(expr_set['name2'].equals(p_y))

  def test_dumps_loads_value(self):
    data = arolla_s11n.dumps(unary_op)
    self.assertIsInstance(data, bytes)
    v = arolla_s11n.loads(data)
    self.assertEqual(v, unary_op)

  def test_dumps_loads_expr(self):
    data = arolla_s11n.dumps(l_x)
    self.assertIsInstance(data, bytes)
    e = arolla_s11n.loads(data)
    self.assertIsInstance(e, arolla_abc.Expr)
    self.assertTrue(e.equals(l_x))

  def test_dumps_type_error(self):
    with self.assertRaisesWithLiteralMatch(
        TypeError, 'expected a value or an expression, got x: object'
    ):
      arolla_s11n.dumps(object())  # pyrefly: ignore[bad-argument-type]

  def test_loads_type_error(self):
    with self.assertRaises(TypeError):
      arolla_s11n.loads(object())  # pyrefly: ignore[bad-argument-type]

  def test_loads_bad_count(self):
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 0 values and 0 expressions',
    ):
      arolla_s11n.loads(arolla_s11n.dumps_many([], []))
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 1 value and 2 expressions',
    ):
      arolla_s11n.loads(arolla_s11n.dumps_many([unary_op], [l_x, p_y]))

  def test_loads_bad_data(self):
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'could not parse ContainerProto',
    ):
      arolla_s11n.loads_many(b'abc')

  def test_riegeli_dumps_loads_many(self):
    data = arolla_s11n.riegeli_dumps_many(
        values=[unary_op, binary_op], exprs=[l_x, p_y]
    )
    self.assertIsInstance(data, bytes)
    (v0, v1), (e0, e1) = arolla_s11n.riegeli_loads_many(data)
    self.assertEqual(v0, unary_op)
    self.assertEqual(v1, binary_op)
    self.assertTrue(e0.equals(l_x))
    self.assertTrue(e1.equals(p_y))

  def test_riegeli_dumps_loads_value(self):
    data = arolla_s11n.riegeli_dumps(unary_op)
    self.assertIsInstance(data, bytes)
    v = arolla_s11n.riegeli_loads(data)
    self.assertEqual(v, unary_op)

  def test_riegeli_dumps_loads_expr(self):
    data = arolla_s11n.riegeli_dumps(l_x)
    self.assertIsInstance(data, bytes)
    e = arolla_s11n.riegeli_loads(data)
    self.assertIsInstance(e, arolla_abc.Expr)
    self.assertTrue(e.equals(l_x))

  def test_riegeli_dumps_type_error(self):
    with self.assertRaisesWithLiteralMatch(
        TypeError, 'expected a value or an expression, got x: object'
    ):
      arolla_s11n.riegeli_dumps(object())  # pyrefly: ignore[bad-argument-type]
    with self.assertRaises(TypeError):
      arolla_s11n.riegeli_dumps(l_x, riegeli_options=object())  # pyrefly: ignore[bad-argument-type]

  def test_riegeli_dumps_invalid_options(self):
    with self.assertRaises(ValueError):
      arolla_s11n.riegeli_dumps(l_x, riegeli_options='unknown_parameter')

  def test_riegeli_loads_type_error(self):
    with self.assertRaises(TypeError):
      arolla_s11n.riegeli_loads(object())  # pyrefly: ignore[bad-argument-type]

  def test_riegeli_loads_bad_count(self):
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 0 values and 0 expressions',
    ):
      arolla_s11n.riegeli_loads(arolla_s11n.riegeli_dumps_many([], []))
    with self.assertRaisesWithLiteralMatch(
        ValueError,
        'expected a value or an expression, got 1 value and 2 expressions',
    ):
      arolla_s11n.riegeli_loads(
          arolla_s11n.riegeli_dumps_many([unary_op], [l_x, p_y])
      )

  def test_riegeli_loads_bad_data(self):
    with self.assertRaises(ValueError):
      arolla_s11n.riegeli_loads(b'abc')

  def test_riegeli_loads_unterminated(self):
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            'unable to read the next decoding step;'
            ' riegeli container is not properly terminated'
        ),
    ):
      arolla_s11n.riegeli_loads(
          arolla_s11n.riegeli_dumps(l_x, riegeli_options='uncompressed')[:-1]
      )

  def test_riegeli_loads_bad_decoding_step(self):
    with self.assertRaisesRegex(ValueError, re.escape('Corrupted')):
      arolla_s11n.riegeli_loads(
          arolla_s11n.riegeli_dumps(
              binary_op, riegeli_options='uncompressed'
          ).replace(b'OperatorV1Proto', b'OperatorV*Proto')
      )

  def test_riegeli_compression(self):
    e = l_x
    for _ in range(128):
      e = arolla_abc.bind_op(binary_op, e, e)
    uncompressed_data = arolla_s11n.riegeli_dumps(
        e, riegeli_options='uncompressed'
    )
    compressed_data = arolla_s11n.riegeli_dumps(e, riegeli_options='brotli:11')
    self.assertTrue(e.equals(arolla_s11n.riegeli_loads(uncompressed_data)))  # pyrefly: ignore[bad-argument-type]
    self.assertTrue(e.equals(arolla_s11n.riegeli_loads(compressed_data)))  # pyrefly: ignore[bad-argument-type]
    self.assertLess(len(compressed_data), len(uncompressed_data))

  def test_experimental_riegeli_loads_disallowed_codec(self):
    riegeli_data = base64.b85decode(
        b'gRgMW4TwrV0000000000KmY&$00000k-EY>l851`0000000000;hz)0>9NCda{vGU0000'
        b'00000000000KHH?jfKu9kRR910000004=<)8Z{>{8as&VX00000NB{r;00000a|Z+j3^x'
        b'w~07yviM=~`EGhuRXY;0jJb7gXAVQgu7VRUJ4ZeL?>WMyM>E>mM+Y+-U%F;H@EbZ;(Ycy'
        b'wiMb7^mGDh(I_qLS~03I$cz4@p2c0R'
    )
    (pi,), () = arolla_s11n.experimental_riegeli_loads_many(
        riegeli_data,
        allowed_decoders={
            'arolla.serialization_codecs.ScalarV1Proto.extension'
        },
    )
    self.assertEqual(repr(pi), '3.141592')
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            '[FAILED_PRECONDITION]'
            " codec 'arolla.serialization_codecs.ScalarV1Proto.extension'"
            ' is not allowed'
        ),
    ):
      arolla_s11n.experimental_riegeli_loads_many(
          riegeli_data, allowed_decoders=set()
      )

  def test_experimental_riegeli_loads_disable_infer_attributes(self):
    riegeli_data = base64.b85decode(
        b'gRgMW4TwrV0000000000KmY&$00000k-EY>l851`0000000000;hz)0>9NCda{vGU0000'
        b'00000000000VD>6`gY5VoqW}N^00000)I+31Gd~rqatHtb00000w*UYD00000a|;Lv95)'
        b'pNIVJ`I0Jj0R0q|2YH3~Cfa&K&GVJ>rJa%o{~X?kIFX>V>{V{c?-V{<N3V_|Gza#k@=a&'
        b'L5RE@gOhWo~n6Z*D3R7yzP@?}Z8rA_+WYcyMfQX>>jc0tf*zHwrawPyiTDaAk5~bZ<&h0'
        b'I(z&1FE9i+X);B8gpf1a%FTbc6DrSWpZI+Y-L|>aAk5~bZ>GZ1PBBW0zd@'
    )
    allowed_decoders = {
        'arolla.serialization_codecs.ScalarV1Proto.extension',
        'arolla.serialization_codecs.OperatorV1Proto.extension',
    }
    (), (expr,) = arolla_s11n.experimental_riegeli_loads_many(
        riegeli_data,
        allowed_decoders=allowed_decoders,
        infer_attributes=False,
    )
    self.assertIsInstance(expr.op, arolla_abc.RegisteredOperator)
    self.assertEqual(expr.op.display_name, 'secret.vulnerable_operator')
    # All node inputs have known attributes, but the node itself doesn't infer
    # the output qtype.
    self.assertTrue(all(x.qvalue is not None for x in expr.node_deps))
    self.assertIsNone(expr.qtype)

    with self.assertRaisesRegex(
        ValueError, re.escape("operator 'secret.vulnerable_operator' not found")
    ):
      arolla_s11n.experimental_riegeli_loads_many(
          riegeli_data, allowed_decoders=allowed_decoders
      )

  def test_experimental_list_registered_decoders(self):
    codec_names = arolla_s11n.experimental_list_registered_decoders()
    self.assertContainsSubset(
        {
            'arolla.serialization_codecs.OperatorV1Proto.extension',
            'arolla.serialization_codecs.ScalarV1Proto.extension',
        },
        codec_names,
    )

  @parameterized.named_parameters(
      ('proto', arolla_s11n.dump_proto_many, arolla_s11n.safer_load_proto_many),
      ('bytes', arolla_s11n.dumps_many, arolla_s11n.safer_loads_many),
      (
          'riegeli',
          arolla_s11n.riegeli_dumps_many,
          arolla_s11n.safer_riegeli_loads_many,
      ),
  )
  def test_safer_loads_many(self, dump_many, safer_load_many):
    data = dump_many(values=[unary_op, binary_op], exprs=[l_x, p_y])
    (v0, v1), (e0, e1) = safer_load_many(data)
    self.assertEqual(v0, unary_op)
    self.assertEqual(v1, binary_op)
    self.assertTrue(e0.equals(l_x))
    self.assertTrue(e1.equals(p_y))
    py_object = arolla_abc.PyObject(1, codec=arolla_s11n.PICKLE_PY_OBJECT_CODEC)
    with self.assertRaisesRegex(
        ValueError,
        re.escape(
            "codec 'arolla.python.PyObjectV1Proto.extension' is not allowed"
        ),
    ):
      safer_load_many(dump_many(values=[py_object], exprs=[]))

  @parameterized.named_parameters(
      ('proto', arolla_s11n.dump_proto, arolla_s11n.safer_load_proto),
      ('bytes', arolla_s11n.dumps, arolla_s11n.safer_loads),
      ('riegeli', arolla_s11n.riegeli_dumps, arolla_s11n.safer_riegeli_loads),
  )
  def test_safer_load(self, dump, safer_load):
    self.assertEqual(safer_load(dump(binary_op)), binary_op)
    self.assertTrue(safer_load(dump(l_x)).equals(l_x))  # pyrefly: ignore[missing-attribute]

  def test_safer_decoders_cover_registered_arolla_codecs(self):
    # Catches Arolla codecs added without updating the allowlist.
    registered_decoders = {
        name
        for name in arolla_s11n.experimental_list_registered_decoders()
        if name.startswith('arolla.serialization_codecs.')
    }
    self.assertContainsSubset(
        registered_decoders,
        arolla_s11n._SAFER_DECODERS,  # pylint: disable=protected-access
    )

  @parameterized.named_parameters(
      (
          'proto',
          arolla_s11n.dump_proto_many,
          arolla_s11n.experimental_load_proto_many,
      ),
      ('bytes', arolla_s11n.dumps_many, arolla_s11n.experimental_loads_many),
      (
          'riegeli',
          arolla_s11n.riegeli_dumps_many,
          arolla_s11n.experimental_riegeli_loads_many,
      ),
  )
  def test_experimental_loads_many(self, dump_many, experimental_load_many):
    data = dump_many(values=[unary_op, binary_op], exprs=[l_x, p_y])
    (v0, v1), (e0, e1) = experimental_load_many(
        data,
        allowed_decoders={
            'arolla.serialization_codecs.ScalarV1Proto.extension',
            'arolla.serialization_codecs.OperatorV1Proto.extension',
        },
    )
    self.assertEqual(v0, unary_op)
    self.assertEqual(v1, binary_op)
    self.assertTrue(e0.equals(l_x))
    self.assertTrue(e1.equals(p_y))
    with self.assertRaisesRegex(ValueError, re.escape('is not allowed')):
      experimental_load_many(data, allowed_decoders=set())


if __name__ == '__main__':
  absltest.main()
