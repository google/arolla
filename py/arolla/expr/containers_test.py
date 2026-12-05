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

"""Tests for arolla.expr.containers."""

import inspect

from absl.testing import absltest
from arolla.abc import abc as arolla_abc
from arolla.expr import containers
from arolla.operators import operators_clib as _
from arolla.types import types as _


class ContainersTest(absltest.TestCase):

  def test_leaf_container(self):
    l = containers.LeafContainer()
    abc_leaf = l.abc
    self.assertTrue(abc_leaf.is_leaf)
    self.assertEqual(abc_leaf.leaf_key, 'abc')
    self.assertEqual(str(abc_leaf), 'L.abc')
    self.assertEqual(repr(abc_leaf), 'L.abc')
    self.assertEqual(arolla_abc.get_leaf_keys(abc_leaf), ['abc'])
    qwe_leaf = l.qwe
    self.assertTrue(qwe_leaf.is_leaf)
    self.assertEqual(qwe_leaf.leaf_key, 'qwe')
    self.assertEqual(str(qwe_leaf), 'L.qwe')
    self.assertEqual(repr(qwe_leaf), 'L.qwe')
    hello_leaf = l['Hello, World!']
    self.assertEqual(repr(hello_leaf), "L['Hello, World!']")

  def test_leaf_container_error(self):
    l = containers.LeafContainer()
    with self.assertRaisesRegex(TypeError, 'Leaf key must be str.*bytes.*'):
      _ = l[b'a']  # pyrefly: ignore[bad-index]

  def test_placeholder_container(self):
    p = containers.PlaceholderContainer()
    abc_placeholder = p.abc
    self.assertTrue(abc_placeholder.is_placeholder)
    self.assertEqual(abc_placeholder.placeholder_key, 'abc')
    self.assertEqual(str(abc_placeholder), 'P.abc')
    self.assertEqual(repr(abc_placeholder), 'P.abc')
    qwe_placeholder = p.qwe
    self.assertTrue(qwe_placeholder.is_placeholder)
    self.assertEqual(qwe_placeholder.placeholder_key, 'qwe')
    self.assertEqual(str(qwe_placeholder), 'P.qwe')
    self.assertEqual(repr(qwe_placeholder), 'P.qwe')
    non_identifier_placeholder = p['/@']
    self.assertTrue(non_identifier_placeholder.is_placeholder)
    self.assertEqual(non_identifier_placeholder.placeholder_key, '/@')
    self.assertEqual(str(non_identifier_placeholder), "P['/@']")
    self.assertEqual(repr(non_identifier_placeholder), "P['/@']")


class OperatorsContainerTest(absltest.TestCase):

  def test_getattr(self):
    m = containers.OperatorsContainer()
    self.assertIsInstance(m.math, containers.OperatorsContainer)
    self.assertIsInstance(m.math.add, arolla_abc.RegisteredOperator)
    self.assertIs(m.math.add, m.math.add)
    self.assertEqual(m.math.add, containers.OperatorsContainer().math.add)

  def test_getitem(self):
    m = containers.OperatorsContainer()
    with self.assertRaisesWithLiteralMatch(
        LookupError, "operator 'math' is not present in container"
    ):
      _ = m['math']
    self.assertIsInstance(m['math.add'], arolla_abc.RegisteredOperator)
    self.assertIs(m['math.add'], m['math.add'])
    self.assertEqual(m.math['add'], m['math.add'])

  def test_registration(self):
    reg_op_name = 'math.operators_container_test_registration_op_name'
    m = containers.OperatorsContainer()
    with self.assertRaisesWithLiteralMatch(
        LookupError, f'operator {reg_op_name!r} is not present in container'
    ):
      _ = m[reg_op_name]
    arolla_abc.register_operator(reg_op_name, m.math.add)
    _ = m[reg_op_name]  # no exception

  def test_cleared_caches(self):
    m = containers.OperatorsContainer()
    math_ns = m.math
    add_op = m.math.add
    getitem_add_op = m['math.add']
    arolla_abc.clear_caches()
    self.assertIsNot(m.math, math_ns)
    self.assertIsNot(math_ns.add, add_op)
    self.assertEqual(math_ns.add, add_op)
    self.assertIsNot(m['math.add'], getitem_add_op)
    self.assertEqual(m['math.add'], getitem_add_op)

  def test_unsafe_extra_namespaces(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=[
            'container_test_unsafe_extra_namespaces.test.test1',
            'container_test_unsafe_extra_namespaces.test2',
        ]
    )
    arolla_abc.register_operator(
        'container_test_unsafe_extra_namespaces.test.test1.op', m.math.add
    )
    arolla_abc.register_operator(
        'container_test_unsafe_extra_namespaces.test2.op', m.math.add
    )
    arolla_abc.register_operator(
        'container_test_unsafe_extra_namespaces.test3.op', m.math.add
    )
    self.assertIsInstance(
        m.container_test_unsafe_extra_namespaces.test,
        containers.OperatorsContainer,
    )
    self.assertIsInstance(
        m.container_test_unsafe_extra_namespaces.test.test1,
        containers.OperatorsContainer,
    )
    self.assertIsInstance(
        m.container_test_unsafe_extra_namespaces.test.test1.op,
        arolla_abc.RegisteredOperator,
    )
    self.assertIsInstance(
        m.container_test_unsafe_extra_namespaces.test2,
        containers.OperatorsContainer,
    )
    self.assertIsInstance(
        m.container_test_unsafe_extra_namespaces.test2.op,
        arolla_abc.RegisteredOperator,
    )
    with self.assertRaisesWithLiteralMatch(
        AttributeError,
        "'container_test_unsafe_extra_namespaces.test.DoesNotExist' is not"
        ' present in container',
    ):
      _ = m.container_test_unsafe_extra_namespaces.test.DoesNotExist
    with self.assertRaisesWithLiteralMatch(
        AttributeError,
        "'container_test_unsafe_extra_namespaces.test3' is not present in"
        ' container',
    ):
      _ = m.container_test_unsafe_extra_namespaces.test3.op

  def test_or(self):
    m1 = containers.OperatorsContainer(
        unsafe_extra_namespaces=[
            'container_test_or.test1',
        ]
    )
    m2 = containers.OperatorsContainer(
        unsafe_extra_namespaces=[
            'container_test_or.test2',
        ]
    )
    arolla_abc.register_operator('container_test_or.test1.op', m1.math.add)
    arolla_abc.register_operator('container_test_or.test2.op', m2.math.add)
    m = m1 | m2.container_test_or.test2
    self.assertIsInstance(m, containers.OperatorsContainer)
    self.assertIsInstance(
        m.container_test_or.test1.op, arolla_abc.RegisteredOperator
    )
    self.assertIsInstance(
        m.container_test_or.test2.op, arolla_abc.RegisteredOperator
    )

  def test_dir(self):
    m = containers.OperatorsContainer()
    self.assertIn('math', dir(m))
    self.assertIn('trig', dir(m.math))
    self.assertIn('sum', dir(m.math))
    self.assertNotIn('', dir(m))
    self.assertNotIn('', dir(m.math))
    self.assertNotIn('add2', dir(m.math))
    self.assertNotIn('xyz', dir(m.math))
    _ = arolla_abc.register_operator('math.add2', m.math.add)
    _ = arolla_abc.register_operator('math.xyz.add', m.math.add)
    self.assertIn('add2', dir(m.math))
    self.assertNotIn('xyz', dir(m.math))

  def test_unsafe_operators_container(self):
    m = containers.unsafe_operators_container()
    self.assertNotIn('foo', dir(m))
    with self.assertRaises(AttributeError):
      _ = m.foo
    arolla_abc.register_operator('foo.bar.op', m.math.add)
    self.assertIn('foo', dir(m))
    self.assertIn('bar', dir(m.foo))
    self.assertIn('op', dir(m.foo.bar))
    self.assertIsInstance(m.foo.bar.op, arolla_abc.RegisteredOperator)
    with self.assertRaises(AttributeError):
      _ = m.foo.op
    arolla_abc.register_operator('foo.op', m.math.add)
    self.assertIsInstance(m.foo.op, arolla_abc.RegisteredOperator)

  def test_namespace_and_operator_with_same_name(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['test_same_name.a']
    )
    arolla_abc.register_operator('test_same_name.a', m.math.add)
    arolla_abc.register_operator('test_same_name.a.b', m.math.add)
    # A declared namespace takes precedence over an operator.
    self.assertIsInstance(m.test_same_name.a, containers.OperatorsContainer)
    self.assertIsInstance(m.test_same_name.a.b, arolla_abc.RegisteredOperator)
    self.assertIsInstance(m['test_same_name.a'], arolla_abc.RegisteredOperator)
    # The unsafe container doesn't treat the names of operators as namespaces
    # (a generic operator keeps its overloads in the namespace named after it).
    unsafe_m = containers.unsafe_operators_container()
    self.assertIsInstance(
        unsafe_m.test_same_name.a, arolla_abc.RegisteredOperator
    )
    self.assertEqual(dir(unsafe_m.test_same_name), ['a'])
    self.assertIsInstance(
        (containers.OperatorsContainer() | unsafe_m).test_same_name.a,
        arolla_abc.RegisteredOperator,
    )

  def test_bool(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['container_test_bool.test']
    )
    self.assertTrue(m)
    self.assertTrue(m.math)
    self.assertTrue(m.math.add)
    self.assertTrue(m.container_test_bool)
    self.assertFalse(m.container_test_bool.test)
    unsafe_m = containers.unsafe_operators_container()
    self.assertTrue(unsafe_m)
    self.assertTrue(unsafe_m.math)
    self.assertTrue(unsafe_m.math.add)
    with self.assertRaises(AttributeError):
      _ = unsafe_m.container_test_bool

  def test_regression_unsafe_container_top_level_getitem_op(self):
    m = containers.OperatorsContainer()
    arolla_abc.register_operator(
        'test_regression_unsafe_container_top_level_getitem_op', m.math.add
    )
    _ = m['test_regression_unsafe_container_top_level_getitem_op']  # no error

  def test_setting_attributes_is_not_allowed(self):
    m = containers.OperatorsContainer()
    with self.assertRaises(AttributeError):
      m.foo = m.math.add  # pyrefly: ignore[missing-attribute]
    with self.assertRaises(AttributeError):
      m.math = m.math.add  # pyrefly: ignore[missing-attribute]
    with self.assertRaises(AttributeError):
      m.__doc__ = 'Some docstring.'  # pyrefly: ignore[read-only]
    with self.assertRaises(AttributeError):
      del m.math

  def test_doc_from_registered_operator(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['container_test_doc.ns']
    )
    doc_op = arolla_abc.make_lambda(
        '',
        arolla_abc.literal(arolla_abc.UNSPECIFIED),
        name='container_test_doc.ns.__doc__',
        doc='My namespace docstring.',
    )
    arolla_abc.register_operator('container_test_doc.ns.__doc__', doc_op)
    self.assertEqual(m.container_test_doc.ns.__doc__, 'My namespace docstring.')
    self.assertEqual(
        inspect.getdoc(m.container_test_doc.ns), 'My namespace docstring.'
    )

  def test_doc_none_when_unregistered(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['container_test_doc_none.ns']
    )
    self.assertEqual(
        m.container_test_doc_none.ns.__doc__, 'container_test_doc_none.ns'
    )

  def test_doc_in_dir(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['container_test_doc_dir.ns']
    )
    doc_op = arolla_abc.make_lambda(
        '',
        arolla_abc.literal(arolla_abc.UNSPECIFIED),
        name='container_test_doc_dir.ns.__doc__',
        doc='docstring',
    )
    arolla_abc.register_operator('container_test_doc_dir.ns.__doc__', doc_op)
    arolla_abc.register_operator(
        'container_test_doc_dir.ns.real_op', m.math.add
    )
    listing = dir(m.container_test_doc_dir.ns)
    self.assertIn('real_op', listing)
    self.assertIn('__doc__', listing)

  def test_format_doc(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=['container_test_repr.ns']
    )
    op1_with_doc = arolla_abc.make_lambda(
        'x',
        arolla_abc.placeholder('x'),
        name='container_test_repr.ns.op1',
        doc='Op 1 docstring.',
    )
    arolla_abc.register_operator('container_test_repr.ns.op1', op1_with_doc)
    op2_no_doc = arolla_abc.make_lambda(
        'x',
        arolla_abc.placeholder('x'),
        name='container_test_repr.ns.op2',
    )
    arolla_abc.register_operator('container_test_repr.ns.op2', op2_no_doc)

    c_ns = m.container_test_repr.ns
    self.assertEqual(
        c_ns.__doc__,
        'container_test_repr.ns\n\n'
        'Operators:\n'
        ' - op1(x): Op 1 docstring.\n'
        ' - op2(x)',
    )

    c_root = containers.OperatorsContainer()
    root_doc = c_root.__doc__
    self.assertIsNotNone(root_doc)
    self.assertTrue(root_doc.startswith('Nested namespaces:\n'))
    self.assertIn(' - math', root_doc)

  def test_format_doc_mixed_namespaces_and_operators(self):
    m = containers.OperatorsContainer(
        unsafe_extra_namespaces=[
            'container_test_mixed.ns',
            'container_test_mixed.ns.sub_ns',
        ]
    )
    ns_doc_op = arolla_abc.make_lambda(
        '',
        arolla_abc.literal(arolla_abc.UNSPECIFIED),
        name='container_test_mixed.ns.__doc__',
        doc='Mixed namespace docstring.',
    )
    arolla_abc.register_operator('container_test_mixed.ns.__doc__', ns_doc_op)
    sub_doc_op = arolla_abc.make_lambda(
        '',
        arolla_abc.literal(arolla_abc.UNSPECIFIED),
        name='container_test_mixed.ns.sub_ns.__doc__',
        doc='Sub namespace docstring.',
    )
    arolla_abc.register_operator(
        'container_test_mixed.ns.sub_ns.__doc__', sub_doc_op
    )
    op = arolla_abc.make_lambda(
        'a, b',
        arolla_abc.placeholder('a'),
        name='container_test_mixed.ns.my_op',
        doc='My op docstring.',
    )
    arolla_abc.register_operator('container_test_mixed.ns.my_op', op)

    c_ns = m.container_test_mixed.ns
    self.assertEqual(
        c_ns.__doc__,
        'Mixed namespace docstring.\n\n'
        'Nested namespaces:\n'
        ' - sub_ns: Sub namespace docstring.\n\n'
        'Operators:\n'
        ' - my_op(a, b): My op docstring.',
    )


if __name__ == '__main__':
  absltest.main()
