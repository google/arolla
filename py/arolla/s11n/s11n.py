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

"""A serialization prototype."""

from arolla.abc import abc as _arolla_abc
from arolla.s11n import clib as _arolla_s11n_clib
from arolla.s11n.py_object_codec import pickle_codec as _arolla_s11n_py_object_codec_pickle_codec
from arolla.s11n.py_object_codec import reference_codec as _arolla_s11n_py_object_codec_reference_codec
from arolla.s11n.py_object_codec import tools as _arolla_s11n_py_object_codec_tools

from arolla.proto import serialization_base_pb2 as _serialization_base_pb2

ContainerProto = _serialization_base_pb2.ContainerProto

# Encodes the given values and expressions into a proto container.
dump_proto_many = _arolla_s11n_clib.dump_proto_many

# Decodes values and expressions from the given proto container.
load_proto_many = _arolla_s11n_clib.load_proto_many

# Encodes a set of named expressions into the proto container.
dump_proto_expr_set = _arolla_s11n_clib.dump_proto_expr_set

# Decodes a set of named expressions from the given proto container.
load_proto_expr_set = _arolla_s11n_clib.load_proto_expr_set

# Encodes the given values and expressions into a bytes object.
dumps_many = _arolla_s11n_clib.dumps_many

# Decodes values and expressions from the given data.
loads_many = _arolla_s11n_clib.loads_many

# Encodes the given set of named expressions into a bytes object.
dumps_expr_set = _arolla_s11n_clib.dumps_expr_set

# Decodes a set of named expressions from the given data.
loads_expr_set = _arolla_s11n_clib.loads_expr_set

# Encodes multiple values and expressions into riegeli container data.
riegeli_dumps_many = _arolla_s11n_clib.riegeli_dumps_many

# Decodes values and expressions from riegeli container data.
riegeli_loads_many = _arolla_s11n_clib.riegeli_loads_many

# (experimental) Returns the names of all registered value decoders.
#
# NOTE: This function is not part of the "stable" API and is subject to change
# or removal without notice.
experimental_list_registered_decoders = (
    _arolla_s11n_clib.experimental_list_registered_decoders
)

# (experimental) Decodes values and expressions using only the codecs listed in
# `allowed_decoders`, optionally without inferring attributes for operator
# nodes.
#
# NOTE: These functions are not part of the "stable" API and are subject to
# change or removal without notice.
experimental_load_proto_many = _arolla_s11n_clib.experimental_load_proto_many
experimental_loads_many = _arolla_s11n_clib.experimental_loads_many
experimental_riegeli_loads_many = (
    _arolla_s11n_clib.experimental_riegeli_loads_many
)

# Decoders allowed by the `safer_*` functions: Arolla's own codecs.
# In particular, this excludes the codec for PY_OBJECT values, whose decoding
# can run arbitrary Python code (e.g. through pickle).
_SAFER_DECODERS = frozenset({
    # go/keep-sorted start
    'arolla.serialization_codecs.ArrayV1Proto.extension',
    'arolla.serialization_codecs.DecisionForestV1Proto.extension',
    'arolla.serialization_codecs.DenseArrayV1Proto.extension',
    'arolla.serialization_codecs.DerivedQTypeV1Proto.extension',
    'arolla.serialization_codecs.DictV1Proto.extension',
    'arolla.serialization_codecs.JaggedArrayShapeV1Proto.extension',
    'arolla.serialization_codecs.JaggedDenseArrayShapeV1Proto.extension',
    'arolla.serialization_codecs.ObjectsV1Proto.extension',
    'arolla.serialization_codecs.OperatorV1Proto.extension',
    'arolla.serialization_codecs.OptionalV1Proto.extension',
    'arolla.serialization_codecs.ScalarV1Proto.extension',
    'arolla.serialization_codecs.SequenceV1Proto.extension',
    'arolla.serialization_codecs.TupleV1Proto.extension',
    # go/keep-sorted end
})


def safer_load_proto_many(
    container_proto: ContainerProto, /
) -> tuple[list[_arolla_abc.QValue], list[_arolla_abc.Expr]]:
  """Decodes values and expressions, allowing only a limited set of codecs.

  Refuses data that needs any other codec, including the codec for PY_OBJECT
  values, whose decoding can run arbitrary Python code (e.g. through pickle).

  IMPORTANT: Restricting the codecs alone does NOT make decoding of untrusted
  data safe.

  Args:
    container_proto: The proto container to decode.

  Returns:
    A pair of lists: the first element is a list of values, the second is a list
    of expressions.
  """
  return experimental_load_proto_many(
      container_proto, allowed_decoders=_SAFER_DECODERS
  )


def safer_loads_many(
    data: bytes, /
) -> tuple[list[_arolla_abc.QValue], list[_arolla_abc.Expr]]:
  """Like `safer_load_proto_many()`, but decodes a serialized ContainerProto."""
  return experimental_loads_many(data, allowed_decoders=_SAFER_DECODERS)


def safer_riegeli_loads_many(
    data: bytes, /
) -> tuple[list[_arolla_abc.QValue], list[_arolla_abc.Expr]]:
  """Like `safer_load_proto_many()`, but decodes riegeli container data."""
  return experimental_riegeli_loads_many(data, allowed_decoders=_SAFER_DECODERS)


def _single_value_or_expr(
    values: list[_arolla_abc.QValue], exprs: list[_arolla_abc.Expr]
) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Returns the only value or expression, or raises if there isn't one."""
  if len(values) + len(exprs) != 1:
    raise ValueError(
        'expected a value or an expression, got'
        f' {len(values)} value{"" if len(values) == 1 else "s"} and'
        f' {len(exprs)} expression{"" if len(exprs) == 1 else "s"}'
    )
  if values:
    return values[0]
  return exprs[0]


def dump_proto(x: _arolla_abc.QValue | _arolla_abc.Expr, /) -> ContainerProto:
  """Encodes the given value or expression."""
  if isinstance(x, _arolla_abc.QValue):
    return dump_proto_many(values=(x,), exprs=())
  if isinstance(x, _arolla_abc.Expr):
    return dump_proto_many(values=(), exprs=(x,))
  raise TypeError(
      'expected a value or an expression, got x:'
      f' {_arolla_abc.get_type_name(type(x))}'
  )


def load_proto(
    container_proto: ContainerProto, /
) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression."""
  return _single_value_or_expr(*load_proto_many(container_proto))


def dumps(x: _arolla_abc.QValue | _arolla_abc.Expr, /) -> bytes:
  """Encodes the given value or expression."""
  if isinstance(x, _arolla_abc.QValue):
    return dumps_many(values=(x,), exprs=())
  if isinstance(x, _arolla_abc.Expr):
    return dumps_many(values=(), exprs=(x,))
  raise TypeError(
      'expected a value or an expression, got x:'
      f' {_arolla_abc.get_type_name(type(x))}'
  )


def loads(data: bytes, /) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression."""
  return _single_value_or_expr(*loads_many(data))


def riegeli_dumps(
    x: _arolla_abc.QValue | _arolla_abc.Expr, /, *, riegeli_options: str = ''
) -> bytes:
  """Encodes a single value or expression into a riegeli container.

  Args:
    x: The value or expression to serialize.
    riegeli_options: A string with riegeli/records writer options. See
      https://github.com/google/riegeli/blob/master/doc/record_writer_options.md
        for details. If not provided, default options will be used.

  Returns:
    A bytes object containing the serialized data in riegeli format.
  """
  if isinstance(x, _arolla_abc.QValue):
    return riegeli_dumps_many(
        values=(x,), exprs=(), riegeli_options=riegeli_options
    )
  if isinstance(x, _arolla_abc.Expr):
    return riegeli_dumps_many(
        values=(), exprs=(x,), riegeli_options=riegeli_options
    )
  raise TypeError(
      'expected a value or an expression, got x:'
      f' {_arolla_abc.get_type_name(type(x))}'
  )


def riegeli_loads(data: bytes, /) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression from riegeli container data."""
  return _single_value_or_expr(*riegeli_loads_many(data))


def safer_load_proto(
    container_proto: ContainerProto, /
) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression; see `safer_load_proto_many()`."""
  return _single_value_or_expr(*safer_load_proto_many(container_proto))


def safer_loads(data: bytes, /) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression; see `safer_loads_many()`."""
  return _single_value_or_expr(*safer_loads_many(data))


def safer_riegeli_loads(
    data: bytes, /
) -> _arolla_abc.QValue | _arolla_abc.Expr:
  """Decodes a single value or expression; see `safer_riegeli_loads_many()`."""
  return _single_value_or_expr(*safer_riegeli_loads_many(data))


# Interface for PY_OBJECT type codecs.
PyObjectCodecInterface = (
    _arolla_s11n_py_object_codec_tools.PyObjectCodecInterface
)

# Returns `codec_str` for a codec in the module with the class name.
make_py_object_codec_str = (
    _arolla_s11n_py_object_codec_tools.make_py_object_codec_str
)

# Returns `codec_str` for a codec class.
py_object_codec_str_from_class = (
    _arolla_s11n_py_object_codec_tools.py_object_codec_str_from_class
)

# Registers a PyObject codec into the `registry` module.
register_py_object_codec = (
    _arolla_s11n_py_object_codec_tools.register_py_object_codec
)

# PyObject serialization codec using object references.
ReferencePyObjectCodec = (
    _arolla_s11n_py_object_codec_reference_codec.ReferencePyObjectCodec
)

# PyObject serialization codec using pickle.
PICKLE_PY_OBJECT_CODEC = (
    _arolla_s11n_py_object_codec_pickle_codec.PICKLE_PY_OBJECT_CODEC
)
