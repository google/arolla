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

"""Module with expression related containers."""

from __future__ import annotations

import collections
import dataclasses
import inspect
from typing import Any, Collection, Iterable, Iterator, Mapping
import weakref

from arolla.abc import abc as arolla_abc

STANDARD_OPERATOR_NAMESPACES = (
    # go/keep-sorted start
    'annotation',
    'array',
    'bitwise',
    'bool',
    'core',
    'dict',
    'edge',
    'experimental',
    'math',
    'math.trig',
    'namedtuple',
    'py',
    'qtype',
    'random',
    'seq',
    'strings',
    # go/keep-sorted end
)


class LeafContainer:
  """Helper container to create leaves.

  Usage example:
    L = LeafContainer()
    leaf = L.key_of_the_leaf
  """

  __slots__ = ()

  __getattribute__ = staticmethod(arolla_abc.leaf)

  def __getitem__(self, leaf_key: str) -> arolla_abc.Expr:
    if not isinstance(leaf_key, str):
      raise TypeError(
          'Leaf key must be str, not {}.'.format(
              arolla_abc.get_type_name(type(leaf_key))
          )
      )
    return arolla_abc.leaf(leaf_key)


class PlaceholderContainer:
  """Helper container to create placeholders.

  Usage example:
    P = PlaceholderContainer()
    placeholder = P.key_of_the_placeholder
  """

  __slots__ = ()

  __getattribute__ = staticmethod(arolla_abc.placeholder)

  def __getitem__(self, placeholder_key: str) -> arolla_abc.Expr:
    if not isinstance(placeholder_key, str):
      raise TypeError(
          'Placeholder key must be str, not {}.'.format(type(placeholder_key))
      )
    return arolla_abc.placeholder(placeholder_key)


def _extract_all_namespaces(name: str) -> Iterator[str]:
  """Yields all namespace: 'a.b.name' -> 'a', 'a.b', 'a.b.name'."""
  if not name:
    return
  i = name.find('.')
  while i != -1:
    yield name[:i]
    i = name.find('.', i + 1)
  yield name


@dataclasses.dataclass(frozen=True, kw_only=True, slots=True)
class _OperatorsContainerCache:
  """A snapshot of the registered namespaces and operators."""

  revision_id: int
  namespaces: Collection[str]
  operators_by_prefix: Mapping[str, list[str]]


_EMPTY_OPERATORS_CONTAINER_CACHE = _OperatorsContainerCache(
    revision_id=0, namespaces=frozenset(), operators_by_prefix={}
)

# NOTE: The cache is replaced as a whole, so that concurrent readers always
# observe a consistent snapshot.
_operators_container_cache = _EMPTY_OPERATORS_CONTAINER_CACHE


def _clear_operators_container_cache() -> None:
  """Clears the operators container cache."""
  global _operators_container_cache
  _operators_container_cache = _EMPTY_OPERATORS_CONTAINER_CACHE


arolla_abc.cache_clear_callbacks.add(_clear_operators_container_cache)


def _get_operators_container_cache() -> _OperatorsContainerCache:
  """Returns an up-to-date operators container cache."""
  global _operators_container_cache
  cache = _operators_container_cache
  revision_id = arolla_abc.get_registry_revision_id()
  if revision_id == cache.revision_id:
    return cache
  namespaces = set()
  operators_by_prefix = collections.defaultdict(list)
  operator_names = arolla_abc.list_registered_operators()
  for name in operator_names:
    ns, sep, op_name = name.rpartition('.')
    namespaces.update(_extract_all_namespaces(ns))
    operators_by_prefix[ns + sep].append(op_name)
  namespaces.difference_update(operator_names)
  cache = _OperatorsContainerCache(
      revision_id=revision_id,
      namespaces=frozenset(namespaces),
      operators_by_prefix=dict(operators_by_prefix),
  )
  _operators_container_cache = cache
  return cache


# Weak references to all operator containers; used to clear their memoised
# attributes.
#
# NOTE: We don't use `weakref.WeakSet`: on Python <= 3.13, iterating over it
# isn't safe if an element is destroyed concurrently (which we cannot control).
# Instead, we rely on `D[x] = y`, `D.pop(x, None)`, and `D.copy()` being atomic
# (see https://docs.python.org/3.14/builtins/threadsafety.html).
_operators_container_refs: dict[weakref.ref[OperatorsContainer], None] = {}


def _discard_operators_container_ref(  # pylint: disable=dangerous-default-value
    container_ref: weakref.ref[OperatorsContainer],
    container_refs: dict[weakref.ref[OperatorsContainer], None] = (
        _operators_container_refs
    ),
) -> None:
  # NOTE: `container_refs` is bound at definition time, as the module globals
  # may already be cleared when a container is destroyed at shutdown.
  container_refs.pop(container_ref, None)


def _clear_operators_containers_memo() -> None:
  """Clears the memoised attributes of all operator containers."""
  container_refs = _operators_container_refs.copy()
  for container_ref in container_refs:
    container = container_ref()
    if container is not None:
      container.__dict__.clear()
      container._getitem_memo.clear()  # pylint: disable=protected-access


arolla_abc.cache_clear_callbacks.add(_clear_operators_containers_memo)


def _new_operators_container(
    prefix: str,
    visible_namespaces: Collection[str],
) -> OperatorsContainer:
  """Returns a new instance of OperatorsContainer."""
  result = object.__new__(OperatorsContainer)
  object.__setattr__(result, '_prefix', prefix)
  object.__setattr__(result, '_visible_namespaces', visible_namespaces)
  object.__setattr__(result, '_getitem_memo', {})
  _operators_container_refs[
      weakref.ref(result, _discard_operators_container_ref)
  ] = None
  return result


def get_namespace_doc(namespace: str) -> str | None:
  """Returns the docstring for a namespace, or None if not found.

  In Arolla, namespace docstrings are registered as dummy operators named
  `<namespace>.__doc__` whose docstring contains the namespace overview text.
  If no such operator is registered in the operator registry, lookup_operator
  raises LookupError.

  Args:
    namespace: The namespace string (e.g. 'math' or 'math.trig').

  Returns:
    The registered docstring, or None if not found.
  """
  if not namespace:
    return None
  try:
    return arolla_abc.lookup_operator(f'{namespace}.__doc__').getdoc()
  except LookupError:
    # Raised when no __doc__ operator was registered for this namespace.
    return None


def _format_signature(val: Any) -> str | None:
  """Returns the formatted signature for `val`, or None if not applicable.

  TypeError is raised when `val` is not callable (e.g. a sub-container or
  constant), ValueError is raised if inspect.signature cannot determine a valid
  signature, and RuntimeError is raised by Arolla if the operator's auxiliary
  binding policy is missing or not registered.

  Args:
    val: An object to inspect.

  Returns:
    The formatted signature string (e.g. '(a, b)'), or None.
  """
  try:
    return str(inspect.signature(val))
  except (TypeError, ValueError, RuntimeError):
    return None


def format_doc(name: str, obj: Any) -> str:
  """Formats a text representation for an operator container-like object.

  Args:
    name: The display name of the container (e.g. 'math' or '').
    obj: Any object supporting dir() and getattr().

  Returns:
    A text string.
  """
  reg_doc = get_namespace_doc(name)

  attrs = [k for k in dir(obj) if not k.startswith('_')]
  nested_namespaces = []
  operators = []

  for key in attrs:
    val = getattr(obj, key)
    sub_name = f'{name}.{key}' if name else key

    if isinstance(val, OperatorsContainer):
      doc = get_namespace_doc(sub_name)
      one_liner = doc.splitlines()[0].strip() if doc else ''
      if one_liner:
        nested_namespaces.append(f' - {key}: {one_liner}')
      else:
        nested_namespaces.append(f' - {key}')
    else:
      doc = ''
      if hasattr(val, 'getdoc'):
        doc = val.getdoc()
      elif hasattr(val, '__doc__'):
        doc = val.__doc__
      one_liner = doc.splitlines()[0].strip() if doc else ''
      sig = _format_signature(val) or ''
      if one_liner:
        operators.append(f' - {key}{sig}: {one_liner}')
      else:
        operators.append(f' - {key}{sig}')

  sections = []
  header = reg_doc or name
  if header:
    sections.append(header)
  if nested_namespaces:
    sections.append('Nested namespaces:\n' + '\n'.join(nested_namespaces))
  if operators:
    sections.append('Operators:\n' + '\n'.join(operators))

  return '\n\n'.join(sections)


class OperatorsContainer:
  """Helper container to create operations.

  Usage example:
    M = OperatorsContainer()
    plus_node = M.math.add(L.x, L.y)

  To associate a docstring with a namespace, register an operator named
  ``<namespace>.__doc__`` whose docstring contains the desired text.  The
  ``__doc__`` property of the container will then return that text.
  """

  __slots__ = (
      '__dict__',
      '__weakref__',
      '_getitem_memo',
      '_prefix',
      '_visible_namespaces',
  )

  _getitem_memo: dict[str, arolla_abc.RegisteredOperator]
  _prefix: str
  _visible_namespaces: Collection[str]

  def __new__(
      cls, *, unsafe_extra_namespaces: Iterable[str] = ()
  ) -> OperatorsContainer:
    """Returns an OperatorsContainer for specified modules.

    Builtin operators are always included.

    Args:
      unsafe_extra_namespaces: Namespaces to be supported by the container. This
        option should be used with caution, as it doesn't enforce the build
        dependencies on the module providing the operators.
    """
    visible_namespaces = set()
    for ns in unsafe_extra_namespaces:
      visible_namespaces.update(_extract_all_namespaces(ns))
    for ns in STANDARD_OPERATOR_NAMESPACES:
      visible_namespaces.update(_extract_all_namespaces(ns))
    return _new_operators_container('', frozenset(visible_namespaces))

  @property
  def __doc__(self) -> str | None:  # type: ignore[override]
    return format_doc(self._prefix[:-1], self)

  # TODO: Consider propagating arolla_abc.RegisteredOperator |
  # OperatorsContainer return type information without harming client-side
  # code readability too much.
  def __getattr__(
      self,
      key: str,
  ) -> Any:  #  arolla_abc.RegisteredOperator | OperatorsContainer
    """Returns an operator or a container of operators for an inner namespace.

    Args:
      key: A string key.
    """
    # assert name and '.' not in name  # avoid doing extra work here
    name = self._prefix + key
    if name in self._visible_namespaces:
      result = _new_operators_container(name + '.', self._visible_namespaces)
    elif arolla_abc.check_registered_operator_presence(name):
      result = arolla_abc.unsafe_make_registered_operator(name)
    else:
      raise AttributeError(f'{name!r} is not present in container')
    self.__dict__[key] = result  # Memoise the result.
    return result

  def __setattr__(self, key: str, value: Any) -> None:
    raise AttributeError(
        f'{type(self).__name__!r} object attribute {key!r} is read-only'
    )

  def __delattr__(self, key: str) -> None:
    raise AttributeError(
        f'{type(self).__name__!r} object attribute {key!r} is read-only'
    )

  def __getitem__(self, key: str) -> arolla_abc.RegisteredOperator:
    """Returns an operator."""
    result = self._getitem_memo.get(key)
    if result is not None:
      return result
    # assert name  # avoid doing extra work here
    name = self._prefix + key
    if arolla_abc.check_registered_operator_presence(name) and (
        '.' not in key or name.rpartition('.')[0] in self._visible_namespaces
    ):
      result = arolla_abc.unsafe_make_registered_operator(name)
      self._getitem_memo[key] = result
      return result
    raise LookupError(f'operator {name!r} is not present in container')

  def __dir__(self) -> list[str]:
    """Returns suggestions for the current prefix."""
    cache = _get_operators_container_cache()
    result = []
    for ns in self._visible_namespaces:
      if ns.startswith(self._prefix) and ns.find('.', len(self._prefix)) == -1:
        result.append(ns[len(self._prefix) :])
    result += cache.operators_by_prefix.get(self._prefix, [])
    return result

  def __bool__(self) -> bool:
    """Returns True if the container is non-empty."""
    if _get_operators_container_cache().operators_by_prefix.get(self._prefix):
      return True
    for ns in self._visible_namespaces:
      if ns.startswith(self._prefix):
        return True
    return False

  def __or__(self, other: OperatorsContainer) -> OperatorsContainer:
    """Returns a container with all operators from both containers."""
    if isinstance(other, OperatorsContainer):
      return _new_operators_container(
          self._prefix,
          frozenset(self._visible_namespaces)
          | frozenset(other._visible_namespaces),
      )
    return NotImplemented


class _CollectionOfAllNamespaces:
  """A helper type that exposes the namespaces of all registered operators."""

  def __contains__(self, namespace: str) -> bool:
    return namespace in _get_operators_container_cache().namespaces

  def __iter__(self) -> Iterator[str]:
    return iter(_get_operators_container_cache().namespaces)

  def __len__(self):
    raise NotImplementedError

  def __or__(self, _):
    return NotImplemented


_unsafe_operators_container = _new_operators_container(
    '', _CollectionOfAllNamespaces()
)


def unsafe_operators_container():
  """Returns a container of all loaded operators, regardless of namespace.

  Caution: This operators container does not track the build dependencies.
  This means that it cannot guarantee that all of the operators you need
  will be available. The availability of the operators depends on the current
  environment.
  """
  return _unsafe_operators_container
