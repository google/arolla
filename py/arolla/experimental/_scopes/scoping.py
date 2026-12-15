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

"""Tracks the current scope with `contextvars`; see README.md."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import contextlib
import contextvars
import dataclasses
import logging
from typing import Any

from arolla.experimental._scopes import core
from google.protobuf import message

Scope = core.Scope
Path = core.Path
Subscription = core.Subscription

_logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True, slots=True, eq=False)
class _Entry:
  """One `enter()`; compared by identity, so a scope can be entered twice."""

  scope: Scope | None


# Entries of the active `enter()` blocks in this context, innermost last. An
# exit removes its own entry by identity, wherever it is in the stack, and only
# in the context that entered it.
_STACK: contextvars.ContextVar[tuple[_Entry, ...]] = contextvars.ContextVar(
    'arolla_experimental_scopes_stack', default=()
)


def _scope_label(target: Scope | None) -> str:
  return 'None' if target is None else target.id


def current_scope() -> Scope | None:
  """Returns the current scope, or `None` if none is entered (or detached)."""
  stack = _STACK.get()
  return stack[-1].scope if stack else None


@contextlib.contextmanager
def enter[S: Scope | None](target: S) -> Iterator[S]:
  """Makes `target` the current scope in a `with` block (`None` detaches)."""
  entry = _Entry(target)
  token = _STACK.set((*_STACK.get(), entry))
  try:
    yield target
  finally:
    _exit(entry, token)


def _exit(entry: _Entry, token: contextvars.Token[tuple[_Entry, ...]]) -> None:
  """Removes `entry` if this is the context that pushed it; else just logs."""
  stack = _STACK.get()
  try:
    # Only checks that this is the entering context: a copy of it (e.g. a task
    # created inside the block) holds the same entries, but `reset()` raises
    # there. The value restored here is overwritten below.
    _STACK.reset(token)
  except ValueError:
    _logger.warning(
        'Scope %s exited in a different context than it was entered; the'
        ' entering context may still see it as current (close generators with'
        ' contextlib.closing() or aclosing())',
        _scope_label(entry.scope),
    )
    return
  if stack[-1] is entry:
    _STACK.set(stack[:-1])
    return
  _STACK.set(tuple(e for e in stack if e is not entry))
  _logger.warning(
      'Scope %s exited out of order (current=%s); repaired stack',
      _scope_label(entry.scope),
      _scope_label(stack[-1].scope),
  )


def send_up(msg: message.Message) -> None:
  """Sends `msg` up from `current_scope()` (dropped if there is none)."""
  if (cur := current_scope()) is not None:
    cur.send_up(msg)


def subscribe_down(fn: Callable[[message.Message], Any]) -> Subscription:
  """Subscribes on `current_scope()` (does nothing if there is none)."""
  if (cur := current_scope()) is not None:
    return cur.subscribe_down(fn)
  return Subscription()
