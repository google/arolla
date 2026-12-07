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

"""(Internal) Bidirectional hierarchical scopes; see README.md."""

from __future__ import annotations

from collections.abc import Callable
import logging
import os
import threading
from typing import Any
import weakref

from google.protobuf import message

_logger = logging.getLogger(__name__)

# Ids from just below a scope down to one of its descendants; `()` is the scope.
type Path = tuple[str, ...]


def _call_safe(fn: Callable[..., Any], *args: Any) -> None:
  try:
    fn(*args)
  except Exception:  # pylint: disable=broad-exception-caught
    _logger.exception('Scope subscriber %r failed', fn)


class Subscription:
  """Handle to unregister a subscriber.

  `unsubscribe()` is idempotent, and does nothing if the scope is gone. The
  subscriber may still be called once more by a delivery already in progress.
  """

  def __init__(self, unsubscribe: Callable[[], None] | None = None):
    self._unsubscribe = unsubscribe

  def unsubscribe(self) -> None:
    fn, self._unsubscribe = self._unsubscribe, None
    if fn is not None:
      fn()


class Scope:
  """A node in a scope tree.

  A scope keeps its parent alive, but not its children.

  Attributes:
    id: Opaque id, unique among the scope's siblings. Read-only.
    parent: The parent scope; `None` for a root. Read-only.
  """

  def __init__(self, *, parent: Scope | None = None):
    self.id: str = os.urandom(6).hex()
    self.parent: Scope | None = parent
    # Guards the containers below. Never held while calling subscribers.
    # Re-entrant: the garbage collector can run while it is held and call a
    # finalizer that calls back into this scope on the same thread.
    self._lock = threading.RLock()
    # Live local children by id. Weak, so children don't outlive their users.
    self._children: weakref.WeakValueDictionary[str, Scope] = (
        weakref.WeakValueDictionary()
    )
    # Up-subscribers `fn(path, msg)`.
    self._up: list[Callable[[Path, message.Message], Any]] = []
    # Down-subscribers `fn(msg)`.
    self._down: list[Callable[[message.Message], Any]] = []
    # Bridge callbacks `fn(path, msg)`.
    self._bridges: list[Callable[[Path, message.Message], Any]] = []
    if parent is not None:
      with parent._lock:
        parent._children[self.id] = self

  def send_up(self, msg: message.Message) -> None:
    """Delivers `msg` to the up-subscribers of this scope and its ancestors.

    Each subscriber receives this scope's path relative to its own scope.

    Args:
      msg: The message. It isn't copied, so don't mutate it afterwards.
    """
    self.relay_up(msg, ())

  def relay_up(self, msg: message.Message, path: Path) -> None:
    """Delivers `msg` upward as if sent by the scope at `path` below this one.

    For bridges re-emitting a message from the other side; subscribers can't
    tell it from a local one. `relay_up(msg, ())` is `send_up(msg)`.

    Args:
      msg: The message. It isn't copied, so don't mutate it afterwards.
      path: The original sender's path relative to this scope.
    """
    node = self
    while node is not None:
      # pylint: disable-next=protected-access
      for fn in node._snapshot(node._up):
        _call_safe(fn, path, msg)
      path = (node.id, *path)
      node = node.parent

  def send_down(self, msg: message.Message, path: Path) -> None:
    """Delivers `msg` to the scope at `path` below this one.

    `msg` is delivered to the down-subscribers and bridges (with `path=()`) of
    the target scope only. Neither the scopes between this one and the target
    nor the target's descendants receive it. If an id along `path` isn't a
    local child of the scope reached so far, the rest of the path goes to that
    scope's bridges, or is dropped if it has none.

    Args:
      msg: The message. It isn't copied, so don't mutate it afterwards.
      path: The target's path relative to this scope (`()`: this scope).
    """
    if not path:
      for fn in self._snapshot(self._down):
        _call_safe(fn, msg)
      for fn in self._snapshot(self._bridges):
        _call_safe(fn, (), msg)
      return
    with self._lock:
      child = self._children.get(path[0])
    if child is not None:
      child.send_down(msg, path[1:])
      return
    for fn in self._snapshot(self._bridges):
      _call_safe(fn, path, msg)

  def subscribe_up(
      self, fn: Callable[[Path, message.Message], Any]
  ) -> Subscription:
    """Calls `fn(path, msg)` for every message sent up to this scope.

    Args:
      fn: The subscriber; it must not block. `path` is the sender's path
        relative to this scope.

    Returns:
      A handle to unsubscribe, which doesn't keep this scope alive.
    """
    return self._add(self._up, fn)

  def subscribe_down(
      self, fn: Callable[[message.Message], Any]
  ) -> Subscription:
    """Calls `fn(msg)` for every message sent down to this scope.

    Args:
      fn: The subscriber; it must not block.

    Returns:
      A handle to unsubscribe, which doesn't keep this scope alive.
    """
    return self._add(self._down, fn)

  def attach_bridge(
      self, fn: Callable[[Path, message.Message], Any]
  ) -> Subscription:
    """Calls `fn(path, msg)` for the messages `send_down()` gives to bridges.

    See `send_down()` for which messages reach this scope's bridges, and with
    what `path`. Meant for bridges, which forward the messages to the other
    side, but nothing enforces that.

    Args:
      fn: The callback; it must not block.

    Returns:
      A handle to detach the callback, which doesn't keep this scope alive.
    """
    return self._add(self._bridges, fn)

  def _snapshot[T](self, registry: list[T]) -> tuple[T, ...]:
    with self._lock:
      return tuple(registry)

  def _add[T](self, registry: list[T], item: T) -> Subscription:
    """Appends `item` to `registry`; returns a handle that removes it."""
    with self._lock:
      registry.append(item)
    # Weak, so that holding the subscription doesn't keep this scope alive.
    scope_ref = weakref.ref(self)

    def _remove() -> None:
      scope = scope_ref()
      if scope is None:
        return  # The subscription went with the scope.
      with scope._lock:  # pylint: disable=protected-access
        if item in registry:
          registry.remove(item)

    return Subscription(_remove)
