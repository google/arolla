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

"""(Internal) Cancellation-aware locks and semaphores."""

import threading
from typing import Any

from arolla import arolla
from arolla.experimental._tasks import clib

Lock = clib.Lock


class Semaphore:
  """Cancellation-aware substitute for `threading.Semaphore`.

  When `acquire()` is called in a thread with an active Arolla cancellation
  context, it raises `ValueError` if the context is cancelled before or during
  the wait.

  Example:
    sem = arolla_tasks.Semaphore(4)
    with sem:
      ...
  """

  __slots__ = ('_condition', '_value')

  def __init__(self, value: int = 1):
    """Initializes the semaphore with `value` permits.

    Args:
      value: Initial number of permits. Must be non-negative.

    Raises:
      ValueError: If `value` is negative.
    """
    if value < 0:
      raise ValueError('semaphore initial value must be >= 0')
    # Uses a standard threading lock rather than the cancellation-aware Lock
    # above because Condition must re-acquire its lock even when the calling
    # context is cancelled, and this lock only guards brief counter updates.
    self._condition = threading.Condition(threading.Lock())
    self._value = value

  def _notify_all(self) -> None:
    with self._condition:
      self._condition.notify_all()

  def acquire(
      self, blocking: bool = True, timeout: float | None = None
  ) -> bool:
    """Acquires a permit, decrementing the internal counter by one.

    Args:
      blocking: If False, return immediately without blocking when no permit is
        available.
      timeout: Maximum time in seconds to wait for a permit, or None to wait
        indefinitely. Must be None when `blocking` is False.

    Returns:
      True if a permit was acquired, or False if `blocking` is False or
      `timeout` elapsed before a permit became available.

    Raises:
      ValueError: If `timeout` is given with `blocking=False`, or if the
        current cancellation context is cancelled before or during the wait.
    """
    if not blocking and timeout is not None:
      raise ValueError("can't specify timeout for non-blocking acquire")
    arolla.abc.raise_if_cancelled()

    with self._condition:
      if self._value > 0:
        self._value -= 1
        return True
      if not blocking:
        return False

    # Subscribing before acquiring self._condition avoids deadlock when the
    # context is already cancelled and invokes _notify_all synchronously.
    with (
        arolla.abc.subscribe_to_cancellation(self._notify_all),
        self._condition,
    ):
      self._condition.wait_for(
          lambda: self._value > 0 or arolla.abc.cancelled(),
          timeout=timeout,
      )
      arolla.abc.raise_if_cancelled()
      if self._value == 0:
        return False
      self._value -= 1
      return True

  def release(self, n: int = 1) -> None:
    """Releases `n` permits, incrementing the internal counter by `n`.

    Args:
      n: Number of permits to release. Must be at least 1.

    Raises:
      ValueError: If `n` is less than 1.
    """
    if n < 1:
      raise ValueError('n must be one or more')
    with self._condition:
      self._value += n
      self._condition.notify_all()

  def __enter__(self) -> bool:
    return self.acquire()

  def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
    del exc_type, exc_value, traceback
    self.release()
