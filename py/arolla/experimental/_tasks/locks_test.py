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

from concurrent import futures
import inspect
import threading
import time

from absl.testing import absltest
from arolla import arolla
from arolla.experimental._tasks import locks


class LockTest(absltest.TestCase):

  def test_basic_acquire_release(self):
    lock = locks.Lock()
    lock.acquire()
    lock.release()

  def test_context_manager(self):
    lock = locks.Lock()
    with lock:
      pass

  def test_non_blocking_acquire(self):
    lock = locks.Lock()
    self.assertTrue(lock.acquire(blocking=False))
    self.assertFalse(lock.acquire(blocking=False))
    lock.release()
    self.assertTrue(lock.acquire(blocking=False))
    lock.release()

  def test_mutual_exclusion(self):
    n = 100
    lock = locks.Lock()

    barrier = threading.Barrier(n)
    next_a = 0
    next_b = 0

    def worker() -> None:
      nonlocal next_a, next_b
      barrier.wait()
      with lock:
        a = next_a
        b = next_b
        time.sleep(0.001)
        next_a = a + 1
        next_b = b + 1
      self.assertEqual(a, b)

    threads = [threading.Thread(target=worker) for _ in range(n)]
    for t in threads:
      t.start()
    for t in threads:
      t.join()
    self.assertEqual(next_a, n)
    self.assertEqual(next_b, n)

  @arolla.abc.add_default_cancellation_context
  def test_acquire_if_cancelled(self):
    lock = locks.Lock()
    cancellation_context = arolla.abc.current_cancellation_context()
    self.assertIsNotNone(cancellation_context)
    cancellation_context.cancel('Boom!')
    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      lock.acquire(blocking=False)
    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      lock.acquire(blocking=True)

  def test_acquire_if_cancelled_while_waiting(self):
    lock = locks.Lock()
    lock.acquire()
    started = threading.Event()
    cancellation_context = arolla.abc.CancellationContext()

    def worker():
      started.wait(1.0)
      time.sleep(0.05)
      cancellation_context.cancel('Boom!')

    threading.Thread(target=worker, daemon=True).start()

    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      started.set()
      arolla.abc.run_in_cancellation_context(cancellation_context, lock.acquire)

  def test_release_unlocked_lock(self):
    lock = locks.Lock()
    with self.assertRaisesWithLiteralMatch(
        RuntimeError, 'release unlocked lock'
    ):
      lock.release()

  @arolla.abc.add_default_cancellation_context
  def test_release_after_cancellation(self):
    lock = locks.Lock()
    with lock:
      cancellation_context = arolla.abc.current_cancellation_context()
      self.assertIsNotNone(cancellation_context)
      cancellation_context.cancel('Boom!')
    self.assertTrue(
        arolla.abc.run_in_cancellation_context(  # override "current" context
            None, lock.acquire, blocking=False
        )
    )

  def test_context_manager_exception_propagation(self):
    lock = locks.Lock()
    with self.assertRaisesRegex(RuntimeError, 'Boom!'):
      with lock:
        raise RuntimeError('Boom!')
    self.assertTrue(lock.acquire(blocking=False))

  def test_constructor_args_error(self):
    with self.assertRaises(TypeError):
      locks.Lock(1)  # pyrefly: ignore[bad-argument-count]
    with self.assertRaises(TypeError):
      locks.Lock(foo=1)  # pyrefly: ignore[unexpected-keyword]

  def test_signatures(self):
    lock = locks.Lock()
    self.assertEqual(
        inspect.signature(locks.Lock),
        inspect.signature(lambda: None),
    )
    self.assertEqual(
        inspect.signature(lock.acquire),
        inspect.signature(lambda blocking=True: None),
    )
    self.assertEqual(
        inspect.signature(lock.release),
        inspect.signature(lambda: None),
    )
    self.assertEqual(
        inspect.signature(lock.__enter__),
        inspect.signature(lambda: None),
    )
    self.assertEqual(
        inspect.signature(lock.__exit__),
        inspect.signature(lambda *exc_details: None),
    )


class SemaphoreTest(absltest.TestCase):

  def test_basic_acquire_release_and_context_manager(self):
    sem = locks.Semaphore(2)
    self.assertFalse(hasattr(sem, '__dict__'))
    self.assertTrue(sem.acquire())
    with sem:
      self.assertFalse(sem.acquire(blocking=False))
    self.assertTrue(sem.acquire(blocking=False))
    sem.release(2)
    self.assertTrue(sem.acquire(blocking=False))
    self.assertTrue(sem.acquire(blocking=False))
    self.assertFalse(sem.acquire(blocking=False))

  def test_initial_zero_and_validation(self):
    sem = locks.Semaphore(0)
    self.assertFalse(sem.acquire(blocking=False))
    sem.release()
    self.assertTrue(sem.acquire(blocking=False))

    with self.assertRaisesWithLiteralMatch(
        ValueError, 'semaphore initial value must be >= 0'
    ):
      locks.Semaphore(-1)
    with self.assertRaisesWithLiteralMatch(
        ValueError, "can't specify timeout for non-blocking acquire"
    ):
      sem.acquire(blocking=False, timeout=1.0)
    with self.assertRaisesWithLiteralMatch(ValueError, 'n must be one or more'):
      sem.release(0)

  def test_timeout(self):
    sem = locks.Semaphore(0)
    self.assertFalse(sem.acquire(timeout=0))
    self.assertFalse(sem.acquire(timeout=-1.0))
    t0 = time.monotonic()
    self.assertFalse(sem.acquire(timeout=0.05))
    self.assertGreaterEqual(time.monotonic() - t0, 0.04)

  def test_concurrency_cap(self):
    cap = 3
    sem = locks.Semaphore(cap)
    first_wave = threading.Barrier(cap, timeout=5.0)
    lock = threading.Lock()
    active = 0
    peak_active = 0

    def worker(idx: int) -> None:
      nonlocal active, peak_active
      with sem:
        with lock:
          active += 1
          peak_active = max(peak_active, active)
        if idx < cap:
          # First `cap` workers only proceed if all `cap` run concurrently.
          first_wave.wait()
        with lock:
          active -= 1

    with futures.ThreadPoolExecutor(max_workers=15) as pool:
      for f in [pool.submit(worker, i) for i in range(15)]:
        f.result(timeout=5.0)
    self.assertEqual(peak_active, cap)

  @arolla.abc.add_default_cancellation_context
  def test_acquire_if_cancelled(self):
    sem = locks.Semaphore(1)
    cancellation_context = arolla.abc.current_cancellation_context()
    self.assertIsNotNone(cancellation_context)
    cancellation_context.cancel('Boom!')
    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      sem.acquire(blocking=False)
    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      sem.acquire(blocking=True)
    with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
      sem.acquire(timeout=0)
    # Permit was never consumed.
    self.assertTrue(
        arolla.abc.run_in_cancellation_context(
            None, sem.acquire, blocking=False
        )
    )

  def test_cancelled_while_waiting_wakes_immediately_and_preserves_sibling(
      self,
  ):
    sem = locks.Semaphore(0)
    ctx = arolla.abc.CancellationContext()
    with futures.ThreadPoolExecutor(max_workers=2) as pool:
      cancelled = pool.submit(
          arolla.abc.run_in_cancellation_context,
          ctx,
          sem.acquire,
          timeout=3600.0,
      )
      sibling = pool.submit(sem.acquire)
      time.sleep(0.05)
      ctx.cancel('Boom!')
      # Cancelled waiter must wake up without needing a release().
      with self.assertRaisesWithLiteralMatch(ValueError, '[CANCELLED] Boom!'):
        cancelled.result(timeout=5.0)
      self.assertFalse(sibling.done())
      sem.release()
      self.assertTrue(sibling.result(timeout=5.0))

  @arolla.abc.add_default_cancellation_context
  def test_release_after_cancellation(self):
    sem = locks.Semaphore(1)
    with sem:
      cancellation_context = arolla.abc.current_cancellation_context()
      self.assertIsNotNone(cancellation_context)
      cancellation_context.cancel('Boom!')
    self.assertTrue(
        arolla.abc.run_in_cancellation_context(
            None, sem.acquire, blocking=False
        )
    )

  def test_context_manager_exception_propagation(self):
    sem = locks.Semaphore(1)
    with self.assertRaisesRegex(RuntimeError, 'Boom!'):
      with sem:
        raise RuntimeError('Boom!')
    self.assertTrue(sem.acquire(blocking=False))


if __name__ == '__main__':
  absltest.main()
