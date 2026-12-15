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

import asyncio
import contextlib
import contextvars
import threading

from absl.testing import absltest
from arolla.experimental._scopes import scoping

from arolla.proto.testing import test_pb2

Scope = scoping.Scope
Cancel = test_pb2.Root
Delta = test_pb2.Inner


def _child() -> contextlib.AbstractContextManager[Scope]:
  return scoping.enter(Scope(parent=scoping.current_scope()))


class ScopeContextTest(absltest.TestCase):

  def test_nested_scopes_and_current_send_up(self):
    self.assertIsNone(scoping.current_scope())
    scoping.send_up(Delta(a=99))  # No-op outside any scope.

    events = []
    with _child() as session:
      self.assertIsNone(session.parent)  # No current scope: a root.
      session.subscribe_up(lambda p, m: events.append((p, m)))
      self.assertIs(scoping.current_scope(), session)
      scoping.send_up(Delta(a=10))

      with _child() as step:
        self.assertIs(scoping.current_scope(), step)
        self.assertIs(step.parent, session)
        scoping.send_up(Delta(a=25))

      self.assertIs(scoping.current_scope(), session)

    self.assertIsNone(scoping.current_scope())
    self.assertEqual(events, [((), Delta(a=10)), ((step.id,), Delta(a=25))])

  def test_detach_with_enter_none(self):
    seen = []
    outer = Scope()
    outer.subscribe_up(lambda _, m: seen.append(m))

    with scoping.enter(outer):
      with scoping.enter(None) as detached:
        self.assertIsNone(detached)
        self.assertIsNone(scoping.current_scope())
        scoping.send_up(Delta(a=100))  # Dropped.
        with _child() as independent:
          self.assertIsNone(independent.parent)

      self.assertIs(scoping.current_scope(), outer)
      scoping.send_up(Delta(a=5))

    self.assertEqual(seen, [Delta(a=5)])

  def test_out_of_order_exit_logs_and_repairs(self):
    cm1 = _child()
    s1 = cm1.__enter__()
    cm2 = _child()
    s2 = cm2.__enter__()
    self.assertIs(scoping.current_scope(), s2)

    with self.assertLogs(scoping.__name__, 'WARNING') as logs:
      cm1.__exit__(None, None, None)
    joined_logs = '\n'.join(logs.output)
    self.assertIn(s1.id, joined_logs)
    self.assertIn('out of order', joined_logs)

    self.assertIs(scoping.current_scope(), s2)
    cm2.__exit__(None, None, None)
    self.assertIsNone(scoping.current_scope())

  def test_enter_same_scope_twice(self):
    s = Scope()
    cm1 = scoping.enter(s)
    cm2 = scoping.enter(s)
    cm1.__enter__()
    cm2.__enter__()
    cm1.__exit__(None, None, None)
    self.assertIs(scoping.current_scope(), s)
    cm2.__exit__(None, None, None)
    self.assertIsNone(scoping.current_scope())

  def test_generator_closed_in_copied_context_leaves_copy_unchanged(self):
    def _gen():
      with _child() as s:
        yield s

    def _scenario() -> None:
      g = _gen()
      gen_scope = next(g)
      copied = contextvars.copy_context()  # E.g. a task created here.
      with self.assertLogs(scoping.__name__, 'WARNING') as logs:
        copied.run(g.close)
      self.assertIn('different context', '\n'.join(logs.output))
      self.assertIs(copied.run(scoping.current_scope), gen_scope)

    contextvars.Context().run(_scenario)
    self.assertIsNone(scoping.current_scope())

  def test_asyncio_task_isolation_and_inheritance(self):
    observed = []

    async def _worker(label: str) -> None:
      with _child() as s:
        await asyncio.sleep(0)
        observed.append((label, scoping.current_scope() is s))

    async def _child_task() -> Scope | None:
      return scoping.current_scope()

    async def _main() -> None:
      await asyncio.gather(_worker('a'), _worker('b'))
      with _child() as parent_run:
        inherited = await asyncio.create_task(_child_task())
        self.assertIs(inherited, parent_run)

    asyncio.run(_main())
    self.assertCountEqual(observed, [('a', True), ('b', True)])
    self.assertIsNone(scoping.current_scope())

  def test_unpropagated_thread_has_no_scope(self):
    seen = []
    thread_seen = []

    def _thread_body() -> None:
      thread_seen.append(scoping.current_scope())
      scoping.send_up(Delta(a=1))  # Dropped.

    with _child() as root:
      root.subscribe_up(lambda _, m: seen.append(m))
      t = threading.Thread(target=_thread_body)
      t.start()
      t.join(timeout=5.0)

    self.assertEqual(thread_seen, [None])
    self.assertEmpty(seen)

  def test_current_subscribe_down(self):
    noop_sub = scoping.subscribe_down(lambda _: None)  # No current scope.
    noop_sub.unsubscribe()

    got = []
    with _child() as parent:
      with _child() as worker:
        scoping.subscribe_down(got.append)
      parent.send_down(Cancel(str='parent'), ())  # Not the current scope.
      parent.send_down(Cancel(str='worker'), (worker.id,))

    self.assertEqual(got, [Cancel(str='worker')])


if __name__ == '__main__':
  absltest.main()
