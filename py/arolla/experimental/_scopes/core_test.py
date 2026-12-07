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

import gc
import threading
import weakref

from absl.testing import absltest
from arolla.experimental._scopes import core
from google.protobuf import message

from arolla.proto.testing import test_pb2

Scope = core.Scope
Cancel = test_pb2.Root
Delta = test_pb2.Inner


class ScopeTest(absltest.TestCase):

  def test_send_up_paths_zero_copy_and_unsubscribe(self):
    root = Scope()
    mid = Scope(parent=root)
    leaf = Scope(parent=mid)
    seen = []
    sub = root.subscribe_up(lambda p, m: seen.append(('root', p, m)))
    mid.subscribe_up(lambda p, m: seen.append(('mid', p, m)))

    msg = Delta(a=7)
    other = Cancel(str='other type')
    leaf.send_up(msg)
    leaf.send_up(other)
    self.assertEqual(
        seen,
        [
            ('mid', (leaf.id,), msg),
            ('root', (mid.id, leaf.id), msg),
            ('mid', (leaf.id,), other),
            ('root', (mid.id, leaf.id), other),
        ],
    )
    self.assertIs(seen[0][2], msg)  # Zero-copy in-process.

    seen.clear()
    sub.unsubscribe()
    sub.unsubscribe()  # Idempotent.
    root.send_up(msg)
    self.assertEmpty(seen)

  def test_relay_up(self):
    root = Scope()
    stand_in = Scope(parent=root)
    seen = []
    root.subscribe_up(lambda p, m: seen.append((p, m)))
    stand_in.subscribe_up(lambda p, m: seen.append((p, m)))

    msg = Delta(a=1)
    stand_in.relay_up(msg, ('a', 'b'))
    self.assertEqual(
        seen, [(('a', 'b'), msg), ((stand_in.id, 'a', 'b'), msg)]
    )

  def test_send_down_delivers_to_target_only(self):
    root = Scope()
    mid = Scope(parent=root)
    leaf = Scope(parent=mid)
    got = []
    for name, s in (('root', root), ('mid', mid), ('leaf', leaf)):
      s.subscribe_down(lambda m, n=name: got.append((n, m)))
    bridged = []
    leaf.attach_bridge(lambda p, m: bridged.append(p))

    msg = Cancel(str='self')
    root.send_down(msg, ())
    self.assertEqual(got, [('root', msg)])  # Not its descendants.
    self.assertEmpty(bridged)

    got.clear()
    msg = Delta(a=2)  # Any message type.
    root.send_down(msg, (mid.id,))
    self.assertEqual(got, [('mid', msg)])  # Neither `root` nor `leaf`.
    self.assertEmpty(bridged)

    got.clear()
    msg = Cancel(str='leaf')
    root.send_down(msg, (mid.id, leaf.id))
    self.assertEqual(got, [('leaf', msg)])
    self.assertEqual(bridged, [()])  # The target's bridges get `()`.

    got.clear()
    bridged.clear()
    root.send_down(Cancel(str='lost'), ('unknown',))
    self.assertEmpty(got)  # Unroutable, no bridge: dropped.
    root.send_down(Cancel(str='remote'), (mid.id, leaf.id, 'x', 'y'))
    self.assertEmpty(got)
    self.assertEqual(bridged, [('x', 'y')])

  def test_up_path_is_the_way_back_down(self):
    root = Scope()
    leaf = Scope(parent=Scope(parent=Scope(parent=root)))
    got = []
    leaf.subscribe_down(got.append)
    root.subscribe_up(lambda p, _: root.send_down(Cancel(str='stop'), p))
    leaf.send_up(Delta(a=1))
    self.assertEqual(got, [Cancel(str='stop')])

    got.clear()
    leaf.subscribe_up(lambda p, _: leaf.send_down(Cancel(str='self'), p))
    leaf.send_up(Delta(a=2))
    self.assertEqual(got, [Cancel(str='self'), Cancel(str='stop')])

  def test_lifetime_follows_reachability(self):
    root = Scope()
    mid = Scope(parent=root)
    leaf = Scope(parent=mid)
    mid_id, leaf_id = mid.id, leaf.id
    mid_ref = weakref.ref(mid)
    del mid
    gc.collect()
    self.assertIsNotNone(mid_ref())  # Kept alive by `leaf`.

    got = []
    sub = leaf.subscribe_down(got.append)
    root.send_down(Cancel(str='reachable'), (mid_id, leaf_id))
    self.assertEqual(got, [Cancel(str='reachable')])

    del leaf
    gc.collect()
    self.assertIsNone(mid_ref())  # `sub` doesn't keep `leaf` alive.
    root.send_down(Cancel(str='gone'), (mid_id, leaf_id))
    self.assertEqual(got, [Cancel(str='reachable')])  # Dropped.
    sub.unsubscribe()  # A no-op once the scope is gone.

  def test_subscriber_exception_isolation_and_logging(self):
    root = Scope()
    seen_up = []
    seen_down = []
    bridged = []

    def _bad_up(unused_path: core.Path, unused_msg: message.Message) -> None:
      raise RuntimeError('up boom')

    def _bad_down(unused_msg: message.Message) -> None:
      raise RuntimeError('down boom')

    def _bad_bridge(
        unused_path: core.Path, unused_msg: message.Message
    ) -> None:
      raise RuntimeError('bridge boom')

    root.subscribe_up(_bad_up)
    root.subscribe_up(lambda p, m: seen_up.append(m))
    root.subscribe_down(_bad_down)
    root.subscribe_down(seen_down.append)
    root.attach_bridge(_bad_bridge)
    root.attach_bridge(lambda p, m: bridged.append(p))

    with self.assertLogs(core.__name__, 'ERROR') as logs:
      root.send_up(Delta(a=1))
      root.send_down(Cancel(str='go'), ())
    self.assertEqual(seen_up, [Delta(a=1)])
    self.assertEqual(seen_down, [Cancel(str='go')])
    self.assertEqual(bridged, [()])
    joined_logs = '\n'.join(logs.output)
    self.assertIn('up boom', joined_logs)
    self.assertIn('down boom', joined_logs)
    self.assertIn('bridge boom', joined_logs)

  def test_reentrant_unsubscribe_and_send_from_subscribers(self):
    root = Scope()
    child = Scope(parent=root)
    subs = []
    calls = 0
    seen = []

    def _once(unused_path: core.Path, unused_msg: message.Message) -> None:
      nonlocal calls
      calls += 1
      subs[0].unsubscribe()

    def _reentrant_up(unused_path: core.Path, msg: message.Message) -> None:
      seen.append(('up', msg))
      if msg == Delta(a=1):
        child.send_up(Delta(a=2))

    def _reentrant_down(msg: message.Message) -> None:
      seen.append(('down', msg))
      if msg == Cancel(str='first'):
        root.send_down(Cancel(str='second'), (child.id,))
        child.send_up(Delta(a=3))

    subs.append(root.subscribe_up(_once))
    root.subscribe_up(_reentrant_up)
    child.subscribe_down(_reentrant_down)

    root.send_up(Delta(a=1))
    self.assertEqual(calls, 1)
    root.send_down(Cancel(str='first'), (child.id,))
    self.assertEqual(
        seen,
        [
            ('up', Delta(a=1)),
            ('up', Delta(a=2)),
            ('down', Cancel(str='first')),
            ('down', Cancel(str='second')),
            ('up', Delta(a=3)),
        ],
    )

  def test_gc_finalizer_can_reenter_scope(self):
    # The garbage collector can run while a scope holds its lock and call a
    # finalizer that calls back into that scope on the same thread. To make
    # that deterministic, collect from a lookup that `send_down` makes under
    # the lock.
    parent = Scope()
    target = Scope(parent=parent)
    released = []
    parent.subscribe_up(lambda p, m: released.append(m))

    class _CollectingId(str):

      def __hash__(self) -> int:
        gc.collect()
        return super().__hash__()

    def _run() -> None:
      gc.disable()  # Only collect from inside the lock.
      try:
        for i in range(3):
          child = Scope(parent=parent)
          # A subscriber capturing its own scope: only cyclic GC frees it.
          child.subscribe_down(lambda m, scope=child: None)
          weakref.finalize(child, parent.send_up, Delta(a=i))
          del child
          parent.send_down(Cancel(str='tick'), (_CollectingId(target.id),))
      finally:
        gc.enable()

    thread = threading.Thread(target=_run, daemon=True)
    thread.start()
    thread.join(timeout=30)
    self.assertFalse(thread.is_alive(), 'Deadlocked re-entering a scope.')
    self.assertEqual(released, [Delta(a=0), Delta(a=1), Delta(a=2)])


if __name__ == '__main__':
  absltest.main()
