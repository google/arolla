# Scopes

A scope is a node in a tree that describes how a piece of work is nested: for
example a session, the requests in it, and the tasks each request runs. Code
running in a scope sends messages up, to whoever observes the scope or one of
its ancestors (progress, logs, resource usage), and receives messages sent down
to it (e.g. cancellation). Scopes carry no data of their own: names, kinds and
statuses are messages like any other.

This package is experimental, and its API may change.

## The tree and paths

`Scope(parent=...)` creates a child of `parent`; `Scope()` creates a root. Trees
live in memory, and a process can hold any number of them.

Each scope has an opaque string `id`, unique among its siblings. A scope is
addressed from one of its ancestors by a *path*: the tuple of ids from just
below the ancestor down to the scope. `()` is the ancestor itself. Paths are
relative, so the same scope has a different path from each ancestor.

## Sending messages

Messages are protobuf messages. Subscribers are callbacks registered on a scope
to receive the messages that reach it: `scope.subscribe_up(fn)` registers an
up-subscriber and `scope.subscribe_down(fn)` a down-subscriber. Each returns a
`Subscription`, whose `unsubscribe()` removes the callback. Subscribers receive
every message, whatever its type, and filter for themselves.

*   **Up.** `scope.send_up(msg)` calls the up-subscribers of `scope` and of each
    of its ancestors as `fn(path, msg)`, where `path` is the sender's path
    relative to the subscriber's scope.
*   **Down.** `scope.send_down(msg, path)` calls the down-subscribers of the
    single scope at `path` below `scope`, as `fn(msg)`. Neither the scopes in
    between nor the target's descendants receive it. A message for a path that
    leads nowhere is dropped, unless a bridge takes it (see below).

The path an up-subscriber receives is a valid `send_down()` path on its own
scope, so a subscriber can reply to the sender. Effects on a whole subtree, such
as cancelling it, are up to the receivers: e.g. each scope's cancellation
context can be chained to its parent's.

## Delivery rules

*   Delivery is synchronous, on the sender's thread.
*   Subscribers must not block.
*   Subscribers may send messages themselves; re-entrant calls are allowed.
*   A subscriber may be called once more after it unsubscribes, by a delivery
    that was already in progress.
*   Exceptions raised by subscribers are logged, not propagated to the sender.
*   Messages are shared with all subscribers without copying, so they are
    read-only once sent.

## Lifetime

A scope lives as long as it, or one of its descendants, is referenced: each
scope keeps its parent alive, but not its children, and subscriptions don't keep
their scope alive. A scope that is no longer referenced disappears from the
tree, and messages addressed to it are dropped.

Code that observes a tree, such as a store subscribed at its root, identifies
scopes by their paths. It never receives `Scope` objects, and should key its
state by path rather than keep scopes: a reference to a scope would keep it, and
all its ancestors, alive.

## Bridges

A bridge connects a scope to scopes outside its local subtree, most commonly to
the root of a tree in another process. The two directions are wired separately:

*   **Down.** A callback registered with `scope.attach_bridge(fn)` is called as
    `fn(path, msg)` for every message sent down to `scope` (with `path=()`), and
    for every message whose path continues below `scope` but not to a local
    child (with the rest of the path). The bridge forwards these to the other
    side, which delivers them with `send_down(msg, path)` from its root.
*   **Up.** The other side subscribes up at its root and forwards what it
    receives. The bridge re-emits each message at `scope` with
    `scope.relay_up(msg, path)`, so that observers of `scope` see it exactly as
    if the remote sender were a local descendant.

So the bridging scope and the remote root behave as a single node, and paths
pass through the bridge unchanged. The core doesn't enforce any of this:
`attach_bridge()` registers a plain callback, which may also be used for other
purposes, e.g. to count undeliverable messages.

## Extending scopes

Prefer to extend scopes by composition, i.e. by subscribing to them, rather than
by subclassing `Scope`. For example, the code that creates a scope can subscribe
the scope's cancellation context to its downward messages.
