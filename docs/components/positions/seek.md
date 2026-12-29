---
sidebar_position: 2
title: Seek
description: "A handler moves its whole subscription through the SeekHandle key; queued deliveries are dropped and replay starts at the target."
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Seek

A handler moves its whole subscription through the [`SeekHandle`](api:ruststream_pulsar::SeekHandle) key; queued deliveries are dropped and replay starts at the target.

`Ctx<SeekHandle>` binds a [`PulsarSeeker`](api:ruststream_pulsar::PulsarSeeker) for the subscription the delivery came from.
Its `seek(position)` takes a [`PulsarPosition`](./index.md), and the subscription reads on from there.
The seek moves the subscription, not one consumer: every topic and every partition it reads, and every consumer that shares it.
Deliveries already queued when the seek lands are dropped, so the handler never sees them.
While a seek is under way the subscription hands nothing out, and a seek that returns an error drops nothing.
The error can come after the server has moved the cursor: what was queued is still handed out, the replay follows, and a handler can see a message twice.
After a seek that succeeds, a handler can get a batch of the replay out of place, and then the replay in order.
The messages of that batch come again in it, except those the server already has an acknowledgement for.
Nothing is lost.
A delivery read before a successful seek is no longer settled: its `ack`, `nack` or delayed retry answers `Ok` and sends nothing.
So a handler that seeks to before its own message is given it again, whatever it returns.
Another instance on a shared subscription acknowledges what it holds as usual, and the seek cannot stop it.
A batch still being assembled is the exception: it closes with the deliveries it had taken.
A seek attaches a second consumer to the subscription for as long as it takes, so a limit the server puts on consumers per subscription has to leave room for one.
On an [`Exclusive`](../subscriptions/subscription-type.md) subscription it closes the delivering consumer first.
A seek refused there brings back from the server what was not acknowledged, and a handler can see a message twice.
On the other types a refused seek closes nothing.
While an exclusive subscription is closed, another instance waiting to attach can take it; [`Failover`](../subscriptions/subscription-type.md) is the type for a standby.
A seeker is a value, so a handler can keep it and move the subscription later from elsewhere, as the [PulsarPosition](./index.md) example does.
A seek after the service shut down, or once the subscription has ended, returns [`PulsarError::NotConnected`](api:ruststream_pulsar::PulsarError::NotConnected).
A kept seeker does not hold the subscription open: the next subscriber can take it.
A batch handler reaches the same key through its [`PulsarBatchContext`](../context/batch-context.md).
A position that has to apply on each boot belongs in [`start_at`](./start-at.md) instead.

[Replay and seeking](../../guides/replay.md) indexes every order again with a seek from the handler.

## Example

A job marked poisoned starts a run the producer knows to be unprocessable; the subscription jumps to the tip of the log past it.

<Tabs groupId="api">
<TabItem value="macros" label="Macros">

```rust reference="examples/pulsar_positions_seek.rs#seek"
```

</TabItem>
<TabItem value="manual" label="Manual">

```rust reference="examples/manual/pulsar_positions_seek.rs#seek"
```

</TabItem>
</Tabs>
