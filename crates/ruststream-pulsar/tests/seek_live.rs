//! Repositioning a live consumer while deliveries are in flight.
//!
//! The subject is the driver task between the client's consumer and the handlers, so these drive
//! the subscriber's stream the way a single worker does: it is not polled while a handler runs.

use std::pin::pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::{
    HeaderMap, IncomingMessage, OutgoingMessage, Publisher, Seekable, Seeker, Settle, Subscriber,
};
use ruststream_pulsar::{
    ConnectedPulsarBroker, PulsarError, PulsarMessage, PulsarPosition, PulsarSubscription,
    SubscriptionType,
};
use tokio::time::{Instant, sleep, timeout};

use crate::live::proxy::{FaultProxy, UNREADABLE};
use crate::live::{RECV_TIMEOUT, admin, connect, test_url, unique};

/// How long an operation that a healthy broker answers at once may take before it counts as
/// stuck. A seek is one command and a resubscribe.
const BOUND: Duration = Duration::from_secs(20);

/// Well inside the client's receive queue.
const FITS: usize = 200;

async fn publish_numbered(
    broker: &ConnectedPulsarBroker,
    topic: &str,
    range: std::ops::Range<usize>,
) {
    let publisher = broker.publisher();
    futures::stream::iter(range)
        .map(|n| {
            let publisher = &publisher;
            async move {
                publisher
                    .publish(OutgoingMessage::new(topic, n.to_string().as_bytes()), None)
                    .await
                    .expect("publish succeeds");
            }
        })
        .buffered(100)
        .collect::<()>()
        .await;
}

async fn next(
    stream: &mut (impl Stream<Item = Result<PulsarMessage, PulsarError>> + Unpin),
) -> PulsarMessage {
    timeout(RECV_TIMEOUT, stream.next())
        .await
        .expect("a delivery arrives")
        .expect("the stream is open")
        .expect("the delivery is ok")
}

/// How long a subscription stays silent before it counts as drained.
const QUIET: Duration = Duration::from_secs(5);

fn number(message: &PulsarMessage) -> usize {
    std::str::from_utf8(message.payload())
        .expect("utf8")
        .parse()
        .expect("a number")
}

/// Everything a subscription hands out until it falls silent, acknowledged.
async fn drain_quiet(
    stream: &mut (impl Stream<Item = Result<PulsarMessage, PulsarError>> + Unpin),
) -> Vec<usize> {
    let mut seen = Vec::new();
    while let Ok(Some(item)) = timeout(QUIET, stream.next()).await {
        let message = item.expect("the delivery is ok");
        seen.push(number(&message));
        message.ack().await.expect("ack succeeds");
    }
    seen
}

/// Waits until the broker has handed the consumer everything it is going to: the counter stops.
async fn dispatch_settles(topic: &str, subscription: &str) -> u64 {
    let mut last = 0;
    let mut still = 0;
    timeout(Duration::from_secs(60), async {
        while still < 4 {
            sleep(Duration::from_millis(500)).await;
            let now = admin::subscription_stats(topic, subscription).await["msgOutCounter"]
                .as_u64()
                .unwrap_or_default();
            if now == last && now > 0 {
                still += 1;
            } else {
                still = 0;
                last = now;
            }
        }
    })
    .await
    .expect("dispatch settles");
    last
}

/// Publishes `backlog` messages to a subscription whose stream is not polled, takes the first and
/// seeks: the handler of a single worker.
async fn seek_over_backlog(
    sub_type: SubscriptionType,
    backlog: usize,
    name: &str,
) -> Option<Result<(), PulsarError>> {
    let url = test_url()?;
    let broker = connect(&url).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(
            PulsarSubscription::new(&topic, &subscription).subscription_type(sub_type),
        )
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..backlog).await;
    let out = dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    let _held = next(&mut stream).await;

    let answer = timeout(BOUND, seeker.seek(PulsarPosition::earliest())).await;
    let after = admin::subscription_stats(&topic, &subscription).await;
    eprintln!(
        "{sub_type:?} backlog {backlog}: broker dispatched {out} before the seek, seek {}, after: {} consumers, msgOutCounter {}",
        if answer.is_ok() { "answered" } else { "STUCK" },
        after["consumers"].as_array().map_or(0, Vec::len),
        after["msgOutCounter"],
    );
    Some(answer.unwrap_or_else(|_| {
        panic!("seek did not resolve in {BOUND:?} ({sub_type:?}, backlog {backlog})")
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_over_a_backlog_inside_the_receive_queue_resolves() {
    if let Some(result) = seek_over_backlog(SubscriptionType::Shared, FITS, "p5-fits").await {
        result.expect("seek succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_on_a_failover_subscription_resolves() {
    if let Some(result) = seek_over_backlog(SubscriptionType::Failover, FITS, "p5-fail").await {
        result.expect("seek succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_on_a_key_shared_subscription_resolves() {
    if let Some(result) = seek_over_backlog(SubscriptionType::KeyShared, FITS, "p5-key").await {
        result.expect("seek succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_discards_what_the_client_had_prefetched() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("p4-latest");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    let mut stream = pin!(subscriber.stream());
    publish_numbered(&broker, &topic, 0..500).await;
    dispatch_settles(&topic, &subscription).await;
    let _held = next(&mut stream).await;

    timeout(BOUND, seeker.seek(PulsarPosition::latest()))
        .await
        .expect("seek resolves")
        .expect("seek succeeds");
    publish_numbered(&broker, &topic, 500..501).await;

    assert_eq!(number(&next(&mut stream).await), 500);
}

/// The client's old consumer reconnects after the seek and may take a part of the replay before it
/// is dropped; what it took comes back to the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_back_replays_every_message_once() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    for round in 0..3 {
        let topic = unique(&format!("p4-back{round}"));
        let subscription = unique("sub");
        let mut subscriber = broker
            .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        publish_numbered(&broker, &topic, 0..900).await;
        dispatch_settles(&topic, &subscription).await;
        let mut stream = pin!(subscriber.stream());
        for _ in 0..400 {
            next(&mut stream).await.ack().await.expect("ack");
        }

        timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
            .await
            .expect("seek resolves")
            .expect("seek succeeds");

        let mut seen = drain_quiet(&mut stream).await;
        seen.sort_unstable();
        assert_eq!(seen, (0..900).collect::<Vec<_>>());
    }
}

/// A hundred messages are dispatched to a subscription whose first delivery is in a handler; the
/// rest of them, the handler's subscription still hands out.
async fn what_follows_a_seek(refused: bool, name: &str) {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..100).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");

    if refused {
        proxy.refuse_the_next_seek();
        let answer = timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
            .await
            .expect("seek resolves");
        eprintln!("{name}: {answer:?}");
        assert!(answer.is_err(), "the broker took the seek");
    }

    let mut seen = drain_quiet(&mut stream).await;
    seen.sort_unstable();
    assert_eq!(seen, (1..100).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_delivers_everything_it_was_sent() {
    what_follows_a_seek(false, "p1-control").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_loses_nothing_that_was_buffered() {
    what_follows_a_seek(true, "p1-refused").await;
}

/// The broker moves the cursor and the client then fails to open its new consumer, so the seek
/// reports an error: what was buffered is handed out. The seek goes to the end of the log, so
/// nothing but the buffer can still bring those messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_that_fails_after_the_cursor_moved_loses_nothing() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p1-moved");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..100).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");

    proxy.refuse_new_consumers();
    let answer = timeout(BOUND, seeker.seek(PulsarPosition::latest()))
        .await
        .expect("seek resolves");
    answer.expect_err("the new consumer opened");
    let stats = admin::subscription_stats(&topic, &subscription).await;
    assert_eq!(stats["msgBacklog"], 0, "the broker did not move the cursor");

    let mut seen = drain_quiet(&mut stream).await;
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen, (1..100).collect::<Vec<_>>());
}

/// A stream polled beside a seek: nothing is handed out while the seek is under way, and the
/// answer wakes the stream, which hands out what it held back once the seek is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stream_polled_beside_a_refused_seek_holds_its_deliveries_until_the_answer() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p1-held");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..100).await;
    dispatch_settles(&topic, &subscription).await;

    proxy.refuse_the_next_seek();
    proxy.stall_the_next_seek(Duration::from_secs(3));
    // A task of its own: only the stream's own waker brings it back.
    let reader = tokio::spawn(async move {
        let mut stream = pin!(subscriber.stream());
        next(&mut stream).await.ack().await.expect("ack");
        sleep(Duration::from_secs(1)).await;
        let early = timeout(Duration::from_secs(1), stream.next()).await;
        assert!(early.is_err(), "a delivery was handed out during the seek");
        let first = next(&mut stream).await;
        let handed_out = Instant::now();
        let mut seen = vec![number(&first)];
        first.ack().await.expect("ack succeeds");
        seen.extend(drain_quiet(&mut stream).await);
        (seen, handed_out)
    });
    // The reader acknowledges its first delivery before the seek starts.
    sleep(Duration::from_millis(500)).await;
    let answer = seeker.seek(PulsarPosition::earliest()).await;
    let answered = Instant::now();
    assert!(answer.is_err(), "the broker took the seek");

    let (mut seen, handed_out) = reader.await.expect("the reader finishes");
    let waited = handed_out.saturating_duration_since(answered);
    assert!(
        waited < Duration::from_secs(2),
        "the stream woke after {waited:?}"
    );
    seen.sort_unstable();
    assert_eq!(seen, (1..100).collect::<Vec<_>>());
}

/// Puts on `topic` a message the proxy breaks on its way to the consumer, which then fails to
/// read it.
async fn publish_undecodable(broker: &ConnectedPulsarBroker, topic: &str) {
    let mut headers = HeaderMap::new();
    headers.insert(UNREADABLE.0, UNREADABLE.1);
    broker
        .publisher()
        .publish(
            OutgoingMessage::new(topic, b"unreadable").with_headers(headers),
            None,
        )
        .await
        .expect("publish succeeds");
}

/// `before` good messages, then one more when `unreadable`. The handler of one worker holds
/// the first and acknowledges it, and the stream is not polled until the acknowledgement is done.
async fn ack_beside_a_receive_error(before: usize, unreadable: bool, name: &str) {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    publish_numbered(&publisher, &topic, 0..before).await;
    if unreadable {
        publish_undecodable(&publisher, &topic).await;
    }
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    let first = next(&mut stream).await;
    // Lets the driver take the next item off the client, now that the channel has a place.
    sleep(Duration::from_secs(1)).await;

    let answered = timeout(BOUND, first.ack()).await;

    let mut errors = 0;
    while let Ok(Some(item)) = timeout(QUIET, stream.next()).await {
        errors += usize::from(item.is_err());
    }
    assert_eq!(
        errors,
        usize::from(unreadable),
        "the receive error reaches the stream"
    );
    assert!(
        answered.is_ok(),
        "the ack did not resolve in {BOUND:?}: the driver waits for room in the channel"
    );
}

/// The client gives up on a consumer while the channel is full: the notice that the stream ended
/// waits for room, and the settlement is served beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_resolves_while_the_end_of_the_stream_waits_for_room() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p3-end");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    publish_numbered(&publisher, &topic, 0..17).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    let first = next(&mut stream).await;
    sleep(Duration::from_secs(1)).await;
    proxy.lose_the_consumers();
    // The client's reconnect attempts, each of them refused.
    sleep(Duration::from_secs(5)).await;

    // The consumer is gone, so the answer may be an error: it has to arrive.
    let answered = timeout(BOUND, first.ack()).await;
    assert!(
        answered.is_ok(),
        "the ack did not resolve in {BOUND:?}: the driver waits for room in the channel"
    );

    let mut last = None;
    while let Ok(Some(item)) = timeout(BOUND, stream.next()).await {
        last = item.err();
    }
    let last = last.expect("the stream ends with an error").to_string();
    assert!(last.contains("p3-end"), "{last}");
    let ended = timeout(BOUND, stream.next()).await;
    assert!(matches!(ended, Ok(None)), "the stream is not over");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_resolves_with_a_full_channel() {
    ack_beside_a_receive_error(17, false, "p3-full").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_resolves_beside_a_receive_error_with_room() {
    ack_beside_a_receive_error(10, true, "p3-room").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_resolves_while_a_receive_error_waits_for_room() {
    ack_beside_a_receive_error(17, true, "p3-red").await;
}
