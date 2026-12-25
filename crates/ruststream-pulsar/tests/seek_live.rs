//! Repositioning a live consumer while deliveries are in flight.
//!
//! The subject is the driver task between the client's consumer and the handlers, so these drive
//! the subscriber's stream the way a single worker does: it is not polled while a handler runs.

use std::pin::pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::{HeaderMap, OutgoingMessage, Publisher, Settle, Subscriber};
use ruststream_pulsar::{ConnectedPulsarBroker, PulsarError, PulsarMessage, PulsarSubscription};
use tokio::time::{sleep, timeout};

use crate::live::proxy::{FaultProxy, UNREADABLE};
use crate::live::{RECV_TIMEOUT, admin, connect, test_url, unique};

/// How long an operation that a healthy broker answers at once may take before it counts as
/// stuck. A seek is one command and a resubscribe.
const BOUND: Duration = Duration::from_secs(20);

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
