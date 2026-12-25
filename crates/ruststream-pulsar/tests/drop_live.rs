//! What a dropped subscriber leaves on the broker.
//!
//! The process lives on, so whatever the dropped subscription still keeps attached is kept from
//! everybody else.

use std::future::pending;
use std::pin::pin;
use std::time::Duration;

use ruststream::{ConnectedBroker, Settle, Subscriber};
use ruststream_pulsar::PulsarSubscriber;
use ruststream_pulsar::prelude::*;
use tokio::time::{sleep, timeout};

use crate::live::{admin, connect, test_url, unique};
use crate::seek_live::{dispatch_settles, drain_quiet, next, publish_numbered};

/// How long the broker may take to hear that a consumer closed.
const BOUND: Duration = Duration::from_secs(20);

/// Messages published before the drop, and again after it.
const FEW: usize = 10;

/// Past the client's receive queue (1000) and the driver's channel (16).
const OVERFLOW: usize = 2000;

async fn consumers(topic: &str, subscription: &str) -> usize {
    admin::subscription_stats(topic, subscription).await["consumers"]
        .as_array()
        .map_or(0, Vec::len)
}

/// The consumers the broker still counts once it had [`BOUND`] to lose them all.
async fn consumers_left(topic: &str, subscription: &str) -> usize {
    let _ = timeout(BOUND, async {
        while consumers(topic, subscription).await > 0 {
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await;
    consumers(topic, subscription).await
}

/// Takes three deliveries, leaves them unsettled along with everything prefetched, and drops the
/// subscriber.
async fn take_three_and_drop(mut subscriber: PulsarSubscriber) {
    let mut stream = pin!(subscriber.stream());
    for _ in 0..3 {
        drop(next(&mut stream).await);
    }
}

/// A subscriber is dropped with `backlog` messages dispatched to it and unsettled, and another
/// takes the subscription over.
async fn take_over(sub_type: SubscriptionType, backlog: usize, name: &str) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let descriptor = PulsarSubscription::new(&topic, &subscription).subscription_type(sub_type);
    let first = broker
        .subscribe_descriptor(descriptor.clone())
        .await
        .expect("subscription opens");
    publish_numbered(&broker, &topic, 0..backlog).await;
    let out = dispatch_settles(&topic, &subscription).await;
    take_three_and_drop(first).await;

    let left = consumers_left(&topic, &subscription).await;
    let what = format!("{sub_type:?} backlog {backlog}");
    eprintln!("{what}: dispatched {out}, {left} consumers {BOUND:?} after the drop");

    let mut second = timeout(BOUND, broker.subscribe_descriptor(descriptor))
        .await
        .unwrap_or_else(|_| panic!("{what}: the next subscriber did not open within {BOUND:?}"))
        .unwrap_or_else(|err| panic!("{what}: the next subscriber is refused: {err}"));
    publish_numbered(&broker, &topic, backlog..backlog + FEW).await;
    let seen = drain_quiet(&mut pin!(second.stream())).await;
    let old = seen.iter().filter(|&&n| n < backlog).count();
    let new = seen.len() - old;
    eprintln!("{what}: the next subscriber got {old}/{backlog} old and {new}/{FEW} new");

    assert_eq!((left, old, new), (0, backlog, FEW), "{what}");
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_shared_subscriber_gives_its_messages_back() {
    take_over(SubscriptionType::Shared, FEW, "drop-sh").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_exclusive_subscriber_frees_the_subscription() {
    take_over(SubscriptionType::Exclusive, FEW, "drop-ex").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_dropped_over_a_long_backlog_gives_it_back() {
    take_over(SubscriptionType::Shared, OVERFLOW, "drop-long").await;
}

/// A delivery held past the drop still settles, with the rest of a long backlog behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delivery_held_past_the_drop_of_a_long_backlog_acknowledges() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("drop-late-ack");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    publish_numbered(&broker, &topic, 0..OVERFLOW).await;
    dispatch_settles(&topic, &subscription).await;
    let held = next(&mut pin!(subscriber.stream())).await;
    drop(subscriber);

    let answer = timeout(BOUND, held.ack()).await;
    assert!(
        matches!(answer, Ok(Ok(()))),
        "the acknowledgement did not go through within {BOUND:?}: {answer:?}"
    );
    broker.shutdown().await.expect("shutdown");
}

#[subscriber(PulsarSubscription::new(unique("drop-stop"), unique("sub")))]
async fn hold(_number: &u64) -> HandlerOutcome {
    pending().await
}

/// A service is stopped with a long backlog behind a handler that never finishes: the stop keeps
/// to its limit, and the consumer is gone afterwards although the process lives on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_service_leaves_no_consumer_over_a_long_backlog() {
    let Some(url) = test_url() else { return };
    let running = RustStream::new(AppInfo::new("drop", "0"))
        .shutdown_timeout(Duration::from_secs(2))
        .with_broker(PulsarBroker::new(&url), |b| b.include(hold))
        .start()
        .await
        .expect("the service starts");
    let publisher = connect(&url).await;
    let topic = unique("drop-stop");
    publish_numbered(&publisher, &topic, 0..OVERFLOW).await;
    dispatch_settles(&topic, &unique("sub")).await;

    timeout(BOUND, running.shutdown())
        .await
        .expect("the service stops")
        .expect("the service stops cleanly");

    assert_eq!(consumers_left(&topic, &unique("sub")).await, 0);
}

/// The broker is shut down after its subscriber is gone: the client has no close of its own, so
/// only the consumer's close detaches it.
async fn shut_down(name: &str) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    assert_eq!(consumers(&topic, &subscription).await, 1);

    drop(subscriber);
    broker.shutdown().await.expect("shutdown");

    let left = consumers_left(&topic, &subscription).await;
    eprintln!("shutdown: {left} consumers {BOUND:?} after it");
    assert_eq!(left, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shut_down_broker_leaves_no_consumer_of_a_dropped_subscriber() {
    shut_down("drop-down").await;
}
