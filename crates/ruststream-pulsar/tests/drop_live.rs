//! What a dropped subscriber leaves on the broker.
//!
//! The process lives on, so whatever the dropped subscription still keeps attached is kept from
//! everybody else. Each case runs with and without a seeker that outlives its subscriber.

use std::future::pending;
use std::pin::pin;
use std::time::Duration;

use futures::poll;
use ruststream::{ConnectedBroker, Seekable, Seeker as _, Settle, Subscriber};
use ruststream_pulsar::prelude::*;
use ruststream_pulsar::{PulsarError, PulsarSubscriber};
use tokio::task::yield_now;
use tokio::time::{sleep, timeout};

use crate::live::{admin, connect, test_url, unique};
use crate::seek_live::{dispatch_settles, drain_quiet, next, publish_numbered};

/// How long the broker may take to hear that a consumer closed.
const BOUND: Duration = Duration::from_secs(20);

/// Messages published before the drop, and again after it.
const FEW: usize = 10;

/// Past the client's receive queue (1000) and the driver's channel (16).
const OVERFLOW: usize = 2000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Seeker {
    Kept,
    NotTaken,
}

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
async fn take_over(sub_type: SubscriptionType, backlog: usize, seeker: Seeker, name: &str) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let descriptor = PulsarSubscription::new(&topic, &subscription).subscription_type(sub_type);
    let first = broker
        .subscribe_descriptor(descriptor.clone())
        .await
        .expect("subscription opens");
    let kept = (seeker == Seeker::Kept).then(|| first.seeker());
    publish_numbered(&broker, &topic, 0..backlog).await;
    let out = dispatch_settles(&topic, &subscription).await;
    take_three_and_drop(first).await;

    let left = consumers_left(&topic, &subscription).await;
    let what = format!("{sub_type:?} backlog {backlog}, seeker {seeker:?}");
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

    drop(kept);
    assert_eq!((left, old, new), (0, backlog, FEW), "{what}");
    broker.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_shared_subscriber_gives_its_messages_back() {
    take_over(SubscriptionType::Shared, FEW, Seeker::NotTaken, "drop-sh").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_shared_subscriber_with_a_kept_seeker_gives_its_messages_back() {
    take_over(SubscriptionType::Shared, FEW, Seeker::Kept, "drop-sh-seek").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_exclusive_subscriber_frees_the_subscription() {
    take_over(
        SubscriptionType::Exclusive,
        FEW,
        Seeker::NotTaken,
        "drop-ex",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_exclusive_subscriber_with_a_kept_seeker_frees_the_subscription() {
    take_over(
        SubscriptionType::Exclusive,
        FEW,
        Seeker::Kept,
        "drop-ex-seek",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscriber_dropped_over_a_long_backlog_gives_it_back() {
    take_over(
        SubscriptionType::Shared,
        OVERFLOW,
        Seeker::NotTaken,
        "drop-long",
    )
    .await;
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

/// A seek after the drop answers [`PulsarError::NotConnected`] and attaches nothing, while a
/// delivery is still held, and that delivery still settles.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_after_the_drop_is_refused_while_a_delivery_is_held() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("drop-held-seek");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..1).await;
    let held = next(&mut pin!(subscriber.stream())).await;
    drop(subscriber);

    let answer = timeout(BOUND, seeker.seek(PulsarPosition::earliest())).await;
    assert!(
        matches!(answer, Ok(Err(PulsarError::NotConnected))),
        "{answer:?}"
    );
    assert_eq!(consumers(&topic, &subscription).await, 1);
    held.ack().await.expect("the held delivery settles");
    assert_eq!(consumers_left(&topic, &subscription).await, 0);
    broker.shutdown().await.expect("shutdown");
}

/// The seek reaches the driver before it has seen the drop. On one thread it has not run in
/// between.
#[tokio::test]
async fn a_seek_right_after_the_drop_is_refused() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("drop-at-seek");
    let subscription = unique("sub");
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    drop(subscriber);

    let answer = timeout(BOUND, seeker.seek(PulsarPosition::earliest())).await;
    assert!(
        matches!(answer, Ok(Err(PulsarError::NotConnected))),
        "{answer:?}"
    );
    assert_eq!(consumers_left(&topic, &subscription).await, 0);
    broker.shutdown().await.expect("shutdown");
}

/// A seek the driver is already carrying out when the subscriber is dropped is finished and
/// answered, and the consumer it opened anew is closed after it.
#[tokio::test]
async fn a_seek_under_way_at_the_drop_leaves_nothing_attached() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("drop-mid-seek");
    let subscription = unique("sub");
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    let mut seek = pin!(seeker.seek(PulsarPosition::earliest()));
    assert!(poll!(seek.as_mut()).is_pending());
    // The driver takes the command and stops at its first exchange with the server.
    yield_now().await;
    drop(subscriber);

    let answer = timeout(BOUND, seek).await;
    assert!(matches!(answer, Ok(Ok(()))), "{answer:?}");
    assert_eq!(consumers_left(&topic, &subscription).await, 0);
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

/// The broker is shut down while a subscriber and, after it, its seeker are gone or kept: the
/// client has no close of its own, so only the consumer's close detaches it.
async fn shut_down(seeker: Seeker, name: &str) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique(name);
    let subscription = unique("sub");
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let kept = (seeker == Seeker::Kept).then(|| subscriber.seeker());
    assert_eq!(consumers(&topic, &subscription).await, 1);

    drop(subscriber);
    broker.shutdown().await.expect("shutdown");

    let left = consumers_left(&topic, &subscription).await;
    eprintln!("shutdown, seeker {seeker:?}: {left} consumers {BOUND:?} after it");
    drop(kept);
    assert_eq!(left, 0, "seeker {seeker:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shut_down_broker_leaves_no_consumer_of_a_dropped_subscriber() {
    shut_down(Seeker::NotTaken, "drop-down").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shut_down_broker_leaves_no_consumer_behind_a_kept_seeker() {
    shut_down(Seeker::Kept, "drop-down-seek").await;
}
