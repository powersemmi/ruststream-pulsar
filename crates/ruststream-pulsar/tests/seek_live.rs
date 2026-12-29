//! Repositioning a live consumer while deliveries are in flight.
//!
//! The subject is the driver task between the client's consumer and the handlers, so these drive
//! the subscriber's stream the way a single worker does: it is not polled while a handler runs.

use std::collections::BTreeSet;
use std::pin::pin;
use std::time::Duration;

use futures::future::join_all;
use futures::{Stream, StreamExt};
use ruststream::testing::InProcess;
use ruststream::{
    ConnectedBroker, HeaderMap, IncomingMessage, OutgoingMessage, Positioned, Publisher, Seekable,
    Seeker, Settle, Subscriber,
};
use ruststream_pulsar::{
    ConnectedPulsarBroker, PulsarBroker, PulsarError, PulsarMessage, PulsarPosition,
    PulsarSubscription, SubscriptionType,
};
use tokio::join;
use tokio::time::{Instant, sleep, timeout};

use crate::live::proxy::{FaultProxy, UNREADABLE};
use crate::live::{RECV_TIMEOUT, admin, connect, test_url, unique};

/// How long an operation that a healthy broker answers at once may take before it counts as
/// stuck. A seek is one command and a resubscribe.
const BOUND: Duration = Duration::from_secs(20);

/// Longer than a seek waits for one of its steps.
const SLOW: Duration = Duration::from_secs(13);

/// Past the client's receive queue (1000) and the driver's channel (16).
const OVERFLOW: usize = 2000;

/// Well inside the client's receive queue.
const FITS: usize = 200;

pub(crate) async fn publish_numbered(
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

pub(crate) async fn next(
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

pub(crate) fn number(message: &PulsarMessage) -> usize {
    std::str::from_utf8(message.payload())
        .expect("utf8")
        .parse()
        .expect("a number")
}

/// Everything a subscription hands out until it falls silent, acknowledged.
pub(crate) async fn drain_quiet(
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

/// The most messages the server reads for a consumer at a time.
const SERVER_BATCH: usize = 100;

/// What a subscription hands out after a successful seek back is the replay in order, and nothing
/// of it is lost. One batch of it may come first: the server can still be reading that for the
/// client's old consumer, which reconnects after the seek, when the new one takes over, and then
/// it hands the new one the batch and starts the replay over. The replay leaves out what was
/// acknowledged from the batch by the time the server reads it.
fn assert_replayed(seen: &[usize], replay: std::ops::Range<usize>) {
    let start = seen
        .windows(2)
        .rposition(|pair| pair[0] >= pair[1])
        .map_or(0, |at| at + 1);
    let early = &seen[..start];
    assert!(
        early.len() <= SERVER_BATCH && early.windows(2).all(|pair| pair[0] + 1 == pair[1]),
        "more than a batch came before the replay of {replay:?}: {seen:?}"
    );
    let came: BTreeSet<_> = seen.iter().copied().collect();
    let expected: BTreeSet<_> = replay.clone().collect();
    let lost: Vec<_> = expected.difference(&came).collect();
    assert!(lost.is_empty(), "{lost:?} of {replay:?} never came");
    let foreign: Vec<_> = came.difference(&expected).collect();
    assert!(
        foreign.is_empty(),
        "{foreign:?} came from outside {replay:?}"
    );
}

/// Waits until the broker has handed the consumer everything it is going to: the counter stops.
pub(crate) async fn dispatch_settles(topic: &str, subscription: &str) -> u64 {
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
async fn a_seek_over_a_backlog_beyond_the_receive_queue_resolves() {
    if let Some(result) = seek_over_backlog(SubscriptionType::Shared, OVERFLOW, "p5-over").await {
        result.expect("seek succeeds");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_on_an_exclusive_subscription_resolves() {
    if let Some(result) = seek_over_backlog(SubscriptionType::Exclusive, FITS, "p5-excl").await {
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

/// A pattern that matches no topic yet has no log to move over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_on_a_pattern_that_matches_nothing_resolves() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let pattern = format!("persistent://public/default/{}-.*", unique("p5-none"));
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::pattern(pattern, unique("sub")))
        .await
        .expect("subscription opens");

    timeout(BOUND, subscriber.seeker().seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect("seek succeeds");
}

/// Publishes `each` numbered messages to every topic of `descriptor`, lets the client's queues
/// fill, seeks to the beginning, and expects every message again.
async fn replays_a_backlog_after_a_seek(
    descriptor: PulsarSubscription,
    topics: &[String],
    subscription: &str,
    each: usize,
) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let mut subscriber = broker
        .subscribe_descriptor(descriptor)
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    for (at, topic) in topics.iter().enumerate() {
        publish_numbered(&broker, topic, at * each..(at + 1) * each).await;
    }
    let mut stream = pin!(subscriber.stream());
    // Acknowledged while the client's queue is full: the replay brings it all the same.
    next(&mut stream).await.ack().await.expect("ack");
    sleep(QUIET).await;

    let started = Instant::now();
    timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect("seek succeeds");
    eprintln!(
        "{subscription}: seek over {} messages took {:?}",
        each * topics.len(),
        started.elapsed()
    );

    let mut seen = drain_quiet(&mut stream).await;
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen, (0..each * topics.len()).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_over_a_long_backlog_of_an_exclusive_subscription_replays_it() {
    let topic = unique("p5-excl-long");
    let subscription = unique("sub");
    replays_a_backlog_after_a_seek(
        PulsarSubscription::new(&topic, &subscription)
            .subscription_type(SubscriptionType::Exclusive),
        std::slice::from_ref(&topic),
        &subscription,
        OVERFLOW,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_over_the_backlogs_of_several_topics_replays_them() {
    let topics = [unique("p5-many-a"), unique("p5-many-b")];
    let subscription = unique("sub");
    replays_a_backlog_after_a_seek(
        PulsarSubscription::topics(topics.clone(), &subscription),
        &topics,
        &subscription,
        OVERFLOW,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_over_the_backlog_of_a_partitioned_topic_replays_it() {
    if test_url().is_none() {
        return;
    }
    let topic = unique("p5-parts");
    admin::create_partitioned_topic(&topic, 3).await;
    let subscription = unique("sub");
    replays_a_backlog_after_a_seek(
        PulsarSubscription::new(&topic, &subscription),
        std::slice::from_ref(&topic),
        &subscription,
        2 * OVERFLOW,
    )
    .await;
}

/// The consumer that sent the seek is gone before the delivering one is opened: an exclusive
/// subscription that met it as busy would wait out the client's retry delay of five seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_on_an_exclusive_subscription_does_not_wait_for_a_busy_consumer() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("p2-excl-busy");
    let mut subscriber = broker
        .subscribe_descriptor(
            PulsarSubscription::new(&topic, unique("sub"))
                .subscription_type(SubscriptionType::Exclusive),
        )
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..10).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");

    for round in 0..10 {
        let started = Instant::now();
        timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
            .await
            .expect("seek resolves")
            .expect("seek succeeds");
        let took = started.elapsed();
        assert!(took < Duration::from_secs(4), "seek {round} took {took:?}");
        next(&mut stream).await.ack().await.expect("ack");
    }
}

/// An acknowledgement that reaches the server after the seek's answer finds its consumer
/// disconnected: the message is replayed all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acknowledgement_that_arrives_after_the_seek_leaves_the_message_in_the_replay() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p2-late-ack");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..10).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    let first = next(&mut stream).await;
    let acknowledged = number(&first);

    proxy.stall_the_next_ack(Duration::from_secs(3));
    first.ack().await.expect("ack");
    timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect("seek succeeds");

    let seen = drain_quiet(&mut stream).await;
    let (answered, released) = proxy.seek_and_held_ack_times();
    let answered = answered.expect("the broker answered the seek");
    let released = released.expect("the acknowledgement was held");
    assert!(
        released > answered,
        "the acknowledgement left {:?} before the answer",
        answered - released
    );
    assert!(
        seen.contains(&acknowledged),
        "message {acknowledged} left the replay: {seen:?}"
    );
}

/// A refused seek on a subscription that is not exclusive closes nothing, however full the
/// client's queue is: every message still comes, and comes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_over_a_full_client_queue_repeats_nothing() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p1-full-refused");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..OVERFLOW).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");

    proxy.refuse_the_next_seek();
    timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect_err("the broker took the seek");

    let mut seen = drain_quiet(&mut stream).await;
    seen.sort_unstable();
    assert_eq!(
        seen.len(),
        OVERFLOW - 1,
        "messages came more than once or not at all"
    );
    assert_eq!(seen, (1..OVERFLOW).collect::<Vec<_>>());
}

/// The consumer that sends the seek stays a standby on a failover subscription: as the active one
/// it would have the server deliver everything unacknowledged again once it left. The server picks
/// among equals by name, which the client makes up, so one subscription alone could be lucky. The
/// seek is held past the second the server waits before it moves the cursor to a new active one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_on_a_failover_subscription_repeats_nothing() {
    join_all((0..8).map(|round| async move {
        let Some(url) = test_url() else { return };
        let proxy = FaultProxy::start(&url);
        let publisher = connect(&url).await;
        let broker = connect(proxy.url()).await;
        let topic = unique(&format!("p1-fail-refused{round}"));
        let subscription = unique("sub");
        let mut subscriber = broker
            .subscribe_descriptor(
                PulsarSubscription::new(&topic, &subscription)
                    .subscription_type(SubscriptionType::Failover),
            )
            .await
            .expect("subscription opens");
        let seeker = subscriber.seeker();
        publish_numbered(&publisher, &topic, 0..FITS).await;
        dispatch_settles(&topic, &subscription).await;
        let mut stream = pin!(subscriber.stream());
        next(&mut stream).await.ack().await.expect("ack");

        proxy.refuse_the_next_seek();
        proxy.stall_the_next_seek(Duration::from_secs(3));
        timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
            .await
            .expect("seek resolves")
            .expect_err("the broker took the seek");

        let mut seen = drain_quiet(&mut stream).await;
        seen.sort_unstable();
        assert_eq!(seen, (1..FITS).collect::<Vec<_>>(), "round {round}");
    }))
    .await;
}

/// On an exclusive subscription the consumer is closed before the seek is sent, so a refused
/// seek brings back what was not acknowledged from the server; some of it twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_seek_on_an_exclusive_subscription_loses_nothing() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p1-excl-refused");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(
            PulsarSubscription::new(&topic, &subscription)
                .subscription_type(SubscriptionType::Exclusive),
        )
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..100).await;
    dispatch_settles(&topic, &subscription).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");

    proxy.refuse_the_next_seek();
    timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect_err("the broker took the seek");

    let mut seen = drain_quiet(&mut stream).await;
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen, (1..100).collect::<Vec<_>>());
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

/// Messages 0 to 9 are given back, so the client holds them again when the subscription seeks to
/// message 100. They are not a part of the replay, so one that is handed out after the seek comes
/// from the old position; a message further on would look like a batch of the replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_back_replays_every_message_in_order() {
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
        publish_numbered(&broker, &topic, 0..500).await;
        let mut stream = pin!(subscriber.stream());
        let mut given_back = Vec::new();
        let mut target = None;
        for _ in 0..500 {
            let message = next(&mut stream).await;
            match number(&message) {
                0..10 => given_back.push(message),
                n => {
                    if n == 100 {
                        target = Some(message.position());
                    }
                    message.ack().await.expect("ack");
                }
            }
        }
        for message in given_back {
            message.nack(true).await.expect("nack");
        }
        dispatch_settles(&topic, &subscription).await;
        // Behind them, a backlog the client has not handed out either.
        publish_numbered(&broker, &topic, 500..900).await;
        let dispatched = dispatch_settles(&topic, &subscription).await;
        assert_eq!(
            dispatched, 910,
            "the client does not hold what was given back"
        );

        timeout(BOUND, seeker.seek(target.expect("message 100 came")))
            .await
            .expect("seek resolves")
            .expect("seek succeeds");

        assert_replayed(&drain_quiet(&mut stream).await, 100..900);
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

    proxy.refuse_new_consumers_after_the_next_seek();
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

/// While the subscription cannot be opened again, the tries spread out: ten seconds of refusals
/// are a handful of them, not ten a second.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subscription_that_cannot_be_reopened_is_tried_ever_more_rarely() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let broker = connect(proxy.url()).await;
    let topic = unique("p3-backoff");
    let subscriber = broker
        .subscribe_descriptor(
            PulsarSubscription::new(&topic, unique("sub"))
                .subscription_type(SubscriptionType::Exclusive),
        )
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();

    proxy.refuse_new_consumers_after_the_next_seek();
    timeout(BOUND, seeker.seek(PulsarPosition::latest()))
        .await
        .expect("seek resolves")
        .expect_err("a new consumer opened");

    // The seek's own consumer is refused too, a few times in as long as the client takes.
    let refused = proxy.refused_subscribes();
    assert!(refused > 1, "the subscription was not tried again");
    assert!(refused < 15, "{refused} subscribes were refused");
}

/// The client a seek is sent through goes with the broker's own: once the broker is shut down
/// and the subscription dropped, no connection is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shut_down_broker_leaves_no_connection_of_a_seek_behind() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let broker = connect(proxy.url()).await;
    let topic = unique("p6-closed");
    let subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, unique("sub")))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    let before = proxy.open_connections();
    timeout(BOUND, seeker.seek(PulsarPosition::latest()))
        .await
        .expect("seek resolves")
        .expect("seek succeeds");
    let with_seek = proxy.open_connections();
    assert!(
        with_seek > before,
        "the seek opened no connection of its own"
    );

    drop((subscriber, seeker));
    broker.shutdown().await.expect("shutdown");
    let closed = timeout(BOUND, async {
        while proxy.open_connections() > 0 {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "{} of {with_seek} connections are still open",
        proxy.open_connections()
    );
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

/// A seek through a handle that outlived its subscription is refused, as in process: a consumer
/// opened for it would hold messages that nobody reads.
async fn a_seek_nobody_reads_after(
    subscription: &str,
    topic: &str,
    seeker: &impl Seeker<Position = PulsarPosition, Error = PulsarError>,
) {
    let refused = timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect_err("a subscription nobody reads was moved");
    assert!(matches!(refused, PulsarError::NotConnected), "{refused:?}");
    let stats = admin::subscription_stats(topic, subscription).await;
    assert_eq!(stats["msgBacklog"], 9, "the seek moved the cursor");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_after_the_subscriber_is_dropped_is_refused() {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique("p6-dropped");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..10).await;
    next(&mut pin!(subscriber.stream()))
        .await
        .ack()
        .await
        .expect("ack");
    // The client sends an acknowledgement after it has answered it.
    sleep(Duration::from_secs(1)).await;
    drop(subscriber);

    a_seek_nobody_reads_after(&subscription, &topic, &seeker).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_after_the_stream_ended_is_refused() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p6-ended");
    let subscription = unique("sub");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, &subscription))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&publisher, &topic, 0..10).await;
    let mut stream = pin!(subscriber.stream());
    next(&mut stream).await.ack().await.expect("ack");
    sleep(Duration::from_secs(1)).await;
    proxy.lose_the_consumers();
    timeout(BOUND, async { while stream.next().await.is_some() {} })
        .await
        .expect("the stream ends");
    proxy.serve_again();

    a_seek_nobody_reads_after(&subscription, &topic, &seeker).await;
}

/// The seek's own connection cannot be made while the subscription's is healthy: the seek gives
/// up, and the acknowledgement behind it is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_that_cannot_connect_gives_up() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let broker = connect(proxy.url()).await;
    let topic = unique("p6-mute");
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, unique("sub")))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..1).await;
    let held = next(&mut pin!(subscriber.stream())).await;

    proxy.mute_new_connections();
    // Polled in this order, the seek reaches the driver first.
    let (sought, acked) = join!(
        timeout(BOUND, seeker.seek(PulsarPosition::earliest())),
        timeout(BOUND, held.ack()),
    );
    sought
        .expect("seek resolves")
        .expect_err("the seek reached the broker");
    acked.expect("ack resolves").expect("ack succeeds");
}

/// The server attaches the seek's consumer and answers only after the seek has given up on it.
/// That consumer is closed: left there, it would keep an exclusive subscription from its own service.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_that_gives_up_on_a_slow_subscribe_frees_the_subscription() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let publisher = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p6-slow");
    let mut subscriber = broker
        .subscribe_descriptor(
            PulsarSubscription::new(&topic, unique("sub"))
                .subscription_type(SubscriptionType::Exclusive),
        )
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();

    proxy.stall_the_next_new_consumer(SLOW);
    timeout(BOUND * 2, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect_err("the seek waited for the subscribe");
    publish_numbered(&publisher, &topic, 0..1).await;

    assert_eq!(number(&next(&mut pin!(subscriber.stream())).await), 0);
}

/// The subscriber is dropped while its consumer is still being opened again after a seek: the
/// consumer whose answer comes late is closed, and the next subscriber takes the subscription.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drop_while_the_subscription_is_reopened_frees_it() {
    let Some(url) = test_url() else { return };
    let proxy = FaultProxy::start(&url);
    let other = connect(&url).await;
    let broker = connect(proxy.url()).await;
    let topic = unique("p6-reopen");
    let descriptor = PulsarSubscription::new(&topic, unique("sub"))
        .subscription_type(SubscriptionType::Exclusive);
    let subscriber = broker
        .subscribe_descriptor(descriptor.clone())
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();

    // Refused, so the first new consumer after it is the delivering one.
    proxy.refuse_the_next_seek();
    proxy.stall_the_new_consumer_after_the_next_seek(SLOW);
    timeout(BOUND, seeker.seek(PulsarPosition::earliest()))
        .await
        .expect("seek resolves")
        .expect_err("the broker took the seek");
    drop(subscriber);
    // Past the moment the late answer reaches the client.
    sleep(SLOW).await;

    timeout(BOUND, other.subscribe_descriptor(descriptor))
        .await
        .expect("the dropped subscription is still attached")
        .expect("subscription opens");
}

enum Settled {
    Not,
    Ack,
    Nack,
    /// A delayed retry asked for before the seek, which comes due after it.
    DelayedNack,
    /// An acknowledgement that reaches the driver while the seek is under way.
    AckDuring,
}

/// Holds message 2000 of 2900, seeks back to the start, settles the held message, and expects the
/// whole replay: the settlement neither takes the message out of it nor adds a copy. It is far
/// enough into the log that the broker has not sent it again when the settlement reaches it.
async fn replays_over_a_held_message(settled: Settled, name: &str) {
    let Some(url) = test_url() else { return };
    let broker = connect(&url).await;
    let topic = unique(name);
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new(&topic, unique("sub")))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, &topic, 0..2900).await;
    let mut stream = pin!(subscriber.stream());
    let held = loop {
        let message = next(&mut stream).await;
        if number(&message) == 2000 {
            break message;
        }
        message.ack().await.expect("ack");
    };
    let held = match settled {
        Settled::DelayedNack => {
            held.nack_after(Duration::from_secs(1))
                .await
                .expect("the delay is accepted");
            None
        }
        _ => Some(held),
    };
    let rewind = timeout(BOUND, seeker.seek(PulsarPosition::earliest()));
    let rewound = match (&settled, held) {
        (Settled::AckDuring, Some(held)) => {
            // Polled in this order, the seek reaches the driver first.
            let (rewound, acked) = join!(rewind, held.ack());
            acked.expect("ack");
            rewound
        }
        (Settled::Ack, Some(held)) => {
            let rewound = rewind.await;
            held.ack().await.expect("ack");
            rewound
        }
        (Settled::Nack, Some(held)) => {
            let rewound = rewind.await;
            held.nack(true).await.expect("nack");
            rewound
        }
        _ => rewind.await,
    };
    rewound.expect("seek resolves").expect("seek succeeds");
    // Past the delay, with the stream not polled: the replay has not reached the held message.
    if matches!(settled, Settled::DelayedNack) {
        sleep(Duration::from_secs(3)).await;
    }
    assert_replayed(&drain_quiet(&mut stream).await, 0..2900);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_back_replays_a_held_message() {
    replays_over_a_held_message(Settled::Not, "p2-held").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_across_a_seek_back_leaves_the_message_in_the_replay() {
    replays_over_a_held_message(Settled::Ack, "p2-ack").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_during_a_seek_back_leaves_the_message_in_the_replay() {
    replays_over_a_held_message(Settled::AckDuring, "p2-during").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_nack_across_a_seek_back_leaves_one_replay() {
    replays_over_a_held_message(Settled::DelayedNack, "p2-delayed").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nack_across_a_seek_back_leaves_the_message_in_the_replay() {
    replays_over_a_held_message(Settled::Nack, "p2-nack").await;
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

/// A delivery held and dropped unsettled stays on its consumer until that one closes. A seek
/// that replays it takes it off, so the next consumer is not given it a second time.
#[tokio::test]
async fn in_process_a_delivery_held_across_a_seek_comes_once() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new("p2-unsettled", "sub"))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, "p2-unsettled", 0..3).await;
    {
        let mut stream = pin!(subscriber.stream());
        drop(next(&mut stream).await);
        seeker
            .seek(PulsarPosition::earliest())
            .await
            .expect("seek succeeds");
        for _ in 0..3 {
            next(&mut stream).await.ack().await.expect("ack");
        }
    }
    drop(subscriber);

    let mut heir = broker
        .subscribe_descriptor(PulsarSubscription::new("p2-unsettled", "sub"))
        .await
        .expect("subscription opens");
    let mut stream = pin!(heir.stream());
    let left = timeout(Duration::from_millis(100), stream.next()).await;
    assert!(left.is_err(), "a replayed delivery came a second time");
}

/// A seek that is refused changes nothing: what was handed out settles as before.
#[tokio::test]
async fn in_process_a_refused_seek_leaves_a_held_delivery_to_settle() {
    let broker = connected().await;
    let mut subscriber = broker
        .subscribe_descriptor(PulsarSubscription::new("p1-refused", "sub"))
        .await
        .expect("subscription opens");
    let seeker = subscriber.seeker();
    publish_numbered(&broker, "p1-refused", 0..1).await;
    let held = next(&mut pin!(subscriber.stream())).await;
    drop(subscriber);
    seeker
        .seek(PulsarPosition::earliest())
        .await
        .expect_err("the subscription is gone");

    held.nack(true).await.expect("nack");

    let mut heir = broker
        .subscribe_descriptor(PulsarSubscription::new("p1-refused", "sub"))
        .await
        .expect("subscription opens");
    assert_eq!(number(&next(&mut pin!(heir.stream())).await), 0);
}

async fn connected() -> ConnectedPulsarBroker {
    PulsarBroker::new("pulsar://localhost:6650")
        .connect_in_process()
        .await
        .expect("the broker connects in process")
}

mod service {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use ruststream::testing::TestApp;
    use ruststream_pulsar::prelude::*;
    use serde::{Deserialize, Serialize};
    use tokio::sync::{Semaphore, mpsc};
    use tokio::time::{Instant, sleep, timeout};

    use super::{BOUND, OVERFLOW, QUIET, assert_replayed, dispatch_settles, publish_numbered};
    use crate::live::proxy::FaultProxy;
    use crate::live::{connect, test_url, unique};

    /// How long the service gives in-flight handlers on the way down.
    const SHUTDOWN: Duration = Duration::from_secs(5);

    #[derive(Deserialize, Outgoing, Serialize)]
    #[serde(transparent)]
    struct Number(usize);

    /// What the handlers share: the gate the test opens once the backlog is in, and where the
    /// answer of the seek goes.
    #[derive(Clone)]
    struct Probe {
        backlog_in: Arc<Semaphore>,
        answered: mpsc::UnboundedSender<bool>,
    }

    #[derive(Clone, FromRef)]
    struct AppState {
        probe: Probe,
    }

    /// Every handler waits for the backlog to be in, so the workers do not eat it first. The
    /// first message's handler then seeks.
    async fn seek_on_the_first(number: usize, seeker: &PulsarSeeker, probe: &Probe) {
        drop(probe.backlog_in.acquire().await.expect("open"));
        if number == 0 {
            let answer = seeker.seek(PulsarPosition::latest()).await;
            probe
                .answered
                .send(answer.is_ok())
                .expect("the test listens");
        }
    }

    fn topic_of(name: &str) -> String {
        unique(name)
    }

    #[subscriber(PulsarSubscription::new(topic_of("p5-one"), unique("sub")))]
    async fn one(
        job: &Number,
        Ctx(seeker): Ctx<SeekHandle>,
        State(probe): State<Probe>,
    ) -> HandlerOutcome {
        seek_on_the_first(job.0, &seeker, &probe).await;
        HandlerOutcome::ack()
    }

    #[subscriber(PulsarSubscription::new(topic_of("p5-four"), unique("sub")))]
    async fn four(
        job: &Number,
        Ctx(seeker): Ctx<SeekHandle>,
        State(probe): State<Probe>,
    ) -> HandlerOutcome {
        seek_on_the_first(job.0, &seeker, &probe).await;
        HandlerOutcome::ack()
    }

    #[subscriber(PulsarSubscription::new(topic_of("p5-batch"), unique("sub")))]
    async fn batched(
        jobs: &[Number],
        ctx: &mut Context<'_, PulsarBatchContext>,
        State(probe): State<Probe>,
    ) -> HandlerOutcome {
        if let Some(first) = jobs.first() {
            seek_on_the_first(first.0, ctx.context(SeekHandle), &probe).await;
        }
        HandlerOutcome::ack()
    }

    /// The test's ends of the probe, and the probe itself.
    fn probe() -> (Probe, Arc<Semaphore>, mpsc::UnboundedReceiver<bool>) {
        let backlog_in = Arc::new(Semaphore::new(0));
        let (answered, answers) = mpsc::unbounded_channel();
        let probe = Probe {
            backlog_in: Arc::clone(&backlog_in),
            answered,
        };
        (probe, backlog_in, answers)
    }

    /// The service before its subscription is mounted.
    macro_rules! service {
        ($probe:ident, $url:expr, |$b:ident| $mount:expr) => {
            RustStream::new(AppInfo::new("seek", "0.1.0"))
                .shutdown_timeout(SHUTDOWN)
                .on_startup(async move |()| Ok::<_, Infallible>(AppState { probe: $probe }))
                .with_broker(PulsarBroker::new($url), |$b| $mount)
        };
    }

    #[subscriber(PulsarSubscription::new(topic_of("p4-stop"), unique("sub")))]
    async fn stalled(
        _job: &Number,
        Ctx(seeker): Ctx<SeekHandle>,
        State(probe): State<Probe>,
    ) -> HandlerOutcome {
        let answer = seeker.seek(PulsarPosition::latest()).await;
        probe
            .answered
            .send(answer.is_ok())
            .expect("the test listens");
        HandlerOutcome::ack()
    }

    /// The handler is waiting for a seek the server has not heard of yet when the service is told
    /// to stop: the stop takes the time it gives in-flight handlers, not the seek's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_service_stops_within_its_limit_while_a_seek_is_stalled() {
        let Some(url) = test_url() else { return };
        let proxy = FaultProxy::start(&url);
        let (probe, _backlog_in, mut answers) = probe();
        let running = service!(probe, proxy.url(), |b| b.include(stalled))
            .start()
            .await
            .expect("the service starts");
        proxy.stall_the_next_seek(Duration::from_secs(60));
        let publisher = connect(&url).await;
        publish_numbered(&publisher, &unique("p4-stop"), 0..1).await;
        timeout(BOUND, async {
            while !proxy.holds_the_seek() {
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the handler seeks");
        assert!(answers.try_recv().is_err(), "the seek was answered");

        let started = Instant::now();
        timeout(SHUTDOWN * 3, running.shutdown())
            .await
            .expect("the service stops")
            .expect("the service stops cleanly");
        let took = started.elapsed();
        eprintln!("p4-stop: stopped in {took:?}");
        assert!(took < SHUTDOWN * 2, "the stop took {took:?}");
    }

    /// Starts the service, fills the backlog behind the first handler, lets it seek, and stops
    /// the service.
    // Starting an app is not a `Send` future, and the test awaits it in place.
    #[allow(clippy::future_not_send)]
    async fn run(
        app: impl App<State = AppState>,
        url: &str,
        name: &str,
        backlog_in: &Semaphore,
        answers: &mut mpsc::UnboundedReceiver<bool>,
    ) {
        let running = app.start().await.expect("the service starts");

        let publisher = connect(url).await;
        let topic = unique(name);
        publish_numbered(&publisher, &topic, 0..OVERFLOW).await;
        dispatch_settles(&topic, &unique("sub")).await;
        backlog_in.add_permits(1);

        let seek = timeout(BOUND, answers.recv()).await;
        let stopped = timeout(SHUTDOWN * 3, running.shutdown()).await;
        eprintln!(
            "{name}: seek {}, stop {}",
            if seek.is_ok() { "answered" } else { "STUCK" },
            match &stopped {
                Ok(Ok(())) => "returned cleanly".to_owned(),
                Ok(Err(err)) => format!("returned {err}"),
                Err(_) => "STUCK".to_owned(),
            }
        );
        assert!(
            stopped.is_ok(),
            "the service did not stop in {:?}",
            SHUTDOWN * 3
        );
        assert_eq!(
            seek.ok().flatten(),
            Some(true),
            "seek did not resolve in {BOUND:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_service_with_one_worker_seeks_over_a_long_backlog() {
        let Some(url) = test_url() else { return };
        let (probe, gate, mut answers) = probe();
        let app = service!(probe, &url, |b| b.include(one));
        run(app, &url, "p5-one", &gate, &mut answers).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_service_with_four_workers_seeks_over_a_long_backlog() {
        let Some(url) = test_url() else { return };
        let (probe, gate, mut answers) = probe();
        let app = service!(probe, &url, |b| b.include(four.workers(nonzero!(4))));
        run(app, &url, "p5-four", &gate, &mut answers).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_batch_service_seeks_over_a_long_backlog() {
        let Some(url) = test_url() else { return };
        let (probe, gate, mut answers) = probe();
        let app = service!(probe, &url, |b| b.include(batched.batch(nonzero!(100))));
        run(app, &url, "p5-batch", &gate, &mut answers).await;
    }

    /// Seeks back once, on message 2000 of a log of 2900, and reports every delivery.
    #[derive(Clone)]
    struct Rewind {
        done: Arc<AtomicBool>,
        /// How the handler settles the delivery it rewound from.
        settles: Settles,
        seen: mpsc::UnboundedSender<usize>,
    }

    #[derive(Clone, Copy)]
    enum Settles {
        Ack,
        Retry,
        RetryAfter(Duration),
    }

    #[derive(Clone, FromRef)]
    struct RewindState {
        rewind: Rewind,
    }

    #[subscriber(PulsarSubscription::new(topic_of("p2-app"), unique("sub")))]
    async fn rewinding(
        job: &Number,
        Ctx(seeker): Ctx<SeekHandle>,
        State(rewind): State<Rewind>,
    ) -> HandlerOutcome {
        rewind.seen.send(job.0).expect("the test listens");
        if job.0 == 2000 && !rewind.done.swap(true, Ordering::SeqCst) {
            seeker
                .seek(PulsarPosition::earliest())
                .await
                .expect("seek succeeds");
            return match rewind.settles {
                Settles::Ack => HandlerOutcome::ack(),
                Settles::Retry => HandlerOutcome::retry(),
                Settles::RetryAfter(delay) => HandlerOutcome::retry_after(delay),
            };
        }
        HandlerOutcome::ack()
    }

    fn rewind(settles: Settles) -> (Rewind, mpsc::UnboundedReceiver<usize>) {
        let (seen, deliveries) = mpsc::unbounded_channel();
        let rewind = Rewind {
            done: Arc::new(AtomicBool::new(false)),
            settles,
            seen,
        };
        (rewind, deliveries)
    }

    fn rewinding_app(broker: PulsarBroker, rewind: Rewind) -> impl App<State = RewindState> {
        RustStream::new(AppInfo::new("rewind", "0.1.0"))
            .on_startup(async move |()| Ok::<_, Infallible>(RewindState { rewind }))
            .with_broker(broker, |b| b.include(rewinding))
    }

    /// How often the handler that rewound from message 2000 was given it, having settled it the
    /// way `settles` says.
    // Starting an app is not a `Send` future, and the test awaits it in place.
    #[allow(clippy::future_not_send)]
    async fn given_in_process(settles: Settles) -> usize {
        let (rewind, mut deliveries) = rewind(settles);
        let broker = PulsarBroker::new("pulsar://localhost:6650");
        let ingress = broker.publisher();
        let tb = TestApp::start(rewinding_app(broker, rewind))
            .await
            .expect("start harness");
        for n in 0..2900 {
            ingress
                .message(&Number(n))
                .to(unique("p2-app"))
                .publish()
                .await
                .expect("the broker takes the publish");
        }
        tb.settle().await.expect("the run settles");
        if let Settles::RetryAfter(delay) = settles {
            tb.advance(delay).await.expect("the delay runs out");
        }

        let mut given = 0;
        while let Ok(n) = deliveries.try_recv() {
            given += usize::from(n == 2000);
        }
        given
    }

    #[tokio::test]
    async fn in_process_a_handler_that_rewinds_is_given_its_message_again() {
        assert_eq!(given_in_process(Settles::Ack).await, 2);
    }

    /// The retry of a delivery read before the seek asks for nothing: the replay already brings
    /// the message.
    #[tokio::test]
    async fn in_process_a_retry_across_a_seek_adds_no_delivery() {
        assert_eq!(given_in_process(Settles::Retry).await, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn in_process_a_delayed_retry_across_a_seek_adds_no_delivery() {
        let delay = Duration::from_secs(5);
        assert_eq!(given_in_process(Settles::RetryAfter(delay)).await, 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn live_a_handler_that_rewinds_is_given_its_message_again() {
        let Some(url) = test_url() else { return };
        let (rewind, mut deliveries) = rewind(Settles::Ack);
        let running = rewinding_app(PulsarBroker::new(&url), rewind)
            .start()
            .await
            .expect("the service starts");
        let publisher = connect(&url).await;
        publish_numbered(&publisher, &unique("p2-app"), 0..2900).await;

        let mut seen = Vec::new();
        while let Ok(Some(n)) = timeout(QUIET, deliveries.recv()).await {
            seen.push(n);
        }
        running.shutdown().await.expect("the service stops");
        // The handler seeks on message 2000: what follows it is the replay.
        let replayed = seen.split_off(2001);
        assert_eq!(seen, (0..=2000).collect::<Vec<_>>());
        assert_replayed(&replayed, 0..2900);
    }
}
