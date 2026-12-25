//! Repositioning a live consumer while deliveries are in flight.
//!
//! The subject is the driver task between the client's consumer and the handlers, so these drive
//! the subscriber's stream the way a single worker does: it is not polled while a handler runs.

use std::pin::pin;
use std::time::Duration;

use futures::{Stream, StreamExt};
use ruststream::testing::InProcess;
use ruststream::{
    HeaderMap, IncomingMessage, OutgoingMessage, Publisher, Seekable, Seeker, Settle, Subscriber,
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

enum Settled {
    Not,
    Ack,
    Nack,
    /// A delayed retry asked for before the seek, which comes due after it.
    DelayedNack,
    /// An acknowledgement that reaches the driver while the seek is under way.
    AckDuring,
}

/// Holds message 2000 of 2900, seeks back to the start, settles the held message, and counts how
/// often the replay brings it. It is far enough into the log that the broker has not sent it again
/// when the settlement reaches it.
async fn replays_of_a_held_message(settled: Settled, name: &str) -> Option<usize> {
    let url = test_url()?;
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
    let seen = drain_quiet(&mut stream).await;
    Some(seen.iter().filter(|&&n| n == 2000).count())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_seek_back_replays_a_held_message() {
    if let Some(replays) = replays_of_a_held_message(Settled::Not, "p2-held").await {
        assert_eq!(replays, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_across_a_seek_back_leaves_the_message_in_the_replay() {
    if let Some(replays) = replays_of_a_held_message(Settled::Ack, "p2-ack").await {
        assert_eq!(replays, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ack_during_a_seek_back_leaves_the_message_in_the_replay() {
    if let Some(replays) = replays_of_a_held_message(Settled::AckDuring, "p2-during").await {
        assert_eq!(replays, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_nack_across_a_seek_back_leaves_one_replay() {
    if let Some(replays) = replays_of_a_held_message(Settled::DelayedNack, "p2-delayed").await {
        assert_eq!(replays, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_nack_across_a_seek_back_leaves_the_message_in_the_replay() {
    if let Some(replays) = replays_of_a_held_message(Settled::Nack, "p2-nack").await {
        assert_eq!(replays, 1);
    }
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
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    use super::{QUIET, publish_numbered};
    use crate::live::{connect, test_url, unique};

    #[derive(Deserialize, Outgoing, Serialize)]
    #[serde(transparent)]
    struct Number(usize);

    fn topic_of(name: &str) -> String {
        unique(name)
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

        let mut given = 0;
        while let Ok(Some(n)) = timeout(QUIET, deliveries.recv()).await {
            given += usize::from(n == 2000);
        }
        running.shutdown().await.expect("the service stops");
        assert_eq!(given, 2);
    }
}
