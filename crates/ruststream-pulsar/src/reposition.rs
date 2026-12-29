//! The subscription's consumer as the driver holds it, and how a seek repositions it.
//!
//! The client's own seek cannot run on the consumer that delivers. Its request for the connection
//! is served by the consumer's engine, which stops serving anything once the receive queue is
//! full, so a backlog larger than the queue holds the seek forever. It also opens a second
//! consumer while the first is alive, which an exclusive subscription refuses. So the seek is sent
//! by a consumer of its own that receives next to nothing, and the delivering one is closed and
//! opened anew.

use std::sync::Arc;
use std::time::Duration;

use futures::future::{BoxFuture, pending};
use futures::{FutureExt, StreamExt};

use pulsar::consumer::{Consumer, DeadLetterPolicy, Message};
use pulsar::error::ConnectionError;
use pulsar::proto::{MessageIdData, ServerError};
use pulsar::{ConsumerOptions, Pulsar, SubType, TokioExecutor};
use tokio::time::{Instant, sleep, timeout};
use tracing::{debug, warn};

use crate::broker::Core;
use crate::error::{PulsarError, box_err};
use crate::pattern::TopicPattern;
use crate::subscription::{PulsarSubscription, SubscriptionType, Topics};

pub(crate) type ClientConsumer = Consumer<Vec<u8>, TokioExecutor>;

/// How long a seek waits for each of its own steps before giving up on it.
const STEP_BOUND: Duration = Duration::from_secs(10);
/// The pause between two tries to open a consumer.
const RETRY_PAUSE: Duration = Duration::from_millis(100);
/// What the pause between two tries to open the delivering consumer grows up to.
const RETRY_PAUSE_MAX: Duration = Duration::from_secs(5);
/// How long one try to close a consumer waits for its engine.
const CLOSE_WAIT: Duration = Duration::from_millis(200);
/// How many times a close is tried before the consumer is dropped instead.
const CLOSE_TRIES: u32 = 10;
/// How many queued deliveries are thrown away between two tries: more than the receive queue
/// holds, which makes room for the engine to answer.
const DRAIN: u32 = 2048;

/// The priority of the consumer a seek is sent from; the delivering one has the server's highest,
/// zero. A failover subscription would otherwise make the sender its active consumer half of the
/// time, and deliver everything unacknowledged again once it leaves.
const LAST_PRIORITY: i32 = i32::MAX;

/// Opens the consumer a descriptor declares, or, for `seek_topics`, the one a seek is sent from.
async fn open_as(
    client: &Pulsar<TokioExecutor>,
    descriptor: &PulsarSubscription,
    seek_topics: Option<&[String]>,
) -> Result<ClientConsumer, PulsarError> {
    let mut builder = client
        .consumer()
        .with_subscription(&descriptor.subscription)
        .with_subscription_type(match descriptor.sub_type {
            SubscriptionType::Exclusive => SubType::Exclusive,
            SubscriptionType::Shared => SubType::Shared,
            SubscriptionType::Failover => SubType::Failover,
            SubscriptionType::KeyShared => SubType::KeyShared,
        });
    if let Some(topics) = seek_topics {
        // One permit at a time: the engine answers the request for its connection, which the
        // seek makes first, long before its receive queue can fill.
        builder = builder
            .with_topics(topics)
            .with_batch_size(1)
            .with_options(ConsumerOptions {
                priority_level: Some(LAST_PRIORITY),
                ..ConsumerOptions::default()
            });
    } else {
        match &descriptor.topics {
            Topics::List(topics) => builder = builder.with_topics(topics),
            Topics::Pattern(pattern) => {
                let pattern = TopicPattern::parse(pattern)?;
                builder = builder
                    .with_lookup_namespace(pattern.lookup_namespace())
                    .with_topic_regex(pattern.regex().clone());
            }
        }
        if let Some(dead_letter) = descriptor.dead_letter_policy()? {
            // The client delivers while the redelivery count is below the limit, so the limit is
            // the number of deliveries the registration asked for.
            builder = builder.with_dead_letter_policy(DeadLetterPolicy {
                max_redeliver_count: usize::try_from(dead_letter.max_deliveries)
                    .unwrap_or(usize::MAX),
                dead_letter_topic: dead_letter.topic,
            });
        }
        if descriptor.ack_timeout.is_some() {
            builder = builder.with_unacked_message_resend_delay(descriptor.ack_timeout);
        }
    }
    builder.build().await.map_err(|e| PulsarError::Subscribe {
        topic: descriptor.display_topic(),
        source: box_err(e),
    })
}

/// Opens the consumer a descriptor declares.
pub(crate) async fn open(
    client: &Pulsar<TokioExecutor>,
    descriptor: &PulsarSubscription,
) -> Result<ClientConsumer, PulsarError> {
    open_as(client, descriptor, None).await
}

/// Opens a consumer the caller may give up on.
///
/// The client's own opening, dropped before the server's answer, leaves a consumer attached that
/// nobody closes, and an exclusive subscription stays taken by it. So the opening runs to its end
/// in a task, and a consumer nobody waits for any more is dropped there, which closes it.
async fn open_detached(
    client: Pulsar<TokioExecutor>,
    descriptor: PulsarSubscription,
    seek_topics: Option<Vec<String>>,
) -> Result<ClientConsumer, PulsarError> {
    let topic = descriptor.display_topic();
    tokio::spawn(async move { open_as(&client, &descriptor, seek_topics.as_deref()).await })
        .await
        .unwrap_or_else(|e| {
            Err(PulsarError::Subscribe {
                topic,
                source: box_err(e),
            })
        })
}

/// The delivering consumer of one subscription, absent while it is being opened anew.
pub(crate) struct Link {
    client: Pulsar<TokioExecutor>,
    descriptor: PulsarSubscription,
    core: Arc<Core>,
    consumer: Option<ClientConsumer>,
    reopening: Option<BoxFuture<'static, ClientConsumer>>,
    /// The topics of the last consumer, which a seek names.
    topics: Vec<String>,
}

impl Link {
    pub(crate) fn new(
        client: Pulsar<TokioExecutor>,
        descriptor: PulsarSubscription,
        core: Arc<Core>,
        consumer: ClientConsumer,
    ) -> Self {
        Self {
            client,
            descriptor,
            core,
            consumer: Some(consumer),
            reopening: None,
            topics: Vec::new(),
        }
    }

    /// The consumer settlements go to.
    pub(crate) const fn consumer(&mut self) -> Option<&mut ClientConsumer> {
        self.consumer.as_mut()
    }

    /// The next delivery, opening the consumer first where a seek left none.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: an opening under way is kept and resumed by the next call.
    pub(crate) async fn next(&mut self) -> Option<Result<Message<Vec<u8>>, pulsar::Error>> {
        self.finish_reopening().await;
        match &mut self.consumer {
            Some(consumer) => consumer.next().await,
            None => pending().await,
        }
    }

    async fn finish_reopening(&mut self) {
        if let Some(reopening) = &mut self.reopening {
            self.consumer = Some(reopening.await);
            self.reopening = None;
        }
    }

    /// Closes the consumer for good.
    pub(crate) async fn close(mut self) {
        self.release().await;
    }

    /// Moves the subscription. Returns whether its cursor moved, and what the caller is told.
    ///
    /// The seek command is sent once. Every wait around it has a limit.
    pub(crate) async fn seek(
        &mut self,
        message_id: Option<MessageIdData>,
        timestamp: Option<u64>,
    ) -> (bool, Result<(), PulsarError>) {
        if let Some(consumer) = &self.consumer {
            self.topics = consumer.topics();
        }
        let exclusive = self.descriptor.sub_type == SubscriptionType::Exclusive;
        // An exclusive subscription has to be free for the consumer that sends the seek. On the
        // other types the server disconnects the consumers before it resets the cursor, so an
        // acknowledgement still on its way is either ignored or undone by the reset.
        if exclusive {
            self.release().await;
        }
        let result = Box::pin(send_seek(
            &self.core,
            &self.descriptor,
            &self.topics,
            message_id,
            timestamp,
        ))
        .await;
        let (moved, result) = match result {
            Ok(()) => (true, Ok(())),
            // The client seeks and then subscribes once more, while the consumer that sent the
            // seek is still attached: an exclusive subscription answers the second attach as
            // busy, so the server has taken the seek.
            Err(err) if exclusive && is_busy(&err) => (true, Ok(())),
            Err(err) => (false, Err(err)),
        };
        if moved {
            // What the consumer had queued was read before the seek.
            self.release().await;
        }
        if self.consumer.is_none() {
            self.reopen().await;
        }
        let result = result.map_err(|e| PulsarError::Receive {
            topic: self.topics.join(","),
            source: box_err(e),
        });
        (moved, result)
    }

    /// Closes the consumer. What it was handed and did not acknowledge goes back to the server.
    async fn release(&mut self) {
        if let Some(mut consumer) = self.consumer.take() {
            close_within(&mut consumer).await;
        }
        // Dropping stops an engine that is still blocked on the queue.
    }

    /// Opens a new consumer and waits for it, up to the bound; past it the opening goes on beside
    /// the driver's commands.
    async fn reopen(&mut self) {
        let client = self.client.clone();
        let descriptor = self.descriptor.clone();
        self.reopening = Some(Box::pin(async move {
            let mut pause = RETRY_PAUSE;
            loop {
                match open_detached(client.clone(), descriptor.clone(), None).await {
                    Ok(consumer) => return consumer,
                    // Said once: the tries go on for as long as the server refuses.
                    Err(err) if pause == RETRY_PAUSE => warn!(
                        target: "ruststream_pulsar::subscriber",
                        topic = %descriptor.display_topic(),
                        error = %err,
                        "the subscription could not be opened again after a seek; retrying",
                    ),
                    Err(err) => debug!(
                        target: "ruststream_pulsar::subscriber",
                        topic = %descriptor.display_topic(),
                        error = %err,
                        "the subscription still cannot be opened",
                    ),
                }
                sleep(pause).await;
                pause = RETRY_PAUSE_MAX.min(pause * 2);
            }
        }));
        let _ = timeout(STEP_BOUND, self.finish_reopening()).await;
    }
}

/// Closes `consumer` and waits for the server's answer, within `CLOSE_TRIES` tries.
async fn close_within(consumer: &mut ClientConsumer) {
    for _ in 0..CLOSE_TRIES {
        // The engine answers a close only once its receive queue has room.
        for _ in 0..DRAIN {
            if consumer.next().now_or_never().flatten().is_none() {
                break;
            }
        }
        if timeout(CLOSE_WAIT, Box::pin(consumer.close()))
            .await
            .is_ok()
        {
            break;
        }
    }
}

/// Sends the seek from a consumer of its own, once.
async fn send_seek(
    core: &Core,
    descriptor: &PulsarSubscription,
    topics: &[String],
    message_id: Option<MessageIdData>,
    timestamp: Option<u64>,
) -> Result<(), pulsar::Error> {
    // A pattern that matches no topic yet has no cursor to move.
    if topics.is_empty() {
        return Ok(());
    }
    // The client goes on dialling for minutes, and the driver settles nothing meanwhile.
    let client = timeout(STEP_BOUND, core.seek_client())
        .await
        .map_err(|elapsed| pulsar::Error::Custom(elapsed.to_string()))??;
    let deadline = Instant::now() + STEP_BOUND;
    let mut sender = loop {
        let opening = open_detached(client.clone(), descriptor.clone(), Some(topics.to_vec()));
        match timeout(STEP_BOUND, opening).await {
            Ok(Ok(sender)) => break sender,
            // The consumer just closed may still hold an exclusive subscription.
            Ok(Err(_)) if Instant::now() < deadline => sleep(RETRY_PAUSE).await,
            Ok(Err(err)) => return Err(pulsar::Error::Custom(err.to_string())),
            Err(elapsed) => return Err(pulsar::Error::Custom(elapsed.to_string())),
        }
    };
    // A multi-topic consumer seeks per topic and rejects an unnamed set, so the topics are
    // always spelled out; the single-topic consumer ignores the list.
    let seek = Box::pin(sender.seek(Some(topics.to_vec()), message_id, timestamp, client));
    // The command has the client's own limit; the wait for the connection ahead of it has none.
    // A seek given up on here is reported and never sent again.
    let answer = timeout(core.operation_timeout() + STEP_BOUND, seek)
        .await
        .map_err(|elapsed| pulsar::Error::Custom(elapsed.to_string()))
        .and_then(|sent| sent);
    // It attaches again by itself after the seek, and an exclusive subscription would refuse
    // the delivering consumer as long as it is there.
    close_within(&mut sender).await;
    answer
}

fn is_busy(err: &pulsar::Error) -> bool {
    matches!(
        err,
        pulsar::Error::Connection(ConnectionError::PulsarError(
            Some(ServerError::ConsumerBusy),
            _
        ))
    )
}
