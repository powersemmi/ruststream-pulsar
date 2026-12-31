//! The integration suite, one test binary: each file under `tests/` is a module of it.

// The suite publishes through `Publisher::publish`, the trait method itself.
#![allow(deprecated)]

mod live;

mod asyncapi;
mod conformance_pulsar;
mod delayed_retry;
mod delivery_topic;
mod descriptor_sources;
mod drop_live;
mod harness_manual;
mod integration_pulsar;
mod live_subscription_types;
mod live_topics;
mod prelude_names;
mod publish_options;
mod retry_declaration;
mod seek_context;
mod seek_live;
mod subscription_types;
