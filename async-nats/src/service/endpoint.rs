// Copyright 2020-2023 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    task::Poll,
    time::Instant,
};

use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::{debug, trace};

use crate::{Client, Subscriber};

use super::{error, Endpoints, Request, Shutdown, ShutdownReceiverFuture};

pub struct Endpoint {
    pub(crate) requests: Subscriber,
    pub(crate) stats: Arc<Mutex<Endpoints>>,
    pub(crate) client: Client,
    pub(crate) endpoint: String,
    pub(crate) shutdown: Option<tokio::sync::broadcast::Receiver<Shutdown>>,
    pub(crate) shutdown_future: Option<ShutdownReceiverFuture>,
}

impl Stream for Endpoint {
    type Item = Request;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        trace!("polling for next request");
        if let Some(mut receiver) = self.shutdown.take() {
            // Need to initialize `shutdown_future` on first poll
            self.shutdown_future = Some(Box::pin(async move { receiver.recv().await }));
        }

        if let Some(shutdown) = self.shutdown_future.as_mut() {
            match shutdown.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    debug!("got stop broadcast: {:?}", result);
                    let sid = self.requests.sid;
                    let command = match result {
                        Ok(Shutdown::Drain) => crate::Command::Drain { sid: Some(sid) },
                        _ => crate::Command::Unsubscribe { sid, max: None },
                    };
                    // A dropped command would leave the endpoint subscribed. When the command
                    // channel is full, the send runs on its own task, as in `Subscriber::drop`:
                    // a send that waited for this endpoint's next poll could hold the channel's
                    // next free slot while the caller awaits a response that needs that slot.
                    match self.requests.sender.try_send(command) {
                        Ok(()) => {}
                        Err(tokio::sync::mpsc::error::TrySendError::Full(command)) => {
                            match tokio::runtime::Handle::try_current() {
                                Ok(handle) => {
                                    let sender = self.requests.sender.clone();
                                    handle.spawn(async move {
                                        if let Err(err) = sender.send(command).await {
                                            debug!(
                                                "failed to send endpoint shutdown command: {err}"
                                            );
                                        }
                                    });
                                }
                                Err(_) => {
                                    debug!("no runtime to send endpoint shutdown command");
                                }
                            }
                        }
                        Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {}
                    }

                    // Clear future, can't be resumed after completion
                    self.shutdown_future = None;
                }
                Poll::Pending => {
                    trace!("stop broadcast still pending");
                }
            }
        }

        trace!("checking for new messages");
        match self.requests.poll_next_unpin(cx) {
            Poll::Ready(message) => {
                debug!("got next message");
                match message {
                    Some(message) => Poll::Ready(Some(Request {
                        issued: Instant::now(),
                        stats: self.stats.clone(),
                        client: self.client.clone(),
                        message,
                        endpoint: self.endpoint.clone(),
                    })),
                    None => Poll::Ready(None),
                }
            }

            Poll::Pending => {
                trace!("still pending for messages");
                Poll::Pending
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

impl Endpoint {
    /// Stops the [Endpoint] and unsubscribes from the subject.
    pub async fn stop(&mut self) -> Result<(), std::io::Error> {
        self.requests
            .unsubscribe()
            .await
            .map_err(|_| std::io::Error::other("failed to unsubscribe"))
    }

    /// Drains the [Endpoint].
    ///
    /// The server routes no new requests to this endpoint. The requests it already routed stay
    /// readable on this stream, which ends after the last of them. A later [Service::stop] or
    /// [Service::drain] does not change this endpoint.
    ///
    /// [Service::stop]: super::Service::stop
    /// [Service::drain]: super::Service::drain
    pub async fn drain(&mut self) -> Result<(), std::io::Error> {
        self.requests
            .drain()
            .await
            .map_err(|_| std::io::Error::other("failed to drain"))?;
        // The endpoint leaves the service's shutdown signal only once the drain command is
        // enqueued. A later `Service::stop` then cannot unsubscribe it in the middle of the
        // drain, and a canceled call leaves the endpoint reachable by that signal.
        self.shutdown = None;
        self.shutdown_future = None;
        Ok(())
    }
}

/// Stats of a single endpoint.
/// Right now, there is only one business endpoint, all other are internals.
#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub(crate) struct Inner {
    // Response type.
    #[serde(rename = "type")]
    pub(crate) kind: String,
    /// Endpoint name.
    pub(crate) name: String,
    /// The subject on which the endpoint is registered
    pub(crate) subject: String,
    /// Endpoint specific metadata
    pub(crate) metadata: HashMap<String, String>,
    /// Number of requests handled.
    #[serde(rename = "num_requests")]
    pub(crate) requests: usize,
    /// Number of errors occurred.
    #[serde(rename = "num_errors")]
    pub(crate) errors: usize,
    /// Total processing time for all requests.
    #[serde(default, with = "serde_nanos")]
    pub(crate) processing_time: std::time::Duration,
    /// Average processing time for request.
    #[serde(default, with = "serde_nanos")]
    pub(crate) average_processing_time: std::time::Duration,
    /// Last error that occurred.
    pub(crate) last_error: Option<error::Error>,
    /// Custom data added by [Config::stats_handler]
    pub(crate) data: Option<serde_json::Value>,
    /// Queue group to which this endpoint is assigned to.
    pub(crate) queue_group: String,
}

impl From<Inner> for Stats {
    fn from(inner: Inner) -> Self {
        Stats {
            name: inner.name,
            subject: inner.subject,
            requests: inner.requests,
            errors: inner.errors,
            processing_time: inner.processing_time,
            average_processing_time: inner.average_processing_time,
            last_error: inner.last_error,
            data: inner.data,
            queue_group: inner.queue_group,
        }
    }
}

impl From<&Inner> for Info {
    fn from(inner: &Inner) -> Self {
        Info {
            name: inner.name.clone(),
            subject: inner.subject.clone(),
            queue_group: inner.queue_group.clone(),
            metadata: inner.metadata.clone(),
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct Stats {
    /// Endpoint name.
    pub name: String,
    /// The subject on which the endpoint is registered
    pub subject: String,
    /// Number of requests handled.
    #[serde(rename = "num_requests")]
    pub requests: usize,
    /// Number of errors occurred.
    #[serde(rename = "num_errors")]
    pub errors: usize,
    /// Total processing time for all requests.
    #[serde(default, with = "serde_nanos")]
    pub processing_time: std::time::Duration,
    /// Average processing time for request.
    #[serde(default, with = "serde_nanos")]
    pub average_processing_time: std::time::Duration,
    /// Last error that occurred.
    #[serde(with = "serde_error_string")]
    pub last_error: Option<error::Error>,
    /// Custom data added by [crate::service::Config::stats_handler]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    /// Queue group to which this endpoint is assigned to.
    pub queue_group: String,
}

mod serde_error_string {
    use serde::{Deserialize, Deserializer, Serializer};

    use super::error;

    pub(crate) fn serialize<S>(
        error: &Option<error::Error>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match error {
            Some(error) => serializer.serialize_str(&format!("{}:{}", error.code, error.status)),
            None => serializer.serialize_str(""),
        }
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Option<error::Error>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let string = String::deserialize(deserializer)?;
        if string.is_empty() {
            Ok(None)
        } else if let Some((code, status)) = &string.split_once(':') {
            let err_code: usize = code.parse().unwrap_or(0);
            let status = if err_code == 0 {
                string.clone()
            } else {
                status.to_string()
            };
            Ok(Some(error::Error {
                code: err_code,
                status,
            }))
        } else {
            Ok(Some(error::Error {
                code: 0,
                status: string,
            }))
        }
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct Info {
    /// Name of the endpoint.
    pub name: String,
    /// Endpoint subject.
    pub subject: String,
    /// Queue group to which this endpoint is assigned.
    pub queue_group: String,
    /// Endpoint-specific metadata.
    #[serde(default, deserialize_with = "null_meta_as_default")]
    pub metadata: HashMap<String, String>,
}

pub(crate) fn null_meta_as_default<'de, D>(
    deserializer: D,
) -> Result<HashMap<String, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let metadata: Option<HashMap<String, String>> = Option::deserialize(deserializer)?;
    Ok(metadata.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::{sync::atomic::AtomicUsize, time::Duration};

    use futures_util::FutureExt;
    use tokio::sync::{broadcast, mpsc, watch};

    use crate::{client::Statistics, connection::State, Command, Message};

    const SID: u64 = 7;

    /// Builds an [Endpoint] with no connection behind it, over a command channel that holds
    /// `command_capacity` commands. It returns the endpoint, the receiver of the commands the
    /// endpoint sends to the client, and the sender of its requests.
    fn endpoint(
        shutdown: broadcast::Receiver<Shutdown>,
        command_capacity: usize,
    ) -> (Endpoint, mpsc::Receiver<Command>, mpsc::Sender<Message>) {
        let (command_tx, command_rx) = mpsc::channel(command_capacity);
        let (endpoint, message_tx) = endpoint_on(shutdown, command_tx, SID);
        (endpoint, command_rx, message_tx)
    }

    /// Builds an [Endpoint] with subscription `sid` and no connection behind it, which sends
    /// its commands to `command_tx`. It returns the endpoint and the sender of its requests.
    fn endpoint_on(
        shutdown: broadcast::Receiver<Shutdown>,
        command_tx: mpsc::Sender<Command>,
        sid: u64,
    ) -> (Endpoint, mpsc::Sender<Message>) {
        let (message_tx, message_rx) = mpsc::channel(8);
        let client = Client::new(
            watch::channel(None).1,
            watch::channel(State::Connected).1,
            command_tx.clone(),
            8,
            "_INBOX".to_string(),
            None,
            Arc::new(AtomicUsize::new(1024)),
            Arc::new(Statistics::default()),
            false,
        );
        let endpoint = Endpoint {
            requests: Subscriber::new(sid, command_tx, message_rx),
            stats: Arc::new(Mutex::new(Endpoints {
                endpoints: HashMap::from([("products".to_string(), Inner::default())]),
            })),
            client,
            endpoint: "products".to_string(),
            shutdown: Some(shutdown),
            shutdown_future: None,
        };
        (endpoint, message_tx)
    }

    /// A `Shutdown::Drain` from the service makes the endpoint drain its subscription.
    #[tokio::test]
    async fn service_drain_drains_subscription() {
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (mut endpoint, mut commands, _requests) = endpoint(shutdown_rx, 8);

        shutdown_tx.send(Shutdown::Drain).unwrap();
        assert!(endpoint.next().now_or_never().is_none());

        assert!(matches!(
            commands.try_recv(),
            Ok(Command::Drain { sid: Some(SID) })
        ));
    }

    /// A `Shutdown::Stop` from the service makes the endpoint unsubscribe at once.
    #[tokio::test]
    async fn service_stop_unsubscribes() {
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (mut endpoint, mut commands, _requests) = endpoint(shutdown_rx, 8);

        shutdown_tx.send(Shutdown::Stop).unwrap();
        assert!(endpoint.next().now_or_never().is_none());

        assert!(matches!(
            commands.try_recv(),
            Ok(Command::Unsubscribe {
                sid: SID,
                max: None
            })
        ));
    }

    /// A service stop after `Endpoint::drain` does not unsubscribe the draining endpoint.
    #[tokio::test]
    async fn drain_ignores_later_service_stop() {
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (mut endpoint, mut commands, _requests) = endpoint(shutdown_rx, 8);

        endpoint.drain().await.unwrap();
        assert!(matches!(
            commands.try_recv(),
            Ok(Command::Drain { sid: Some(SID) })
        ));

        // A draining endpoint holds no shutdown receiver, so this send can fail.
        let _ = shutdown_tx.send(Shutdown::Stop);
        assert!(endpoint.next().now_or_never().is_none());

        assert!(commands.try_recv().is_err());
    }

    /// A shutdown command waits for room in a full command channel, and is not lost.
    #[tokio::test]
    async fn service_drain_waits_for_command_capacity() {
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (mut endpoint, mut commands, _requests) = endpoint(shutdown_rx, 1);
        endpoint
            .requests
            .sender
            .try_send(Command::Reconnect)
            .unwrap();

        shutdown_tx.send(Shutdown::Drain).unwrap();
        assert!(endpoint.next().now_or_never().is_none());
        assert!(matches!(commands.try_recv(), Ok(Command::Reconnect)));

        // The send completes without another poll of the endpoint.
        let command = tokio::time::timeout(Duration::from_secs(5), commands.recv())
            .await
            .expect("the shutdown command did not reach the client");
        assert!(matches!(command, Some(Command::Drain { sid: Some(SID) })));
    }

    /// Shutdown commands that find the command channel full do not block a response from
    /// another endpoint on the same client, even when the response is awaited before the
    /// other endpoint is polled again.
    #[tokio::test]
    async fn full_command_channel_does_not_block_responses() {
        let (shutdown_tx, _) = broadcast::channel(1);
        let (command_tx, mut command_rx) = mpsc::channel(1);
        let (mut first, first_requests) =
            endpoint_on(shutdown_tx.subscribe(), command_tx.clone(), SID);
        let (mut second, _second_requests) =
            endpoint_on(shutdown_tx.subscribe(), command_tx.clone(), SID + 1);
        command_tx.try_send(Command::Reconnect).unwrap();
        first_requests
            .try_send(Message {
                subject: "products".into(),
                reply: Some("reply".into()),
                payload: "request".into(),
                headers: None,
                status: None,
                description: None,
                length: 0,
            })
            .unwrap();

        // Both endpoints see the signal while the channel is full. The first may already
        // yield its request.
        shutdown_tx.send(Shutdown::Stop).unwrap();
        let early_request = first.next().now_or_never().flatten();
        assert!(second.next().now_or_never().is_none());

        // The client reads commands as the connection would.
        let client = tokio::spawn(async move {
            let mut commands = Vec::new();
            while commands.len() < 4 {
                commands.push(command_rx.recv().await.unwrap());
            }
            commands
        });

        // The request loop answers a request before it polls the second endpoint again.
        tokio::time::timeout(Duration::from_secs(5), async {
            let request = match early_request {
                Some(request) => request,
                None => first.next().await.unwrap(),
            };
            request.respond(Ok("response".into())).await.unwrap();
        })
        .await
        .expect("the response waits for the second endpoint's shutdown command");

        let commands = tokio::time::timeout(Duration::from_secs(5), client)
            .await
            .expect("a shutdown command did not reach the client")
            .unwrap();
        let unsubscribed: Vec<u64> = commands
            .iter()
            .filter_map(|command| match command {
                Command::Unsubscribe { sid, max: None } => Some(*sid),
                _ => None,
            })
            .collect();
        assert_eq!(unsubscribed.len(), 2);
        assert!(unsubscribed.contains(&SID) && unsubscribed.contains(&(SID + 1)));
        assert!(commands
            .iter()
            .any(|command| matches!(command, Command::Publish(_))));
    }

    /// An `Endpoint::drain` canceled before the client accepts its command keeps the shutdown signal.
    #[tokio::test]
    async fn canceled_drain_keeps_service_stop() {
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (mut endpoint, mut commands, _requests) = endpoint(shutdown_rx, 1);
        endpoint
            .requests
            .sender
            .try_send(Command::Reconnect)
            .unwrap();

        assert!(endpoint.drain().now_or_never().is_none());
        assert!(matches!(commands.try_recv(), Ok(Command::Reconnect)));

        shutdown_tx.send(Shutdown::Stop).unwrap();
        assert!(endpoint.next().now_or_never().is_none());

        assert!(matches!(
            commands.try_recv(),
            Ok(Command::Unsubscribe {
                sid: SID,
                max: None
            })
        ));
    }

    #[test]
    fn error_serde() {
        #[derive(Serialize, Deserialize, PartialEq, Eq, Debug)]
        struct WithOptionalError {
            #[serde(with = "serde_error_string")]
            error: Option<error::Error>,
        }

        // serialize and deserialize error with value.
        let with_error = WithOptionalError {
            error: Some(error::Error {
                code: 500,
                status: "error".to_string(),
            }),
        };

        let serialized = serde_json::to_string(&with_error).unwrap();
        assert_eq!(serialized, r#"{"error":"500:error"}"#);

        let deserialized: WithOptionalError = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, with_error);

        // serialize and deserialize error without value.
        let without_error = WithOptionalError { error: None };
        let serialized = serde_json::to_string(&without_error).unwrap();
        assert_eq!(serialized, r#"{"error":""}"#);

        let deserialized: WithOptionalError = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized, without_error);

        // deserialize error without code.
        let serialized = r#"{"error":"error"}"#;
        let deserialized: WithOptionalError = serde_json::from_str(serialized).unwrap();
        assert_eq!(
            deserialized,
            WithOptionalError {
                error: Some(error::Error {
                    code: 0,
                    status: "error".to_string(),
                })
            }
        );

        // deserialize error with invalid code.
        let serialized = r#"{"error":"invalid:error"}"#;
        let deserialized: WithOptionalError = serde_json::from_str(serialized).unwrap();
        assert_eq!(
            deserialized,
            WithOptionalError {
                error: Some(error::Error {
                    code: 0,
                    status: "invalid:error".to_string(),
                })
            }
        );
    }
}
