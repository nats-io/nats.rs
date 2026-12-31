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
    task::{ready, Poll},
    time::Instant,
};

use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Deserializer, Serialize};
use tracing::{debug, trace};

use crate::{Client, Subscriber};

use super::{error, Counter, Endpoints, Guard, Request};

/// Stream of the [Requests][Request] to an endpoint of a [Service][super::Service].
///
/// The service lists the endpoint in its [Info][super::Info] and [Stats][super::Stats] until the
/// endpoint is dropped, even if it is stopped before. To keep its final stats, read them first.
#[must_use = "an endpoint is removed from its service when it is dropped"]
pub struct Endpoint {
    pub(crate) requests: Subscriber,
    pub(crate) stats: Arc<Mutex<Endpoints>>,
    pub(crate) client: Client,
    /// None once the stream has ended. Last, so that `requests` unsubscribes before this is dropped.
    pub(crate) guard: Option<Guard>,
}

impl Stream for Endpoint {
    type Item = Request;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        trace!("polling for next request");
        let Some(message) = ready!(self.requests.poll_next_unpin(cx)) else {
            self.guard = None;
            return Poll::Ready(None);
        };
        debug!("got next message");
        Poll::Ready(Some(Request {
            client: self.client.clone(),
            message,
            counter: Counter {
                issued: Instant::now(),
                endpoint: self.requests.sid,
                stats: self.stats.clone(),
                counted: false.into(),
                failed: false.into(),
                _guard: self.guard.clone(),
            },
        }))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, None)
    }
}

impl Endpoint {
    /// Stops the [Endpoint] and unsubscribes from the subject.
    ///
    /// The server routes no new requests to this endpoint. The requests it already routed stay
    /// readable on this stream, which ends after the last of them. This function does not wait for
    /// that: before closing the client or exiting the process, read the stream to its end, then
    /// flush the client. To give up those requests instead, drop the [Endpoint], which unsubscribes
    /// at once.
    ///
    /// Without a connection, the stream ends only once the client reconnects or gives up, so limit
    /// the wait with a timeout.
    pub async fn stop(&mut self) -> Result<(), std::io::Error> {
        self.requests
            .drain()
            .await
            .map_err(|_| std::io::Error::other("failed to unsubscribe"))
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.stats
            .lock()
            .unwrap()
            .endpoints
            .remove(&self.requests.sid);
    }
}

/// State of a single endpoint.
#[derive(Debug)]
pub(crate) struct Inner {
    /// Without `data`, which the stats handler provides for each response.
    pub(crate) stats: Stats,
    /// Name passed to [Config::stats_handler]: the name set by the user, or the subject.
    pub(crate) handler_name: String,
    /// Endpoint specific metadata
    pub(crate) metadata: HashMap<String, String>,
}

impl From<&Inner> for Info {
    fn from(inner: &Inner) -> Self {
        Info {
            name: inner.stats.name.clone(),
            subject: inner.stats.subject.clone(),
            queue_group: inner.stats.queue_group.clone(),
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
    /// Total processing time for all requests: the time from when a request is read from the
    /// endpoint to its first response, or until it is dropped without one.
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
    /// Queue group to which this endpoint is assigned to. Empty if it has none.
    #[serde(default, deserialize_with = "null_as_default")]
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
    /// Queue group to which this endpoint is assigned. Empty if it has none.
    #[serde(default, deserialize_with = "null_as_default")]
    pub queue_group: String,
    /// Endpoint-specific metadata.
    #[serde(default, deserialize_with = "null_as_default")]
    pub metadata: HashMap<String, String>,
}

pub(crate) fn null_as_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    let value: Option<T> = Option::deserialize(deserializer)?;
    Ok(value.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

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
