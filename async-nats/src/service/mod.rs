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

pub mod error;

use std::{
    collections::{BTreeMap, HashMap},
    fmt::Display,
    panic::{catch_unwind, AssertUnwindSafe},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use bytes::Bytes;
pub mod endpoint;
use crate::datetime::{self, rfc3339, DateTime};
use futures_util::{
    stream::{self, SelectAll},
    Future, FutureExt, StreamExt,
};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::LazyLock;
use tokio::{
    runtime::Handle,
    sync::{mpsc::Sender, oneshot},
    task::{unconstrained, JoinHandle},
};
use tracing::{debug, error, warn};

use crate::{
    client::PublishErrorKind, Client, Command, Error, HeaderMap, Message, PublishError, Subject,
    Subscriber,
};

use self::endpoint::Endpoint;

const SERVICE_API_PREFIX: &str = "$SRV";
const DEFAULT_QUEUE_GROUP: &str = "q";
pub const NATS_SERVICE_ERROR: &str = "Nats-Service-Error";
pub const NATS_SERVICE_ERROR_CODE: &str = "Nats-Service-Error-Code";

// uses recommended semver validation expression from
// https://semver.org/#is-there-a-suggested-regular-expression-regex-to-check-a-semver-string
static SEMVER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-((?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*)(?:\.(?:0|[1-9]\d*|\d*[a-zA-Z-][0-9a-zA-Z-]*))*))?(?:\+([0-9a-zA-Z-]+(?:\.[0-9a-zA-Z-]+)*))?$")
        .unwrap()
});
// From ADR-33: Name can only have A-Z, a-z, 0-9, dash, underscore.
static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[A-Za-z0-9\-_]+$").unwrap());

/// Represents state for all endpoints that were not dropped yet, by the id of their subscription,
/// which is also the order they were added in.
#[derive(Debug)]
pub(crate) struct Endpoints {
    pub(crate) endpoints: BTreeMap<u64, endpoint::Inner>,
    /// For the endpoints that are added. None once the service was stopped, so that none can be.
    guard: Option<Guard>,
}

/// Held by the discovery task, each [Endpoint] that has not ended, and each [Request]. [Stopped]
/// completes when the last one is dropped.
pub(crate) type Guard = Arc<oneshot::Sender<()>>;

/// Stops the service, at the latest when it is dropped. Shared by the [Service] and every [Group]
/// and [`EndpointBuilder`] made from it.
#[derive(Debug)]
struct Shutdown {
    state: Arc<Mutex<Endpoints>>,
    /// Ids of the subscriptions to discovery requests.
    discovery: Vec<u64>,
    sender: Sender<Command>,
    runtime: Handle,
}

impl Shutdown {
    /// Drains all subscriptions of the service. A task sends the commands that find the channel
    /// full: a drop cannot wait for room, and a canceled [Service::stop] no longer does.
    fn drain(&self) -> Option<JoinHandle<()>> {
        // Discovery goes first, so that it is over once an endpoint ends.
        let mut sids = self.discovery.clone();
        {
            let mut state = self.state.lock().unwrap();
            state.guard = None;
            sids.extend(state.endpoints.keys());
        }
        let sender = self.sender.clone();
        let mut send = Box::pin(async move {
            for sid in sids {
                // Fails only when the client is closed, which ended the subscription too.
                sender.send(Command::Drain { sid: Some(sid) }).await.ok();
            }
        });
        // Needs no task if there is room, since the runtime can be gone, or blocked by a caller that
        // waits for this, such as a `Drop` that runs `Service::stop` to its end.
        match unconstrained(&mut send).now_or_never() {
            Some(()) => None,
            None => Some(self.runtime.spawn(send)),
        }
    }
}

impl Drop for Shutdown {
    fn drop(&mut self) {
        if self.state.lock().unwrap().guard.is_some() {
            self.drain();
        }
    }
}

/// Response for `PING` requests.
#[derive(Serialize, Deserialize)]
pub struct PingResponse {
    /// Response type.
    #[serde(rename = "type")]
    pub kind: String,
    /// Service name.
    pub name: String,
    /// Service id.
    pub id: String,
    /// Service version.
    pub version: String,
    /// Additional metadata
    #[serde(default, deserialize_with = "endpoint::null_as_default")]
    pub metadata: HashMap<String, String>,
}

/// Response for `STATS` requests.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Stats {
    /// Response type.
    #[serde(rename = "type")]
    pub kind: String,
    /// Service name.
    pub name: String,
    /// Service id.
    pub id: String,
    // Service version.
    pub version: String,
    /// Additional metadata
    #[serde(default, deserialize_with = "endpoint::null_as_default")]
    pub metadata: HashMap<String, String>,
    #[serde(with = "rfc3339")]
    pub started: DateTime,
    /// Statistics of all endpoints.
    pub endpoints: Vec<endpoint::Stats>,
}

/// Information about service instance.
/// Service name.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Info {
    /// Response type.
    #[serde(rename = "type")]
    pub kind: String,
    /// Service name.
    pub name: String,
    /// Service id.
    pub id: String,
    /// Service description.
    pub description: String,
    /// Service version.
    pub version: String,
    /// Additional metadata
    #[serde(default, deserialize_with = "endpoint::null_as_default")]
    pub metadata: HashMap<String, String>,
    /// Info about all service endpoints.
    pub endpoints: Vec<endpoint::Info>,
}

/// Configuration of the [Service].
#[derive(Serialize, Deserialize, Debug)]
pub struct Config {
    /// Really the kind of the service. Shared by all the services that have the same name.
    /// This name can only have A-Z, a-z, 0-9, dash, underscore
    pub name: String,
    /// a human-readable description about the service
    pub description: Option<String>,
    /// A SemVer valid service version.
    pub version: String,
    /// Custom handler for providing the `EndpointStats.data` value.
    #[serde(skip)]
    pub stats_handler: Option<StatsHandler>,
    /// Additional service metadata
    pub metadata: Option<HashMap<String, String>>,
    /// Custom queue group config
    pub queue_group: Option<String>,
}

pub struct ServiceBuilder {
    client: Client,
    description: Option<String>,
    stats_handler: Option<StatsHandler>,
    metadata: Option<HashMap<String, String>>,
    queue_group: Option<String>,
}

impl ServiceBuilder {
    fn new(client: Client) -> Self {
        Self {
            client,
            description: None,
            stats_handler: None,
            metadata: None,
            queue_group: Some(DEFAULT_QUEUE_GROUP.to_string()),
        }
    }

    /// Description for the service.
    pub fn description<S: ToString>(mut self, description: S) -> Self {
        self.description = Some(description.to_string());
        self
    }

    /// Handler for custom service statistics. It runs for each endpoint on every `STATS` request
    /// and [Service::stats] call. If it panics, that endpoint gets no custom data.
    /// It must not call [Service::stats] itself, which waits until the handler is free.
    pub fn stats_handler<F>(mut self, handler: F) -> Self
    where
        F: FnMut(String, endpoint::Stats) -> serde_json::Value + Send + Sync + 'static,
    {
        self.stats_handler = Some(StatsHandler(Box::new(handler)));
        self
    }

    /// Additional service metadata.
    pub fn metadata(mut self, metadata: HashMap<String, String>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Custom queue group. Default is `q`.
    pub fn queue_group<S: ToString>(mut self, queue_group: S) -> Self {
        self.queue_group = Some(queue_group.to_string());
        self
    }

    /// No queue group, so that every instance of the service gets every request.
    /// Groups and endpoints can still set their own.
    pub fn no_queue_group(mut self) -> Self {
        self.queue_group = None;
        self
    }

    /// Starts the service with configured options.
    pub async fn start<N: ToString, V: ToString>(
        self,
        name: N,
        version: V,
    ) -> Result<Service, Error> {
        let mut service = Service::add(
            self.client,
            Config {
                name: name.to_string(),
                version: version.to_string(),
                description: self.description,
                stats_handler: self.stats_handler,
                metadata: self.metadata,
                queue_group: None,
            },
        )
        .await?;
        // `Config` cannot express this: `None` there means the default queue group.
        service.root.queue_group = self.queue_group;
        Ok(service)
    }
}

/// Verbs that can be used to acquire information from the services.
pub enum Verb {
    Ping,
    Stats,
    Info,
    Schema,
}

impl Display for Verb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Verb::Ping => write!(f, "PING"),
            Verb::Stats => write!(f, "STATS"),
            Verb::Info => write!(f, "INFO"),
            Verb::Schema => write!(f, "SCHEMA"),
        }
    }
}

pub trait ServiceExt {
    type Output: Future<Output = Result<Service, crate::Error>>;

    /// Adds a Service instance.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// use futures_util::StreamExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client
    ///     .add_service(async_nats::service::Config {
    ///         name: "generator".to_string(),
    ///         version: "1.0.0".to_string(),
    ///         description: None,
    ///         stats_handler: None,
    ///         metadata: None,
    ///         queue_group: None,
    ///     })
    ///     .await?;
    ///
    /// let mut endpoint = service.endpoint("get").await?;
    ///
    /// if let Some(request) = endpoint.next().await {
    ///     request.respond(Ok("hello".into())).await?;
    /// }
    ///
    /// # Ok(())
    /// # }
    /// ```
    fn add_service(&self, config: Config) -> Self::Output;

    /// Returns Service instance builder.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// use futures_util::StreamExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client
    ///     .service_builder()
    ///     .description("some service")
    ///     .stats_handler(|endpoint, stats| serde_json::json!({ "endpoint": endpoint }))
    ///     .start("products", "1.0.0")
    ///     .await?;
    ///
    /// let mut endpoint = service.endpoint("get").await?;
    ///
    /// if let Some(request) = endpoint.next().await {
    ///     request.respond(Ok("hello".into())).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    fn service_builder(&self) -> ServiceBuilder;
}

impl ServiceExt for Client {
    type Output = Pin<Box<dyn Future<Output = Result<Service, crate::Error>> + Send>>;

    fn add_service(&self, config: Config) -> Self::Output {
        let client = self.clone();
        Box::pin(async { Service::add(client, config).await })
    }

    fn service_builder(&self) -> ServiceBuilder {
        ServiceBuilder::new(self.clone())
    }
}

/// Service instance.
///
/// # Examples
///
/// ```no_run
/// # #[tokio::main]
/// # async fn main() -> Result<(), async_nats::Error> {
/// use async_nats::service::ServiceExt;
/// use futures_util::StreamExt;
/// let client = async_nats::connect("demo.nats.io").await?;
/// let mut service = client.service_builder().start("generator", "1.0.0").await?;
/// let mut endpoint = service.endpoint("get").await?;
///
/// if let Some(request) = endpoint.next().await {
///     request.respond(Ok("hello".into())).await?;
/// }
///
/// # Ok(())
/// # }
/// ```
///
/// Dropping the [Service] and every [Group] and [`EndpointBuilder`] made from it stops the service
/// in the background, in the same way as [Service::stop].
#[derive(Debug)]
#[must_use = "a service stops when it is dropped"]
pub struct Service {
    /// The group without a prefix, which every other group and endpoint is made from.
    root: Group,
    stats_handler: Arc<Mutex<Option<StatsHandler>>>,
    info: Info,
    started: DateTime,
    stopped: Stopped,
}

/// Future returned by [Service::stop]. It completes once the service has finished: it no longer
/// answers discovery requests, each [Endpoint] was read to its end or dropped, and each [Request]
/// was dropped. It gets there as well when the client is closed meanwhile.
///
/// It never completes while an [Endpoint] is neither read to its end nor dropped, or while a
/// [Request] is kept. So do not await it in the task that still has to read an endpoint. Without a
/// connection it waits until the client reconnects or gives up, so limit the wait with a timeout.
///
/// Dropping it changes nothing, the service stops anyway.
#[derive(Debug)]
pub struct Stopped(oneshot::Receiver<()>);

impl Future for Stopped {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // Nothing is ever sent, so this is ready once the last `Guard` is dropped.
        Pin::new(&mut self.0).poll(cx).map(|_| ())
    }
}

impl Service {
    async fn add(client: Client, config: Config) -> Result<Service, Error> {
        // validate service version semver string.
        if !SEMVER.is_match(config.version.as_str()) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "service version is not a valid semver string",
            )));
        }
        // validate service name.
        if !NAME.is_match(config.name.as_str()) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "service name is not a valid string (only A-Z, a-z, 0-9, _, - are allowed)",
            )));
        }
        let (guard, stopped) = oneshot::channel();
        let guard = Arc::new(guard);
        let endpoints_state = Arc::new(Mutex::new(Endpoints {
            endpoints: BTreeMap::new(),
            guard: Some(guard.clone()),
        }));
        let stats_handler = Arc::new(Mutex::new(config.stats_handler));

        let queue_group = config
            .queue_group
            .unwrap_or(DEFAULT_QUEUE_GROUP.to_string());
        let id = crate::id_generator::next();
        let started = datetime::now();
        let info = Info {
            kind: "io.nats.micro.v1.info_response".to_string(),
            name: config.name.clone(),
            id: id.clone(),
            description: config.description.clone().unwrap_or_default(),
            version: config.version.clone(),
            metadata: config.metadata.clone().unwrap_or_default(),
            endpoints: Vec::new(),
        };

        // create subscriptions for all verbs.
        let mut pings =
            verb_subscription(client.clone(), Verb::Ping, config.name.clone(), id.clone()).await?;
        let mut infos =
            verb_subscription(client.clone(), Verb::Info, config.name.clone(), id.clone()).await?;
        let mut stats =
            verb_subscription(client.clone(), Verb::Stats, config.name.clone(), id.clone()).await?;

        let shutdown = Arc::new(Shutdown {
            state: endpoints_state.clone(),
            discovery: [&pings, &infos, &stats]
                .into_iter()
                .flat_map(|verb| verb.get_ref().iter())
                .map(|subscriber| subscriber.sid)
                .collect(),
            sender: client.sender.clone(),
            runtime: Handle::current(),
        });

        // Start a task for handling verbs subscriptions. It ends with them.
        tokio::task::spawn({
            let info = info.clone();
            let endpoints_state = endpoints_state.clone();
            let stats_handler = stats_handler.clone();
            let client = client.clone();
            async move {
                let _guard = guard;
                loop {
                    tokio::select! {
                        Some(ping) = pings.next() => {
                            let Some(reply) = ping.reply else { continue };
                            let pong = PingResponse {
                                kind: "io.nats.micro.v1.ping_response".to_string(),
                                name: info.name.clone(),
                                id: info.id.clone(),
                                version: info.version.clone(),
                                metadata: info.metadata.clone(),
                            };
                            respond_to_verb(&client, Verb::Ping, reply, &pong).await?;
                        },
                        Some(info_request) = infos.next() => {
                            let Some(reply) = info_request.reply else { continue };
                            let info = info_with_endpoints(&info, &endpoints_state);
                            respond_to_verb(&client, Verb::Info, reply, &info).await?;
                        },
                        Some(stats_request) = stats.next() => {
                            let Some(reply) = stats_request.reply else { continue };
                            let stats = stats_with_endpoints(&info, started, &endpoints_state, &stats_handler);
                            respond_to_verb(&client, Verb::Stats, reply, &stats).await?;
                        },
                        else => break,
                    }
                }
                Ok::<(), Error>(())
            }
        });
        Ok(Service {
            root: Group {
                prefix: String::new(),
                client,
                shutdown,
                queue_group: Some(queue_group),
            },
            stats_handler,
            info,
            started,
            stopped: Stopped(stopped),
        })
    }
    /// Stops this instance of the [Service].
    /// If there are more instances of [Services][Service] with the same name, the [Service] will
    /// be scaled down by one instance. If it was the only running instance, it will effectively
    /// remove the service entirely.
    ///
    /// Each [Endpoint] is stopped as [`Endpoint::stop`] does. This function does not wait until its
    /// requests are read, but the future it returns does: await [Stopped], then flush the client,
    /// before closing it or exiting the process.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// use futures_util::StreamExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let service = client.service_builder().start("generator", "1.0.0").await?;
    /// let mut endpoint = service.endpoint("get").await?;
    /// tokio::spawn(async move {
    ///     while let Some(request) = endpoint.next().await {
    ///         request.respond(Ok("hello".into())).await.ok();
    ///     }
    /// });
    ///
    /// let stopped = service.stop().await?;
    /// stopped.await;
    /// client.flush().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn stop(self) -> Result<Stopped, Error> {
        if let Some(rest) = self.root.shutdown.drain() {
            rest.await?;
        }
        Ok(self.stopped)
    }

    /// Resets [Stats] of the [Service] instance.
    pub async fn reset(&mut self) {
        let mut state = self.root.shutdown.state.lock().unwrap();
        for endpoint::Inner { stats, .. } in state.endpoints.values_mut() {
            stats.errors = 0;
            stats.processing_time = Duration::default();
            stats.requests = 0;
            stats.average_processing_time = Duration::default();
            stats.last_error = None;
        }
    }

    /// Returns [Stats] for this service instance, as a `STATS` request would.
    /// Like one, it calls the stats handler for each endpoint.
    pub async fn stats(&self) -> Stats {
        stats_with_endpoints(
            &self.info,
            self.started,
            &self.root.shutdown.state,
            &self.stats_handler,
        )
    }

    /// Returns [Info] for this service instance.
    pub async fn info(&self) -> Info {
        info_with_endpoints(&self.info, &self.root.shutdown.state)
    }

    /// Creates a group for endpoints under common prefix.
    /// The prefix cannot have a `>` token. Adding an endpoint to such a group returns an error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let v1 = service.group("v1");
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn group<S: ToString>(&self, prefix: S) -> Group {
        self.root.group(prefix)
    }

    /// Creates a group for endpoints under common prefix with custom queue group.
    /// The prefix cannot have a `>` token. Adding an endpoint to such a group returns an error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let v1 = service.group("v1");
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn group_with_queue_group<S: ToString, Z: ToString>(
        &self,
        prefix: S,
        queue_group: Z,
    ) -> Group {
        self.root.group_with_queue_group(prefix, queue_group)
    }

    /// Builder for customized [Endpoint] creation.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let products = service
    ///     .endpoint_builder()
    ///     .name("api")
    ///     .add("products")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn endpoint_builder(&self) -> EndpointBuilder {
        self.root.endpoint_builder()
    }

    /// Adds a new endpoint to the [Service].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let products = service.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn endpoint<S: ToString>(&self, subject: S) -> Result<Endpoint, Error> {
        self.root.endpoint(subject).await
    }
}

#[derive(Debug)]
pub struct Group {
    /// Ends with a dot, unless it is empty.
    prefix: String,
    client: Client,
    shutdown: Arc<Shutdown>,
    queue_group: Option<String>,
}

impl Group {
    /// Creates a group for [Endpoints][Endpoint] under common prefix.
    /// The prefix cannot have a `>` token. Adding an endpoint to such a group returns an error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let v1 = service.group("v1");
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn group<S: ToString>(&self, prefix: S) -> Group {
        let mut prefix = prefix.to_string();
        // An empty group name adds no prefix.
        if !prefix.is_empty() {
            prefix.push('.');
        }
        Group {
            prefix: self.prefix.clone() + &prefix,
            client: self.client.clone(),
            shutdown: self.shutdown.clone(),
            queue_group: self.queue_group.clone(),
        }
    }

    /// Creates a group for [Endpoints][Endpoint] under common prefix with custom queue group.
    /// The prefix cannot have a `>` token. Adding an endpoint to such a group returns an error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let v1 = service.group("v1");
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn group_with_queue_group<S: ToString, Z: ToString>(
        &self,
        prefix: S,
        queue_group: Z,
    ) -> Group {
        Group {
            queue_group: Some(queue_group.to_string()),
            ..self.group(prefix)
        }
    }

    /// Removes the queue group of this [Group], so that every instance of the [Service] gets every
    /// request. Groups and endpoints created from it inherit that, but can still set their own.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    ///
    /// let v1 = service.group("v1").no_queue_group();
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn no_queue_group(mut self) -> Group {
        self.queue_group = None;
        self
    }

    /// Adds a new endpoint to the [Service] under current [Group]
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    /// let v1 = service.group("v1");
    ///
    /// let products = v1.endpoint("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn endpoint<S: ToString>(&self, subject: S) -> Result<Endpoint, Error> {
        let endpoint = self.endpoint_builder();
        endpoint.add(subject.to_string()).await
    }

    /// Builder for customized [Endpoint] creation under current [Group]
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// let client = async_nats::connect("demo.nats.io").await?;
    /// let mut service = client.service_builder().start("service", "1.0.0").await?;
    /// let v1 = service.group("v1");
    ///
    /// let products = v1.endpoint_builder().name("api").add("products").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn endpoint_builder(&self) -> EndpointBuilder {
        EndpointBuilder {
            client: self.client.clone(),
            shutdown: self.shutdown.clone(),
            name: None,
            metadata: None,
            queue_group: self.queue_group.clone(),
            prefix: self.prefix.clone(),
        }
    }
}

async fn verb_subscription(
    client: Client,
    verb: Verb,
    name: String,
    id: String,
) -> Result<stream::Fuse<SelectAll<Subscriber>>, Error> {
    let verb_all = client
        .subscribe(format!("{SERVICE_API_PREFIX}.{verb}"))
        .await?;
    let verb_name = client
        .subscribe(format!("{SERVICE_API_PREFIX}.{verb}.{name}"))
        .await?;
    let verb_id = client
        .subscribe(format!("{SERVICE_API_PREFIX}.{verb}.{name}.{id}"))
        .await?;
    Ok(stream::select_all([verb_all, verb_id, verb_name]).fuse())
}

/// Answers a discovery request. A response that cannot be sent, for example because it is over the
/// max payload of the server, is only logged, so that the next request is still answered.
/// Returns an error once the client is closed, so that the stats handler does not run for all the
/// requests that are still buffered.
async fn respond_to_verb<T: Serialize>(
    client: &Client,
    verb: Verb,
    reply: Subject,
    response: &T,
) -> Result<(), Error> {
    let payload = serde_json::to_vec(response)?;
    match client.publish(reply, payload.into()).await {
        Err(err) if err.kind() != PublishErrorKind::Send => {
            warn!("failed to respond to a {verb} request: {err}");
            Ok(())
        }
        result => Ok(result?),
    }
}

fn info_with_endpoints(info: &Info, endpoints_state: &Mutex<Endpoints>) -> Info {
    let endpoints = endpoints_state
        .lock()
        .unwrap()
        .endpoints
        .values()
        .map(endpoint::Info::from)
        .collect();
    Info {
        endpoints,
        ..info.clone()
    }
}

fn stats_with_endpoints(
    info: &Info,
    started: DateTime,
    endpoints_state: &Mutex<Endpoints>,
    stats_handler: &Mutex<Option<StatsHandler>>,
) -> Stats {
    // The handler can take long or use an endpoint, so it runs without the lock on their state.
    let endpoints: Vec<_> = endpoints_state
        .lock()
        .unwrap()
        .endpoints
        .values()
        .map(|endpoint| (endpoint.handler_name.clone(), endpoint.stats.clone()))
        .collect();
    let mut stats_handler = stats_handler.lock().unwrap();
    let endpoints = endpoints
        .into_iter()
        .map(|(name, mut stats)| {
            if let Some(StatsHandler(handler)) = stats_handler.as_mut() {
                stats.data = catch_unwind(AssertUnwindSafe(|| handler(name, stats.clone())))
                    .inspect_err(|_| error!("stats handler panicked for {}", stats.subject))
                    .ok();
            }
            stats
        })
        .collect();
    Stats {
        kind: "io.nats.micro.v1.stats_response".to_string(),
        name: info.name.clone(),
        id: info.id.clone(),
        version: info.version.clone(),
        metadata: info.metadata.clone(),
        started,
        endpoints,
    }
}

/// Request returned by [Service] [Stream][futures_util::Stream].
///
/// It is counted once in the [stats][endpoint::Stats] of its endpoint: at the first response, or
/// when it is dropped without one. Its error responses count as one error, when the first is sent.
#[derive(Debug)]
pub struct Request {
    client: Client,
    pub message: Message,
    counter: Counter,
}

/// Counts a [Request], at the latest when it is dropped. If [Request] implemented [Drop] itself,
/// its message could not be moved out.
#[derive(Debug)]
struct Counter {
    issued: Instant,
    /// Key of the endpoint in `stats`.
    endpoint: u64,
    stats: Arc<Mutex<Endpoints>>,
    // Both are only used while `stats` is locked.
    counted: AtomicBool,
    failed: AtomicBool,
    /// Dropped once the request is counted.
    _guard: Option<Guard>,
}

impl Counter {
    fn count(&self, error: Option<error::Error>) {
        let elapsed = self.issued.elapsed();
        let mut stats = self.stats.lock().unwrap();
        // The endpoint may be dropped by now, with its stats.
        let Some(endpoint::Inner { stats, .. }) = stats.endpoints.get_mut(&self.endpoint) else {
            return;
        };
        if error.is_some() {
            stats.last_error = error;
            if !self.failed.swap(true, Ordering::Relaxed) {
                stats.errors += 1;
            }
        }
        if !self.counted.swap(true, Ordering::Relaxed) {
            stats.requests += 1;
            stats.processing_time += elapsed;
            stats.average_processing_time = {
                let avg_nanos = (stats.processing_time.as_nanos() / stats.requests as u128) as u64;
                Duration::from_nanos(avg_nanos)
            };
        }
    }
}

impl Drop for Counter {
    fn drop(&mut self) {
        if !*self.counted.get_mut() {
            self.count(None);
        }
    }
}

impl Request {
    /// Sends response for the request.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// use futures_util::StreamExt;
    /// # let client = async_nats::connect("demo.nats.io").await?;
    /// # let mut service = client
    /// #    .service_builder().start("serviceA", "1.0.0.1").await?;
    /// let mut endpoint = service.endpoint("endpoint").await?;
    /// let request = endpoint.next().await.unwrap();
    /// request.respond(Ok("hello".into())).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn respond(&self, response: Result<Bytes, error::Error>) -> Result<(), PublishError> {
        self.respond_with_headers(response, HeaderMap::new()).await
    }

    /// Sends response for the request with headers.
    ///
    /// On error responses, [Nats-Service-Error][NATS_SERVICE_ERROR] and
    /// [Nats-Service-Error-Code][NATS_SERVICE_ERROR_CODE] are always set from the provided
    /// [`error::Error`]. If the provided [HeaderMap] already contains values for either
    /// of those headers, they will be overridden. All other user-supplied headers
    /// are preserved.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::ServiceExt;
    /// use futures_util::StreamExt;
    /// # let client = async_nats::connect("demo.nats.io").await?;
    /// # let mut service = client
    /// #    .service_builder().start("serviceA", "1.0.0.1").await?;
    /// let mut endpoint = service.endpoint("endpoint").await?;
    /// let request = endpoint.next().await.unwrap();
    /// let mut headers = async_nats::HeaderMap::new();
    /// headers.insert("x-success", "true");
    /// request
    ///     .respond_with_headers(Ok("hello".into()), headers)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn respond_with_headers(
        &self,
        response: Result<Bytes, error::Error>,
        headers: HeaderMap,
    ) -> Result<(), PublishError> {
        match response {
            Ok(payload) => self.send(None, payload, headers).await,
            Err(error) => self.respond_error(error, Bytes::new(), headers).await,
        }
    }

    /// Sends error response for the request with a body and headers.
    ///
    /// As in [`Request::respond_with_headers`], the error headers are always set from `error`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> Result<(), async_nats::Error> {
    /// use async_nats::service::{error::Error, ServiceExt};
    /// use async_nats::HeaderMap;
    /// use futures_util::StreamExt;
    /// # let client = async_nats::connect("demo.nats.io").await?;
    /// # let mut service = client
    /// #    .service_builder().start("serviceA", "1.0.0").await?;
    /// let mut endpoint = service.endpoint("endpoint").await?;
    /// let request = endpoint.next().await.unwrap();
    /// let error = Error {
    ///     code: 400,
    ///     status: "invalid order".to_string(),
    /// };
    /// request
    ///     .respond_error(error, "amount is missing".into(), HeaderMap::new())
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn respond_error(
        &self,
        error: error::Error,
        payload: Bytes,
        mut headers: HeaderMap,
    ) -> Result<(), PublishError> {
        headers.insert(NATS_SERVICE_ERROR, error.status.as_str());
        headers.insert(NATS_SERVICE_ERROR_CODE, error.code.to_string().as_str());
        self.send(Some(error), payload, headers).await
    }

    async fn send(
        &self,
        error: Option<error::Error>,
        payload: Bytes,
        headers: HeaderMap,
    ) -> Result<(), PublishError> {
        let reply = match self.message.reply.clone() {
            None => {
                return Err(PublishError::with_source(
                    PublishErrorKind::InvalidSubject,
                    "Request is missing reply subject to respond to",
                ))
            }
            Some(subject) => subject,
        };
        let result = if headers.is_empty() {
            self.client.publish(reply, payload).await
        } else {
            self.client
                .publish_with_headers(reply, headers, payload)
                .await
        };
        self.counter.count(error);
        result
    }
}

#[derive(Debug)]
pub struct EndpointBuilder {
    client: Client,
    shutdown: Arc<Shutdown>,
    name: Option<String>,
    metadata: Option<HashMap<String, String>>,
    queue_group: Option<String>,
    prefix: String,
}

impl EndpointBuilder {
    /// Name of the [Endpoint]. By default, the subject of the endpoint is used, with each dot
    /// replaced by a dash and any other character a name cannot have by an underscore.
    /// The name can only have A-Z, a-z, 0-9, dash, underscore. Adding an endpoint with any other
    /// name returns an error.
    pub fn name<S: ToString>(mut self, name: S) -> EndpointBuilder {
        self.name = Some(name.to_string());
        self
    }

    /// Metadata specific for the [Endpoint].
    pub fn metadata(mut self, metadata: HashMap<String, String>) -> EndpointBuilder {
        self.metadata = Some(metadata);
        self
    }

    /// Custom queue group for the [Endpoint]. Otherwise, it will be derived from group or service.
    pub fn queue_group<S: ToString>(mut self, queue_group: S) -> EndpointBuilder {
        self.queue_group = Some(queue_group.to_string());
        self
    }

    /// No queue group for the [Endpoint], so that every instance of the service gets every request.
    pub fn no_queue_group(mut self) -> EndpointBuilder {
        self.queue_group = None;
        self
    }

    /// Finalizes the builder and adds the [Endpoint].
    /// Returns an error if the subject, with the prefix of the group, has a `>` token that is not
    /// its last one, or if its first token is `$SRV`, which is reserved for discovery requests.
    /// A subject such as `>`, which matches those requests, is accepted and gets them too.
    /// Adding an endpoint to a stopped service returns an error as well.
    pub async fn add<S: ToString>(self, subject: S) -> Result<Endpoint, Error> {
        if self.name.as_ref().is_some_and(|name| !NAME.is_match(name)) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "endpoint name is not a valid string (only A-Z, a-z, 0-9, _, - are allowed)",
            )));
        }
        let subject = self.prefix + &subject.to_string();
        // The server refuses such a subscription only after `queue_subscribe` returned.
        if subject.rsplit('.').skip(1).any(|token| token == ">") {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "endpoint subject can only have the > wildcard as its last token",
            )));
        }
        if subject.split('.').next() == Some(SERVICE_API_PREFIX) {
            return Err(Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "endpoint subject cannot have $SRV as its first token, it is reserved for discovery",
            )));
        }
        let handler_name = self.name.unwrap_or_else(|| subject.clone());
        // Changes only a name taken from the subject. Tools that validate the responses would ignore
        // the whole service if one was invalid.
        let name = handler_name.replace('.', "-").replace(
            |c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_',
            "_",
        );
        let requests = match self.queue_group.clone() {
            Some(queue_group) => {
                self.client
                    .queue_subscribe(subject.to_owned(), queue_group)
                    .await?
            }
            None => self.client.subscribe(subject.to_owned()).await?,
        };
        debug!("created service for endpoint {subject}");

        let mut state = self.shutdown.state.lock().unwrap();
        // Checked only now, since the service can be stopped while the endpoint subscribes.
        let Some(guard) = state.guard.clone() else {
            return Err(Box::new(std::io::Error::other("the service is stopped")));
        };
        state.endpoints.insert(
            requests.sid,
            endpoint::Inner {
                stats: endpoint::Stats {
                    name,
                    subject,
                    queue_group: self.queue_group.unwrap_or_default(),
                    ..Default::default()
                },
                handler_name,
                metadata: self.metadata.unwrap_or_default(),
            },
        );
        drop(state);
        Ok(Endpoint {
            requests,
            stats: self.shutdown.state.clone(),
            client: self.client.clone(),
            guard: Some(guard),
        })
    }
}

pub struct StatsHandler(pub Box<dyn FnMut(String, endpoint::Stats) -> serde_json::Value + Send>);

impl std::fmt::Debug for StatsHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Stats handler")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::AtomicUsize;

    use tokio::{
        sync::{mpsc, watch},
        time::timeout,
    };

    use crate::{client::Statistics, connection::State};

    /// Starts a [Service] with one [Endpoint] and no connection behind it, over a command channel
    /// that holds 16 commands. It returns both, the receiver of the commands they send to the
    /// client, and the senders of the messages to their subscriptions.
    async fn service() -> (
        Service,
        Endpoint,
        mpsc::Receiver<Command>,
        Vec<Sender<Message>>,
    ) {
        let (command_tx, mut command_rx) = mpsc::channel(16);
        let client = Client::new(
            watch::channel(None).1,
            watch::channel(State::Connected).1,
            command_tx,
            8,
            "_INBOX".to_string(),
            None,
            Arc::new(AtomicUsize::new(1024)),
            Arc::new(Statistics::default()),
            false,
        );
        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();
        let endpoint = service.endpoint("products").await.unwrap();
        let mut subscriptions = Vec::new();
        while let Ok(Command::Subscribe { sender, .. }) = command_rx.try_recv() {
            subscriptions.push(sender);
        }
        (service, endpoint, command_rx, subscriptions)
    }

    /// `Endpoint::stop` drains the subscription instead of unsubscribing it.
    #[tokio::test]
    async fn endpoint_stop_drains_subscription() {
        let (_service, mut endpoint, mut commands, _subscriptions) = service().await;

        endpoint.stop().await.unwrap();

        let sid = endpoint.requests.sid;
        assert!(matches!(
            commands.try_recv(),
            Ok(Command::Drain { sid: Some(drained) }) if drained == sid
        ));
    }

    /// `Service::stop` waits for no task while the command channel has room, so a caller can block
    /// the runtime until it returns.
    #[tokio::test]
    async fn service_stop_needs_no_task() {
        let (service, _endpoint, mut commands, subscriptions) = service().await;

        assert!(service.stop().now_or_never().is_some());

        for _ in subscriptions {
            assert!(matches!(
                commands.try_recv(),
                Ok(Command::Drain { sid: Some(_) })
            ));
        }
    }

    /// The drain commands of `Service::stop` wait for room in a full command channel, and are not
    /// lost when it is canceled.
    #[tokio::test]
    async fn service_drain_waits_for_command_capacity() {
        let (service, mut endpoint, mut commands, subscriptions) = service().await;
        let _group = service.group("v1");
        while endpoint.client.sender.try_send(Command::Reconnect).is_ok() {}

        // The canceled stop of the endpoint does not keep that of the service from draining it.
        assert!(endpoint.stop().now_or_never().is_none());
        assert!(service.stop().now_or_never().is_none());

        // The commands arrive without a poll of the endpoint.
        let mut drained = Vec::new();
        while drained.len() < subscriptions.len() {
            let command = timeout(Duration::from_secs(5), commands.recv())
                .await
                .expect("a drain command did not reach the client");
            match command.unwrap() {
                Command::Reconnect => {}
                Command::Drain { sid: Some(sid) } => drained.push(sid),
                command => panic!("unexpected {command:?}"),
            }
        }
        // Discovery has ended once the endpoint does.
        assert_eq!(drained.last(), Some(&endpoint.requests.sid));
    }

    /// Neither are those of a dropped service, even outside of a runtime.
    #[tokio::test]
    async fn dropped_service_waits_for_command_capacity() {
        let (service, endpoint, mut commands, subscriptions) = service().await;
        while endpoint.client.sender.try_send(Command::Reconnect).is_ok() {}
        std::thread::spawn(|| drop(service)).join().unwrap();

        let mut drained = 0;
        while drained < subscriptions.len() {
            let command = timeout(Duration::from_secs(5), commands.recv())
                .await
                .expect("a drain command did not reach the client");
            drained += usize::from(matches!(command, Some(Command::Drain { sid: Some(_) })));
        }
    }

    /// An endpoint that still subscribes when the service is stopped is refused.
    #[tokio::test]
    async fn stop_while_endpoint_subscribes() {
        let (service, endpoint, mut commands, _subscriptions) = service().await;
        let group = service.group("v1");
        while endpoint.client.sender.try_send(Command::Reconnect).is_ok() {}

        let mut added = Box::pin(group.endpoint("add"));
        assert!((&mut added).now_or_never().is_none());
        assert!(service.stop().now_or_never().is_none());

        tokio::spawn(async move { while commands.recv().await.is_some() {} });
        assert!(added.await.is_err());
    }

    #[tokio::test]
    async fn stop_with_closed_client() {
        let (service, endpoint, commands, subscriptions) = service().await;
        drop((endpoint, commands, subscriptions));

        service.stop().await.unwrap();
    }

    /// `Stopped` waits until discovery has ended, here because the client is closed.
    #[tokio::test]
    async fn stopped_waits_for_discovery() {
        let (service, endpoint, commands, subscriptions) = service().await;
        drop(endpoint);

        let mut stopped = service.stop().await.unwrap();
        assert!((&mut stopped).now_or_never().is_none());

        drop((commands, subscriptions));
        timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the service did not stop");
    }

    #[tokio::test]
    async fn test_group_with_queue_group() {
        let server = nats_server::run_basic_server();
        let client = crate::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("test-service", "1.0.0")
            .await
            .unwrap();
        let group = service.group("test");

        let new_group = group.group_with_queue_group("v1", "custom_queue");

        assert_eq!(new_group.prefix, "test.v1.");
        assert_eq!(new_group.queue_group.as_deref(), Some("custom_queue"));
    }

    #[test]
    fn test_parse_endpoint_without_queue_group() {
        let missing = serde_json::json!({
            "name": "add",
            "subject": "add",
            "num_requests": 0,
            "num_errors": 0,
            "last_error": "",
        });
        let mut null = missing.clone();
        null["queue_group"] = serde_json::Value::Null;

        for endpoint in [missing, null] {
            let info: endpoint::Info = serde_json::from_value(endpoint.clone()).unwrap();
            assert_eq!(info.queue_group, "");
            let stats: endpoint::Stats = serde_json::from_value(endpoint).unwrap();
            assert_eq!(stats.queue_group, "");
        }
    }

    #[tokio::test]
    async fn test_respond_to_verb_ends_with_client() {
        let server = nats_server::run_basic_server();
        let client = crate::connect(server.client_url()).await.unwrap();
        let respond = || respond_to_verb(&client, Verb::Ping, "reply".into(), &"pong");

        respond().await.unwrap();
        client.drain().await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while respond().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("a closed client was not reported");
    }

    #[tokio::test]
    async fn test_respond_with_headers_overrides_error_headers() {
        let server = nats_server::run_basic_server();
        let client = crate::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("test-service", "1.0.0")
            .await
            .unwrap();

        let subject = "test.subject";
        let mut endpoint = service.endpoint(subject).await.unwrap();

        let handler = async {
            if let Some(request) = endpoint.next().await {
                let mut resp_headers = HeaderMap::new();
                resp_headers.insert("x-success", "false");
                resp_headers.insert(NATS_SERVICE_ERROR, "user-supplied-value");
                resp_headers.insert(NATS_SERVICE_ERROR_CODE, "999");

                let err = error::Error {
                    status: "internal-error".to_string(),
                    code: 500,
                };

                request
                    .respond_with_headers(Err(err), resp_headers)
                    .await
                    .expect("failed to send response");
            }
        };

        let requester = crate::connect(server.client_url()).await.unwrap();
        let request_fut = async { requester.request(subject, "".into()).await.unwrap() };

        let (_, resp) = tokio::join!(handler, request_fut);

        let headers = resp.headers.expect("expected headers on reply");
        assert_eq!(headers.get("x-success").unwrap().as_str(), "false");
        assert_eq!(
            headers.get(NATS_SERVICE_ERROR).unwrap().as_str(),
            "internal-error"
        );
        assert_eq!(
            headers.get(NATS_SERVICE_ERROR_CODE).unwrap().as_str(),
            "500"
        );
    }

    #[tokio::test]
    async fn test_respond_with_headers_preserves_headers_on_success() {
        let server = nats_server::run_basic_server();
        let client = crate::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("test-service", "1.0.0")
            .await
            .unwrap();

        let subject = "test.subject";
        let mut endpoint = service.endpoint(subject).await.unwrap();

        let handler = async {
            if let Some(request) = endpoint.next().await {
                let mut resp_headers = HeaderMap::new();
                resp_headers.insert("x-success", "false");
                resp_headers.insert("x-request-id", "req-123");
                resp_headers.insert(NATS_SERVICE_ERROR, "user-supplied-value");
                resp_headers.insert(NATS_SERVICE_ERROR_CODE, "999");

                request
                    .respond_with_headers(Ok("ok".into()), resp_headers)
                    .await
                    .unwrap();
            }
        };

        let requester = crate::connect(server.client_url()).await.unwrap();
        let request_fut = async { requester.request(subject, "".into()).await.unwrap() };

        let (_, resp) = tokio::join!(handler, request_fut);

        let headers = resp.headers.expect("expected headers on reply");
        assert_eq!(headers.get("x-success").unwrap().as_str(), "false");
        assert_eq!(headers.get("x-request-id").unwrap().as_str(), "req-123");
        assert_eq!(
            headers.get(NATS_SERVICE_ERROR).unwrap().as_str(),
            "user-supplied-value"
        );
        assert_eq!(
            headers.get(NATS_SERVICE_ERROR_CODE).unwrap().as_str(),
            "999"
        );
    }
}
