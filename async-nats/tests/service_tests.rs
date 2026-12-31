// Copyright 2020-2022 The NATS Authors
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

#[cfg(feature = "service")]
mod service {
    use async_nats::client::PublishErrorKind;
    use async_nats::service::{self, endpoint::Endpoint, Info, Request, ServiceExt, Stats};
    use futures_util::{FutureExt, StreamExt};
    use jsonschema::JSONSchema;
    use serde::de::DeserializeOwned;
    use std::error::Error;
    use std::fmt::Display;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use std::{collections::HashMap, str::from_utf8};
    use tracing::debug;

    /// A server, a client and the service `orders` without endpoints.
    async fn orders() -> (nats_server::Server, async_nats::Client, service::Service) {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();
        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        (server, client, service)
    }

    /// Sends a request to `endpoint` and reads it.
    async fn next_request(
        client: &async_nats::Client,
        endpoint: &mut Endpoint,
        subject: &'static str,
    ) -> Request {
        client
            .publish_with_reply(subject, client.new_inbox(), "".into())
            .await
            .unwrap();
        endpoint.next().await.unwrap()
    }

    /// The response to a discovery request.
    async fn discover<T: DeserializeOwned>(client: &async_nats::Client, subject: &str) -> T {
        let response = client
            .request(subject.to_string(), "".into())
            .await
            .unwrap();
        serde_json::from_slice(&response.payload).unwrap()
    }

    fn failed() -> service::error::Error {
        service::error::Error {
            code: 500,
            status: "failed".to_string(),
        }
    }

    fn assert_invalid_input(result: Result<Endpoint, async_nats::Error>, input: &str) {
        let err = result
            .err()
            .unwrap_or_else(|| panic!("{input:?} was accepted"));
        let err = err.downcast::<std::io::Error>().unwrap();
        assert_eq!(std::io::ErrorKind::InvalidInput, err.kind());
    }

    #[tokio::test]
    async fn service_config_validations() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();
        // not semver compatible version string.
        let err_kind = client
            .service_builder()
            .start("serviceA", "1.0.0.1")
            .await
            .unwrap_err()
            .downcast::<std::io::Error>()
            .unwrap()
            .kind();
        assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);

        // not semver compatible version string.
        let err_kind = client
            .service_builder()
            .start("serviceB", "beta-1.0.0")
            .await
            .unwrap_err()
            .downcast::<std::io::Error>()
            .unwrap()
            .kind();
        assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);

        // bad service name name.
        let err_kind = client
            .add_service(async_nats::service::Config {
                name: "service.B".into(),
                description: None,
                version: "1.0.0".to_string(),
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap_err()
            .downcast::<std::io::Error>()
            .unwrap()
            .kind();
        assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);

        // bad service name name.
        let err_kind = client
            .add_service(async_nats::service::Config {
                name: "service B".into(),
                description: None,
                version: "1.0.0".to_string(),
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap_err()
            .downcast::<std::io::Error>()
            .unwrap()
            .kind();
        assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);
    }

    #[tokio::test]
    async fn options() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();
        let metadata = HashMap::from([
            ("key".to_string(), "value".to_string()),
            ("other".to_string(), "value".to_string()),
        ]);
        let endpoint_metadata = HashMap::from([("endpoint".to_string(), "endpoint".to_string())]);

        let service = client
            .service_builder()
            .metadata(metadata.clone())
            .start("serviceA", "1.0.0")
            .await
            .unwrap();
        let _endpoint = service
            .endpoint_builder()
            .name("name")
            .metadata(endpoint_metadata.clone())
            .add("products")
            .await
            .unwrap();

        let info_reply = client.new_inbox();
        let mut infos = client.subscribe(info_reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("$SRV.INFO", info_reply, "".into())
            .await
            .unwrap();
        let mut info = infos
            .next()
            .await
            .map(|message| serde_json::from_slice::<service::Info>(&message.payload).unwrap())
            .unwrap();
        let endpoint_stats = info.endpoints.pop().unwrap();
        assert_eq!(metadata, info.metadata);
        assert_eq!(endpoint_stats.metadata, endpoint_metadata);

        let stats: serde_json::Value = serde_json::from_slice(
            &client
                .request("$SRV.STATS", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        assert_eq!(serde_json::json!(metadata), stats["metadata"]);
        //TODO: test rest of fields
    }

    #[tokio::test]
    async fn ping() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();
        let _service_a = client
            .add_service(async_nats::service::Config {
                name: "serviceA".into(),
                description: None,
                version: "1.0.0".to_string(),
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap();

        let _service_b = client
            .add_service(async_nats::service::Config {
                name: "serviceB".into(),
                description: None,
                version: "2.0.0".to_string(),
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap();

        let reply = client.new_inbox();
        let mut responses = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("$SRV.PING", reply, "".into())
            .await
            .unwrap();
        responses.next().await.unwrap();
        responses.next().await.unwrap();
    }

    #[tokio::test]
    async fn groups() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .add_service(async_nats::service::Config {
                name: "serviceA".to_string(),
                version: "1.0.0".to_string(),
                description: None,
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap();

        let mut products = service.endpoint("products").await.unwrap();
        let reply = client.new_inbox();
        let mut responses = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("products", reply.to_owned(), "data".into())
            .await
            .unwrap();
        let request = products.next().await.unwrap();
        request.respond(Ok("response".into())).await.unwrap();
        responses.next().await.unwrap();

        let v2 = service.group("v2");
        let mut v2product = v2.endpoint("products").await.unwrap();
        client
            .publish_with_reply("v2.products", reply, "data".into())
            .await
            .unwrap();
        let request = v2product.next().await.unwrap();
        request.respond(Ok("v2".into())).await.unwrap();
        let message = responses.next().await.unwrap();
        assert_eq!(from_utf8(&message.payload).unwrap(), "v2");
    }

    #[tokio::test]
    async fn empty_group() {
        let (_server, client, service) = orders().await;

        let empty = service.group("").group("");
        let mut create = empty
            .endpoint_builder()
            .name("create")
            .add("create")
            .await
            .unwrap();
        let _with_subject = empty
            .endpoint_builder()
            .name("explicit")
            .add("orders.create")
            .await
            .unwrap();
        let _nested = empty.group("eu").endpoint("ship").await.unwrap();
        let _nested_empty = service
            .group("orders")
            .group("")
            .endpoint("cancel")
            .await
            .unwrap();

        let mut subjects: Vec<String> = service
            .info()
            .await
            .endpoints
            .into_iter()
            .map(|endpoint| endpoint.subject)
            .collect();
        subjects.sort();
        assert_eq!(
            subjects,
            ["create", "eu.ship", "orders.cancel", "orders.create"]
        );

        let reply = client.new_inbox();
        let mut responses = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("create", reply, "data".into())
            .await
            .unwrap();
        let request = create.next().await.unwrap();
        request.respond(Ok("created".into())).await.unwrap();
        let message = responses.next().await.unwrap();
        assert_eq!(from_utf8(&message.payload).unwrap(), "created");
    }

    #[tokio::test]
    async fn requests() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .add_service(async_nats::service::Config {
                name: "serviceA".to_string(),
                version: "1.0.0".to_string(),
                description: None,
                stats_handler: None,
                metadata: None,
                queue_group: None,
            })
            .await
            .unwrap();

        let mut endpoint = service.endpoint("products").await.unwrap().take(3);
        let reply = client.new_inbox();
        let mut response = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("products", reply.to_owned(), "data".into())
            .await
            .unwrap();
        client
            .publish_with_reply("products", reply.to_owned(), "data".into())
            .await
            .unwrap();
        client
            .publish_with_reply("products", reply.to_owned(), "data".into())
            .await
            .unwrap();
        client
            .publish_with_reply("products", reply.to_owned(), "data".into())
            .await
            .unwrap();
        client.flush().await.unwrap();

        // respond with 3 Oks.
        while let Some(request) = endpoint.next().await {
            request.respond(Ok("data".into())).await.unwrap();
        }
        let mut endpoint = endpoint.into_inner();
        // 4 respond is an error.
        if let Some(request) = endpoint.next().await {
            debug!("respond with error");
            request
                .respond(Err(async_nats::service::error::Error {
                    code: 503,
                    status: "error".into(),
                }))
                .await
                .unwrap();
        }

        let info = client
            .request("$SRV.INFO.serviceA", "".into())
            .await
            .map(|message| serde_json::from_slice::<Info>(&message.payload))
            .unwrap()
            .unwrap();
        assert_eq!(info.version, "1.0.0");
        assert_eq!(info.name, "serviceA");

        let stats = client
            .request("$SRV.STATS", "".into())
            .await
            .map(|message| serde_json::from_slice::<Stats>(&message.payload))
            .unwrap()
            .unwrap();
        let requests = stats
            .endpoints
            .iter()
            .find(|endpoint| endpoint.name == "products")
            .unwrap();
        assert_eq!(requests.requests, 4);
        assert_eq!(requests.errors, 1);

        // stopping the service.

        assert!(service
            .stats()
            .await
            .endpoints
            .iter()
            .find(|endpoint| endpoint.name == "products")
            .unwrap()
            .last_error
            .is_some());

        service.stop().await.unwrap();

        assert!(response.next().await.is_some());
        assert!(response.next().await.is_some());
        assert!(response.next().await.is_some());
        let error_response = response.next().await.unwrap();
        assert_eq!(
            error_response
                .headers
                .clone()
                .unwrap()
                .get(async_nats::service::NATS_SERVICE_ERROR_CODE)
                .unwrap()
                .as_str()
                .parse::<usize>()
                .unwrap(),
            503
        );
        assert_eq!(
            *error_response
                .headers
                .unwrap()
                .get(async_nats::service::NATS_SERVICE_ERROR)
                .unwrap()
                .to_string(),
            "error".to_string()
        );

        // service should not respond anymore, as its stopped.
        client.request("$SRV.PING", "".into()).await.unwrap_err();
    }

    #[tokio::test]
    async fn reset() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let mut service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();

        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = endpoint.next().await.unwrap();
        request.respond(Ok("".into())).await.unwrap();
        let request = endpoint.next().await.unwrap();
        request
            .respond(Err(service::error::Error {
                code: 500,
                status: "failed".to_string(),
            }))
            .await
            .unwrap();

        let before: Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        assert_eq!(2, before.endpoints[0].requests);
        assert!(before.endpoints[0].last_error.is_some());

        service.reset().await;

        let after: Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        let stats = &after.endpoints[0];
        assert_eq!(0, stats.requests);
        assert_eq!(0, stats.errors);
        assert!(stats.processing_time.is_zero());
        assert!(stats.average_processing_time.is_zero());
        assert!(stats.last_error.is_none());
        assert_eq!(before.started, after.started);
    }

    #[tokio::test]
    async fn requests_counted_once() {
        let (_server, client, mut service) = orders().await;
        let mut endpoint = service.endpoint("add").await.unwrap();

        let ok = || Ok("".into());
        let mut counted = Vec::new();
        for responses in [
            vec![],
            vec![ok(), ok(), ok()],
            vec![Err(failed()), Err(failed())],
            vec![ok(), Err(failed())],
        ] {
            {
                let request = next_request(&client, &mut endpoint, "add").await;
                for response in responses {
                    request.respond(response).await.unwrap();
                }
                // Moving the message out does not keep the request from being counted.
                let _message = request.message;
            }
            let stats = &service.stats().await.endpoints[0];
            counted.push((stats.requests, stats.errors));
            service.reset().await;
        }
        assert_eq!(counted, [(1, 0), (1, 0), (1, 1), (1, 1)]);

        // A panic drops the request.
        let request = next_request(&client, &mut endpoint, "add").await;
        tokio::spawn(async move {
            let _request = request;
            panic!("expected");
        })
        .await
        .unwrap_err();
        assert_eq!(1, service.stats().await.endpoints[0].requests);
    }

    #[tokio::test]
    async fn request_counted_at_first_response() {
        let (_server, client, service) = orders().await;
        let mut endpoint = service.endpoint("add").await.unwrap();

        let request = next_request(&client, &mut endpoint, "add").await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        request.respond(Ok("".into())).await.unwrap();
        let first = service.stats().await;
        assert_eq!(1, first.endpoints[0].requests);
        let processing_time = first.endpoints[0].processing_time;
        assert!(processing_time >= Duration::from_millis(20));

        // Neither another response nor the drop adds to the processing time.
        request.respond(Ok("".into())).await.unwrap();
        drop(request);
        assert_eq!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(service.stats().await).unwrap()
        );

        // The next request does.
        drop(next_request(&client, &mut endpoint, "add").await);
        let second = &service.stats().await.endpoints[0];
        assert!(second.processing_time > processing_time);
        assert_eq!(second.average_processing_time, second.processing_time / 2);
    }

    #[tokio::test]
    async fn endpoints_with_same_name() {
        let (_server, client, service) = orders().await;
        let create = || service.endpoint_builder().name("create");
        let mut orders = create().add("orders.create").await.unwrap();
        let mut returns = create().add("returns.create").await.unwrap();
        // Even the subject is the same, and each queue group gets every request.
        let mut audit = create()
            .queue_group("audit")
            .add("returns.create")
            .await
            .unwrap();

        for _ in 0..2 {
            let request = next_request(&client, &mut orders, "orders.create").await;
            request.respond(Ok("".into())).await.unwrap();
        }
        let request = next_request(&client, &mut returns, "returns.create").await;
        request.respond(Err(failed())).await.unwrap();
        let request = audit.next().await.unwrap();
        request.respond(Ok("".into())).await.unwrap();

        // Endpoints are listed in the order they were added.
        let info: Info = discover(&client, "$SRV.INFO.orders").await;
        let listed: Vec<_> = info
            .endpoints
            .iter()
            .map(|endpoint| (endpoint.name.as_str(), endpoint.subject.as_str()))
            .collect();
        assert_eq!(
            listed,
            [
                ("create", "orders.create"),
                ("create", "returns.create"),
                ("create", "returns.create")
            ]
        );

        let stats = service.stats().await;
        let counted: Vec<_> = stats
            .endpoints
            .iter()
            .map(|endpoint| {
                (
                    endpoint.queue_group.as_str(),
                    endpoint.requests,
                    endpoint.errors,
                    endpoint.last_error.is_some(),
                )
            })
            .collect();
        assert_eq!(
            counted,
            [
                ("q", 2, 0, false),
                ("q", 1, 1, true),
                ("audit", 1, 0, false)
            ]
        );
    }

    #[tokio::test]
    async fn endpoint_name_validation() {
        let (_server, _client, service) = orders().await;

        for name in ["my.ep", "bad ep", "orders.*", ">", ""] {
            let endpoint = service.endpoint_builder().name(name);
            assert_invalid_input(endpoint.add("explicit.ep").await, name);
        }
        assert!(service.info().await.endpoints.is_empty());

        let _valid = service
            .endpoint_builder()
            .name("my-ep_1")
            .add("explicit.ep")
            .await
            .unwrap();
        assert_eq!("my-ep_1", service.info().await.endpoints[0].name);
    }

    #[tokio::test]
    async fn derived_endpoint_names() {
        let (_server, _client, service) = orders().await;

        // Without a name, it is the subject with every character a name cannot have replaced.
        let mut _endpoints = Vec::new();
        for (subject, name) in [
            ("add", "add"),
            ("orders.create_v1", "orders-create_v1"),
            ("orders.*.create", "orders-_-create"),
            ("returns.>", "returns-_"),
            ("orders/create", "orders_create"),
            ("zamówienia", "zam_wienia"),
        ] {
            _endpoints.push(service.endpoint(subject).await.unwrap());
            let endpoints = service.info().await.endpoints;
            let endpoint = endpoints.iter().find(|info| info.subject == subject);
            assert_eq!(name, endpoint.unwrap().name, "{subject}");
        }

        // The prefix of a group is a part of the name.
        let _grouped = service.group("v1").endpoint("add").await.unwrap();
        let endpoints = service.info().await.endpoints;
        assert!(endpoints.iter().any(|info| info.name == "v1-add"));
    }

    #[tokio::test]
    async fn subject_wildcards() {
        let (_server, _client, service) = orders().await;

        // `>` is only valid as the last token of the whole subject.
        for (group, subject) in [
            (service.group(">"), "create"),
            (service.group("orders.>"), "create"),
            (service.group("orders.>.eu"), "create"),
            (service.group("orders").group(">"), "create"),
            (service.group("orders.>"), ">"),
            (service.group("orders"), ">.create"),
            (service.group(""), "orders.>.create"),
        ] {
            assert_invalid_input(group.endpoint(subject).await, subject);
        }
        assert!(service.endpoint(">.create").await.is_err());
        assert!(service.info().await.endpoints.is_empty());

        let _any = service.group("orders.*").endpoint("create").await.unwrap();
        let _rest = service.group("returns").endpoint(">").await.unwrap();

        let mut subjects: Vec<String> = service
            .info()
            .await
            .endpoints
            .into_iter()
            .map(|endpoint| endpoint.subject)
            .collect();
        subjects.sort();
        assert_eq!(subjects, ["orders.*.create", "returns.>"]);
    }

    #[tokio::test]
    async fn reserved_subjects() {
        let (_server, _client, service) = orders().await;

        for (endpoint, subject) in [
            (service.endpoint_builder(), "$SRV"),
            (service.endpoint_builder(), "$SRV.PING.orders"),
            (service.endpoint_builder(), "$SRV.>"),
            (service.group("$SRV").endpoint_builder(), "create"),
            (service.group("$SRV").group("PING").endpoint_builder(), "*"),
        ] {
            assert_invalid_input(endpoint.add(subject).await, subject);
        }

        for subject in ["$SRVX.create", "$srv.create", "orders.$SRV", "*.PING", ">"] {
            let _ = service.endpoint(subject).await.unwrap();
        }
    }

    #[tokio::test]
    async fn dropped_endpoint() {
        let (_server, client, service) = orders().await;
        let mut create = service.endpoint("create").await.unwrap();
        let cancel = service.endpoint("cancel").await.unwrap();

        let reply = client.new_inbox();
        let mut responses = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("create", reply, "".into())
            .await
            .unwrap();
        let request = create.next().await.unwrap();
        drop(create);

        // The request can still be answered, and does not count for the other endpoint.
        request.respond(Ok("created".into())).await.unwrap();
        request.respond(Err(failed())).await.unwrap();
        assert_eq!("created", responses.next().await.unwrap().payload);
        assert!(responses.next().await.unwrap().headers.is_some());
        let stats = service.stats().await;
        assert_eq!(1, stats.endpoints.len());
        assert_eq!("cancel", stats.endpoints[0].name);
        assert_eq!(0, stats.endpoints[0].requests);
        assert_eq!(0, stats.endpoints[0].errors);

        // A panic in the task of an endpoint drops it too.
        tokio::spawn(async move {
            let _cancel = cancel;
            panic!("expected");
        })
        .await
        .unwrap_err();
        let info: Info = discover(&client, "$SRV.INFO.orders").await;
        assert!(info.endpoints.is_empty());
        let stats: Stats = discover(&client, "$SRV.STATS.orders").await;
        assert!(stats.endpoints.is_empty());

        // Added again, an endpoint starts with new stats.
        let _create = service.endpoint("create").await.unwrap();
        assert_eq!(0, service.stats().await.endpoints[0].requests);
    }

    #[tokio::test]
    async fn stopped_endpoint() {
        let (_server, client, service) = orders().await;
        let mut endpoint = service.endpoint("add").await.unwrap();

        for _ in 0..3 {
            client
                .publish_with_reply("add", client.new_inbox(), "".into())
                .await
                .unwrap();
        }
        // Once this is answered, the endpoint has received the requests above.
        client.request("$SRV.PING.orders", "".into()).await.unwrap();
        endpoint.stop().await.unwrap();
        while let Some(request) = endpoint.next().await {
            request.respond(Ok("".into())).await.unwrap();
        }

        // The endpoint keeps its stats until it is dropped.
        assert_eq!(3, service.stats().await.endpoints[0].requests);
        // Added again before that, it is another endpoint with its own stats.
        let mut again = service.endpoint("add").await.unwrap();
        let request = next_request(&client, &mut again, "add").await;
        request.respond(Ok("".into())).await.unwrap();
        assert_eq!(2, service.stats().await.endpoints.len());
        drop(endpoint);
        let stats = service.stats().await;
        assert_eq!(1, stats.endpoints.len());
        assert_eq!(1, stats.endpoints[0].requests);
    }

    #[tokio::test]
    async fn respond_error_with_line_breaks() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("serviceA", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("products").await.unwrap();
        let reply = client.new_inbox();
        let mut response = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("products", reply, "data".into())
            .await
            .unwrap();

        let request = endpoint.next().await.unwrap();
        request
            .respond(Err(async_nats::service::error::Error {
                code: 400,
                status: "bad\r\nX-Injected: yes".into(),
            }))
            .await
            .unwrap();

        // line breaks become spaces, as nats.go does, so they cannot start a new header.
        let headers = response.next().await.unwrap().headers.unwrap();
        assert_eq!(
            headers
                .get(async_nats::service::NATS_SERVICE_ERROR)
                .unwrap()
                .as_str(),
            "bad  X-Injected: yes"
        );
        assert!(headers.get("X-Injected").is_none());
    }

    #[tokio::test]
    async fn respond_error() {
        let (_server, client, service) = orders().await;
        let mut endpoint = service.endpoint("create").await.unwrap();
        let reply = client.new_inbox();
        let mut responses = client.subscribe(reply.to_owned()).await.unwrap();
        client
            .publish_with_reply("create", reply, "".into())
            .await
            .unwrap();

        let error = service::error::Error {
            code: 400,
            status: "invalid order".to_string(),
        };
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("X-Field", "amount");
        headers.insert(service::NATS_SERVICE_ERROR, "replaced");
        headers.insert(service::NATS_SERVICE_ERROR_CODE, "999");

        let request = endpoint.next().await.unwrap();
        request
            .respond_error(error.clone(), "amount is missing".into(), headers)
            .await
            .unwrap();
        let stats = service.stats().await.endpoints.remove(0);
        assert_eq!((1, 1), (stats.requests, stats.errors));
        assert_eq!(Some(error.clone()), stats.last_error);

        let response = responses.next().await.unwrap();
        assert_eq!("amount is missing", response.payload);
        let mut expected = async_nats::HeaderMap::new();
        expected.insert("X-Field", "amount");
        expected.insert(service::NATS_SERVICE_ERROR, "invalid order");
        expected.insert(service::NATS_SERVICE_ERROR_CODE, "400");
        assert_eq!(Some(expected), response.headers);

        // Another error response, of either kind, is not another error, but the last one.
        request.respond(Err(failed())).await.unwrap();
        request.respond(Ok("".into())).await.unwrap();
        let stats = service.stats().await.endpoints.remove(0);
        assert_eq!((1, Some(failed())), (stats.errors, stats.last_error));
        assert!(responses.next().await.unwrap().payload.is_empty());
    }

    #[tokio::test]
    async fn custom_queue_groups() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service_with_custom_queue = client
            .service_builder()
            .queue_group("custom")
            .start("custom", "1.0.0")
            .await
            .unwrap();

        let mut endpoint = service_with_custom_queue.endpoint("data").await.unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });

        let info: service::Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();

        assert_eq!(info.endpoints[0].queue_group, "custom".to_string());

        let standard_service = client
            .service_builder()
            .start("custom", "1.0.0")
            .await
            .unwrap();

        let mut standard_endpoint = standard_service.endpoint("data").await.unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = standard_endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });

        // Check if we get response from each service instance, as each have different
        // queue groups.
        let reply_subject = client.new_inbox();
        let responses = client.subscribe(reply_subject.to_owned()).await.unwrap();
        client
            .publish_with_reply("data", reply_subject, "request".into())
            .await
            .unwrap();

        assert_eq!(responses.take(2).count().await, 2);

        // Now set different queue_group on a group level.
        let group_1 = standard_service.group_with_queue_group("group", "group_custom");
        let mut endpoint = group_1.endpoint("grouped").await.unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });
        // Create another group under the same endpoint.
        let group_2 = service_with_custom_queue.group_with_queue_group("group", "another_group");
        let mut endpoint = group_2.endpoint("grouped").await.unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });
        // Check the stats.
        let standard_service_stats = standard_service.stats().await;
        assert_eq!(
            standard_service_stats
                .endpoints
                .iter()
                .find(|endpoint| endpoint.subject == "group.grouped")
                .unwrap()
                .queue_group,
            "group_custom"
        );
        let custom_service_stats = service_with_custom_queue.stats().await;
        assert_eq!(
            custom_service_stats
                .endpoints
                .iter()
                .find(|endpoint| endpoint.subject == "group.grouped")
                .unwrap()
                .queue_group,
            "another_group"
        );

        // Check if we get reply from both group endpoints.
        let reply_subject = client.new_inbox();
        let responses = client.subscribe(reply_subject.to_owned()).await.unwrap();
        client
            .publish_with_reply("group.grouped", reply_subject, "request".into())
            .await
            .unwrap();
        assert_eq!(responses.take(2).count().await, 2);

        // Now we test per-endpoint queue groups.
        let mut endpoint = standard_service
            .endpoint_builder()
            // On purpose use the queue group from custom queue group service to see
            // if its endpoint properly overrides it.
            .queue_group("queue")
            .add("endpoint")
            .await
            .unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });
        // Now we test per-endpoint queue groups.
        let mut endpoint = service_with_custom_queue
            .endpoint_builder()
            // Override the default queue group.
            .queue_group("endpoint_queue")
            .add("endpoint")
            .await
            .unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                request.respond(Ok("ok".into())).await.unwrap();
            }
        });
        // Check if we get reply from both group endpoints.
        let reply_subject = client.new_inbox();
        let responses = client.subscribe(reply_subject.to_owned()).await.unwrap();
        client
            .publish_with_reply("endpoint", reply_subject, "request".into())
            .await
            .unwrap();
        assert_eq!(responses.take(2).count().await, 2);
    }

    #[tokio::test]
    async fn config_queue_group() {
        let (_server, client, _service) = orders().await;
        for (queue_group, expected) in [(None, "q"), (Some("custom".to_string()), "custom")] {
            let service = client
                .add_service(service::Config {
                    name: "config".to_string(),
                    version: "1.0.0".to_string(),
                    description: None,
                    stats_handler: None,
                    metadata: None,
                    queue_group,
                })
                .await
                .unwrap();
            let _endpoint = service.endpoint("add").await.unwrap();
            assert_eq!(expected, service.info().await.endpoints[0].queue_group);
        }
    }

    #[tokio::test]
    async fn no_queue_group() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let mut instances = Vec::new();
        for _ in 0..2 {
            let service = client
                .service_builder()
                .queue_group("replaced")
                .no_queue_group()
                .start("orders", "1.0.0")
                .await
                .unwrap();
            let custom = service.group_with_queue_group("custom", "group");
            let none = custom.group("none").no_queue_group();

            let mut endpoints = Vec::new();
            for (builder, subject) in [
                (service.endpoint_builder(), "all"),
                (service.group("inherited").endpoint_builder(), "all"),
                (service.endpoint_builder().queue_group("own"), "one"),
                (custom.endpoint_builder(), "one"),
                (custom.group("inherited").endpoint_builder(), "one"),
                (custom.endpoint_builder().no_queue_group(), "all"),
                (none.endpoint_builder(), "all"),
                (none.group("inherited").endpoint_builder(), "all"),
                (
                    none.endpoint_builder().no_queue_group().queue_group("own"),
                    "one",
                ),
            ] {
                endpoints.push(builder.add(subject).await.unwrap());
            }
            instances.push((service, endpoints));
        }

        // The queue group of each endpoint, and how many of the two instances get a request.
        let expected = [
            ("all", "", 2),
            ("inherited.all", "", 2),
            ("one", "own", 1),
            ("custom.one", "group", 1),
            ("custom.inherited.one", "group", 1),
            ("custom.all", "", 2),
            ("custom.none.all", "", 2),
            ("custom.none.inherited.all", "", 2),
            ("custom.none.one", "own", 1),
        ];
        for (subject, ..) in expected {
            client.publish(subject, "".into()).await.unwrap();
        }
        // Once these are answered, the endpoints have received the requests above.
        let mut responses: Vec<serde_json::Value> = Vec::new();
        for verb in ["INFO", "STATS"] {
            let subject = format!("$SRV.{verb}.orders");
            let response = client.request(subject, "".into()).await.unwrap();
            responses.push(serde_json::from_slice(&response.payload).unwrap());
        }
        for (index, (subject, queue_group, receivers)) in expected.into_iter().enumerate() {
            for response in &responses {
                let reported = &response["endpoints"][index]["queue_group"];
                assert_eq!(reported, queue_group, "{subject}");
            }
            let received = instances
                .iter_mut()
                .filter_map(|(_, endpoints)| endpoints[index].next().now_or_never().flatten())
                .count();
            assert_eq!(received, receivers, "{subject}");
        }
    }

    #[tokio::test]
    async fn info() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        struct SemVer {
            major: i32,
            minor: i32,
            patch: i32,
        }

        impl Display for SemVer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
            }
        }

        let service = client
            .service_builder()
            .start(
                "service",
                SemVer {
                    major: 1,
                    minor: 0,
                    patch: 0,
                },
            )
            .await
            .unwrap();

        let endpoint_info = service::endpoint::Info {
            name: "endpoint_1".to_string(),
            subject: "subject".to_string(),
            queue_group: "queue".to_string(),
            metadata: HashMap::from([("key".to_string(), "value".to_string())]),
        };

        let _endpoint = service
            .endpoint_builder()
            .name(&endpoint_info.name)
            .metadata(endpoint_info.metadata.clone())
            .queue_group(&endpoint_info.queue_group)
            .add(&endpoint_info.subject)
            .await
            .unwrap();

        let info: service::Info = serde_json::from_slice(
            &client
                .request("$SRV.INFO", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();

        assert_eq!(&endpoint_info, info.endpoints.first().unwrap());
        assert_eq!(vec![endpoint_info], service.info().await.endpoints);
    }

    #[tokio::test]
    async fn stats() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();

        for _ in 0..2 {
            client
                .publish_with_reply("add", client.new_inbox(), "".into())
                .await
                .unwrap();
            let request = endpoint.next().await.unwrap();
            request.respond(Ok("".into())).await.unwrap();
        }

        let response: serde_json::Value = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();

        assert_eq!(2, response["endpoints"][0]["num_requests"]);
        assert_eq!(
            response,
            serde_json::to_value(service.stats().await).unwrap()
        );
    }

    #[tokio::test]
    async fn stats_handler_panic() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .stats_handler(|endpoint, stats| {
                assert_ne!("broken", endpoint);
                // It is given the stats without the data of an earlier call.
                assert_eq!(None, stats.data);
                serde_json::json!([endpoint, stats.subject])
            })
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let broken = service.endpoint_builder().name("broken");
        let _broken = broken.add("orders.broken").await.unwrap();
        let mut endpoint = service.endpoint("orders.create").await.unwrap();

        // Only the endpoint the handler panicked for has no data. The other has no name, so the
        // handler is given its subject. `stats` does not depend on an earlier STATS request.
        let stats = service.stats().await;
        for stats in [stats, discover(&client, "$SRV.STATS.orders").await] {
            assert_eq!(None, stats.endpoints[0].data);
            assert_eq!("orders-create", stats.endpoints[1].name);
            let data = stats.endpoints[1].data.as_ref();
            let expected = serde_json::json!(["orders.create", "orders.create"]);
            assert_eq!(Some(&expected), data);
        }

        // The service still answers discovery and its own requests.
        client.request("$SRV.PING.orders", "".into()).await.unwrap();
        let request = next_request(&client, &mut endpoint, "orders.create").await;
        request.respond(Ok("".into())).await.unwrap();
    }

    #[tokio::test]
    async fn stats_handler_uses_endpoint() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        // The handler responds to a request, then drops it and its endpoint. A thread does the
        // work, so that the test fails instead of hanging when a lock is in the way.
        let held: Arc<Mutex<Option<(Endpoint, Request)>>> = Default::default();
        let service = client
            .service_builder()
            .stats_handler({
                let held = held.clone();
                move |_, _| {
                    let (endpoint, request) = held.lock().unwrap().take().unwrap();
                    let (sender, receiver) = std::sync::mpsc::channel();
                    std::thread::spawn(move || {
                        request.respond(Ok("".into())).now_or_never();
                        drop((endpoint, request));
                        sender.send(()).ok();
                    });
                    serde_json::json!(receiver.recv_timeout(Duration::from_secs(5)).is_ok())
                }
            })
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();
        let request = next_request(&client, &mut endpoint, "add").await;
        *held.lock().unwrap() = Some((endpoint, request));

        let response: Stats = discover(&client, "$SRV.STATS.orders").await;
        assert_eq!(Some(serde_json::json!(true)), response.endpoints[0].data);
    }

    #[tokio::test]
    async fn schemas() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        // test default service
        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();
        let _endpoint = service.endpoint("products").await.unwrap();
        let group = service.group("v1");
        let _grouped = group.endpoint("productsv2").await.unwrap();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        // test default service
        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();
        let _endpoint = service.endpoint("products").await.unwrap();
        let group = service.group("v1");
        let _grouped = group.endpoint("productsv2").await.unwrap();
        validate(&client, "ping").await;
        validate(&client, "stats").await;
        validate(&client, "info").await;

        async fn validate(client: &async_nats::Client, endpoint: &str) {
            let data: serde_json::Value = serde_json::from_slice(
                &client
                    .request(format!("$SRV.{}", endpoint.to_uppercase()), "".into())
                    .await
                    .unwrap()
                    .payload,
            )
            .unwrap();
            let schema = reqwest::get(schema_url(endpoint))
                .await
                .unwrap()
                .json()
                .await
                .unwrap();

            match JSONSchema::compile(&schema).unwrap().validate(&data) {
                Ok(_) => (),
                Err(mut errs) => {
                    if let Some(err) = errs.next() {
                        panic!("schema {endpoint} validation error: {err}")
                    }
                }
            };
        }

        fn schema_url(url: &str) -> String {
            format!("https://raw.githubusercontent.com/nats-io/jsm.go/main/schemas/micro/v1/{url}_response.json")
        }
    }

    #[tokio::test]
    async fn stop() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();

        let mut endpoint = service.endpoint("products").await.unwrap();
        let mut last = service.endpoint("last").await.unwrap();

        service.stop().await.unwrap();
        client.publish("products", "data".into()).await.unwrap();
        assert!(endpoint.next().await.is_none());
        assert!(last.next().await.is_none());
    }

    #[tokio::test]
    async fn failed_discovery_reply() {
        let server = nats_server::run_server("tests/configs/max_payload.conf");
        let client = async_nats::connect(server.client_url()).await.unwrap();

        // The first STATS response does not fit in the max payload of the server.
        let mut data = Some("a".repeat(200 * 1024));
        let service = client
            .service_builder()
            .stats_handler(move |_, _| serde_json::json!(data.take()))
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let _endpoint = service.endpoint("add").await.unwrap();

        client
            .publish_with_reply("$SRV.STATS.orders", client.new_inbox(), "".into())
            .await
            .unwrap();

        // The service still answers every kind of discovery request. STATS goes first, since it
        // is answered only after the failed one.
        for subject in ["$SRV.STATS.orders", "$SRV.PING.orders", "$SRV.INFO.orders"] {
            client.request(subject, "".into()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn stop_without_endpoints() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();

        service.stop().await.unwrap();
        client.flush().await.unwrap();

        // a stopped service answers no discovery request
        let err = client.request("$SRV.PING", "".into()).await.unwrap_err();
        assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
    }

    #[tokio::test]
    async fn stop_after_endpoint_dropped() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();

        let endpoint = service.endpoint("products").await.unwrap();
        drop(endpoint);

        service.stop().await.unwrap();
        client.flush().await.unwrap();

        // a stopped service answers no discovery request
        let err = client.request("$SRV.PING", "".into()).await.unwrap_err();
        assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
    }

    #[tokio::test]
    async fn drain() {
        let (_server, client, service) = orders().await;

        let endpoint = service.endpoint("products").await.unwrap();

        for i in 0..10 {
            client
                .publish("products", i.to_string().into())
                .await
                .unwrap();
        }
        // the PING reply comes after the ten requests on the same connection, so the client
        // holds all of them
        client.request("$SRV.PING", "".into()).await.unwrap();

        service.stop().await.unwrap();

        // a draining service answers no discovery request, and its endpoint gets no new requests,
        // although nobody reads it yet
        for subject in ["$SRV.PING", "products"] {
            let err = client.request(subject, "".into()).await.unwrap_err();
            assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
        }

        // every routed request stays readable, then the stream ends
        let payloads: Vec<String> = endpoint
            .map(|request| from_utf8(&request.message.payload).unwrap().to_string())
            .collect()
            .await;
        let expected: Vec<String> = (0..10).map(|i| i.to_string()).collect();
        assert_eq!(payloads, expected);
    }

    #[tokio::test]
    async fn dropped_service() {
        let (_server, client, service) = orders().await;
        let group = service.group("v1");
        let mut endpoint = service.endpoint("add").await.unwrap();

        // The group keeps the service running.
        drop(service);
        client.flush().await.unwrap();
        client.request("$SRV.PING.orders", "".into()).await.unwrap();

        drop(group);
        assert!(endpoint.next().await.is_none());
        let err = client
            .request("$SRV.PING.orders", "".into())
            .await
            .unwrap_err();
        assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
    }

    #[tokio::test]
    async fn endpoint_added_after_stop() {
        let (_server, client, service) = orders().await;
        let group = service.group("v1");
        service.stop().await.unwrap();

        assert!(group.endpoint("add").await.is_err());
        let err = client.request("v1.add", "".into()).await.unwrap_err();
        assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
    }

    #[tokio::test]
    async fn stopped_waits_for_endpoints() {
        let (_server, client, service) = orders().await;
        let group = service.group("v1");
        let mut create = service.endpoint("create").await.unwrap();
        let mut cancel = service.endpoint("cancel").await.unwrap();
        // Stopped on its own, it still has to be read to its end.
        cancel.stop().await.unwrap();

        let mut stopped = service.stop().await.unwrap();
        assert!(create.next().await.is_none());
        // Once this is refused, discovery has ended too.
        client
            .request("$SRV.PING.orders", "".into())
            .await
            .unwrap_err();

        // The other endpoint is neither read to its end nor dropped.
        assert!((&mut stopped).now_or_never().is_none());

        drop(cancel);
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the service did not stop");
        // Neither an ended endpoint nor a group keeps the service from completing.
        drop((create, group));
    }

    #[tokio::test]
    async fn stopped_waits_for_requests() {
        let (_server, client, service) = orders().await;
        let mut endpoint = service.endpoint("add").await.unwrap();
        let request = next_request(&client, &mut endpoint, "add").await;

        let mut stopped = service.stop().await.unwrap();
        assert!(endpoint.next().await.is_none());
        // Once this is refused, discovery has ended too.
        client
            .request("$SRV.PING.orders", "".into())
            .await
            .unwrap_err();

        // The request is still held after it was answered.
        request.respond(Ok("".into())).await.unwrap();
        assert!((&mut stopped).now_or_never().is_none());

        drop(request);
        tokio::time::timeout(Duration::from_secs(5), stopped)
            .await
            .expect("the service did not stop");
    }

    #[tokio::test]
    #[cfg(not(target_os = "windows"))]
    async fn cross_clients_tests() {
        use std::process::Command;

        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .stats_handler(|endpoint, _| serde_json::json!({ "endpoint": endpoint }))
            .description("a cross service")
            .start("cross", "1.0.0")
            .await
            .unwrap();

        let mut endpoint = service.endpoint("cross").await.unwrap();
        tokio::task::spawn(async move {
            while let Some(request) = endpoint.next().await {
                if request.message.payload.is_empty()
                    || from_utf8(&request.message.payload).unwrap() == "error"
                {
                    request
                        .respond(Err(async_nats::service::error::Error {
                            code: 503,
                            status: "empty payload".into(),
                        }))
                        .await
                        .unwrap();
                } else {
                    let echo = request.message.payload.clone();
                    request.respond(Ok(echo)).await.unwrap();
                }
            }
        });

        Command::new("deno").args(["run", "-A", "--unstable", "https://raw.githubusercontent.com/nats-io/nats.deno/main/tests/helpers/service-check.ts", "--server", &server.client_url(), "--name", "cross"]).output().unwrap();
    }

    #[tokio::test]
    async fn missing_reply_subject() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .queue_group("service")
            .start("service", "1.0.0")
            .await
            .unwrap();

        let mut endpoint = service.endpoint("endpoint").await.unwrap();

        // publish without reply
        client.publish("endpoint", "request".into()).await.unwrap();

        let request = endpoint.next().await.unwrap();
        let err = request.respond(Ok("ok".into())).await.unwrap_err();
        // check the correct error was returned
        assert_eq!(err.kind(), PublishErrorKind::InvalidSubject);
        assert!(err.source().is_some());
    }

    #[tokio::test]
    async fn verbs_missing_reply_subject() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let _service = client
            .service_builder()
            .start("service", "1.0.0")
            .await
            .unwrap();

        // publish without reply
        for verb in ["PING", "INFO", "STATS"] {
            client
                .publish(format!("$SRV.{verb}"), "".into())
                .await
                .unwrap();
        }
        client.flush().await.unwrap();

        // the service still answers every verb
        for verb in ["PING", "INFO", "STATS"] {
            client
                .request(format!("$SRV.{verb}"), "".into())
                .await
                .unwrap();
        }
    }
}
