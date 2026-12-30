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
    use std::error::Error;
    use std::fmt::Display;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use std::{collections::HashMap, str::from_utf8};
    use tracing::debug;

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

        let _endpoint = client
            .service_builder()
            .metadata(metadata.clone())
            .start("serviceA", "1.0.0")
            .await
            .unwrap()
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
        client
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

        client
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
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("serviceA", "1.0.0")
            .await
            .unwrap();

        let empty = service.group("");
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
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let mut service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();

        let ok = || Ok("".into());
        let failed = || {
            Err(service::error::Error {
                code: 500,
                status: "failed".to_string(),
            })
        };
        let mut counted = Vec::new();
        for responses in [
            vec![],
            vec![ok(), ok(), ok()],
            vec![failed(), failed()],
            vec![ok(), failed()],
        ] {
            client
                .publish_with_reply("add", client.new_inbox(), "".into())
                .await
                .unwrap();
            {
                let request = endpoint.next().await.unwrap();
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
        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = endpoint.next().await.unwrap();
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
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();

        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = endpoint.next().await.unwrap();
        request.respond(Ok("".into())).await.unwrap();
        let first = service.stats().await;
        assert_eq!(1, first.endpoints[0].requests);

        // Neither another response nor the drop adds to the processing time.
        request.respond(Ok("".into())).await.unwrap();
        drop(request);
        assert_eq!(
            serde_json::to_value(first).unwrap(),
            serde_json::to_value(service.stats().await).unwrap()
        );
    }

    #[tokio::test]
    async fn endpoints_on_same_subject() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();

        // Each queue group gets every request.
        let mut worker = service.endpoint("orders.create").await.unwrap();
        let mut audit = service
            .endpoint_builder()
            .queue_group("audit")
            .add("orders.create")
            .await
            .unwrap();
        // Endpoints with their own names share the requests of one queue group.
        let mut _named = Vec::new();
        for name in ["v1", "v2"] {
            let endpoint = service.endpoint_builder().name(name);
            _named.push(endpoint.add("orders.cancel").await.unwrap());
        }

        client
            .publish_with_reply("orders.create", client.new_inbox(), "".into())
            .await
            .unwrap();
        for endpoint in [&mut worker, &mut audit] {
            let request = endpoint.next().await.unwrap();
            request.respond(Ok("".into())).await.unwrap();
        }

        let stats = service.stats().await;
        let counted: Vec<_> = stats
            .endpoints
            .iter()
            .map(|endpoint| {
                (
                    endpoint.name.as_str(),
                    endpoint.queue_group.as_str(),
                    endpoint.requests,
                )
            })
            .collect();
        assert_eq!(
            counted,
            [
                ("orders-create", "q", 1),
                ("orders-create", "audit", 1),
                ("v1", "q", 0),
                ("v2", "q", 0)
            ]
        );
    }

    #[tokio::test]
    async fn endpoints_with_same_name() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let mut orders = service
            .endpoint_builder()
            .name("create")
            .add("orders.create")
            .await
            .unwrap();
        let mut returns = service
            .endpoint_builder()
            .name("create")
            .add("returns.create")
            .await
            .unwrap();

        for _ in 0..2 {
            client
                .publish_with_reply("orders.create", client.new_inbox(), "".into())
                .await
                .unwrap();
            let request = orders.next().await.unwrap();
            request.respond(Ok("".into())).await.unwrap();
        }
        client
            .publish_with_reply("returns.create", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = returns.next().await.unwrap();
        request
            .respond(Err(service::error::Error {
                code: 500,
                status: "failed".to_string(),
            }))
            .await
            .unwrap();

        // Endpoints are listed in the order they were added.
        let info: Info = serde_json::from_slice(
            &client
                .request("$SRV.INFO.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        let listed: Vec<_> = info
            .endpoints
            .iter()
            .map(|endpoint| (endpoint.name.as_str(), endpoint.subject.as_str()))
            .collect();
        assert_eq!(
            listed,
            [("create", "orders.create"), ("create", "returns.create")]
        );

        let stats = service.stats().await;
        let counted: Vec<_> = stats
            .endpoints
            .iter()
            .map(|endpoint| {
                (
                    endpoint.subject.as_str(),
                    endpoint.requests,
                    endpoint.errors,
                )
            })
            .collect();
        assert_eq!(counted, [("orders.create", 2, 0), ("returns.create", 1, 1)]);
        assert!(stats.endpoints[0].last_error.is_none());
        assert!(stats.endpoints[1].last_error.is_some());
    }

    #[tokio::test]
    async fn endpoint_name_validation() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();

        for name in ["my.ep", "bad ep", "orders.*", ">", ""] {
            let err_kind = service
                .endpoint_builder()
                .name(name)
                .add("explicit.ep")
                .await
                .err()
                .unwrap_or_else(|| panic!("endpoint name {name:?} was accepted"))
                .downcast::<std::io::Error>()
                .unwrap()
                .kind();
            assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);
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
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();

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
            let info = service.info().await;
            let endpoint = info.endpoints.last().unwrap();
            assert_eq!(
                (subject, name),
                (endpoint.subject.as_str(), endpoint.name.as_str())
            );
        }
    }

    #[tokio::test]
    async fn subject_wildcards() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();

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
            let err_kind = group
                .endpoint(subject)
                .await
                .err()
                .unwrap_or_else(|| panic!("{subject} was accepted with a misplaced > wildcard"))
                .downcast::<std::io::Error>()
                .unwrap()
                .kind();
            assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);
        }
        assert!(service.endpoint(">.create").await.is_err());
        assert!(service.info().await.endpoints.is_empty());

        let _any = service.group("orders.*").endpoint("create").await.unwrap();
        let _rest = service.group("returns").endpoint(">").await.unwrap();

        let subjects: Vec<String> = service
            .info()
            .await
            .endpoints
            .into_iter()
            .map(|endpoint| endpoint.subject)
            .collect();
        assert_eq!(subjects, ["orders.*.create", "returns.>"]);
    }

    #[tokio::test]
    async fn reserved_subjects() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();

        for (endpoint, subject) in [
            (service.endpoint_builder(), "$SRV"),
            (service.endpoint_builder(), "$SRV.PING.orders"),
            (service.endpoint_builder(), "$SRV.>"),
            (service.group("$SRV").endpoint_builder(), "create"),
            (service.group("$SRV").group("PING").endpoint_builder(), "*"),
        ] {
            let err_kind = endpoint
                .add(subject)
                .await
                .err()
                .unwrap_or_else(|| panic!("{subject} was accepted"))
                .downcast::<std::io::Error>()
                .unwrap()
                .kind();
            assert_eq!(std::io::ErrorKind::InvalidInput, err_kind);
        }

        for subject in ["$SRVX.create", "$srv.create", "orders.$SRV", "*.PING", ">"] {
            let _ = service.endpoint(subject).await.unwrap();
        }
    }

    #[tokio::test]
    async fn endpoint_added_again() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .stats_handler(|endpoint, _| serde_json::json!(endpoint))
            .start("orders", "1.0.0")
            .await
            .unwrap();

        // Adding the same endpoint again starts its stats anew.
        let mut _last = None;
        for _ in 0..2 {
            let mut endpoint = service.endpoint("orders.create").await.unwrap();
            client
                .publish_with_reply("orders.create", client.new_inbox(), "".into())
                .await
                .unwrap();
            let request = endpoint.next().await.unwrap();
            request.respond(Ok("".into())).await.unwrap();
            endpoint.stop().await.unwrap();
            _last = Some(endpoint);
        }

        let stats: Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        assert_eq!(1, stats.endpoints.len());
        assert_eq!(1, stats.endpoints[0].requests);
        // Without a name, the stats handler is given the subject.
        assert_eq!("orders-create", stats.endpoints[0].name);
        assert_eq!(
            Some(serde_json::json!("orders.create")),
            stats.endpoints[0].data
        );
    }

    #[tokio::test]
    async fn dropped_endpoint() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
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
        request
            .respond(Err(service::error::Error {
                code: 500,
                status: "failed".to_string(),
            }))
            .await
            .unwrap();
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
        let response = client.request("$SRV.INFO.orders", "".into()).await.unwrap();
        let info: Info = serde_json::from_slice(&response.payload).unwrap();
        assert!(info.endpoints.is_empty());
        let response = client
            .request("$SRV.STATS.orders", "".into())
            .await
            .unwrap();
        let stats: Stats = serde_json::from_slice(&response.payload).unwrap();
        assert!(stats.endpoints.is_empty());
    }

    #[tokio::test]
    async fn stopped_endpoint() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .start("orders", "1.0.0")
            .await
            .unwrap();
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
        drop(endpoint);
        assert!(service.stats().await.endpoints.is_empty());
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
    async fn stats_handler_data() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .stats_handler(|endpoint, _| serde_json::json!(endpoint))
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let _endpoint = service.endpoint("add").await.unwrap();

        // The data does not depend on an earlier STATS request.
        assert_eq!(
            Some(serde_json::json!("add")),
            service.stats().await.endpoints[0].data
        );
    }

    #[tokio::test]
    async fn stats_handler_panic() {
        let server = nats_server::run_basic_server();
        let client = async_nats::connect(server.client_url()).await.unwrap();

        let service = client
            .service_builder()
            .stats_handler(|endpoint, _| {
                assert_ne!("broken", endpoint);
                serde_json::json!(endpoint)
            })
            .start("orders", "1.0.0")
            .await
            .unwrap();
        let _broken = service.endpoint("broken").await.unwrap();
        let mut endpoint = service.endpoint("add").await.unwrap();

        // Only the endpoint the handler panicked for has no data.
        let response: Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        for stats in [response, service.stats().await] {
            assert_eq!(None, stats.endpoints[0].data);
            assert_eq!(Some(serde_json::json!("add")), stats.endpoints[1].data);
        }

        // The service still answers discovery and its own requests.
        client.request("$SRV.PING.orders", "".into()).await.unwrap();
        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = endpoint.next().await.unwrap();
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
        client
            .publish_with_reply("add", client.new_inbox(), "".into())
            .await
            .unwrap();
        let request = endpoint.next().await.unwrap();
        *held.lock().unwrap() = Some((endpoint, request));

        let response: Stats = serde_json::from_slice(
            &client
                .request("$SRV.STATS.orders", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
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

        service.stop().await.unwrap();
        client.publish("products", "data".into()).await.unwrap();
        assert!(endpoint.next().await.is_none());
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
