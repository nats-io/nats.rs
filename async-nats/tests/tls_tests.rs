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

mod client {
    use std::{path::PathBuf, time::Duration};

    use futures_util::StreamExt;

    #[tokio::test]
    async fn basic_tls() {
        let server = nats_server::run_server("tests/configs/tls.conf");
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

        // Should fail without a client certificate. The root is given, so that this fails on
        // the client certificate with or without the platform's roots (`native-certs`). One
        // address, verified as localhost: with every address failing, the error would be the
        // last one's, which depends on the resolver's order.
        let err =
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
                .tls_server_name("localhost")
                .connect(format!("tls://127.0.0.1:{}", server.client_port()))
                .await
                .unwrap_err();
        // The server sends the CertificateRequired alert and closes the connection. If the
        // client's CONNECT is still unread then, or arrives after the close, the connection is
        // reset, and Windows can drop the alert the client has not read yet when the reset
        // arrives. There the error can be the reset (os error 10054) instead.
        let reset_on_windows = cfg!(windows)
            && err.kind() == async_nats::ConnectErrorKind::Io
            && std::error::Error::source(&err)
                .and_then(|source| source.downcast_ref::<std::io::Error>())
                .is_some_and(|source| source.kind() == std::io::ErrorKind::ConnectionReset);
        assert!(
            reset_on_windows || err.to_string().contains("CertificateRequired"),
            "{err}"
        );

        // Should fail with IP (cert doesn't have proper SAN entry)
        let err =
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
                .add_client_certificate(
                    path.join("tests/configs/certs/client-cert.pem"),
                    path.join("tests/configs/certs/client-key.pem"),
                )
                .connect(format!("tls://127.0.0.1:{}", server.client_port()))
                .await
                .unwrap_err();
        assert_eq!(err.kind(), async_nats::ConnectErrorKind::Tls, "{err}");
        assert!(
            err.to_string().contains("is not valid for \"127.0.0.1\""),
            "{err}"
        );

        async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
            .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
            .add_client_certificate(
                path.join("tests/configs/certs/client-cert.pem"),
                path.join("tests/configs/certs/client-key.pem"),
            )
            .require_tls(true)
            .connect(server.client_url())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn ip_basic_tls() {
        let server = nats_server::run_server("tests/configs/ip-tls.conf");

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

        async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
            .add_root_certificates(path.join("tests/configs/certs/ip-ca.pem"))
            .require_tls(true)
            .connect(format!("tls://127.0.0.1:{}", server.client_port()))
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn unknown_server_ca() {
        let server = nats_server::run_server("tests/configs/tls.conf");

        // The platform's roots do not hold the test CA.
        #[cfg(feature = "native-certs")]
        {
            assert!(async_nats::connect(&server.client_url()).await.is_err());

            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .require_tls(true)
                .connect(server.client_url())
                .await
                .unwrap_err();
        }

        // Nor does a root that did not sign the server's certificate. One address, verified
        // as localhost, as in basic_tls.
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let err =
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/ip-ca.pem"))
                .tls_server_name("localhost")
                .connect(format!("tls://127.0.0.1:{}", server.client_port()))
                .await
                .unwrap_err();
        assert!(err.to_string().contains("UnknownIssuer"), "{err}");
    }

    #[tokio::test]
    async fn basic_tls_all_certs_one_file() {
        let s = nats_server::run_server("tests/configs/tls.conf");

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        // test scenario where rootCA, client certificate and client key are all in one .pem file
        tokio::time::timeout(
            tokio::time::Duration::from_secs(10),
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/client-all.pem"))
                .add_client_certificate(
                    path.join("tests/configs/certs/client-all.pem"),
                    path.join("tests/configs/certs/client-all.pem"),
                )
                .require_tls(true)
                .connect(&s.client_url()),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[tokio::test]
    async fn custom_tls_client() {
        let mut root_store = async_nats::rustls::RootCertStore::empty();

        root_store.add_parsable_certificates(rustls_native_certs::load_native_certs().unwrap());

        #[allow(deprecated)]
        let tls_client = async_nats::rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();

        let client = async_nats::ConnectOptions::new()
            .require_tls(true)
            .tls_client_config(tls_client)
            .connect("demo.nats.io")
            .await
            .unwrap();

        let mut subscribe = client.subscribe("subject").await.unwrap();
        client.publish("subject", "data".into()).await.unwrap();
        assert!(subscribe.next().await.is_some());
    }

    #[cfg(feature = "native-certs")]
    #[tokio::test]
    async fn tls_with_native_certs() {
        let client = async_nats::ConnectOptions::new()
            .require_tls(true)
            .connect("tls://demo.nats.io")
            .await
            .unwrap();

        let mut subscription = client.subscribe("subject").await.unwrap();
        client.publish("subject", "data".into()).await.unwrap();

        client.flush().await.unwrap();
        assert!(subscription.next().await.is_some());
    }

    // Every attempt without roots of the user's loads the platform's roots, the first connect
    // and each retry alike. Loading them reads files or the keychain, which must not stall the
    // runtime: a task on a current-thread runtime keeps running while the client retries a
    // server the platform's roots do not trust. Where the load is fast this cannot tell; the
    // unit test of config_tls stands in a slow one.
    #[cfg(feature = "native-certs")]
    #[tokio::test(flavor = "current_thread")]
    async fn connect_attempts_load_the_platform_roots_off_the_runtime_thread() {
        use std::time::Instant;

        const ATTEMPTS: usize = 3;
        let server = nats_server::run_server("tests/configs/tls.conf");
        // Before the ticker starts: client_url() blocks while it waits for the server.
        let url = server.client_url();

        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let ticker = tokio::spawn(async move {
            let mut longest_gap = Duration::ZERO;
            let mut last = Instant::now();
            loop {
                let stop = tokio::select! {
                    biased;
                    _ = &mut stopped => true,
                    _ = tokio::time::sleep(Duration::from_millis(1)) => false,
                };
                longest_gap = longest_gap.max(last.elapsed());
                last = Instant::now();
                if stop {
                    return longest_gap;
                }
            }
        });
        // Let the ticker start, so that a stall is a gap between its ticks.
        tokio::time::sleep(Duration::from_millis(10)).await;

        let (attempt_tx, mut attempt) = tokio::sync::watch::channel(0);
        let _client = async_nats::ConnectOptions::new()
            .retry_on_initial_connect()
            .reconnect_delay_callback(move |attempt| {
                attempt_tx.send_replace(attempt);
                Duration::from_millis(10)
            })
            .connect(url)
            .await
            .unwrap();
        // The callback is called before each attempt, so ATTEMPTS attempts have failed once
        // it is called for the next one.
        tokio::time::timeout(
            Duration::from_secs(30),
            attempt.wait_for(|&attempt| attempt > ATTEMPTS),
        )
        .await
        .expect("the client did not retry")
        .unwrap();
        stop.send(()).unwrap();
        let longest_gap = ticker.await.unwrap();

        assert!(
            longest_gap < Duration::from_millis(100),
            "the runtime stalled for {longest_gap:?}"
        );
    }

    #[tokio::test]
    async fn tls_first() {
        let _server =
            nats_server::run_server_with_port("tests/configs/tls_first.conf", Some("9090"));

        // Need to add some timeout here, as `client_url` does not work with tls_first aproach,
        // and without it there is nothing that ensures that server is up and running.
        tokio::time::sleep(Duration::from_secs(2)).await;

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

        let client =
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
                .add_client_certificate(
                    path.join("tests/configs/certs/client-cert.pem"),
                    path.join("tests/configs/certs/client-key.pem"),
                )
                .require_tls(true)
                .tls_first()
                .connect("tls://localhost:9090")
                .await
                .unwrap();

        assert!(client.server_info().tls_required);

        async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
            .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
            .add_client_certificate(
                path.join("tests/configs/certs/client-cert.pem"),
                path.join("tests/configs/certs/client-key.pem"),
            )
            .require_tls(true)
            .connect("tls://localhost:9090")
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn tls_auto() {
        let server = nats_server::run_server("tests/configs/tls_first_auto.conf");

        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));

        async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
            .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
            .add_client_certificate(
                path.join("tests/configs/certs/client-cert.pem"),
                path.join("tests/configs/certs/client-key.pem"),
            )
            .require_tls(true)
            .connect(server.client_url())
            .await
            .unwrap();

        let client =
            async_nats::ConnectOptions::with_user_and_password("derek".into(), "porkchop".into())
                .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
                .add_client_certificate(
                    path.join("tests/configs/certs/client-cert.pem"),
                    path.join("tests/configs/certs/client-key.pem"),
                )
                .require_tls(true)
                .tls_first()
                .connect(server.client_url())
                .await
                .unwrap();

        assert!(client.server_info().tls_required);
    }

    // nats-server before 2.12 lists a formed cluster's servers to a client that starts TLS
    // after INFO only in the INFO read before TLS, which the client does not use.
    #[cfg(feature = "server_2_12")]
    #[tokio::test]
    async fn discovered_ip_servers_keep_tls_name() {
        // Servers advertise 127.0.0.1, while the certificate is only valid
        // for localhost, so discovered servers have to be verified against
        // the name the client was originally given.
        let mut cluster = nats_server::run_cluster("tests/configs/tls_cluster.conf");
        let seed_port = cluster.servers[0].client_port();

        let (reconnect_tx, mut reconnect_rx) = tokio::sync::mpsc::channel(8);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let client = async_nats::ConnectOptions::new()
            .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
            .require_tls(true)
            .event_callback(move |event| {
                let reconnect_tx = reconnect_tx.clone();
                async move {
                    if let async_nats::Event::Connected = event {
                        reconnect_tx.send(()).await.ok();
                    }
                }
            })
            .connect(format!("tls://localhost:{seed_port}"))
            .await
            .unwrap();
        reconnect_rx.recv().await.unwrap();

        let pool = client.server_pool().await.unwrap();
        let discovered: Vec<_> = pool.iter().filter(|s| s.is_discovered).collect();
        assert!(!discovered.is_empty(), "no servers discovered: {pool:?}");
        assert!(
            discovered.iter().all(|s| s.addr.host() == "127.0.0.1"),
            "expected only IP servers to be discovered: {pool:?}"
        );

        // Stop the seed server, leaving only servers reachable by IP.
        drop(cluster.servers.remove(0));

        tokio::time::timeout(Duration::from_secs(10), reconnect_rx.recv())
            .await
            .expect("did not reconnect to a discovered server")
            .unwrap();
        assert_ne!(client.server_info().port, seed_port);
        assert!(client.server_info().tls_required);

        let mut sub = client.subscribe("foo").await.unwrap();
        client.publish("foo", "data".into()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap();

        // The name check is not skipped: an IP the certificate does not
        // cover is still rejected when dialed directly.
        let port = client.server_info().port;
        async_nats::ConnectOptions::new()
            .add_root_certificates(path.join("tests/configs/certs/rootCA.pem"))
            .require_tls(true)
            .connect(format!("tls://127.0.0.1:{port}"))
            .await
            .unwrap_err();
    }
}
