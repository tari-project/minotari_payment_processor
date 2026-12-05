use anyhow::Context;
use dotenv::dotenv;
use log::{error, info};
use log4rs::config::RawConfig;
use minotari_client::apis::configuration::Configuration as MinotariConfiguration;
use minotari_node_wallet_client::http::Client as BaseNodeClient;
use minotari_payment_processor::{api, config::PaymentProcessorEnv, db, workers};
use std::{
    net::{IpAddr, SocketAddr},
    path::Path,
    sync::Arc,
};
use tokio::{net::TcpListener, signal, sync::watch};
use url::Url;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_logging();

    dotenv().ok();
    let env = PaymentProcessorEnv::load()?;

    info!("Starting Minotari Payment Processor...");

    let client_config = Arc::new(build_payment_receiver_config(&env.payment_receiver)?);
    let base_node_url = parse_base_node_url(&env.base_node)?;

    let db_pool = db::init_db(&env.database_url).await?;
    info!("Database initialized.");

    let base_node_client = BaseNodeClient::new(base_node_url.clone(), base_node_url.clone());

    // Spawn workers and retain handles so they can be stopped cleanly on shutdown.
    let worker_handles = vec![
        tokio::spawn(workers::batch_creator::run(
            db_pool.clone(),
            env.batch_creator_sleep_secs,
        )),
        tokio::spawn(workers::unsigned_tx_creator::run(
            db_pool.clone(),
            client_config.clone(),
            env.tari_network,
            env.accounts.clone(),
            env.max_input_count_per_tx,
            env.fee_per_gram,
            env.unsigned_tx_creator_sleep_secs,
        )),
        tokio::spawn(workers::transaction_signer::run(
            db_pool.clone(),
            env.tari_network,
            env.offline_signer_path.clone(),
            env.offline_signer_passphrase,
            env.transaction_signer_sleep_secs,
        )),
        tokio::spawn(workers::broadcaster::run(
            db_pool.clone(),
            base_node_client.clone(),
            env.broadcaster_sleep_secs,
        )),
        tokio::spawn(workers::confirmation_checker::run(
            db_pool.clone(),
            base_node_client.clone(),
            env.confirmation_checker_sleep_secs,
            env.confirmation_checker_required_confirmations.unwrap_or(10),
        )),
    ];
    info!("Minotari Payment Processor started. Press Ctrl+C to shut down.");

    // Create Axum API router. Only the accounts map is handed to the HTTP layer; the rest of the
    // configuration (including the offline signer passphrase) stays out of the request state.
    let app = api::create_router(db_pool.clone(), Arc::new(env.accounts));
    let (listener, addr) = bind_api_listener(&env.listen_ip, env.listen_port).await?;
    info!(
        address = &*addr;
        "Axum API server listening"
    );

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let mut server_handle = tokio::spawn(async move {
        axum::serve(listener, app.into_make_service())
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.wait_for(|&shutting_down| shutting_down).await;
            })
            .await
            .context("Axum API server terminated with an I/O error")
    });

    let server_result = tokio::select! {
        signal_res = wait_for_shutdown_signal() => {
            signal_res?;
            info!("Shutdown signal received, draining HTTP server and stopping workers.");
            let _ = shutdown_tx.send(true);
            server_handle.await.context("Axum API server task panicked")?
        },
        join_res = &mut server_handle => {
            error!("Axum API server exited unexpectedly; shutting down workers.");
            let inner = join_res.context("Axum API server task panicked")?;
            match inner {
                Ok(()) => Err(anyhow::anyhow!("Axum API server exited unexpectedly without shutdown signal")),
                Err(e) => Err(e),
            }
        },
    };

    for handle in worker_handles {
        handle.abort();
    }
    db_pool.close().await;

    server_result
}

async fn wait_for_shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())
            .context("Failed to register SIGTERM handler")?;
        tokio::select! {
            res = signal::ctrl_c() => {
                res.context("Failed to listen for Ctrl+C")?;
            },
            _ = sigterm.recv() => {},
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        signal::ctrl_c().await.context("Failed to listen for Ctrl+C")?;
        Ok(())
    }
}

fn parse_http_endpoint_url(raw: &str, var_name: &str) -> anyhow::Result<Url> {
    let trimmed = raw.trim();
    anyhow::ensure!(!trimmed.is_empty(), "{var_name} cannot be empty");
    let url = Url::parse(trimmed).with_context(|| format!("Invalid {var_name} URL '{trimmed}'"))?;
    anyhow::ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        "{var_name} must be an http:// or https:// URL with a host, got '{trimmed}'"
    );
    Ok(url)
}

fn build_payment_receiver_config(payment_receiver: &str) -> anyhow::Result<MinotariConfiguration> {
    let url = parse_http_endpoint_url(payment_receiver, "PAYMENT_RECEIVER")?;
    let base_path = url.as_str().trim_end_matches('/').to_string();
    Ok(MinotariConfiguration {
        base_path,
        ..MinotariConfiguration::default()
    })
}

fn parse_base_node_url(base_node: &str) -> anyhow::Result<Url> {
    parse_http_endpoint_url(base_node, "BASE_NODE")
}

async fn bind_api_listener(listen_ip: &str, listen_port: u16) -> anyhow::Result<(TcpListener, String)> {
    let trimmed = listen_ip.trim();
    let host = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    anyhow::ensure!(!host.is_empty(), "LISTEN_IP cannot be empty");

    let listener = if let Ok(ip) = host.parse::<IpAddr>() {
        TcpListener::bind(SocketAddr::new(ip, listen_port)).await?
    } else {
        TcpListener::bind((host, listen_port)).await?
    };

    let bound_addr = listener.local_addr()?.to_string();
    Ok((listener, bound_addr))
}

fn init_logging() {
    let config_path = "log4rs.yml";
    let path = Path::new(config_path);

    if path.exists() {
        match log4rs::init_file(path, Default::default()) {
            Ok(_) => {
                info!(
                    path = config_path;
                    "Logging initialized from external configuration"
                );
                return;
            },
            Err(e) => {
                panic!("Failed to load external log4rs.yml: {}", e);
            },
        }
    }

    let yaml_content = include_str!("../resources/default_log4rs.yml");
    let config: RawConfig = serde_yaml::from_str(yaml_content).expect("Embedded logging configuration is invalid YAML");
    log4rs::init_raw_config(config).expect("Failed to initialize logging from embedded config");
    info!("Logging initialized from embedded defaults (no external log4rs.yml found)");
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::Path as AxumPath,
        http::{HeaderMap, StatusCode, header},
        response::IntoResponse,
        routing::{get, post},
    };
    use minotari_client::{apis::accounts_api, models::LockFundsRequest};

    #[tokio::test]
    async fn bind_api_listener_supports_unbracketed_and_bracketed_ipv6_and_ipv4() {
        let (v4_listener, v4_addr) = bind_api_listener("127.0.0.1", 0)
            .await
            .expect("IPv4 loopback should bind");
        assert!(
            v4_addr.starts_with("127.0.0.1:"),
            "unexpected formatted addr: {v4_addr}"
        );
        drop(v4_listener);

        assert!(
            bind_api_listener("   ", 0).await.is_err(),
            "whitespace-only LISTEN_IP must be rejected"
        );

        // Unbracketed IPv6 loopback `::1` and bracketed `[::1]` must bind cleanly and format `[::1]:<port>`.
        if TcpListener::bind((std::net::Ipv6Addr::LOCALHOST, 0)).await.is_ok() {
            let (v6_listener, v6_addr) = bind_api_listener("::1", 0)
                .await
                .expect("unbracketed IPv6 literal ::1 must bind cleanly");
            assert!(v6_addr.starts_with("[::1]:"), "unexpected formatted addr: {v6_addr}");
            drop(v6_listener);

            let (v6_bracketed, v6_bracketed_addr) = bind_api_listener("[::1]", 0)
                .await
                .expect("bracketed IPv6 literal [::1] must bind cleanly");
            assert!(
                v6_bracketed_addr.starts_with("[::1]:"),
                "unexpected formatted addr: {v6_bracketed_addr}"
            );
            drop(v6_bracketed);
        }
    }

    #[test]
    fn startup_endpoint_validation_rejects_malformed_or_non_http_urls_and_trims_trailing_slash() {
        assert!(
            build_payment_receiver_config("not-a-valid-url").is_err(),
            "malformed PAYMENT_RECEIVER URL must be rejected at startup"
        );
        assert!(
            build_payment_receiver_config("ftp://localhost:9000").is_err(),
            "non-http(s) PAYMENT_RECEIVER scheme must be rejected at startup"
        );
        assert!(
            parse_base_node_url("ftp://localhost:18142").is_err(),
            "non-http(s) BASE_NODE scheme must be rejected at startup"
        );

        let cfg = build_payment_receiver_config("http://localhost:9000/")
            .expect("valid http PAYMENT_RECEIVER should succeed");
        assert_eq!(cfg.base_path, "http://localhost:9000");

        let cfg_with_path = build_payment_receiver_config("https://pr.example.com/api/")
            .expect("valid https PAYMENT_RECEIVER with path prefix should succeed");
        assert_eq!(cfg_with_path.base_path, "https://pr.example.com/api");
    }

    #[tokio::test]
    async fn accounts_api_roundtrips_with_axum_for_space_account_names_trailing_slash_auth_and_mixed_case_json() {
        let app = Router::new()
            .route(
                "/accounts/{name}/balance",
                get(|AxumPath(name): AxumPath<String>, headers: HeaderMap| async move {
                    if name != "hot wallet" {
                        return (StatusCode::NOT_FOUND, format!("unknown account: {name}")).into_response();
                    }
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != "Bearer local-test-token" {
                        return (StatusCode::UNAUTHORIZED, "missing bearer token").into_response();
                    }
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "Application/JSON; charset=utf-8")],
                        r#"{"available":7500000,"locked":0,"total":7500000,"unconfirmed":0}"#,
                    )
                        .into_response()
                }),
            )
            .route(
                "/accounts/{name}/lock_funds",
                post(|AxumPath(name): AxumPath<String>, headers: HeaderMap| async move {
                    if name != "hot wallet" {
                        return (StatusCode::NOT_FOUND, format!("unknown account: {name}")).into_response();
                    }
                    let api_key = headers.get("x-api-key").and_then(|v| v.to_str().ok()).unwrap_or("");
                    if api_key != "Key local-key" {
                        return (StatusCode::UNAUTHORIZED, "missing api key").into_response();
                    }
                    (
                        StatusCode::OK,
                        [(header::CONTENT_TYPE, "Application/JSON; charset=utf-8")],
                        r#"{"fee_with_change":100,"fee_without_change":50,"requires_change_output":true,"total_value":8000000,"utxos":[]}"#,
                    )
                        .into_response()
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mut config = MinotariConfiguration {
            // Trailing slash on base_path must not cause //accounts/... 404 in Axum
            base_path: format!("http://{}/", addr),
            bearer_access_token: Some("local-test-token".to_string()),
            api_key: Some(minotari_client::apis::configuration::ApiKey {
                prefix: Some("Key".to_string()),
                key: "local-key".to_string(),
            }),
            ..MinotariConfiguration::default()
        };

        let balance = accounts_api::api_get_balance(&config, "hot wallet")
            .await
            .expect("api_get_balance should succeed with space in account name, trailing slash, bearer auth, and uppercase Content-Type");
        assert_eq!(balance.available, 7_500_000);

        config.bearer_access_token = None;
        let locked = accounts_api::api_lock_funds(&config, "hot wallet", LockFundsRequest::new(1_000_000))
            .await
            .expect("api_lock_funds should succeed with space in account name, trailing slash, api_key header, and uppercase Content-Type");
        assert_eq!(locked.total_value, 8_000_000);

        server_handle.abort();
    }
}
