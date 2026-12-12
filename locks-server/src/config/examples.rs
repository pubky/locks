use std::str::FromStr;

use base64::Engine;
use locks_core::ids::{CreatorPubky, LockServerPubky};
use tempfile::tempdir;

use crate::config::{
    ConfigError, CreatorAuthorityAcquisitionMethod, MAX_TRUSTED_PROXY_HOPS,
    PaykitConnectionStateLookupRateLimitConfig, PubkyNetwork, RateLimitsConfig, RuntimeEnvironment,
    load_existing_config_from_path,
};

#[test]
fn parses_current_development_config_defaults_to_testnet_pubky_and_enabled_creator_authority() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
bind_addr = "127.0.0.1:3000"

[credentials]
lock_server_secret_key = "{}"
lock_server_public_key = "{}"
max_ttl_seconds = 900

[database]
url = "postgres://locks:locks@localhost/locks_test"
max_connections = 10
run_migrations_on_startup = true

[worker]
enabled = true
poll_interval_ms = 250
claim_timeout_seconds = 60
worker_id = "test-worker"

[runtime]
environment = "development"

[creator_authority_acquisition]
method = "grant-connect"
frontend_session_ttl_seconds = 86400
frontend_session_code_ttl_seconds = 120

[creator_authority_acquisition.grant_connect]
client_id = "localhost"
allowed_return_origins = ["*"]

[secrets]
runtime_master_key_env = "PUBKY_LOCK_RUNTIME_MASTER_KEY"

[deletion]
retry_max_attempts = 10
retry_initial_backoff_seconds = 1
retry_max_backoff_seconds = 300
final_credential_issuance_window_seconds = 900
final_read_window_seconds = 900

[logging]
level = "info"

[pubky]

[pkdns]
public_ip = "127.0.0.1"
public_pubky_tls_port = 6287
public_icann_http_port = 80
icann_domain = "localhost"
key_republisher_interval_seconds = 3600

[rate_limits.verification_submission]
enabled = true
max_requests = 60
window_seconds = 60

[content_locks]
max_resource_bytes = 10000000
max_resources = 10
max_total_resource_bytes = 100000000
"#,
            secret_path.display(),
            public_key
        ),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.runtime.environment, RuntimeEnvironment::Development);
    assert_eq!(config.pubky.network, PubkyNetwork::Testnet);
    assert!(config.creator_authority_acquisition.enabled);
    assert_eq!(
        config.creator_authority_acquisition.method,
        CreatorAuthorityAcquisitionMethod::GrantConnect
    );
    assert_eq!(config.worker.paykit_payment_retry_interval_seconds.get(), 3);
}

#[test]
fn parses_custom_paykit_payment_retry_interval() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "poll_interval_ms = 250",
        "poll_interval_ms = 250\npaykit_payment_retry_interval_seconds = 7",
    );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.worker.paykit_payment_retry_interval_seconds.get(), 7);
}

#[test]
fn rejects_zero_paykit_payment_retry_interval() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "poll_interval_ms = 250",
        "poll_interval_ms = 250\npaykit_payment_retry_interval_seconds = 0",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitPaymentRetryInterval
    ));
}

#[test]
fn parses_pubky_pkarr_relay_array_through_runtime_config_loader() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config_text = minimal_config(&secret_path, &public_key, "staging").replace(
        "network = \"testnet\"",
        r#"network = "mainnet"
resolution = "relay-only"
pkarr_relays = ["https://relay.example"]"#,
    );
    std::fs::write(&config_path, config_text).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(
        config.pubky.pkarr_relays,
        Some(vec!["https://relay.example/".to_owned()])
    );
}

#[test]
fn rejects_removed_pkdns_pkarr_relays() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("locks.toml");
    let config_text = minimal_config(&secret_path, &public_key, "staging").replace(
        "icann_domain = \"localhost\"",
        "icann_domain = \"localhost\"\npkarr_relays = [\"https://relay.example\"]",
    );
    std::fs::write(&config_path, config_text).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(error.to_string().contains("unknown field `pkarr_relays`"));
}

#[test]
fn parses_staging_environment_as_production_shaped_runtime_label() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        minimal_config(&secret_path, &public_key, "staging"),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.runtime.environment, RuntimeEnvironment::Staging);
}

#[test]
fn insecure_loopback_nexus_is_development_only() {
    for environment in ["staging", "production"] {
        let temp_dir = tempdir().unwrap();
        let secret_path = temp_dir.path().join("secret.sess");
        let public_key = test_identity(&secret_path);
        let config_path = temp_dir.path().join("config.toml");
        let config = minimal_config(&secret_path, &public_key, environment).replace(
            "[content_locks]",
            "[nexus]\nserver_url = \"http://127.0.0.1:8080\"\nallow_insecure_loopback = true\n\n[content_locks]",
        );
        std::fs::write(&config_path, config).unwrap();

        assert!(matches!(
            load_existing_config_from_path(&config_path),
            Err(ConfigError::InvalidNexusServerUrl)
        ));
    }

    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[nexus]\nserver_url = \"http://127.0.0.1:8080\"\nallow_insecure_loopback = true\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();
    assert_eq!(config.nexus.unwrap().server_url, "http://127.0.0.1:8080");
}

#[test]
fn loopback_http_pubky_auth_relay_is_development_only() {
    let relay = "http://127.0.0.1:15412/inbox/";
    for environment in ["staging", "production", "development"] {
        let temp_dir = tempdir().unwrap();
        let secret_path = temp_dir.path().join("secret.sess");
        let public_key = test_identity(&secret_path);
        let config_path = temp_dir.path().join("config.toml");
        let config = minimal_config(&secret_path, &public_key, environment).replace(
            "network = \"testnet\"",
            &format!("network = \"testnet\"\nauth_relay = {relay:?}"),
        );
        std::fs::write(&config_path, config).unwrap();

        let loaded = load_existing_config_from_path(&config_path);
        if environment == "development" {
            assert_eq!(loaded.unwrap().pubky.auth_relay.unwrap().as_str(), relay);
        } else {
            assert!(
                matches!(loaded, Err(ConfigError::InvalidPubkyAuthRelayUrl)),
                "{environment}"
            );
        }
    }
}

#[test]
fn parses_optional_paykit_runtime_config() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[paykit]\nserver_url = \"http://127.0.0.1:3001\"\nminimum_confirmations = 0\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    let paykit = config.paykit.expect("paykit config is present");
    assert_eq!(paykit.server_url, "http://127.0.0.1:3001");
    assert_eq!(paykit.minimum_confirmations, 0);
}

fn paykit_config_with_creator_server_urls(
    secret_path: &std::path::Path,
    public_key: &LockServerPubky,
    entries: &str,
) -> String {
    minimal_config(secret_path, public_key, "production").replace(
        "[content_locks]",
        &format!(
            "[paykit]\nserver_url = \"https://paykit.default.example\"\nminimum_confirmations = 0\n\n[paykit.creator_server_urls]\n{entries}\n\n[content_locks]"
        ),
    )
}

fn creator_pubky(seed: u8) -> String {
    pubky_common::crypto::Keypair::from_secret(&[seed; 32])
        .public_key()
        .to_string()
}

#[test]
fn parses_operator_set_paykit_server_urls_per_creator() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let creator = creator_pubky(1);
    let config = paykit_config_with_creator_server_urls(
        &secret_path,
        &public_key,
        &format!("\"{creator}\" = \"https://paykit.creator.example\""),
    );
    std::fs::write(&config_path, config).unwrap();

    let paykit = load_existing_config_from_path(&config_path)
        .unwrap()
        .paykit
        .expect("paykit config is present");

    assert_eq!(paykit.server_url, "https://paykit.default.example");
    assert_eq!(paykit.creator_server_urls.len(), 1);
    assert_eq!(
        paykit.creator_server_urls[&CreatorPubky::from_str(&creator).unwrap()],
        "https://paykit.creator.example"
    );
}

#[test]
fn paykit_creator_server_urls_default_to_empty() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[paykit]\nserver_url = \"http://127.0.0.1:3001\"\nminimum_confirmations = 0\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let paykit = load_existing_config_from_path(&config_path)
        .unwrap()
        .paykit
        .expect("paykit config is present");

    assert!(paykit.creator_server_urls.is_empty());
}

#[test]
fn rejects_invalid_paykit_creator_server_urls() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let creator = creator_pubky(1);
    let unprefixed = creator.trim_start_matches("pubky").to_owned();
    for (key, server_url) in [
        ("not-a-pubky", "https://paykit.creator.example"),
        (unprefixed.as_str(), "https://paykit.creator.example"),
        (creator.as_str(), "ftp://paykit.creator.example"),
        (
            creator.as_str(),
            "https://user:password@paykit.creator.example",
        ),
        (creator.as_str(), "https://paykit.creator.example/"),
        (creator.as_str(), "https://paykit.creator.example/path"),
        (
            creator.as_str(),
            "https://paykit.creator.example?secret=query",
        ),
        (creator.as_str(), "https://paykit.creator.example#fragment"),
    ] {
        let config = paykit_config_with_creator_server_urls(
            &secret_path,
            &public_key,
            &format!("\"{key}\" = \"{server_url}\""),
        );
        std::fs::write(&config_path, config).unwrap();
        let message = load_existing_config_from_path(&config_path)
            .unwrap_err()
            .to_string();
        assert_eq!(
            message,
            "paykit.creator_server_urls keys must be canonical creator pubkys and values exact HTTP(S) origins without credentials",
            "{key} = {server_url}"
        );
        assert!(!message.contains(server_url));
    }
}

#[test]
fn omits_paykit_runtime_config_when_section_is_absent() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        minimal_config(&secret_path, &public_key, "development"),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.paykit, None);
}

#[test]
fn defaults_paykit_connection_state_lookup_admission_when_section_is_absent() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        minimal_config(&secret_path, &public_key, "development"),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(
        config.rate_limits.paykit_connection_state_lookup,
        PaykitConnectionStateLookupRateLimitConfig {
            max_requests: 60,
            window_seconds: 60,
            max_in_flight: 16,
            max_entries: 10_000,
            global_requests_per_second: 50,
            global_burst: 50,
        }
    );
}

#[test]
fn parses_custom_paykit_connection_state_lookup_admission() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[rate_limits.paykit_connection_state_lookup]\nmax_requests = 7\nwindow_seconds = 11\nmax_in_flight = 3\nmax_entries = 101\nglobal_requests_per_second = 5\nglobal_burst = 9\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(
        config.rate_limits.paykit_connection_state_lookup,
        PaykitConnectionStateLookupRateLimitConfig {
            max_requests: 7,
            window_seconds: 11,
            max_in_flight: 3,
            max_entries: 101,
            global_requests_per_second: 5,
            global_burst: 9,
        }
    );
}

#[test]
fn rejects_paykit_connection_state_lookup_concurrency_above_semaphore_limit() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let max_in_flight = tokio::sync::Semaphore::MAX_PERMITS + 1;
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        &format!(
            "[rate_limits.paykit_connection_state_lookup]\nmax_requests = 60\nwindow_seconds = 60\nmax_in_flight = {max_in_flight}\n\n[content_locks]"
        ),
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitConnectionStateLookupMaxInFlight
    ));
}

#[test]
fn rejects_zero_paykit_connection_state_lookup_entry_cap() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[rate_limits.paykit_connection_state_lookup]\nmax_entries = 0\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitConnectionStateLookupMaxEntries
    ));
}

#[test]
fn rejects_zero_paykit_connection_state_lookup_global_rate() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[rate_limits.paykit_connection_state_lookup]\nglobal_requests_per_second = 0\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitConnectionStateLookupGlobalRequestsPerSecond
    ));
}

#[test]
fn rejects_zero_paykit_connection_state_lookup_global_burst() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[content_locks]",
        "[rate_limits.paykit_connection_state_lookup]\nglobal_burst = 0\n\n[content_locks]",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitConnectionStateLookupGlobalBurst
    ));
}

#[test]
fn defaults_trusted_proxy_hops_to_zero_when_absent() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        minimal_config(&secret_path, &public_key, "development"),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.rate_limits.trusted_proxy_hops, 0);
}

#[test]
fn parses_trusted_proxy_hops_up_to_maximum() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    for trusted_proxy_hops in [0, 1, 2, MAX_TRUSTED_PROXY_HOPS] {
        let config = minimal_config(&secret_path, &public_key, "development").replace(
            "[rate_limits.verification_submission]",
            &format!(
                "[rate_limits]\ntrusted_proxy_hops = {trusted_proxy_hops}\n\n[rate_limits.verification_submission]"
            ),
        );
        std::fs::write(&config_path, config).unwrap();

        let config = load_existing_config_from_path(&config_path).unwrap();

        assert_eq!(config.rate_limits.trusted_proxy_hops, trusted_proxy_hops);
    }
}

#[test]
fn rejects_trusted_proxy_hops_above_maximum() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[rate_limits.verification_submission]",
        &format!(
            "[rate_limits]\ntrusted_proxy_hops = {}\n\n[rate_limits.verification_submission]",
            MAX_TRUSTED_PROXY_HOPS + 1
        ),
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidTrustedProxyHops {
            max: MAX_TRUSTED_PROXY_HOPS
        }
    ));
    assert_eq!(
        error.to_string(),
        "rate_limits.trusted_proxy_hops must not exceed 8"
    );
}

#[test]
fn rejects_negative_trusted_proxy_hops() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "[rate_limits.verification_submission]",
        "[rate_limits]\ntrusted_proxy_hops = -1\n\n[rate_limits.verification_submission]",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(error, ConfigError::ParseConfig { .. }));
}

#[test]
fn parses_dev_postgres_example_config() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = include_str!("../../config/example.dev.postgres.toml")
        .replace(
            "lock_server_secret_key = \"~/.pubky-lock/secret.sess\"",
            &format!("lock_server_secret_key = \"{}\"", secret_path.display()),
        )
        .replace(
            "lock_server_public_key = \"<derived-on-first-run>\"",
            &format!("lock_server_public_key = \"{public_key}\""),
        )
        .replace(
            "url_env = \"PUBKY_LOCK_DATABASE_URL\"",
            "url = \"postgres://locks:locks@localhost/locks_test\"",
        );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.rate_limits, RateLimitsConfig::default());
    assert_eq!(config.runtime.environment, RuntimeEnvironment::Development);
    assert!(config.paykit.is_some());
}

#[test]
fn rejects_invalid_paykit_server_url() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    for server_url in [
        "ftp://127.0.0.1:3001",
        "http://user:password@127.0.0.1:3001",
        "http://127.0.0.1:3001/",
        "http://127.0.0.1:3001/path",
        "http://127.0.0.1:3001?secret=query",
        "http://127.0.0.1:3001#fragment",
    ] {
        let config = minimal_config(&secret_path, &public_key, "development").replace(
            "[content_locks]",
            &format!(
                "[paykit]\nserver_url = \"{server_url}\"\nminimum_confirmations = 0\n\n[content_locks]"
            ),
        );
        std::fs::write(&config_path, config).unwrap();
        let error = load_existing_config_from_path(&config_path).unwrap_err();
        let message = error.to_string();
        assert_eq!(
            message,
            "paykit.server_url must be an exact HTTP(S) origin without credentials"
        );
        assert!(!message.contains(server_url));
    }
}

#[test]
fn rejects_paykit_when_enabled_worker_claim_timeout_does_not_exceed_request_timeout() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development")
        .replace("claim_timeout_seconds = 60", "claim_timeout_seconds = 20")
        .replace(
            "[content_locks]",
            "[paykit]\nserver_url = \"http://127.0.0.1:3001\"\nminimum_confirmations = 0\n\n[content_locks]",
        );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPaykitWorkerClaimTimeout {
            request_timeout_seconds: 20
        }
    ));
}

#[test]
fn accepts_paykit_when_enabled_worker_claim_timeout_exceeds_request_timeout() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development")
        .replace("claim_timeout_seconds = 60", "claim_timeout_seconds = 21")
        .replace(
            "[content_locks]",
            "[paykit]\nserver_url = \"http://127.0.0.1:3001\"\nminimum_confirmations = 0\n\n[content_locks]",
        );
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.worker.claim_timeout_seconds, 21);
    assert!(config.paykit.is_some());
}

#[test]
fn rejects_zero_worker_poll_interval() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    for worker_enabled in [true, false] {
        let config_path = temp_dir
            .path()
            .join(format!("config-{worker_enabled}.toml"));
        let config = minimal_config(&secret_path, &public_key, "development")
            .replace(
                "enabled = true\npoll_interval_ms",
                &format!("enabled = {worker_enabled}\npoll_interval_ms"),
            )
            .replace("poll_interval_ms = 250", "poll_interval_ms = 0");
        std::fs::write(&config_path, config).unwrap();

        let error = load_existing_config_from_path(&config_path).unwrap_err();

        assert!(matches!(error, ConfigError::InvalidWorkerPollInterval));
    }
}

#[test]
fn rejects_zero_pkarr_republisher_interval_before_runtime_startup() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "key_republisher_interval_seconds = 3600",
        "key_republisher_interval_seconds = 0",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(
        error,
        ConfigError::InvalidPkarrRepublisherInterval
    ));
}

#[test]
fn rejects_removed_creator_repositories_section() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        format!(
            "{}\n[creator_repositories]\nbackend = \"local-memory\"\n",
            minimal_config(&secret_path, &public_key, "development")
        ),
    )
    .unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(error, ConfigError::ParseConfig { .. }));
    assert!(error.to_string().contains("creator_repositories"));
}

#[test]
fn rejects_removed_runtime_mode_keys() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "environment = \"development\"",
        "mode = \"dev\"\nexpose_dev_completion_route = true",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(matches!(error, ConfigError::ParseConfig { .. }));
    assert!(error.to_string().contains("mode"));
}

#[test]
fn rejects_removed_legacy_connect_method() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development")
        .replace("method = \"grant-connect\"", "method = \"legacy-connect\"");
    assert!(config.contains("method = \"legacy-connect\""));
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(
        matches!(&error, ConfigError::ParseConfig { .. }),
        "unexpected error: {error:?}"
    );
    assert!(error.to_string().contains("legacy-connect"), "{error}");
}

#[test]
fn rejects_removed_legacy_connect_table() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development")
        + r#"
[creator_authority_acquisition.legacy_connect]
allowed_return_origins = ["https://pubky.app"]
"#;
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();

    assert!(
        matches!(&error, ConfigError::ParseConfig { .. }),
        "unexpected error: {error:?}"
    );
    assert!(error.to_string().contains("legacy_connect"), "{error}");
}

#[test]
fn rejects_removed_top_level_allowed_return_origins() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "frontend_session_code_ttl_seconds = 120",
        "frontend_session_code_ttl_seconds = 120\nallowed_return_origins = [\"https://pubky.app\"]",
    );
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::ParseConfig { .. }
    ));
}

#[test]
fn parses_production_grant_connect_deployment_config() {
    // Shape of the deployed production config: explicit method, grant table, https origin.
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "production")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.pubky.app"
allowed_return_origins = ["https://pubky.app"]
"#;
    assert!(config.contains("method = \"grant-connect\""));
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(config.runtime.environment, RuntimeEnvironment::Production);
    let acquisition = &config.creator_authority_acquisition;
    assert!(acquisition.enabled);
    assert_eq!(
        acquisition.method,
        CreatorAuthorityAcquisitionMethod::GrantConnect
    );
    let grant = acquisition.grant_connect.as_ref().unwrap();
    assert_eq!(grant.client_id, "locks.pubky.app");
    assert_eq!(grant.allowed_return_origins, ["https://pubky.app"]);
}

#[test]
fn method_key_is_optional_and_defaults_to_grant_connect() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development")
        .replace("method = \"grant-connect\"\n", "");
    assert!(!config.contains("method ="));
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert_eq!(
        config.creator_authority_acquisition.method,
        CreatorAuthorityAcquisitionMethod::GrantConnect
    );
}

#[test]
fn disabled_acquisition_loads_without_grant_table() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "production")
        .replace(
            "[creator_authority_acquisition]\nenabled = true",
            "[creator_authority_acquisition]\nenabled = false",
        );
    assert!(config.contains("enabled = false"));
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();

    assert!(!config.creator_authority_acquisition.enabled);
    assert_eq!(config.creator_authority_acquisition.grant_connect, None);
}

#[test]
fn parses_grant_connect_configuration() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "production")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["https://pubky.app"]
"#;
    std::fs::write(&config_path, config).unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();
    let grant = config.creator_authority_acquisition.grant_connect.unwrap();

    assert_eq!(
        config.creator_authority_acquisition.method,
        CreatorAuthorityAcquisitionMethod::GrantConnect
    );
    assert_eq!(grant.client_id, "locks.example");
    assert_eq!(grant.allowed_return_origins, ["https://pubky.app"]);
}

#[test]
fn grant_connect_requires_grant_configuration() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "development");
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::MissingGrantConnectConfig
    ));
}

#[test]
fn grant_connect_requires_nonempty_allowed_return_origins() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "development")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = []
"#;
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::EmptyGrantConnectAllowedReturnOrigins
    ));
}

#[test]
fn grant_connect_rejects_malformed_client_ids() {
    for client_id in [
        "https://locks.example",
        "locks.example/path",
        "locks.example:8443",
        "user@locks.example",
        "locks example",
    ] {
        let temp_dir = tempdir().unwrap();
        let secret_path = temp_dir.path().join("secret.sess");
        let public_key = test_identity(&secret_path);
        let config_path = temp_dir.path().join("config.toml");
        let config = minimal_config_without_grant_table(&secret_path, &public_key, "development")
            + &format!(
                r#"
[creator_authority_acquisition.grant_connect]
client_id = "{client_id}"
allowed_return_origins = ["https://pubky.app"]
"#,
            );
        std::fs::write(&config_path, config).unwrap();

        assert!(matches!(
            load_existing_config_from_path(&config_path).unwrap_err(),
            ConfigError::InvalidGrantConnectClientId(value) if value == client_id
        ));
    }
}

#[test]
fn grant_connect_rejects_wildcard_return_origin_in_production() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "production")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["*"]
"#;
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::WildcardReturnOriginInProduction
    ));
}

#[test]
fn grant_connect_allows_wildcard_return_origin_in_development_and_staging() {
    for environment in ["development", "staging"] {
        let temp_dir = tempdir().unwrap();
        let secret_path = temp_dir.path().join("secret.sess");
        let public_key = test_identity(&secret_path);
        let config_path = temp_dir.path().join("config.toml");
        let config = minimal_config_without_grant_table(&secret_path, &public_key, environment)
            + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["*"]
"#;
        std::fs::write(&config_path, config).unwrap();

        let config = load_existing_config_from_path(&config_path).unwrap();

        assert_eq!(
            config
                .creator_authority_acquisition
                .grant_connect
                .unwrap()
                .allowed_return_origins,
            vec!["*".to_owned()],
            "environment={environment}"
        );
    }
}

#[test]
fn grant_connect_rejects_wildcard_mixed_with_concrete_origin() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "staging")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["*", "https://pubky.app"]
"#;
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(message)
            if message == "* cannot be mixed with concrete origins"
    ));
}

#[test]
fn grant_connect_rejects_non_https_and_duplicate_origins_in_every_environment() {
    for origins in [
        r#"["http://localhost:4173"]"#,
        r#"["https://pubky.app:443"]"#,
        r#"["https://pubky.app", "https://pubky.app"]"#,
        r#"["https://pubky.app", "https://pubky.app:443"]"#,
    ] {
        let temp_dir = tempdir().unwrap();
        let secret_path = temp_dir.path().join("secret.sess");
        let public_key = test_identity(&secret_path);
        let config_path = temp_dir.path().join("config.toml");
        let config = minimal_config_without_grant_table(&secret_path, &public_key, "development")
            + &format!(
                r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = {origins}
"#,
            );
        std::fs::write(&config_path, config).unwrap();

        assert!(matches!(
            load_existing_config_from_path(&config_path).unwrap_err(),
            ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(_)
        ));
    }
}

#[test]
fn grant_connect_rejects_unknown_fields() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config_without_grant_table(&secret_path, &public_key, "development")
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["https://pubky.app"]
unexpected = true
"#;
    std::fs::write(&config_path, config).unwrap();

    assert!(matches!(
        load_existing_config_from_path(&config_path).unwrap_err(),
        ConfigError::ParseConfig { .. }
    ));
}

#[test]
fn accepts_closed_deletion_defaults_and_runtime_master_key_contract() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    std::fs::write(
        &config_path,
        minimal_config(&secret_path, &public_key, "development"),
    )
    .unwrap();

    let config = load_existing_config_from_path(&config_path).unwrap();
    assert_eq!(
        config.secrets.runtime_master_key_env,
        "PUBKY_LOCK_RUNTIME_MASTER_KEY"
    );
    assert_eq!(config.deletion.retry_max_attempts, 10);
    assert_eq!(config.deletion.retry_initial_backoff_seconds, 1);
    assert_eq!(config.deletion.retry_max_backoff_seconds, 300);
    assert_eq!(
        config.deletion.final_credential_issuance_window_seconds,
        900
    );
    assert_eq!(config.deletion.final_read_window_seconds, 900);
    assert!(config.deletion_worker.enabled);
    assert_eq!(config.deletion_worker.poll_interval_ms, 250);
    assert_eq!(config.deletion_worker.claim_timeout_seconds, 60);
    assert_eq!(config.deletion_worker.shutdown_timeout_seconds, 30);
    assert_eq!(config.deletion_worker.worker_id, "deletion-worker");
}

#[test]
fn rejects_non_positive_or_blank_deletion_worker_settings() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let base = minimal_config(&secret_path, &public_key, "development").replace(
        "[runtime]",
        "[deletion_worker]\nenabled = true\npoll_interval_ms = 250\nclaim_timeout_seconds = 60\nshutdown_timeout_seconds = 30\nworker_id = \"deletion-worker\"\n\n[runtime]",
    );

    for (name, from, to) in [
        ("poll", "poll_interval_ms = 250", "poll_interval_ms = 0"),
        (
            "claim",
            "claim_timeout_seconds = 60",
            "claim_timeout_seconds = 0",
        ),
        (
            "shutdown",
            "shutdown_timeout_seconds = 30",
            "shutdown_timeout_seconds = 0",
        ),
        (
            "worker-id",
            "worker_id = \"deletion-worker\"",
            "worker_id = \"  \"",
        ),
    ] {
        let config_path = temp_dir.path().join(format!("{name}.toml"));
        std::fs::write(&config_path, base.replace(from, to)).unwrap();
        let error = load_existing_config_from_path(&config_path).unwrap_err();
        assert!(
            matches!(error, ConfigError::InvalidDeletionWorkerConfig),
            "unexpected error for {name}: {error}"
        );
    }
}

#[test]
fn rejects_retired_creator_authority_key_env() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let config_path = temp_dir.path().join("config.toml");
    let config = minimal_config(&secret_path, &public_key, "development").replace(
        "runtime_master_key_env = \"PUBKY_LOCK_RUNTIME_MASTER_KEY\"",
        "creator_authority_key_env = \"PUBKY_LOCK_CREATOR_AUTH_ENCRYPTION_KEY\"",
    );
    std::fs::write(&config_path, config).unwrap();

    let error = load_existing_config_from_path(&config_path).unwrap_err();
    assert!(matches!(error, ConfigError::ParseConfig { .. }));
    assert!(error.to_string().contains("creator_authority_key_env"));
}

#[test]
fn rejects_zero_or_inverted_deletion_retry_contract() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);

    for (name, from, to, expected) in [
        (
            "zero-attempts",
            "retry_max_attempts = 10",
            "retry_max_attempts = 0",
            ConfigError::InvalidDeletionRetry,
        ),
        (
            "zero-initial",
            "retry_initial_backoff_seconds = 1",
            "retry_initial_backoff_seconds = 0",
            ConfigError::InvalidDeletionRetry,
        ),
        (
            "inverted",
            "retry_initial_backoff_seconds = 1",
            "retry_initial_backoff_seconds = 301",
            ConfigError::InvalidDeletionRetryBackoffOrder,
        ),
    ] {
        let config_path = temp_dir.path().join(format!("{name}.toml"));
        let config = minimal_config(&secret_path, &public_key, "development").replace(from, to);
        std::fs::write(&config_path, config).unwrap();

        let error = load_existing_config_from_path(&config_path).unwrap_err();
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&expected)
        );
    }
}

#[test]
fn accepts_maximum_deletion_windows_and_rejects_out_of_range_values() {
    let temp_dir = tempdir().unwrap();
    let secret_path = temp_dir.path().join("secret.sess");
    let public_key = test_identity(&secret_path);
    let base = minimal_config(&secret_path, &public_key, "development");

    let max_path = temp_dir.path().join("max.toml");
    let max = base
        .replace(
            "final_credential_issuance_window_seconds = 900",
            "final_credential_issuance_window_seconds = 3600",
        )
        .replace(
            "final_read_window_seconds = 900",
            "final_read_window_seconds = 3600",
        );
    std::fs::write(&max_path, max).unwrap();
    assert!(load_existing_config_from_path(&max_path).is_ok());

    for (name, from, to) in [
        (
            "zero-issuance",
            "final_credential_issuance_window_seconds = 900",
            "final_credential_issuance_window_seconds = 0",
        ),
        (
            "long-issuance",
            "final_credential_issuance_window_seconds = 900",
            "final_credential_issuance_window_seconds = 3601",
        ),
        (
            "zero-read",
            "final_read_window_seconds = 900",
            "final_read_window_seconds = 0",
        ),
        (
            "long-read",
            "final_read_window_seconds = 900",
            "final_read_window_seconds = 3601",
        ),
    ] {
        let config_path = temp_dir.path().join(format!("{name}.toml"));
        std::fs::write(&config_path, base.replace(from, to)).unwrap();
        assert!(matches!(
            load_existing_config_from_path(&config_path).unwrap_err(),
            ConfigError::InvalidDeletionCredentialWindow
        ));
    }
}

fn test_identity(secret_path: &std::path::Path) -> LockServerPubky {
    let keypair = pubky_common::crypto::Keypair::from_secret(&[9; 32]);
    let public_key = LockServerPubky::from_str(&keypair.public_key().to_string()).unwrap();
    std::fs::write(
        secret_path,
        format!(
            "keypair-seed:{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(keypair.secret())
        ),
    )
    .unwrap();
    public_key
}

/// Minimal valid config with a production-safe grant-connect table.
fn minimal_config(
    secret_path: &std::path::Path,
    public_key: &LockServerPubky,
    environment: &str,
) -> String {
    minimal_config_without_grant_table(secret_path, public_key, environment)
        + r#"
[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["https://pubky.app"]
"#
}

/// Minimal config whose `[creator_authority_acquisition]` is enabled but has no grant table yet.
fn minimal_config_without_grant_table(
    secret_path: &std::path::Path,
    public_key: &LockServerPubky,
    environment: &str,
) -> String {
    format!(
        r#"
bind_addr = "127.0.0.1:3000"

[credentials]
lock_server_secret_key = "{}"
lock_server_public_key = "{}"
max_ttl_seconds = 900

[database]
url = "postgres://locks:locks@localhost/locks_test"
max_connections = 10
run_migrations_on_startup = true

[worker]
enabled = true
poll_interval_ms = 250
claim_timeout_seconds = 60
worker_id = "test-worker"

[runtime]
environment = "{}"

[creator_authority_acquisition]
enabled = true
method = "grant-connect"
frontend_session_ttl_seconds = 86400
frontend_session_code_ttl_seconds = 120

[secrets]
runtime_master_key_env = "PUBKY_LOCK_RUNTIME_MASTER_KEY"

[deletion]
retry_max_attempts = 10
retry_initial_backoff_seconds = 1
retry_max_backoff_seconds = 300
final_credential_issuance_window_seconds = 900
final_read_window_seconds = 900

[logging]
level = "info"

[pubky]
network = "testnet"

[pkdns]
public_ip = "127.0.0.1"
public_pubky_tls_port = 6287
public_icann_http_port = 80
icann_domain = "localhost"
key_republisher_interval_seconds = 3600

[rate_limits.verification_submission]
enabled = true
max_requests = 60
window_seconds = 60

[content_locks]
max_resource_bytes = 10000000
max_resources = 10
max_total_resource_bytes = 100000000
"#,
        secret_path.display(),
        public_key,
        environment
    )
}
