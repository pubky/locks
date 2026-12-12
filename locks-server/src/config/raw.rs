use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::str::FromStr;

use locks_core::ids::{CreatorPubky, LockServerPubky};
use serde::Deserialize;
use tracing_subscriber::EnvFilter;
use url::Url;

use super::defaults::{
    DEFAULT_DELETION_RETRY_INITIAL_BACKOFF_SECONDS, DEFAULT_DELETION_RETRY_MAX_ATTEMPTS,
    DEFAULT_DELETION_RETRY_MAX_BACKOFF_SECONDS, DEFAULT_DELETION_WORKER_CLAIM_TIMEOUT_SECONDS,
    DEFAULT_DELETION_WORKER_ID, DEFAULT_DELETION_WORKER_POLL_INTERVAL_MS,
    DEFAULT_DELETION_WORKER_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_FINAL_CREDENTIAL_ISSUANCE_WINDOW_SECONDS, DEFAULT_FINAL_READ_WINDOW_SECONDS,
    DEFAULT_RUNTIME_MASTER_KEY_ENV, PUBLIC_KEY_PLACEHOLDER,
};
use super::schema::{
    ConfigError, ContentLocksConfig, CreatorAuthorityAcquisitionConfig,
    CreatorAuthorityAcquisitionMethod, DatabaseConfig, DeletionConfig, DeletionWorkerConfig,
    GrantConnectAcquisitionConfig, LockServerCredentialsConfig, LockServerRuntimeConfig,
    LoggingConfig, MAX_DELETION_CREDENTIAL_WINDOW_SECONDS, MAX_TRUSTED_PROXY_HOPS, NexusConfig,
    PAYKIT_REQUEST_TIMEOUT_SECONDS, PaykitConfig, PaykitConnectionStateLookupRateLimitConfig,
    PkdnsConfig, PubkyConfig, PubkyNetwork, PubkyResolution, RateLimitsConfig, ReaderAuthConfig,
    RuntimeConfig, RuntimeEnvironment, SecretsConfig, VerificationSubmissionRateLimitConfig,
    WorkerConfig,
};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawConfig {
    bind_addr: SocketAddr,
    credentials: RawCredentialsConfig,
    database: RawDatabaseConfig,
    worker: RawWorkerConfig,
    runtime: RawRuntimeConfig,
    #[serde(default)]
    creator_authority_acquisition: RawCreatorAuthorityAcquisitionConfig,
    #[serde(default)]
    reader_auth: RawReaderAuthConfig,
    #[serde(default)]
    secrets: RawSecretsConfig,
    #[serde(default)]
    logging: RawLoggingConfig,
    #[serde(default)]
    pubky: RawPubkyConfig,
    #[serde(default)]
    pkdns: RawPkdnsConfig,
    #[serde(default)]
    rate_limits: RawRateLimitsConfig,
    #[serde(default)]
    content_locks: RawContentLocksConfig,
    #[serde(default)]
    deletion: RawDeletionConfig,
    #[serde(default)]
    deletion_worker: RawDeletionWorkerConfig,
    #[serde(default)]
    paykit: Option<RawPaykitConfig>,
    #[serde(default)]
    nexus: Option<RawNexusConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawReaderAuthConfig {
    #[serde(default)]
    allowed_origins: Vec<String>,
    client_id: Option<String>,
    required_capability: Option<String>,
}

impl RawReaderAuthConfig {
    fn into_reader_auth_config(self) -> Result<ReaderAuthConfig, ConfigError> {
        let mut allowed_origins = Vec::with_capacity(self.allowed_origins.len());
        for origin in self.allowed_origins {
            let canonical = super::validation::canonical_grant_origin(&origin)
                .ok_or_else(|| ConfigError::InvalidReaderAuthOrigin(origin.clone()))?;
            if canonical != origin {
                return Err(ConfigError::InvalidReaderAuthOrigin(origin));
            }
            if !allowed_origins.contains(&canonical) {
                allowed_origins.push(canonical);
            }
        }
        let (client_id, required_capability) = match (
            allowed_origins.is_empty(),
            self.client_id,
            self.required_capability,
        ) {
            (true, None, None) => (None, None),
            (false, Some(client_id), Some(required_capability)) => {
                let client_id = validate_grant_connect_client_id(client_id)
                    .map_err(|_| ConfigError::InvalidReaderAuthClientId)?;
                pubky::ClientId::new(&client_id)
                    .map_err(|_| ConfigError::InvalidReaderAuthClientId)?;
                let parsed = pubky::Capability::from_str(&required_capability)
                    .map_err(|_| ConfigError::InvalidReaderAuthCapability)?;
                if parsed.to_string() != required_capability {
                    return Err(ConfigError::InvalidReaderAuthCapability);
                }
                (Some(client_id), Some(parsed))
            }
            (false, None, _) | (true, Some(_), _) => {
                return Err(ConfigError::InvalidReaderAuthClientId);
            }
            _ => return Err(ConfigError::InvalidReaderAuthCapability),
        };
        Ok(ReaderAuthConfig {
            allowed_origins,
            client_id,
            required_capability,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawNexusConfig {
    server_url: String,
    #[serde(default)]
    allow_insecure_loopback: bool,
}

impl RawNexusConfig {
    fn into_nexus_config(
        self,
        environment: RuntimeEnvironment,
    ) -> Result<NexusConfig, ConfigError> {
        let parsed =
            Url::parse(&self.server_url).map_err(|_| ConfigError::InvalidNexusServerUrl)?;
        let exact = parsed.host_str().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none()
            && parsed.query().is_none()
            && parsed.fragment().is_none()
            && (parsed.path().is_empty() || parsed.path() == "/");
        let secure = parsed.scheme() == "https";
        let loopback = environment.is_development()
            && self.allow_insecure_loopback
            && parsed.scheme() == "http"
            && matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "::1"));
        if !exact || (!secure && !loopback) {
            return Err(ConfigError::InvalidNexusServerUrl);
        }
        Ok(NexusConfig {
            server_url: self.server_url,
            allow_insecure_loopback: self.allow_insecure_loopback,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPaykitConfig {
    server_url: String,
    minimum_confirmations: u32,
    #[serde(default)]
    creator_server_urls: BTreeMap<String, String>,
}

impl RawPaykitConfig {
    fn into_paykit_config(self) -> Result<PaykitConfig, ConfigError> {
        if !is_exact_paykit_origin(&self.server_url) {
            return Err(ConfigError::InvalidPaykitServerUrl);
        }
        let mut creator_server_urls = HashMap::with_capacity(self.creator_server_urls.len());
        for (creator, server_url) in self.creator_server_urls {
            let parsed = CreatorPubky::from_str(&creator)
                .map_err(|_| ConfigError::InvalidPaykitCreatorServerUrl)?;
            if parsed.to_string() != creator || !is_exact_paykit_origin(&server_url) {
                return Err(ConfigError::InvalidPaykitCreatorServerUrl);
            }
            creator_server_urls.insert(parsed, server_url);
        }
        Ok(PaykitConfig {
            server_url: self.server_url,
            minimum_confirmations: self.minimum_confirmations,
            creator_server_urls,
        })
    }
}

fn is_exact_paykit_origin(server_url: &str) -> bool {
    let Ok(parsed) = Url::parse(server_url) else {
        return false;
    };
    matches!(parsed.scheme(), "http" | "https")
        && parsed.host_str().is_some()
        && !parsed.cannot_be_a_base()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.query().is_none()
        && parsed.fragment().is_none()
        && parsed.origin().ascii_serialization() == server_url
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPubkyConfig {
    #[serde(default = "default_pubky_network")]
    network: PubkyNetwork,
    #[serde(default)]
    resolution: PubkyResolution,
    #[serde(default)]
    pkarr_relays: Option<Vec<String>>,
    #[serde(default)]
    auth_relay: Option<String>,
}

impl Default for RawPubkyConfig {
    fn default() -> Self {
        Self {
            network: default_pubky_network(),
            resolution: PubkyResolution::default(),
            pkarr_relays: None,
            auth_relay: None,
        }
    }
}

impl RawPubkyConfig {
    fn into_pubky_config(
        self,
        environment: RuntimeEnvironment,
    ) -> Result<PubkyConfig, ConfigError> {
        let pkarr_relays = match self.pkarr_relays {
            Some(relays) if relays.is_empty() => return Err(ConfigError::EmptyPubkyPkarrRelays),
            Some(relays) => Some(
                relays
                    .into_iter()
                    .map(normalize_pubky_pkarr_relay_url)
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            None => None,
        };

        let auth_relay = self
            .auth_relay
            .as_deref()
            .map(|relay| parse_pubky_auth_relay_url(relay, environment))
            .transpose()?;

        Ok(PubkyConfig {
            network: self.network,
            resolution: self.resolution,
            pkarr_relays,
            auth_relay,
        })
    }
}

fn default_pubky_network() -> PubkyNetwork {
    PubkyNetwork::Testnet
}

#[cfg(test)]
mod reader_auth_tests {
    use super::*;

    #[test]
    fn enabled_reader_auth_requires_valid_client_id_and_capability() {
        let missing = RawReaderAuthConfig {
            allowed_origins: vec!["https://pubky.app".to_owned()],
            client_id: None,
            required_capability: Some("/pub/pubky.app/:rw".to_owned()),
        }
        .into_reader_auth_config();
        assert!(matches!(
            missing,
            Err(ConfigError::InvalidReaderAuthClientId)
        ));

        let malformed = RawReaderAuthConfig {
            allowed_origins: vec!["https://pubky.app".to_owned()],
            client_id: Some("not a client id".to_owned()),
            required_capability: Some("/pub/pubky.app/:rw".to_owned()),
        }
        .into_reader_auth_config();
        assert!(matches!(
            malformed,
            Err(ConfigError::InvalidReaderAuthClientId)
        ));

        for required_capability in [
            None,
            Some("not-a-capability".to_owned()),
            Some("/pub/pubky.app/:wr".to_owned()),
        ] {
            let invalid = RawReaderAuthConfig {
                allowed_origins: vec!["https://pubky.app".to_owned()],
                client_id: Some("pubky.app".to_owned()),
                required_capability,
            }
            .into_reader_auth_config();
            assert!(matches!(
                invalid,
                Err(ConfigError::InvalidReaderAuthCapability)
            ));
        }

        let valid = RawReaderAuthConfig {
            allowed_origins: vec!["https://pubky.app".to_owned()],
            client_id: Some("pubky.app".to_owned()),
            required_capability: Some("/pub/pubky.app/:rw".to_owned()),
        }
        .into_reader_auth_config()
        .unwrap();
        assert_eq!(valid.client_id.as_deref(), Some("pubky.app"));
        assert_eq!(
            valid.required_capability.unwrap().to_string(),
            "/pub/pubky.app/:rw"
        );

        let disabled = RawReaderAuthConfig::default()
            .into_reader_auth_config()
            .unwrap();
        assert!(disabled.allowed_origins.is_empty());
        assert!(disabled.client_id.is_none());
        assert!(disabled.required_capability.is_none());

        for disabled_with_policy in [
            RawReaderAuthConfig {
                allowed_origins: Vec::new(),
                client_id: Some("pubky.app".to_owned()),
                required_capability: None,
            },
            RawReaderAuthConfig {
                allowed_origins: Vec::new(),
                client_id: None,
                required_capability: Some("/pub/pubky.app/:rw".to_owned()),
            },
        ] {
            assert!(disabled_with_policy.into_reader_auth_config().is_err());
        }
    }
}

#[cfg(test)]
mod pubky_tests {
    use super::*;

    #[test]
    fn parses_relay_only_resolution() {
        let raw: RawPubkyConfig = toml::from_str(
            r#"
network = "mainnet"
resolution = "relay-only"
"#,
        )
        .unwrap();

        assert_eq!(
            raw.into_pubky_config(RuntimeEnvironment::Development)
                .unwrap(),
            PubkyConfig {
                network: PubkyNetwork::Mainnet,
                resolution: PubkyResolution::RelayOnly,
                pkarr_relays: None,
                auth_relay: None,
            }
        );
    }

    #[test]
    fn parses_and_normalizes_configured_pubky_pkarr_relays() {
        let raw: RawPubkyConfig = toml::from_str(
            r#"
network = "mainnet"
resolution = "relay-only"
pkarr_relays = ["https://relay.example", "http://127.0.0.1:15411"]
"#,
        )
        .unwrap();

        assert_eq!(
            raw.into_pubky_config(RuntimeEnvironment::Development)
                .unwrap()
                .pkarr_relays,
            Some(vec![
                "https://relay.example/".to_owned(),
                "http://127.0.0.1:15411/".to_owned(),
            ])
        );
    }

    #[test]
    fn rejects_empty_configured_pubky_pkarr_relay_array() {
        let raw: RawPubkyConfig = toml::from_str(
            r#"
network = "mainnet"
resolution = "relay-only"
pkarr_relays = []
"#,
        )
        .unwrap();

        assert!(matches!(
            raw.into_pubky_config(RuntimeEnvironment::Development),
            Err(ConfigError::EmptyPubkyPkarrRelays)
        ));
    }

    #[test]
    fn rejects_invalid_configured_pubky_pkarr_relay_url() {
        let raw: RawPubkyConfig = toml::from_str(
            r#"
pkarr_relays = ["not-a-url"]
"#,
        )
        .unwrap();

        assert!(matches!(
            raw.into_pubky_config(RuntimeEnvironment::Development),
            Err(ConfigError::InvalidPubkyPkarrRelayUrl)
        ));
    }

    #[test]
    fn rejects_secret_bearing_pubky_pkarr_relay_urls_without_echoing_values() {
        for relay in [
            "https://sentinel-user:sentinel-password@relay.example",
            "https://relay.example?token=sentinel-query",
            "https://relay.example#sentinel-fragment",
        ] {
            let raw: RawPubkyConfig =
                toml::from_str(&format!("pkarr_relays = [{relay:?}]")).unwrap();

            let error = raw
                .into_pubky_config(RuntimeEnvironment::Development)
                .unwrap_err();
            assert!(matches!(error, ConfigError::InvalidPubkyPkarrRelayUrl));
            let display = error.to_string();
            assert!(!display.contains("sentinel"));
        }
    }

    #[test]
    fn parses_configured_pubky_auth_relay() {
        for relay in [
            "https://relay.example/inbox",
            "https://relay.example:8443/link/inbox/",
            "http://localhost:15412/inbox/",
            "http://127.0.0.1:15412/inbox/",
            "http://[::1]:15412/inbox/",
        ] {
            let raw: RawPubkyConfig = toml::from_str(&format!("auth_relay = {relay:?}")).unwrap();

            assert_eq!(
                raw.into_pubky_config(RuntimeEnvironment::Development)
                    .unwrap()
                    .auth_relay
                    .unwrap()
                    .as_str(),
                relay
            );
        }
    }

    #[test]
    fn omitted_pubky_auth_relay_keeps_the_network_default() {
        let raw: RawPubkyConfig = toml::from_str("network = \"mainnet\"").unwrap();

        assert_eq!(
            raw.into_pubky_config(RuntimeEnvironment::Development)
                .unwrap()
                .auth_relay,
            None
        );
    }

    #[test]
    fn rejects_loopback_http_pubky_auth_relay_outside_development() {
        for environment in [RuntimeEnvironment::Staging, RuntimeEnvironment::Production] {
            for relay in [
                "http://localhost:15412/inbox/",
                "http://127.0.0.1:15412/inbox/",
                "http://[::1]:15412/inbox/",
            ] {
                let raw: RawPubkyConfig =
                    toml::from_str(&format!("auth_relay = {relay:?}")).unwrap();

                assert!(
                    matches!(
                        raw.into_pubky_config(environment),
                        Err(ConfigError::InvalidPubkyAuthRelayUrl)
                    ),
                    "{environment:?} {relay}"
                );
            }

            let raw: RawPubkyConfig =
                toml::from_str("auth_relay = \"https://relay.example/inbox\"").unwrap();
            assert!(
                raw.into_pubky_config(environment).is_ok(),
                "{environment:?}"
            );
        }
    }

    #[test]
    fn rejects_insecure_or_secret_bearing_pubky_auth_relays_without_echoing_values() {
        for relay in [
            "",
            "relay.example/inbox",
            "http://relay.example/inbox",
            "wss://relay.example/inbox",
            "https://sentinel-user:sentinel-password@relay.example/inbox",
            "https://relay.example/inbox?token=sentinel-query",
            "https://relay.example/inbox#sentinel-fragment",
        ] {
            let raw: RawPubkyConfig = toml::from_str(&format!("auth_relay = {relay:?}")).unwrap();

            let error = raw
                .into_pubky_config(RuntimeEnvironment::Development)
                .unwrap_err();
            assert!(
                matches!(error, ConfigError::InvalidPubkyAuthRelayUrl),
                "{relay}"
            );
            assert!(!error.to_string().contains("sentinel"));
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPkdnsConfig {
    #[serde(default = "default_pkdns_public_ip")]
    public_ip: IpAddr,
    #[serde(default)]
    public_pubky_tls_port: Option<u16>,
    #[serde(default)]
    public_icann_http_port: Option<u16>,
    #[serde(default)]
    icann_domain: Option<String>,
    #[serde(default = "default_key_republisher_interval_seconds")]
    key_republisher_interval_seconds: u64,
}

impl Default for RawPkdnsConfig {
    fn default() -> Self {
        Self {
            public_ip: default_pkdns_public_ip(),
            public_pubky_tls_port: Some(6287),
            public_icann_http_port: Some(80),
            icann_domain: Some("localhost".to_owned()),
            key_republisher_interval_seconds: default_key_republisher_interval_seconds(),
        }
    }
}

impl RawPkdnsConfig {
    fn into_pkdns_config(self) -> Result<PkdnsConfig, ConfigError> {
        if self.key_republisher_interval_seconds == 0 {
            return Err(ConfigError::InvalidPkarrRepublisherInterval);
        }
        Ok(PkdnsConfig {
            public_ip: self.public_ip,
            public_pubky_tls_port: self.public_pubky_tls_port,
            public_icann_http_port: self.public_icann_http_port,
            icann_domain: self.icann_domain,
            key_republisher_interval_seconds: self.key_republisher_interval_seconds,
        })
    }
}

fn normalize_pubky_pkarr_relay_url(value: String) -> Result<String, ConfigError> {
    let parsed = Url::parse(&value).map_err(|_| ConfigError::InvalidPubkyPkarrRelayUrl)?;
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ConfigError::InvalidPubkyPkarrRelayUrl);
    }
    pkarr::Client::builder()
        .relays(std::slice::from_ref(&value))
        .map_err(|_| ConfigError::InvalidPubkyPkarrRelayUrl)?;
    Ok(parsed.to_string())
}

fn parse_pubky_auth_relay_url(
    value: &str,
    environment: RuntimeEnvironment,
) -> Result<Url, ConfigError> {
    let parsed = Url::parse(value).map_err(|_| ConfigError::InvalidPubkyAuthRelayUrl)?;
    let local = environment.is_development()
        && matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if (parsed.scheme() != "https" && !(local && parsed.scheme() == "http"))
        || parsed.cannot_be_a_base()
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(ConfigError::InvalidPubkyAuthRelayUrl);
    }
    Ok(parsed)
}

fn default_pkdns_public_ip() -> IpAddr {
    "127.0.0.1".parse().expect("static loopback IP is valid")
}

fn default_key_republisher_interval_seconds() -> u64 {
    3600
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCreatorAuthorityAcquisitionConfig {
    #[serde(default = "default_creator_authority_acquisition_enabled")]
    enabled: bool,
    #[serde(default = "default_creator_authority_acquisition_method")]
    method: CreatorAuthorityAcquisitionMethod,
    #[serde(default = "default_frontend_session_ttl_seconds")]
    frontend_session_ttl_seconds: u64,
    #[serde(default = "default_frontend_session_code_ttl_seconds")]
    frontend_session_code_ttl_seconds: u64,
    #[serde(default)]
    grant_connect: Option<RawGrantConnectAcquisitionConfig>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawGrantConnectAcquisitionConfig {
    client_id: String,
    #[serde(default)]
    allowed_return_origins: Vec<String>,
}

impl Default for RawCreatorAuthorityAcquisitionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            method: default_creator_authority_acquisition_method(),
            frontend_session_ttl_seconds: default_frontend_session_ttl_seconds(),
            frontend_session_code_ttl_seconds: default_frontend_session_code_ttl_seconds(),
            grant_connect: None,
        }
    }
}

fn default_creator_authority_acquisition_method() -> CreatorAuthorityAcquisitionMethod {
    CreatorAuthorityAcquisitionMethod::GrantConnect
}

fn default_creator_authority_acquisition_enabled() -> bool {
    true
}

fn default_frontend_session_ttl_seconds() -> u64 {
    86_400
}

fn default_frontend_session_code_ttl_seconds() -> u64 {
    120
}

fn validate_grant_connect_client_id(value: String) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidGrantConnectClientId(value.clone());
    if value.is_empty() || value.len() > 253 || value.chars().any(|ch| !ch.is_ascii_graphic()) {
        return Err(invalid());
    }
    let url = Url::parse(&format!("https://{value}/")).map_err(|_| invalid())?;
    let host = url.host_str().ok_or_else(invalid)?;
    if host != value
        || url.port().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(invalid());
    }
    Ok(value)
}

fn validate_allowed_return_origins(values: Vec<String>) -> Result<Vec<String>, ConfigError> {
    if values.iter().any(|value| value == "*") {
        if values.len() == 1 {
            return Ok(vec!["*".to_owned()]);
        }
        return Err(ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(
            "* cannot be mixed with concrete origins".to_owned(),
        ));
    }

    values
        .into_iter()
        .map(validate_allowed_return_origin)
        .collect::<Result<Vec<_>, _>>()
}

fn validate_grant_return_origins(values: Vec<String>) -> Result<Vec<String>, ConfigError> {
    if values.iter().any(|value| value == "*") {
        return validate_allowed_return_origins(values);
    }

    let mut seen = std::collections::HashSet::with_capacity(values.len());
    values
        .into_iter()
        .map(|value| {
            let Some(origin) = super::canonical_grant_origin(&value) else {
                return Err(ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(
                    value,
                ));
            };
            if !seen.insert(origin.clone()) {
                return Err(ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(
                    origin,
                ));
            }
            Ok(origin)
        })
        .collect()
}

fn validate_allowed_return_origin(value: String) -> Result<String, ConfigError> {
    let invalid = || ConfigError::InvalidCreatorAuthorityAllowedReturnOrigin(value.clone());
    if value.contains('#') {
        return Err(invalid());
    }
    let uri: axum::http::Uri = value.parse().map_err(|_| invalid())?;
    let scheme = uri.scheme_str().ok_or_else(invalid)?;
    if scheme != "http" && scheme != "https" {
        return Err(invalid());
    }
    let authority = uri.authority().ok_or_else(invalid)?;
    if uri.query().is_some() {
        return Err(invalid());
    }
    let path = uri.path();
    if path != "/" && !path.is_empty() {
        return Err(invalid());
    }
    Ok(format!("{scheme}://{authority}"))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSecretsConfig {
    #[serde(default = "default_runtime_master_key_env")]
    runtime_master_key_env: String,
}

impl Default for RawSecretsConfig {
    fn default() -> Self {
        Self {
            runtime_master_key_env: default_runtime_master_key_env(),
        }
    }
}

fn default_runtime_master_key_env() -> String {
    DEFAULT_RUNTIME_MASTER_KEY_ENV.to_owned()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDeletionConfig {
    #[serde(default = "default_deletion_retry_max_attempts")]
    retry_max_attempts: u32,
    #[serde(default = "default_deletion_retry_initial_backoff_seconds")]
    retry_initial_backoff_seconds: u64,
    #[serde(default = "default_deletion_retry_max_backoff_seconds")]
    retry_max_backoff_seconds: u64,
    #[serde(default = "default_final_credential_issuance_window_seconds")]
    final_credential_issuance_window_seconds: u64,
    #[serde(default = "default_final_read_window_seconds")]
    final_read_window_seconds: u64,
}

impl Default for RawDeletionConfig {
    fn default() -> Self {
        Self {
            retry_max_attempts: default_deletion_retry_max_attempts(),
            retry_initial_backoff_seconds: default_deletion_retry_initial_backoff_seconds(),
            retry_max_backoff_seconds: default_deletion_retry_max_backoff_seconds(),
            final_credential_issuance_window_seconds:
                default_final_credential_issuance_window_seconds(),
            final_read_window_seconds: default_final_read_window_seconds(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDeletionWorkerConfig {
    #[serde(default = "default_deletion_worker_enabled")]
    enabled: bool,
    #[serde(default = "default_deletion_worker_poll_interval_ms")]
    poll_interval_ms: u64,
    #[serde(default = "default_deletion_worker_claim_timeout_seconds")]
    claim_timeout_seconds: u64,
    #[serde(default = "default_deletion_worker_shutdown_timeout_seconds")]
    shutdown_timeout_seconds: u64,
    #[serde(default = "default_deletion_worker_id")]
    worker_id: String,
}

impl Default for RawDeletionWorkerConfig {
    fn default() -> Self {
        Self {
            enabled: default_deletion_worker_enabled(),
            poll_interval_ms: default_deletion_worker_poll_interval_ms(),
            claim_timeout_seconds: default_deletion_worker_claim_timeout_seconds(),
            shutdown_timeout_seconds: default_deletion_worker_shutdown_timeout_seconds(),
            worker_id: default_deletion_worker_id(),
        }
    }
}

impl RawDeletionWorkerConfig {
    fn into_deletion_worker_config(self) -> Result<DeletionWorkerConfig, ConfigError> {
        if self.poll_interval_ms == 0
            || self.claim_timeout_seconds == 0
            || self.shutdown_timeout_seconds == 0
            || self.worker_id.trim().is_empty()
        {
            return Err(ConfigError::InvalidDeletionWorkerConfig);
        }
        Ok(DeletionWorkerConfig {
            enabled: self.enabled,
            poll_interval_ms: self.poll_interval_ms,
            claim_timeout_seconds: self.claim_timeout_seconds,
            shutdown_timeout_seconds: self.shutdown_timeout_seconds,
            worker_id: self.worker_id,
        })
    }
}

fn default_deletion_worker_enabled() -> bool {
    true
}

fn default_deletion_worker_poll_interval_ms() -> u64 {
    DEFAULT_DELETION_WORKER_POLL_INTERVAL_MS
}

fn default_deletion_worker_claim_timeout_seconds() -> u64 {
    DEFAULT_DELETION_WORKER_CLAIM_TIMEOUT_SECONDS
}

fn default_deletion_worker_shutdown_timeout_seconds() -> u64 {
    DEFAULT_DELETION_WORKER_SHUTDOWN_TIMEOUT_SECONDS
}

fn default_deletion_worker_id() -> String {
    DEFAULT_DELETION_WORKER_ID.to_owned()
}

fn default_deletion_retry_max_attempts() -> u32 {
    DEFAULT_DELETION_RETRY_MAX_ATTEMPTS
}
fn default_deletion_retry_initial_backoff_seconds() -> u64 {
    DEFAULT_DELETION_RETRY_INITIAL_BACKOFF_SECONDS
}
fn default_deletion_retry_max_backoff_seconds() -> u64 {
    DEFAULT_DELETION_RETRY_MAX_BACKOFF_SECONDS
}
fn default_final_credential_issuance_window_seconds() -> u64 {
    DEFAULT_FINAL_CREDENTIAL_ISSUANCE_WINDOW_SECONDS
}
fn default_final_read_window_seconds() -> u64 {
    DEFAULT_FINAL_READ_WINDOW_SECONDS
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLoggingConfig {
    #[serde(default = "default_logging_level")]
    level: String,
}

impl Default for RawLoggingConfig {
    fn default() -> Self {
        Self {
            level: default_logging_level(),
        }
    }
}

fn default_logging_level() -> String {
    "info".to_owned()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCredentialsConfig {
    lock_server_secret_key: String,
    lock_server_public_key: String,
    max_ttl_seconds: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDatabaseConfig {
    url: Option<String>,
    url_env: Option<String>,
    max_connections: u32,
    run_migrations_on_startup: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawWorkerConfig {
    enabled: bool,
    poll_interval_ms: u64,
    #[serde(default = "default_paykit_payment_retry_interval_seconds")]
    paykit_payment_retry_interval_seconds: u64,
    claim_timeout_seconds: u64,
    worker_id: String,
}

fn default_paykit_payment_retry_interval_seconds() -> u64 {
    3
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRuntimeConfig {
    environment: RuntimeEnvironment,
}

#[derive(Debug, Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RawRateLimitsConfig {
    #[serde(default)]
    trusted_proxy_hops: usize,
    verification_submission: RawVerificationSubmissionRateLimitConfig,
    #[serde(default)]
    paykit_connection_state_lookup: RawPaykitConnectionStateLookupRateLimitConfig,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPaykitConnectionStateLookupRateLimitConfig {
    #[serde(default = "default_paykit_lookup_max_requests")]
    max_requests: u32,
    #[serde(default = "default_paykit_lookup_window_seconds")]
    window_seconds: u64,
    #[serde(default = "default_paykit_lookup_max_in_flight")]
    max_in_flight: usize,
    #[serde(default = "default_paykit_lookup_max_entries")]
    max_entries: usize,
    #[serde(default = "default_paykit_lookup_global_requests_per_second")]
    global_requests_per_second: u64,
    #[serde(default = "default_paykit_lookup_global_burst")]
    global_burst: u64,
}

impl Default for RawPaykitConnectionStateLookupRateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests: default_paykit_lookup_max_requests(),
            window_seconds: default_paykit_lookup_window_seconds(),
            max_in_flight: default_paykit_lookup_max_in_flight(),
            max_entries: default_paykit_lookup_max_entries(),
            global_requests_per_second: default_paykit_lookup_global_requests_per_second(),
            global_burst: default_paykit_lookup_global_burst(),
        }
    }
}

fn default_paykit_lookup_max_requests() -> u32 {
    60
}

fn default_paykit_lookup_window_seconds() -> u64 {
    60
}

fn default_paykit_lookup_max_in_flight() -> usize {
    16
}

fn default_paykit_lookup_max_entries() -> usize {
    10_000
}

fn default_paykit_lookup_global_requests_per_second() -> u64 {
    50
}

fn default_paykit_lookup_global_burst() -> u64 {
    50
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawVerificationSubmissionRateLimitConfig {
    enabled: bool,
    max_requests: u32,
    window_seconds: u64,
}

impl Default for RawVerificationSubmissionRateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_requests: 60,
            window_seconds: 60,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawContentLocksConfig {
    #[serde(default = "default_max_resource_bytes")]
    max_resource_bytes: usize,
    #[serde(default = "default_max_resources")]
    max_resources: usize,
    #[serde(default = "default_max_total_resource_bytes")]
    max_total_resource_bytes: u64,
}

impl Default for RawContentLocksConfig {
    fn default() -> Self {
        Self {
            max_resource_bytes: default_max_resource_bytes(),
            max_resources: default_max_resources(),
            max_total_resource_bytes: default_max_total_resource_bytes(),
        }
    }
}

fn default_max_resource_bytes() -> usize {
    10_000_000
}

fn default_max_resources() -> usize {
    10
}

fn default_max_total_resource_bytes() -> u64 {
    100_000_000
}

impl RawContentLocksConfig {
    fn into_content_locks_config(self) -> Result<ContentLocksConfig, ConfigError> {
        if self.max_resource_bytes == 0 {
            return Err(ConfigError::InvalidMaxResourceBytes);
        }
        if self.max_resources == 0 {
            return Err(ConfigError::InvalidMaxResources);
        }
        if self.max_total_resource_bytes == 0 {
            return Err(ConfigError::InvalidMaxTotalResourceBytes);
        }
        if self.max_total_resource_bytes < self.max_resource_bytes as u64 {
            return Err(ConfigError::InvalidContentLocksTotalResourceBytes);
        }
        Ok(ContentLocksConfig {
            max_resource_bytes: self.max_resource_bytes,
            max_resources: self.max_resources,
            max_total_resource_bytes: self.max_total_resource_bytes,
        })
    }
}

impl RawDatabaseConfig {
    fn into_database_config(self) -> Result<DatabaseConfig, ConfigError> {
        let url = match (self.url, self.url_env) {
            (Some(_), Some(_)) => return Err(ConfigError::DatabaseUrlConflict),
            (Some(url), None) => url,
            (None, Some(env_name)) => std::env::var(&env_name)
                .map_err(|_| ConfigError::MissingDatabaseUrlEnv(env_name))?,
            (None, None) => return Err(ConfigError::MissingDatabaseUrl),
        };
        if self.max_connections == 0 {
            return Err(ConfigError::InvalidDatabaseMaxConnections);
        }
        Ok(DatabaseConfig {
            url,
            max_connections: self.max_connections,
            run_migrations_on_startup: self.run_migrations_on_startup,
        })
    }
}

impl RawRuntimeConfig {
    pub(super) fn into_runtime_config(self) -> RuntimeConfig {
        RuntimeConfig {
            environment: self.environment,
        }
    }
}

impl RawCreatorAuthorityAcquisitionConfig {
    fn into_creator_authority_acquisition_config(
        self,
        environment: RuntimeEnvironment,
    ) -> Result<CreatorAuthorityAcquisitionConfig, ConfigError> {
        // Hosted acquisition needs the grant table; a disabled server may omit it.
        if self.enabled && self.grant_connect.is_none() {
            return Err(ConfigError::MissingGrantConnectConfig);
        }
        let grant_connect = self
            .grant_connect
            .map(
                |grant| -> Result<GrantConnectAcquisitionConfig, ConfigError> {
                    Ok(GrantConnectAcquisitionConfig {
                        client_id: validate_grant_connect_client_id(grant.client_id)?,
                        allowed_return_origins: validate_grant_return_origins(
                            grant.allowed_return_origins,
                        )?,
                    })
                },
            )
            .transpose()?;
        if grant_connect
            .as_ref()
            .is_some_and(|grant| grant.allowed_return_origins.is_empty())
        {
            return Err(ConfigError::EmptyGrantConnectAllowedReturnOrigins);
        }
        // `*` allows handing the one-time code to any return origin — acceptable for dev/staging,
        // never for production.
        if environment == RuntimeEnvironment::Production
            && grant_connect.as_ref().is_some_and(|grant| {
                grant
                    .allowed_return_origins
                    .iter()
                    .any(|origin| origin == "*")
            })
        {
            return Err(ConfigError::WildcardReturnOriginInProduction);
        }
        Ok(CreatorAuthorityAcquisitionConfig {
            enabled: self.enabled,
            method: self.method,
            frontend_session_ttl_seconds: self.frontend_session_ttl_seconds,
            frontend_session_code_ttl_seconds: self.frontend_session_code_ttl_seconds,
            grant_connect,
        })
    }
}

impl RawSecretsConfig {
    fn into_secrets_config(self) -> Result<SecretsConfig, ConfigError> {
        if self.runtime_master_key_env.trim().is_empty() {
            return Err(ConfigError::InvalidRuntimeMasterKeyEnv);
        }
        Ok(SecretsConfig {
            runtime_master_key_env: self.runtime_master_key_env,
        })
    }
}

impl RawDeletionConfig {
    fn into_deletion_config(self) -> Result<DeletionConfig, ConfigError> {
        if self.retry_max_attempts == 0
            || self.retry_initial_backoff_seconds == 0
            || self.retry_max_backoff_seconds == 0
        {
            return Err(ConfigError::InvalidDeletionRetry);
        }
        if self.retry_initial_backoff_seconds > self.retry_max_backoff_seconds {
            return Err(ConfigError::InvalidDeletionRetryBackoffOrder);
        }
        if self.final_credential_issuance_window_seconds == 0
            || self.final_credential_issuance_window_seconds
                > MAX_DELETION_CREDENTIAL_WINDOW_SECONDS
            || self.final_read_window_seconds == 0
            || self.final_read_window_seconds > MAX_DELETION_CREDENTIAL_WINDOW_SECONDS
        {
            return Err(ConfigError::InvalidDeletionCredentialWindow);
        }
        Ok(DeletionConfig {
            retry_max_attempts: self.retry_max_attempts,
            retry_initial_backoff_seconds: self.retry_initial_backoff_seconds,
            retry_max_backoff_seconds: self.retry_max_backoff_seconds,
            final_credential_issuance_window_seconds: self.final_credential_issuance_window_seconds,
            final_read_window_seconds: self.final_read_window_seconds,
        })
    }
}

impl RawLoggingConfig {
    fn into_logging_config(self) -> Result<LoggingConfig, ConfigError> {
        EnvFilter::try_new(&self.level)
            .map_err(|_| ConfigError::InvalidLoggingLevel(self.level.clone()))?;
        Ok(LoggingConfig { level: self.level })
    }
}

impl RawRateLimitsConfig {
    fn into_rate_limits_config(self) -> Result<RateLimitsConfig, ConfigError> {
        if self.trusted_proxy_hops > MAX_TRUSTED_PROXY_HOPS {
            return Err(ConfigError::InvalidTrustedProxyHops {
                max: MAX_TRUSTED_PROXY_HOPS,
            });
        }
        Ok(RateLimitsConfig {
            trusted_proxy_hops: self.trusted_proxy_hops,
            verification_submission: self
                .verification_submission
                .into_verification_submission_rate_limit_config()?,
            paykit_connection_state_lookup: self
                .paykit_connection_state_lookup
                .into_paykit_connection_state_lookup_rate_limit_config()?,
        })
    }
}

impl RawPaykitConnectionStateLookupRateLimitConfig {
    fn into_paykit_connection_state_lookup_rate_limit_config(
        self,
    ) -> Result<PaykitConnectionStateLookupRateLimitConfig, ConfigError> {
        if self.max_requests == 0 {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupRateLimitMaxRequests);
        }
        if self.window_seconds == 0 {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupRateLimitWindow);
        }
        if self.max_in_flight == 0 || self.max_in_flight > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupMaxInFlight);
        }
        if self.max_entries == 0 {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupMaxEntries);
        }
        if self.global_requests_per_second == 0 {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupGlobalRequestsPerSecond);
        }
        if self.global_burst == 0 {
            return Err(ConfigError::InvalidPaykitConnectionStateLookupGlobalBurst);
        }
        Ok(PaykitConnectionStateLookupRateLimitConfig {
            max_requests: self.max_requests,
            window_seconds: self.window_seconds,
            max_in_flight: self.max_in_flight,
            max_entries: self.max_entries,
            global_requests_per_second: self.global_requests_per_second,
            global_burst: self.global_burst,
        })
    }
}

impl RawVerificationSubmissionRateLimitConfig {
    fn into_verification_submission_rate_limit_config(
        self,
    ) -> Result<VerificationSubmissionRateLimitConfig, ConfigError> {
        if self.enabled && self.max_requests == 0 {
            return Err(ConfigError::InvalidVerificationSubmissionRateLimitMaxRequests);
        }
        if self.enabled && self.window_seconds == 0 {
            return Err(ConfigError::InvalidVerificationSubmissionRateLimitWindow);
        }
        Ok(VerificationSubmissionRateLimitConfig {
            enabled: self.enabled,
            max_requests: self.max_requests,
            window_seconds: self.window_seconds,
        })
    }
}

impl RawConfig {
    pub(super) fn into_runtime_config(
        self,
        config_dir: &Path,
    ) -> Result<LockServerRuntimeConfig, ConfigError> {
        let database = self.database.into_database_config()?;
        let runtime = self.runtime.into_runtime_config();
        let creator_authority_acquisition = self
            .creator_authority_acquisition
            .into_creator_authority_acquisition_config(runtime.environment)?;
        let reader_auth = self.reader_auth.into_reader_auth_config()?;
        let secrets = self.secrets.into_secrets_config()?;
        let logging = self.logging.into_logging_config()?;
        let pubky = self.pubky.into_pubky_config(runtime.environment)?;
        let pkdns = self.pkdns.into_pkdns_config()?;
        let rate_limits = self.rate_limits.into_rate_limits_config()?;
        let content_locks = self.content_locks.into_content_locks_config()?;
        let deletion = self.deletion.into_deletion_config()?;
        let deletion_worker = self.deletion_worker.into_deletion_worker_config()?;
        let paykit = self
            .paykit
            .map(RawPaykitConfig::into_paykit_config)
            .transpose()?;
        let nexus = self
            .nexus
            .map(|nexus| nexus.into_nexus_config(runtime.environment))
            .transpose()?;
        if self.worker.poll_interval_ms == 0 {
            return Err(ConfigError::InvalidWorkerPollInterval);
        }
        let paykit_payment_retry_interval_seconds =
            std::num::NonZeroU64::new(self.worker.paykit_payment_retry_interval_seconds)
                .ok_or(ConfigError::InvalidPaykitPaymentRetryInterval)?;
        if paykit.is_some()
            && self.worker.enabled
            && self.worker.claim_timeout_seconds <= PAYKIT_REQUEST_TIMEOUT_SECONDS
        {
            return Err(ConfigError::InvalidPaykitWorkerClaimTimeout {
                request_timeout_seconds: PAYKIT_REQUEST_TIMEOUT_SECONDS,
            });
        }
        Ok(LockServerRuntimeConfig {
            bind_addr: self.bind_addr,
            credentials: LockServerCredentialsConfig {
                lock_server_secret_key: expand_config_path(
                    &self.credentials.lock_server_secret_key,
                    config_dir,
                    "credentials.lock_server_secret_key",
                )?,
                lock_server_public_key: parse_runtime_public_key(
                    &self.credentials.lock_server_public_key,
                )?,
                max_ttl_seconds: self.credentials.max_ttl_seconds,
            },
            database,
            worker: WorkerConfig {
                enabled: self.worker.enabled,
                poll_interval_ms: self.worker.poll_interval_ms,
                paykit_payment_retry_interval_seconds,
                claim_timeout_seconds: self.worker.claim_timeout_seconds,
                worker_id: self.worker.worker_id,
            },
            runtime,
            creator_authority_acquisition,
            reader_auth,
            secrets,
            logging,
            pubky,
            pkdns,
            rate_limits,
            content_locks,
            deletion,
            deletion_worker,
            paykit,
            nexus,
        })
    }
}

fn parse_runtime_public_key(value: &str) -> Result<LockServerPubky, ConfigError> {
    if value == PUBLIC_KEY_PLACEHOLDER {
        return Err(ConfigError::PlaceholderPublicKey);
    }
    Ok(LockServerPubky::from_str(value)?)
}

fn expand_config_path(
    raw_path: &str,
    config_dir: &Path,
    field: &'static str,
) -> Result<PathBuf, ConfigError> {
    if let Some(rest) = raw_path.strip_prefix("~/") {
        let home =
            std::env::var_os("HOME").ok_or_else(|| ConfigError::UnsupportedPathExpansion {
                field,
                value: raw_path.to_owned(),
            })?;
        return Ok(PathBuf::from(home).join(rest));
    }

    if raw_path.starts_with('~') || raw_path.starts_with('$') {
        return Err(ConfigError::UnsupportedPathExpansion {
            field,
            value: raw_path.to_owned(),
        });
    }

    let path = PathBuf::from(raw_path);
    if path.is_absolute() {
        Ok(path)
    } else {
        Ok(config_dir.join(path))
    }
}
