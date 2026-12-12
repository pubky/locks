use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use locks_core::ids::{CreatorPubky, LockServerPubky};
use serde::Deserialize;
use thiserror::Error;

use super::defaults::{
    DEFAULT_DELETION_RETRY_INITIAL_BACKOFF_SECONDS, DEFAULT_DELETION_RETRY_MAX_ATTEMPTS,
    DEFAULT_DELETION_RETRY_MAX_BACKOFF_SECONDS, DEFAULT_DELETION_WORKER_CLAIM_TIMEOUT_SECONDS,
    DEFAULT_DELETION_WORKER_ID, DEFAULT_DELETION_WORKER_POLL_INTERVAL_MS,
    DEFAULT_DELETION_WORKER_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_FINAL_CREDENTIAL_ISSUANCE_WINDOW_SECONDS, DEFAULT_FINAL_READ_WINDOW_SECONDS,
    DEFAULT_RUNTIME_MASTER_KEY_ENV,
};

pub const PAYKIT_CONNECT_TIMEOUT_SECONDS: u64 = 5;
pub const PAYKIT_REQUEST_TIMEOUT_SECONDS: u64 = 20;
pub const MAX_TRUSTED_PROXY_HOPS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockServerRuntimeConfig {
    pub bind_addr: SocketAddr,
    pub credentials: LockServerCredentialsConfig,
    pub database: DatabaseConfig,
    pub worker: WorkerConfig,
    pub runtime: RuntimeConfig,
    pub creator_authority_acquisition: CreatorAuthorityAcquisitionConfig,
    pub reader_auth: ReaderAuthConfig,
    pub secrets: SecretsConfig,
    pub logging: LoggingConfig,
    pub pubky: PubkyConfig,
    pub pkdns: PkdnsConfig,
    pub rate_limits: RateLimitsConfig,
    pub content_locks: ContentLocksConfig,
    pub deletion: DeletionConfig,
    pub deletion_worker: DeletionWorkerConfig,
    pub paykit: Option<PaykitConfig>,
    pub nexus: Option<NexusConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReaderAuthConfig {
    /// Exact HTTPS browser origins allowed to request and exchange Reader sessions.
    pub allowed_origins: Vec<String>,
    /// Pubky Grant client ID authorized to create Locks Reader sessions.
    pub client_id: Option<String>,
    /// Exact Pubky capability required on the verified Reader grant.
    pub required_capability: Option<pubky::Capability>,
}

pub const MAX_DELETION_CREDENTIAL_WINDOW_SECONDS: u64 = 3600;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionConfig {
    pub retry_max_attempts: u32,
    pub retry_initial_backoff_seconds: u64,
    pub retry_max_backoff_seconds: u64,
    pub final_credential_issuance_window_seconds: u64,
    pub final_read_window_seconds: u64,
}

impl Default for DeletionConfig {
    fn default() -> Self {
        Self {
            retry_max_attempts: DEFAULT_DELETION_RETRY_MAX_ATTEMPTS,
            retry_initial_backoff_seconds: DEFAULT_DELETION_RETRY_INITIAL_BACKOFF_SECONDS,
            retry_max_backoff_seconds: DEFAULT_DELETION_RETRY_MAX_BACKOFF_SECONDS,
            final_credential_issuance_window_seconds:
                DEFAULT_FINAL_CREDENTIAL_ISSUANCE_WINDOW_SECONDS,
            final_read_window_seconds: DEFAULT_FINAL_READ_WINDOW_SECONDS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionWorkerConfig {
    pub enabled: bool,
    pub poll_interval_ms: u64,
    pub claim_timeout_seconds: u64,
    pub shutdown_timeout_seconds: u64,
    pub worker_id: String,
}

impl Default for DeletionWorkerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            poll_interval_ms: DEFAULT_DELETION_WORKER_POLL_INTERVAL_MS,
            claim_timeout_seconds: DEFAULT_DELETION_WORKER_CLAIM_TIMEOUT_SECONDS,
            shutdown_timeout_seconds: DEFAULT_DELETION_WORKER_SHUTDOWN_TIMEOUT_SECONDS,
            worker_id: DEFAULT_DELETION_WORKER_ID.to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitConfig {
    pub server_url: String,
    pub minimum_confirmations: u32,
    /// Operator-set Paykit Server origins for specific creators; every other creator uses
    /// `server_url`.
    pub creator_server_urls: HashMap<CreatorPubky, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NexusConfig {
    pub server_url: String,
    pub allow_insecure_loopback: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentLocksConfig {
    pub max_resource_bytes: usize,
    pub max_resources: usize,
    pub max_total_resource_bytes: u64,
}

impl Default for ContentLocksConfig {
    fn default() -> Self {
        Self {
            max_resource_bytes: 10_000_000,
            max_resources: 10,
            max_total_resource_bytes: 100_000_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PubkyConfig {
    pub network: PubkyNetwork,
    pub resolution: PubkyResolution,
    pub pkarr_relays: Option<Vec<String>>,
    /// Pubky AUTH relay inbox for grant-connect and folded-auth flows; `None` keeps the
    /// network default.
    pub auth_relay: Option<url::Url>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PubkyNetwork {
    Mainnet,
    Testnet,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PubkyResolution {
    #[default]
    Default,
    RelayOnly,
}

impl Default for PubkyConfig {
    fn default() -> Self {
        Self {
            network: PubkyNetwork::Testnet,
            resolution: PubkyResolution::Default,
            pkarr_relays: None,
            auth_relay: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PkdnsConfig {
    pub public_ip: IpAddr,
    pub public_pubky_tls_port: Option<u16>,
    pub public_icann_http_port: Option<u16>,
    pub icann_domain: Option<String>,
    pub key_republisher_interval_seconds: u64,
}

impl Default for PkdnsConfig {
    fn default() -> Self {
        Self {
            public_ip: "127.0.0.1".parse().expect("static loopback IP is valid"),
            public_pubky_tls_port: Some(6287),
            public_icann_http_port: Some(80),
            icann_domain: Some("localhost".to_owned()),
            key_republisher_interval_seconds: 3600,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretsConfig {
    pub runtime_master_key_env: String,
}

impl Default for SecretsConfig {
    fn default() -> Self {
        Self {
            runtime_master_key_env: DEFAULT_RUNTIME_MASTER_KEY_ENV.to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreatorAuthorityAcquisitionConfig {
    pub enabled: bool,
    pub method: CreatorAuthorityAcquisitionMethod,
    pub frontend_session_ttl_seconds: u64,
    pub frontend_session_code_ttl_seconds: u64,
    /// Required when `enabled`; `None` only when hosted creator acquisition is disabled.
    pub grant_connect: Option<GrantConnectAcquisitionConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantConnectAcquisitionConfig {
    pub client_id: String,
    pub allowed_return_origins: Vec<String>,
}

impl Default for CreatorAuthorityAcquisitionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            method: CreatorAuthorityAcquisitionMethod::GrantConnect,
            frontend_session_ttl_seconds: 86_400,
            frontend_session_code_ttl_seconds: 120,
            grant_connect: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CreatorAuthorityAcquisitionMethod {
    /// Delegated Pubky grant auth; the only creator authority acquisition method.
    GrantConnect,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggingConfig {
    pub level: String,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseConfig {
    pub url: String,
    pub max_connections: u32,
    pub run_migrations_on_startup: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerConfig {
    pub enabled: bool,
    pub poll_interval_ms: u64,
    pub paykit_payment_retry_interval_seconds: std::num::NonZeroU64,
    pub claim_timeout_seconds: u64,
    pub worker_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    pub environment: RuntimeEnvironment,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RateLimitsConfig {
    pub trusted_proxy_hops: usize,
    pub verification_submission: VerificationSubmissionRateLimitConfig,
    pub paykit_connection_state_lookup: PaykitConnectionStateLookupRateLimitConfig,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaykitConnectionStateLookupRateLimitConfig {
    pub max_requests: u32,
    pub window_seconds: u64,
    pub max_in_flight: usize,
    pub max_entries: usize,
    pub global_requests_per_second: u64,
    pub global_burst: u64,
}

impl Default for PaykitConnectionStateLookupRateLimitConfig {
    fn default() -> Self {
        Self {
            max_requests: 60,
            window_seconds: 60,
            max_in_flight: 16,
            max_entries: 10_000,
            global_requests_per_second: 50,
            global_burst: 50,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationSubmissionRateLimitConfig {
    pub enabled: bool,
    pub max_requests: u32,
    pub window_seconds: u64,
}

impl Default for VerificationSubmissionRateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_requests: 60,
            window_seconds: 60,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeEnvironment {
    Development,
    Staging,
    Production,
}

impl RuntimeEnvironment {
    pub fn is_development(self) -> bool {
        self == Self::Development
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockServerCredentialsConfig {
    pub lock_server_secret_key: PathBuf,
    pub lock_server_public_key: LockServerPubky,
    pub max_ttl_seconds: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigPathResolution {
    LoadExisting {
        config_path: PathBuf,
    },
    InitializeDefault {
        config_path: PathBuf,
        service_home: PathBuf,
        secret_path: PathBuf,
    },
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("custom config file does not exist: {0}")]
    MissingCustomConfig(PathBuf),
    #[error("config file path has no parent directory: {0}")]
    ConfigPathHasNoParent(PathBuf),
    #[error("failed to read config file {path}: {source}")]
    ReadConfig {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse config file {path}: {source}")]
    ParseConfig {
        path: PathBuf,
        #[source]
        source: toml::de::Error,
    },
    #[error(
        "credentials.lock_server_public_key must be a valid Lock Server Pubky, not a placeholder"
    )]
    PlaceholderPublicKey,
    #[error("invalid credentials.lock_server_public_key: {0}")]
    InvalidPublicKey(#[from] locks_core::ids::IdParseError),
    #[error("unsupported path expansion in {field}: {value}")]
    UnsupportedPathExpansion { field: &'static str, value: String },
    #[error("failed to create service home {path}: {source}")]
    CreateServiceHome {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to write generated config file {path}: {source}")]
    WriteGeneratedConfig {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("configured secret file does not exist: {0}")]
    MissingConfiguredSecret(PathBuf),
    #[error(
        "credentials.lock_server_public_key does not match public key derived from configured secret"
    )]
    PublicKeyMismatch,
    #[error("failed to generate lock server secret {path}: {message}")]
    GenerateSecret { path: PathBuf, message: String },
    #[error("failed to derive lock server public key from {path}: {message}")]
    DerivePublicKey { path: PathBuf, message: String },
    #[error("HOME is not set")]
    MissingHome,
    #[error("invalid command line: {0}")]
    InvalidArgs(String),
    #[error("database.url and database.url_env are mutually exclusive")]
    DatabaseUrlConflict,
    #[error("database config must set exactly one of database.url or database.url_env")]
    MissingDatabaseUrl,
    #[error("database.url_env environment variable is not set: {0}")]
    MissingDatabaseUrlEnv(String),
    #[error("database.max_connections must be greater than zero")]
    InvalidDatabaseMaxConnections,
    #[error("worker.poll_interval_ms must be greater than zero")]
    InvalidWorkerPollInterval,
    #[error("worker.paykit_payment_retry_interval_seconds must be greater than zero")]
    InvalidPaykitPaymentRetryInterval,
    #[error("rate_limits.trusted_proxy_hops must not exceed {max}")]
    InvalidTrustedProxyHops { max: usize },
    #[error(
        "rate_limits.verification_submission.max_requests must be greater than zero when enabled"
    )]
    InvalidVerificationSubmissionRateLimitMaxRequests,
    #[error(
        "rate_limits.verification_submission.window_seconds must be greater than zero when enabled"
    )]
    InvalidVerificationSubmissionRateLimitWindow,
    #[error("rate_limits.paykit_connection_state_lookup.max_requests must be greater than zero")]
    InvalidPaykitConnectionStateLookupRateLimitMaxRequests,
    #[error("rate_limits.paykit_connection_state_lookup.window_seconds must be greater than zero")]
    InvalidPaykitConnectionStateLookupRateLimitWindow,
    #[error("rate_limits.paykit_connection_state_lookup.max_in_flight must be greater than zero")]
    InvalidPaykitConnectionStateLookupMaxInFlight,
    #[error("rate_limits.paykit_connection_state_lookup.max_entries must be greater than zero")]
    InvalidPaykitConnectionStateLookupMaxEntries,
    #[error(
        "rate_limits.paykit_connection_state_lookup.global_requests_per_second must be greater than zero"
    )]
    InvalidPaykitConnectionStateLookupGlobalRequestsPerSecond,
    #[error("rate_limits.paykit_connection_state_lookup.global_burst must be greater than zero")]
    InvalidPaykitConnectionStateLookupGlobalBurst,
    #[error("content_locks.max_resource_bytes must be greater than zero")]
    InvalidMaxResourceBytes,
    #[error("content_locks.max_resources must be greater than zero")]
    InvalidMaxResources,
    #[error("content_locks.max_total_resource_bytes must be greater than zero")]
    InvalidMaxTotalResourceBytes,
    #[error(
        "content_locks.max_total_resource_bytes must be at least content_locks.max_resource_bytes"
    )]
    InvalidContentLocksTotalResourceBytes,
    #[error("invalid logging.level filter: {0}")]
    InvalidLoggingLevel(String),
    #[error("secrets.runtime_master_key_env must not be empty")]
    InvalidRuntimeMasterKeyEnv,
    #[error("deletion retry values must be greater than zero")]
    InvalidDeletionRetry,
    #[error(
        "deletion.retry_initial_backoff_seconds must not exceed deletion.retry_max_backoff_seconds"
    )]
    InvalidDeletionRetryBackoffOrder,
    #[error("deletion credential windows must be between 1 and 3600 seconds")]
    InvalidDeletionCredentialWindow,
    #[error(
        "deletion_worker numeric settings must be greater than zero and deletion_worker.worker_id must not be blank"
    )]
    InvalidDeletionWorkerConfig,
    #[error(
        "creator_authority_acquisition.allowed_return_origins must contain http(s) origins without path, query, or fragment: {0}"
    )]
    InvalidCreatorAuthorityAllowedReturnOrigin(String),
    #[error(
        "grant-connect requires a hostname client_id without scheme, path, query, or fragment: {0}"
    )]
    InvalidGrantConnectClientId(String),
    #[error(
        "creator_authority_acquisition.enabled = true requires [creator_authority_acquisition.grant_connect]"
    )]
    MissingGrantConnectConfig,
    #[error(
        "creator_authority_acquisition.grant_connect.allowed_return_origins must contain at least one origin"
    )]
    EmptyGrantConnectAllowedReturnOrigins,
    #[error(
        "creator_authority_acquisition.grant_connect.allowed_return_origins must not be \"*\" when runtime.environment is production; list explicit origins"
    )]
    WildcardReturnOriginInProduction,
    #[error("reader_auth.allowed_origins must contain exact HTTPS origins: {0}")]
    InvalidReaderAuthOrigin(String),
    #[error("reader_auth.client_id must be a valid Pubky client ID when allowed_origins is set")]
    InvalidReaderAuthClientId,
    #[error(
        "reader_auth.required_capability must be one exact canonical Pubky capability when allowed_origins is set"
    )]
    InvalidReaderAuthCapability,
    #[error("pubky.pkarr_relays must contain at least one relay when configured")]
    EmptyPubkyPkarrRelays,
    #[error(
        "pubky.pkarr_relays must contain valid http(s) URLs without credentials, query, or fragment"
    )]
    InvalidPubkyPkarrRelayUrl,
    #[error(
        "pubky.auth_relay must be an https URL, or http on localhost in development, without credentials, query, or fragment"
    )]
    InvalidPubkyAuthRelayUrl,
    #[error("paykit.server_url must be an exact HTTP(S) origin without credentials")]
    InvalidPaykitServerUrl,
    #[error(
        "paykit.creator_server_urls keys must be canonical creator pubkys and values exact HTTP(S) origins without credentials"
    )]
    InvalidPaykitCreatorServerUrl,
    #[error(
        "nexus.server_url must be an exact HTTPS origin, or loopback HTTP in development when allow_insecure_loopback is true"
    )]
    InvalidNexusServerUrl,
    #[error("pkdns.key_republisher_interval_seconds must be greater than zero")]
    InvalidPkarrRepublisherInterval,
    #[error("pkdns.pkarr_relays must contain valid http(s) URLs: {0}")]
    InvalidPkarrRelayUrl(String),

    #[error(
        "paykit requires credentials.lock_server_secret_key to contain keypair-seed:<base64url-no-pad-32-byte-seed>"
    )]
    InvalidPaykitSigningSeed,
    #[error(
        "grant-connect requires credentials.lock_server_secret_key to contain keypair-seed:<base64url-no-pad-32-byte-seed>"
    )]
    InvalidGrantSigningSeed,
    #[error(
        "worker.claim_timeout_seconds must exceed the {request_timeout_seconds}-second Paykit request timeout when Paykit and the in-process worker are enabled"
    )]
    InvalidPaykitWorkerClaimTimeout { request_timeout_seconds: u64 },
}
