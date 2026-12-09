//! Server configuration.

use clap::Parser;
use std::path::PathBuf;
use std::time::Duration;

/// Default account name for development storage.
pub const DEFAULT_ACCOUNT: &str = "devstoreaccount1";

/// Default account key for development storage (base64 encoded).
pub const DEFAULT_ACCOUNT_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// Default blob service port.
pub const DEFAULT_BLOB_PORT: u16 = 10000;

/// Default API version.
pub const DEFAULT_API_VERSION: &str = "2021-10-04";

/// Azure drops the uncommitted blocks of a blob a week after its last Put Block.
pub const DEFAULT_UNCOMMITTED_BLOCK_TTL_SECS: u64 = 7 * 24 * 60 * 60;

/// Command-line arguments for the server.
#[derive(Parser, Debug, Clone)]
#[command(name = "azurite-rs")]
#[command(about = "Azure Blob Storage emulator in Rust")]
#[command(version)]
pub struct Args {
    /// Host address to bind to.
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Port for blob service.
    #[arg(long, default_value_t = DEFAULT_BLOB_PORT)]
    pub blob_port: u16,

    /// Location for workspace data.
    #[arg(long, short = 'l')]
    pub location: Option<PathBuf>,

    /// Enable loose mode (skip strict validation).
    #[arg(long)]
    pub loose: bool,

    /// Skip API version check.
    #[arg(long)]
    pub skip_api_version_check: bool,

    /// Accept unauthenticated requests to private containers (Azure Storage
    /// rejects them with 403 AuthorizationFailure).
    #[arg(long)]
    pub allow_anonymous: bool,

    /// Disable production style URL (use path-style only).
    #[arg(long)]
    pub disable_production_style_url: bool,

    /// Enable debug logging.
    #[arg(long, short = 'd')]
    pub debug: bool,

    /// Enable silent mode (minimal logging).
    #[arg(long, short = 's')]
    pub silent: bool,

    /// In-memory mode (no persistence).
    #[arg(long)]
    pub in_memory: bool,

    /// OAuth authentication mode.
    #[arg(long)]
    pub oauth: Option<String>,

    /// Certificate file for HTTPS.
    #[arg(long)]
    pub cert: Option<PathBuf>,

    /// Key file for HTTPS.
    #[arg(long)]
    pub key: Option<PathBuf>,

    /// Enable PWD-based certificates.
    #[arg(long)]
    pub pwd: Option<String>,

    /// Seconds after the last Put Block on a blob before its uncommitted blocks are dropped.
    #[arg(long, default_value_t = DEFAULT_UNCOMMITTED_BLOCK_TTL_SECS)]
    pub uncommitted_block_ttl: u64,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            blob_port: DEFAULT_BLOB_PORT,
            location: None,
            loose: false,
            skip_api_version_check: false,
            allow_anonymous: false,
            disable_production_style_url: false,
            debug: false,
            silent: false,
            in_memory: true,
            oauth: None,
            cert: None,
            key: None,
            pwd: None,
            uncommitted_block_ttl: DEFAULT_UNCOMMITTED_BLOCK_TTL_SECS,
        }
    }
}

/// Server configuration derived from command-line arguments.
#[derive(Debug, Clone)]
pub struct Config {
    /// Host address to bind to.
    pub host: String,
    /// Port for blob service.
    pub blob_port: u16,
    /// Location for workspace data.
    pub location: Option<PathBuf>,
    /// Enable loose mode (skip strict validation).
    pub loose: bool,
    /// Skip API version check.
    pub skip_api_version_check: bool,
    /// Accept unauthenticated requests to private containers.
    pub allow_anonymous: bool,
    /// In-memory mode (no persistence).
    pub in_memory: bool,
    /// Enable debug logging.
    pub debug: bool,
    /// Time after the last Put Block on a blob before its uncommitted blocks are dropped.
    pub uncommitted_block_ttl: Duration,
    /// Default account credentials.
    pub accounts: Vec<AccountConfig>,
}

/// Account configuration.
#[derive(Debug, Clone)]
pub struct AccountConfig {
    pub name: String,
    pub key: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            blob_port: DEFAULT_BLOB_PORT,
            location: None,
            loose: false,
            skip_api_version_check: false,
            allow_anonymous: false,
            in_memory: true,
            debug: false,
            uncommitted_block_ttl: Duration::from_secs(DEFAULT_UNCOMMITTED_BLOCK_TTL_SECS),
            accounts: vec![AccountConfig {
                name: DEFAULT_ACCOUNT.to_string(),
                key: DEFAULT_ACCOUNT_KEY.to_string(),
            }],
        }
    }
}

impl From<Args> for Config {
    fn from(args: Args) -> Self {
        let in_memory = args.in_memory || args.location.is_none();
        Self {
            host: args.host,
            blob_port: args.blob_port,
            location: args.location,
            loose: args.loose,
            skip_api_version_check: args.skip_api_version_check,
            allow_anonymous: args.allow_anonymous,
            in_memory,
            debug: args.debug,
            uncommitted_block_ttl: Duration::from_secs(args.uncommitted_block_ttl),
            accounts: vec![AccountConfig {
                name: DEFAULT_ACCOUNT.to_string(),
                key: DEFAULT_ACCOUNT_KEY.to_string(),
            }],
        }
    }
}

impl Config {
    /// Returns the account key for the given account name.
    pub fn get_account_key(&self, account: &str) -> Option<&str> {
        self.accounts
            .iter()
            .find(|a| a.name == account)
            .map(|a| a.key.as_str())
    }

    /// Returns the bind address for the blob service.
    pub fn blob_bind_address(&self) -> String {
        format!("{}:{}", self.host, self.blob_port)
    }
}
