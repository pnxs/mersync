use clap::Args;
use mersync_core::Result;
use mersync_transport::AuthConfig;
use std::path::{Path, PathBuf};

/// How to reach an HTTP(S) store.
#[derive(Args, Default)]
pub struct RemoteOptions {
    /// Permit a plain http:// URL.
    #[arg(long)]
    pub allow_http: bool,
    #[command(flatten)]
    pub auth: AuthOptions,
}

#[derive(Args, Default)]
pub struct AuthOptions {
    /// HTTP Basic username (requires a password file or environment variable).
    #[arg(long)]
    http_user: Option<String>,
    /// UTF-8 password file; a terminal newline is ignored.
    #[arg(long)]
    http_password_file: Option<PathBuf>,
    /// Name of an environment variable containing the HTTP Basic password.
    #[arg(long)]
    http_password_env: Option<String>,
    /// File containing the HTTP bearer token.
    #[arg(long)]
    http_bearer_token_file: Option<PathBuf>,
    /// Name of an environment variable containing the HTTP bearer token.
    #[arg(long)]
    http_bearer_token_env: Option<String>,
    /// PEM client certificate chain for mutual TLS (HTTPS; requires --tls-client-key).
    #[arg(long, requires = "tls_client_key")]
    tls_client_cert: Option<PathBuf>,
    /// Unencrypted PEM client private key (HTTPS; requires --tls-client-cert).
    #[arg(long, requires = "tls_client_cert")]
    tls_client_key: Option<PathBuf>,
    /// PEM CA bundle added to standard server trust roots (HTTPS; client cert/key optional).
    #[arg(long)]
    tls_ca_cert: Option<PathBuf>,
    /// Remove saved HTTP credentials and custom TLS settings.
    #[arg(long, conflicts_with_all = [
        "http_user", "http_password_file", "http_password_env", "http_bearer_token_file",
        "http_bearer_token_env", "tls_client_cert", "tls_client_key", "tls_ca_cert",
    ])]
    clear_auth: bool,
}
impl AuthOptions {
    pub fn resolve(self, cwd: &Path) -> Result<Option<AuthConfig>> {
        let mut auth = AuthConfig {
            username: self.http_user,
            password_file: self.http_password_file,
            password_env: self.http_password_env,
            bearer_token_file: self.http_bearer_token_file,
            bearer_token_env: self.http_bearer_token_env,
            client_cert: self.tls_client_cert,
            client_key: self.tls_client_key,
            ca_cert: self.tls_ca_cert,
        };
        if self.clear_auth {
            return Ok(Some(AuthConfig::default()));
        }
        if auth.is_empty() {
            return Ok(None);
        }
        auth.resolve_paths(cwd)?;
        Ok(Some(auth))
    }
}
