use clap::Args;
use mersync_core::{Result, invalid};
use mersync_transport::AuthConfig;
use std::path::{Path, PathBuf};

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
    /// PEM client certificate chain for mutual TLS.
    #[arg(long)]
    tls_client_cert: Option<PathBuf>,
    /// Unencrypted PEM private key for mutual TLS.
    #[arg(long)]
    tls_client_key: Option<PathBuf>,
    /// PEM CA bundle to trust in addition to the standard server trust roots.
    #[arg(long)]
    tls_ca_cert: Option<PathBuf>,
    /// Remove saved HTTP credentials and custom TLS settings.
    #[arg(long)]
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
        if self.clear_auth && !auth.is_empty() {
            return Err(invalid(
                "--clear-auth cannot be combined with authentication options",
            ));
        }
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
