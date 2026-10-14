use mersync_core::{Result, invalid};
use mersync_store::bounded_read;
use reqwest::blocking::{ClientBuilder, RequestBuilder};
use std::path::{Path, PathBuf};

/// Credential references only: passwords, tokens and private keys are never serialized.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AuthConfig {
    pub username: Option<String>,
    pub password_file: Option<PathBuf>,
    pub password_env: Option<String>,
    pub bearer_token_file: Option<PathBuf>,
    pub bearer_token_env: Option<String>,
    pub client_cert: Option<PathBuf>,
    pub client_key: Option<PathBuf>,
    pub ca_cert: Option<PathBuf>,
}

pub(crate) enum Credentials {
    Basic(String, String),
    Bearer(String),
}
impl Credentials {
    pub(crate) fn apply(&self, request: RequestBuilder) -> RequestBuilder {
        match self {
            Self::Basic(user, password) => request.basic_auth(user, Some(password)),
            Self::Bearer(token) => request.bearer_auth(token),
        }
    }
}

impl AuthConfig {
    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub fn validate(&self) -> Result<()> {
        let passwords =
            usize::from(self.password_file.is_some()) + usize::from(self.password_env.is_some());
        let tokens = usize::from(self.bearer_token_file.is_some())
            + usize::from(self.bearer_token_env.is_some());
        if passwords > 1 || tokens > 1 {
            return Err(invalid(
                "choose either a file or an environment variable for each credential",
            ));
        }
        if self.username.is_some() != (passwords == 1) {
            return Err(invalid(
                "HTTP Basic authentication requires a username and a password source",
            ));
        }
        if self
            .username
            .as_ref()
            .is_some_and(|s| s.is_empty() || s.contains(':') || s.chars().any(char::is_control))
        {
            return Err(invalid("invalid HTTP Basic username"));
        }
        if passwords > 0 && tokens > 0 {
            return Err(invalid(
                "HTTP Basic and bearer authentication cannot be combined",
            ));
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err(invalid(
                "mTLS requires both a client certificate and a client key",
            ));
        }
        Ok(())
    }

    /// Save absolute file paths so sync works from any child directory.
    pub fn resolve_paths(&mut self, cwd: &Path) -> Result<()> {
        for path in [
            &mut self.password_file,
            &mut self.bearer_token_file,
            &mut self.client_cert,
            &mut self.client_key,
            &mut self.ca_cert,
        ] {
            if let Some(value) = path {
                *value = cwd.join(&*value).canonicalize()?;
            }
        }
        self.validate()
    }

    pub(crate) fn authenticated(&self) -> bool {
        self.username.is_some()
            || self.bearer_token_file.is_some()
            || self.bearer_token_env.is_some()
            || self.client_cert.is_some()
    }

    pub(crate) fn configure(
        &self,
        mut builder: ClientBuilder,
    ) -> Result<(ClientBuilder, Option<Credentials>)> {
        self.validate()?;
        if let Some(path) = &self.ca_cert {
            let bytes = bounded_read(path, 1024 * 1024)?;
            let certs = reqwest::Certificate::from_pem_bundle(&bytes)
                .map_err(|_| invalid("invalid TLS CA certificate bundle"))?;
            if certs.is_empty() {
                return Err(invalid("TLS CA bundle contains no certificates"));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }
        if let (Some(cert), Some(key)) = (&self.client_cert, &self.client_key) {
            let mut pem = bounded_read(cert, 1024 * 1024)?;
            pem.push(b'\n');
            pem.extend_from_slice(&bounded_read(key, 1024 * 1024)?);
            let identity = reqwest::Identity::from_pem(&pem)
                .map_err(|_| invalid("invalid PEM client certificate or private key"))?;
            builder = builder.identity(identity);
        }
        let credentials = if let Some(user) = &self.username {
            Some(Credentials::Basic(
                user.clone(),
                secret(&self.password_file, &self.password_env)?,
            ))
        } else if self.bearer_token_file.is_some() || self.bearer_token_env.is_some() {
            let token = secret(&self.bearer_token_file, &self.bearer_token_env)?;
            if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(invalid("invalid HTTP bearer token"));
            }
            Some(Credentials::Bearer(token))
        } else {
            None
        };
        Ok((builder, credentials))
    }
}

/// A terminal line ending in a secret file is ignored; other whitespace is preserved.
fn secret(file: &Option<PathBuf>, env: &Option<String>) -> Result<String> {
    if let Some(path) = file {
        let bytes = bounded_read(path, 65536)?;
        let mut value =
            String::from_utf8(bytes).map_err(|_| invalid("credential file must contain UTF-8"))?;
        if value.ends_with('\n') {
            value.pop();
            if value.ends_with('\r') {
                value.pop();
            }
        }
        Ok(value)
    } else if let Some(name) = env {
        let value = std::env::var(name)
            .map_err(|_| invalid("credential environment variable is missing or is not UTF-8"))?;
        if value.len() > 65536 {
            return Err(invalid("credential size limit"));
        }
        Ok(value)
    } else {
        Err(invalid("missing credential source"))
    }
}
