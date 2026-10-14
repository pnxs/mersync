//! `.mersync/config.json`: the directory a state belongs to and where it syncs from.
use mersync_core::{OrInvalid, Result, invalid};
use mersync_store::{atomic_write, bounded_read};
use std::path::{Component, Path, PathBuf};

pub const CONFIG: &str = "config.json";

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Config {
    /// The synced directory, relative to the state directory (normally `..`), so a
    /// directory can be moved together with its `.mersync`.
    pub output: PathBuf,
    /// Source store URL used by `mersync sync` when none is given.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Permit a plain `http://` source URL.
    #[serde(default)]
    pub allow_http: bool,
    /// References to HTTP secrets and TLS certificate/key files.
    #[serde(
        default,
        skip_serializing_if = "mersync_transport::AuthConfig::is_empty"
    )]
    pub auth: mersync_transport::AuthConfig,
}
impl Config {
    /// Load the state configuration, returning `None` when its file is absent.
    /// Reject files larger than 64 KiB or invalid JSON.
    pub fn load(state: &Path) -> Result<Option<Self>> {
        let path = state.join(CONFIG);
        if !path.exists() {
            return Ok(None);
        }
        serde_json::from_slice(&bounded_read(&path, 65536)?)
            .or_invalid()
            .map(Some)
    }
    /// Atomically save this configuration as formatted JSON in the state directory.
    pub fn save(&self, state: &Path) -> Result<()> {
        atomic_write(
            &state.join(CONFIG),
            &serde_json::to_vec_pretty(self).or_invalid()?,
        )
    }
    /// The synced directory this state belongs to.
    pub fn output_dir(&self, state: &Path) -> Result<PathBuf> {
        Ok(state.join(&self.output).canonicalize()?)
    }
    /// Bind `state` to `output`, refusing a state that belongs to another directory.
    pub fn bind(state: &Path, output: &Path) -> Result<Self> {
        let (state_abs, output_abs) = (state.canonicalize()?, output.canonicalize()?);
        match Self::load(state)? {
            Some(config) => {
                if state.join(&config.output).canonicalize().ok().as_ref() != Some(&output_abs) {
                    return Err(invalid("state belongs to another directory"));
                }
                Ok(config)
            }
            None => {
                let config = Self {
                    output: relative(&state_abs, &output_abs),
                    url: None,
                    allow_http: false,
                    auth: Default::default(),
                };
                config.save(state)?;
                Ok(config)
            }
        }
    }
}
/// Path of `to` relative to directory `from`; both absolute and canonical.
fn relative(from: &Path, to: &Path) -> PathBuf {
    let (from, to): (Vec<_>, Vec<_>) = (from.components().collect(), to.components().collect());
    let common = from.iter().zip(&to).take_while(|(a, b)| a == b).count();
    let mut path: PathBuf = std::iter::repeat_n(Component::ParentDir, from.len() - common)
        .chain(to[common..].iter().copied())
        .collect();
    if path.as_os_str().is_empty() {
        path.push(".");
    }
    path
}
#[cfg(test)]
mod tests {
    use super::*;
    /// Check relative paths for parent, child, unrelated, and identical directories.
    #[test]
    fn relative_paths() {
        let r = |a: &str, b: &str| relative(Path::new(a), Path::new(b));
        assert_eq!(r("/srv/data/.mersync", "/srv/data"), Path::new(".."));
        assert_eq!(
            r("/var/lib/state", "/srv/data"),
            Path::new("../../../srv/data")
        );
        assert_eq!(r("/srv", "/srv"), Path::new("."));
        assert_eq!(r("/srv", "/srv/data"), Path::new("data"));
    }
}
