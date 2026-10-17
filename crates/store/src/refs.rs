use crate::{Store, atomic_write, bounded_read, is_tmp, remove_durable};
use mersync_core::{Id, Object, OrInvalid, Result, invalid};
use std::{fs, path::PathBuf, time::SystemTime};

/// Public named snapshot reference. Creation time belongs to the name, not the snapshot.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRef {
    pub name: String,
    pub snapshot: Id,
    /// UTC RFC 3339 timestamp.
    pub created_at: String,
}

/// Public catalog for listing versions without server directory listings.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RefCatalog {
    pub latest: Option<Id>,
    pub retained: Vec<Id>,
    pub refs: Vec<NamedRef>,
}

impl RefCatalog {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let catalog: Self = serde_json::from_slice(bytes).or_invalid()?;
        for reference in &catalog.refs {
            reference.validate()?;
        }
        Ok(catalog)
    }
}

/// A single safe URL/path component, distinct from special targets and hash IDs.
pub fn validate_ref_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 128
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        || matches!(name, "latest" | "indexes")
        || name.parse::<Id>().is_ok()
    {
        return Err(invalid(
            "invalid ref name: use 1-128 ASCII letters, digits, '.', '_' or '-', starting with a letter or digit; latest, indexes and snapshot hashes are reserved",
        ));
    }
    Ok(())
}

impl NamedRef {
    /// Validate a bounded public reference fetched locally or over HTTP.
    pub fn decode(name: &str, bytes: &[u8]) -> Result<Self> {
        let value: Self = serde_json::from_slice(bytes).or_invalid()?;
        if value.name != name {
            return Err(invalid("ref name mismatch"));
        }
        value.validate()?;
        Ok(value)
    }
    fn validate(&self) -> Result<()> {
        validate_ref_name(&self.name)?;
        humantime::parse_rfc3339(&self.created_at).or_invalid()?;
        Ok(())
    }
}

impl Store {
    /// The file of a named ref; the name must be validated.
    fn name_path(&self, name: &str) -> PathBuf {
        self.root.join("v1/refs/names").join(name)
    }

    /// Refresh the public catalog while holding the writer lock.
    pub fn write_ref_catalog(&self) -> Result<()> {
        let catalog = RefCatalog {
            latest: self.latest_opt()?,
            retained: self.retained()?,
            refs: self.named_refs()?,
        };
        atomic_write(
            &self.root.join("v1/refs/catalog.json"),
            &serde_json::to_vec(&catalog).or_invalid()?,
        )
    }

    pub fn named_ref(&self, name: &str) -> Result<NamedRef> {
        validate_ref_name(name)?;
        NamedRef::decode(name, &bounded_read(&self.name_path(name), 4096)?)
    }

    /// List named references in name order. Caller holds the writer lock.
    pub fn named_refs(&self) -> Result<Vec<NamedRef>> {
        let path = self.root.join("v1/refs/names");
        let entries = match fs::read_dir(path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
            Err(e) => return Err(e.into()),
        };
        let mut refs = vec![];
        for entry in entries {
            let entry = entry?;
            // Atomic writes can leave temporary files after a crash.
            if is_tmp(&entry) {
                continue;
            }
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| invalid("invalid ref name"))?;
            refs.push(self.named_ref(&name)?);
        }
        refs.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(refs)
    }

    /// Create an immutable named ref. Caller holds the writer lock and checks reachability.
    pub fn create_ref(&self, name: &str, snapshot: Id) -> Result<NamedRef> {
        self.check_new_ref(name)?;
        if !matches!(self.object(snapshot)?, Object::Snapshot { .. }) {
            return Err(invalid("expected Snapshot"));
        }
        self.flush_publication()?;
        let value = NamedRef {
            name: name.into(),
            snapshot,
            created_at: humantime::format_rfc3339_seconds(SystemTime::now()).to_string(),
        };
        atomic_write(
            &self.name_path(name),
            &serde_json::to_vec(&value).or_invalid()?,
        )?;
        self.write_ref_catalog()?;
        Ok(value)
    }

    /// Validate a new name before publishing any objects. Caller holds the writer lock.
    pub fn check_new_ref(&self, name: &str) -> Result<()> {
        if self.is_metadata() {
            return Err(invalid("named refs require a published store"));
        }
        validate_ref_name(name)?;
        match fs::symlink_metadata(self.name_path(name)) {
            Ok(_) => Err(invalid(format!("ref already exists: {name}"))),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Remove only the named pin; hash retention and latest remain independent.
    /// Caller holds the writer lock.
    pub fn delete_ref(&self, name: &str) -> Result<()> {
        validate_ref_name(name)?;
        if !remove_durable(&self.name_path(name))? {
            return Err(invalid(format!("no such ref: {name}")));
        }
        self.write_ref_catalog()
    }
}
