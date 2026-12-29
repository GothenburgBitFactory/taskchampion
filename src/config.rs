use crate::errors::{Error, Result};
#[cfg(feature = "iterative-tasks")]
use crate::task::parse_tz;
use crate::{Operations, TaskData};
use uuid::Uuid;

/// Fixed namespace for deriving a configuration record's UUID from its topic via UUIDv5.
///
/// This is derived (per RFC 4122) as `v5(NAMESPACE_URL, "taskchampion-config")`.
/// `Uuid::new_v5` is not `const`, so the precomputed value is inlined here. The
/// test verifies it still matches.
const CONFIG_NAMESPACE: Uuid = Uuid::from_u128(0x56796115_4208_573c_905e_3356f7d5e992);

/// The value of the `status` property that marks a record as a configuration record.
pub(crate) const CONFIG_STATUS: &str = "config";

/// The topic for settings that apply to iterative tasks.
#[cfg(feature = "iterative-tasks")]
pub(crate) const ITERATION_TOPIC: &str = "iteration";

/// The setting in [`ITERATION_TOPIC`] for the user's time zone, as an IANA name.
#[cfg(feature = "iterative-tasks")]
pub(crate) const ITERATION_TZ: &str = "tz";

/// The property that holds [`CONFIG_STATUS`]. It is not available as a setting.
const STATUS_KEY: &str = "status";

/// Configuration for one topic, stored in the replica and synchronized with it.
///
/// Each topic is stored as a single record in the replica, with each setting as a string
/// key/value pair. See the [replica configuration
/// documentation](https://gothenburgbitfactory.org/taskchampion/config.html) for the record
/// format and the rules for topic names.
///
/// The methods follow those of [`HashMap`](std::collections::HashMap), except that those making
/// changes also take an `ops` argument and can fail.
///
/// Get a `Config` with [`Replica::get_config`](crate::Replica::get_config). Like
/// [`Task`](crate::Task), a `Config` is a snapshot of the replica at a moment in time, and
/// changes made with [`Config::insert`] and [`Config::remove`] are not stored until the operations
/// are committed.
///
/// See the documentation for [`crate::Replica`] for background on the `ops` arguments to methods
/// on this type.
#[derive(Debug, Clone)]
pub struct Config {
    topic: String,
    uuid: Uuid,
    /// The underlying record, or None if it does not exist yet.
    data: Option<TaskData>,
}

impl Config {
    /// Constructor for the configuration of the given topic, using the record's data if it
    /// exists. The topic must already be validated.
    pub(crate) fn new(topic: String, data: Option<TaskData>) -> Self {
        let uuid = config_uuid(&topic);
        Self { topic, uuid, data }
    }

    /// Get the topic of this configuration.
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// Get the value of a setting, or None if it is not set.
    pub fn get(&self, key: &str) -> Option<&str> {
        if key == STATUS_KEY {
            return None;
        }
        self.data.as_ref().and_then(|d| d.get(key))
    }

    /// Check whether a setting is set.
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    /// Get the number of settings in this configuration.
    pub fn len(&self) -> usize {
        self.iter().count()
    }

    /// Check whether this configuration has no settings.
    pub fn is_empty(&self) -> bool {
        self.iter().next().is_none()
    }

    /// Enumerate the settings in this configuration as (key, value) pairs, in arbitrary order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.data
            .iter()
            .flat_map(|d| d.iter())
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .filter(|(k, _)| *k != STATUS_KEY)
    }

    /// Enumerate the keys of all settings in this configuration, in arbitrary order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.iter().map(|(k, _)| k)
    }

    /// Set a setting, adding the necessary operations to `ops`, and return its previous value, if
    /// any.
    ///
    /// The record for this topic is created when a value is first set. As with all changes, the new
    /// value is not stored in the replica until `ops` is committed.
    ///
    /// The key `status` is reserved, and using it is an error. So is an invalid value for a setting
    /// that TaskChampion itself uses, such as an unrecognized time zone.
    pub fn insert(
        &mut self,
        key: impl Into<String>,
        value: impl Into<String>,
        ops: &mut Operations,
    ) -> Result<Option<String>> {
        let key = key.into();
        let value = value.into();
        check_key(&key)?;
        #[cfg(feature = "iterative-tasks")]
        check_time_zone(&self.topic, &key, &value)?;
        let old_value = self.get(&key).map(String::from);
        let data = self.data.get_or_insert_with(|| {
            let mut data = TaskData::create(self.uuid, ops);
            data.update(STATUS_KEY, Some(CONFIG_STATUS.into()), ops);
            data
        });
        data.update(key, Some(value), ops);
        Ok(old_value)
    }

    /// Remove a setting, adding the necessary operation to `ops`, and return its previous value, if
    /// any.
    ///
    /// Removing a setting that is not set does nothing. As with all changes, the removal is not
    /// stored in the replica until `ops` is committed.
    ///
    /// The key `status` is reserved, and using it is an error.
    pub fn remove(&mut self, key: &str, ops: &mut Operations) -> Result<Option<String>> {
        check_key(key)?;
        let old_value = self.get(key).map(String::from);
        if let (Some(data), Some(_)) = (&mut self.data, &old_value) {
            data.update(key, None, ops);
        }
        Ok(old_value)
    }
}

/// Check that a key can be used as a setting.
fn check_key(key: &str) -> Result<()> {
    if key == STATUS_KEY {
        return Err(Error::Usage(format!(
            "Configuration key `{STATUS_KEY}` is reserved"
        )));
    }
    Ok(())
}

/// Check that the value is a recognized time zone, if this setting is the user's time zone.
#[cfg(feature = "iterative-tasks")]
fn check_time_zone(topic: &str, key: &str, value: &str) -> Result<()> {
    if topic == ITERATION_TOPIC && key == ITERATION_TZ && parse_tz(value).is_none() {
        return Err(Error::Usage(format!(
            "Time zone {value:?} is not a recognized IANA time zone name"
        )));
    }
    Ok(())
}

/// Get the UUID of the configuration record for the given topic.
pub(crate) fn config_uuid(topic: &str) -> Uuid {
    Uuid::new_v5(&CONFIG_NAMESPACE, topic.as_bytes())
}

/// Check that a topic name is valid: non-empty, made of lowercase ASCII letters, digits and `-`,
/// optionally with a single leading `_` to mark a private or experimental topic.
pub(crate) fn validate_topic(topic: &str) -> Result<()> {
    let name = topic.strip_prefix('_').unwrap_or(topic);
    let valid = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if valid {
        Ok(())
    } else {
        Err(Error::Usage(format!(
            "Invalid configuration topic {topic:?}: use lowercase letters, digits and `-`, \
             optionally with a leading `_`"
        )))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::Operation;
    use pretty_assertions::assert_eq;

    #[test]
    fn config_namespace_is_derived() {
        // The inlined constant must match its documented RFC 4122 derivation.
        assert_eq!(
            CONFIG_NAMESPACE,
            Uuid::new_v5(&Uuid::NAMESPACE_URL, b"taskchampion-config")
        );
    }

    #[test]
    fn config_uuid_is_v5_of_topic() {
        assert_eq!(
            config_uuid("iteration"),
            Uuid::new_v5(&CONFIG_NAMESPACE, b"iteration")
        );
        assert_ne!(config_uuid("iteration"), config_uuid("urgency"));
        // This is the example in docs/src/config.md.
        assert_eq!(
            config_uuid("_example"),
            Uuid::from_u128(0xa6aca8d5_1a75_5d98_b10f_7a454f0b65b8)
        );
    }

    #[test]
    fn valid_topics() {
        for topic in ["iteration", "urgency-2", "a", "0", "_velvet", "_x-1"] {
            assert!(validate_topic(topic).is_ok(), "{topic:?} should be valid");
        }
    }

    #[test]
    fn invalid_topics() {
        for topic in [
            "",
            "_",
            "__x",
            "x_",
            "Upper",
            "with space",
            "dot.ted",
            "x/y",
            "é",
            "-_x",
        ] {
            assert!(
                matches!(validate_topic(topic), Err(Error::Usage(_))),
                "{topic:?} should be invalid"
            );
        }
    }

    #[cfg(feature = "iterative-tasks")]
    #[test]
    fn insert_checks_time_zone() {
        let mut ops = Operations::new();
        let mut config = Config::new(ITERATION_TOPIC.into(), None);
        for tz in ["Nowhere", "local", ""] {
            assert!(matches!(
                config.insert(ITERATION_TZ, tz, &mut ops),
                Err(Error::Usage(_))
            ));
        }
        assert!(ops.is_empty());
        config
            .insert(ITERATION_TZ, "America/New_York", &mut ops)
            .unwrap();
        assert_eq!(config.get(ITERATION_TZ), Some("America/New_York"));

        // The same key means nothing in another topic.
        let mut config = Config::new("_other".into(), None);
        config.insert(ITERATION_TZ, "Nowhere", &mut ops).unwrap();
    }

    #[test]
    fn empty() {
        let config = Config::new("topic".into(), None);
        assert_eq!(config.topic(), "topic");
        assert_eq!(config.get("key"), None);
        assert!(!config.contains_key("key"));
        assert_eq!(config.len(), 0);
        assert!(config.is_empty());
        assert_eq!(config.iter().count(), 0);
        assert_eq!(config.keys().count(), 0);
    }

    #[test]
    fn first_insert_creates_record() {
        let mut config = Config::new("topic".into(), None);
        let uuid = config_uuid("topic");
        let mut ops = Operations::new();
        config.insert("key", "value", &mut ops).unwrap();
        assert_eq!(config.get("key"), Some("value"));

        let ops: Vec<_> = ops.into_iter().collect();
        assert_eq!(ops.len(), 3);
        assert_eq!(ops[0], Operation::Create { uuid });
        assert!(
            matches!(&ops[1], Operation::Update { uuid: u, property, value, .. }
            if *u == uuid && property == "status" && value.as_deref() == Some("config"))
        );
        assert!(
            matches!(&ops[2], Operation::Update { uuid: u, property, value, .. }
            if *u == uuid && property == "key" && value.as_deref() == Some("value"))
        );

        // A second insert only updates the key.
        let mut ops = Operations::new();
        config.insert("key", "new", &mut ops).unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(config.get("key"), Some("new"));
    }

    #[test]
    fn remove_without_record_is_noop() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        assert_eq!(config.remove("key", &mut ops).unwrap(), None);
        assert!(ops.is_empty());
        assert_eq!(config.get("key"), None);
    }

    #[test]
    fn insert_and_remove_return_old_value() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        assert_eq!(config.insert("key", "v1", &mut ops).unwrap(), None);
        assert_eq!(
            config.insert("key", "v2", &mut ops).unwrap(),
            Some("v1".into())
        );
        assert_eq!(config.remove("key", &mut ops).unwrap(), Some("v2".into()));
        assert_eq!(config.get("key"), None);

        // The record still exists, but removing a missing key adds no operations.
        let mut ops = Operations::new();
        assert_eq!(config.remove("key", &mut ops).unwrap(), None);
        assert!(ops.is_empty());
    }

    #[test]
    fn iterate() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        config.insert("k1", "v1", &mut ops).unwrap();
        config.insert("k2", "v2", &mut ops).unwrap();

        let mut settings: Vec<_> = config.iter().collect();
        settings.sort();
        assert_eq!(settings, vec![("k1", "v1"), ("k2", "v2")]);
        assert_eq!(config.len(), 2);
        assert!(!config.is_empty());
        assert!(config.contains_key("k1"));
        assert!(!config.contains_key("k3"));
    }

    #[test]
    fn status_is_hidden_and_reserved() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        config.insert("key", "value", &mut ops).unwrap();
        assert_eq!(config.keys().collect::<Vec<_>>(), vec!["key"]);
        assert_eq!(config.iter().collect::<Vec<_>>(), vec![("key", "value")]);
        assert_eq!(config.get("status"), None);
        assert!(!config.contains_key("status"));
        assert_eq!(config.len(), 1);

        // A record with only a status has no settings.
        config.remove("key", &mut ops).unwrap();
        assert_eq!(config.len(), 0);
        assert!(config.is_empty());

        let mut ops = Operations::new();
        assert!(matches!(
            config.insert("status", "pending", &mut ops),
            Err(Error::Usage(_))
        ));
        assert!(matches!(
            config.remove("status", &mut ops),
            Err(Error::Usage(_))
        ));
        assert!(ops.is_empty());
    }
}
