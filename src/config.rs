use crate::errors::{Error, Result};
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

/// The property that holds [`CONFIG_STATUS`]. It is not available as a setting.
const STATUS_KEY: &str = "status";

/// Configuration for one topic, stored in the replica and synchronized with it.
///
/// Each topic is stored as a single record in the replica, with each setting as a string
/// key/value pair. See the [replica configuration
/// documentation](https://gothenburgbitfactory.org/taskchampion/config.html) for the record
/// format and the rules for topic names.
///
/// Get a `Config` with [`Replica::get_config`](crate::Replica::get_config). Like
/// [`Task`](crate::Task), a `Config` is a snapshot of the replica at a moment in time, and
/// changes made with [`Config::set`] are not stored until the operations are committed.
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

    /// Enumerate the keys of all settings in this configuration, in arbitrary order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.data
            .iter()
            .flat_map(|d| d.properties())
            .map(|k| k.as_str())
            .filter(|k| *k != STATUS_KEY)
    }

    /// Set or remove a setting, adding the necessary operations to `ops`.
    ///
    /// Setting a value to `None` removes the setting. It is not an error to remove a setting that
    /// is not set. The record for this topic is created when a value is first set.
    ///
    /// The key `status` is reserved and cannot be set.
    pub fn set(
        &mut self,
        key: impl Into<String>,
        value: Option<String>,
        ops: &mut Operations,
    ) -> Result<()> {
        let key = key.into();
        if key == STATUS_KEY {
            return Err(Error::Usage(format!(
                "Configuration key `{STATUS_KEY}` is reserved"
            )));
        }
        let data = match (&mut self.data, &value) {
            (Some(data), _) => data,
            // Removing a setting from a record that does not exist does nothing.
            (None, None) => return Ok(()),
            (None, Some(_)) => {
                let mut data = TaskData::create(self.uuid, ops);
                data.update(STATUS_KEY, Some(CONFIG_STATUS.into()), ops);
                self.data.insert(data)
            }
        };
        data.update(key, value, ops);
        Ok(())
    }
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

    #[test]
    fn empty() {
        let config = Config::new("topic".into(), None);
        assert_eq!(config.topic(), "topic");
        assert_eq!(config.get("key"), None);
        assert_eq!(config.keys().count(), 0);
    }

    #[test]
    fn first_set_creates_record() {
        let mut config = Config::new("topic".into(), None);
        let uuid = config_uuid("topic");
        let mut ops = Operations::new();
        config.set("key", Some("value".into()), &mut ops).unwrap();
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

        // A second set only updates the key.
        let mut ops = Operations::new();
        config.set("key", Some("new".into()), &mut ops).unwrap();
        assert_eq!(ops.len(), 1);
        assert_eq!(config.get("key"), Some("new"));
    }

    #[test]
    fn unset_without_record_is_noop() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        config.set("key", None, &mut ops).unwrap();
        assert!(ops.is_empty());
        assert_eq!(config.get("key"), None);
    }

    #[test]
    fn status_is_hidden_and_reserved() {
        let mut config = Config::new("topic".into(), None);
        let mut ops = Operations::new();
        config.set("key", Some("value".into()), &mut ops).unwrap();
        assert_eq!(config.keys().collect::<Vec<_>>(), vec!["key"]);
        assert_eq!(config.get("status"), None);

        let mut ops = Operations::new();
        assert!(matches!(
            config.set("status", Some("pending".into()), &mut ops),
            Err(Error::Usage(_))
        ));
        assert!(matches!(
            config.set("status", None, &mut ops),
            Err(Error::Usage(_))
        ));
        assert!(ops.is_empty());
    }
}
