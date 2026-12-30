# Replica Configuration

Some settings belong with the user's task data rather than with any one application, so that every replica agrees on them.
TaskChampion stores such settings in the replica itself, grouped by topic, where they synchronize like tasks.

Use `Replica::get_config(topic)` to read a topic's settings, and `Config::insert` and `Config::remove` to change them.
As with tasks, changes are recorded as operations and take effect when committed, and they can be undone.

## Record Format

Each topic is stored as one record in the task database:

- The record's UUID is `v5(CONFIG_NAMESPACE, topic)`, where `CONFIG_NAMESPACE` is `56796115-4208-573c-905e-3356f7d5e992`, itself derived as `v5(NAMESPACE_URL, "taskchampion-config")`.
- The record's `status` is `config`.
- Every other key is a setting, with a string value. `status` cannot be used as a setting.

The record is created when a setting is first set.

For example, suppose an application keeps its display settings in a private topic named `_example`.
This topic and its settings are only an illustration.
Its record would have the UUID `a6aca8d5-1a75-5d98-b10f-7a454f0b65b8`, which is `v5(CONFIG_NAMESPACE, "_example")`, and these properties:

```json
{
  "status": "config",
  "color": "blue",
  "week_start": "monday"
}
```

This code creates that record:

```rust,ignore
let mut ops = Operations::new();
let mut config = replica.get_config("_example").await?;
config.insert("color", "blue", &mut ops)?;
config.insert("week_start", "monday", &mut ops)?;
replica.commit_operations(ops).await?;
```

## Topic Names

Topic names consist of lowercase ASCII letters, digits, and `-`.
A name may begin with a single `_` to mark a private or experimental topic, such as one used by a single application.
Other names are an error.

## Configuration Records and Tasks

Configuration records are not tasks.
The `Replica` methods that return tasks (`all_tasks`, `all_task_data`, `all_task_uuids`, `get_task` and `get_task_data`) skip them.
They are reached only through `get_config`.
Configuration records are never in the working set.

TaskChampion stores settings for any topic, but acts only on the topics for features it implements itself.
Other topics are interpreted by the applications that use them.

## Designing Settings

Replicas synchronize each key separately, and when two replicas change the same key, one change wins.
So keep one value per key.
Do not pack a list into a single key: two replicas each adding an item would lose one of the additions.
Instead, use one key per item, much as tasks use `tag_<tag>` keys (see [Atomicity](./tasks.md#atomicity)).

## Registered Topics

Topics are documented here as they are defined.

### `iteration`

Settings for [iterative tasks](./iterative-tasks.md).

- `tz` - the user's time zone, as an [IANA name](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones) such as `America/New_York`.
  Iterative tasks are scheduled in this time zone unless they have their own.
  Setting an unrecognized name is an error.
  If this is not set, each replica uses its local time zone.
  See [Time Zones](./iterative-tasks.md#time-zones).
