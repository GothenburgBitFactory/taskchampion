#![cfg(feature = "server-local")]

//! Replica configuration set on one replica reaches another through sync, and stays out of
//! that replica's tasks.

use pretty_assertions::assert_eq;
use taskchampion::storage::inmemory::InMemoryStorage;
use taskchampion::{Operations, Replica, ServerConfig, Status, Uuid};
use tempfile::TempDir;

#[tokio::test]
async fn config_syncs_between_replicas() -> anyhow::Result<()> {
    let mut rep1 = Replica::new(InMemoryStorage::new());
    let mut rep2 = Replica::new(InMemoryStorage::new());

    let tmp_dir = TempDir::new().expect("TempDir failed");
    let server_config = ServerConfig::Local {
        server_dir: tmp_dir.path().to_path_buf(),
    };
    let mut server = server_config.into_server().await?;

    // rep1 creates a task and sets a configuration value.
    let task_uuid = Uuid::new_v4();
    let mut ops = Operations::new();
    let mut t = rep1.create_task(task_uuid, &mut ops).await?;
    t.set_description("a task".into(), &mut ops)?;
    t.set_status(Status::Pending, &mut ops)?;
    let mut config = rep1.get_config("_test").await?;
    config.set("color", Some("blue".into()), &mut ops)?;
    rep1.commit_operations(ops).await?;
    rep1.sync(&mut server, false).await?;

    // rep2 sees the value after syncing.
    rep2.sync(&mut server, false).await?;
    let mut config = rep2.get_config("_test").await?;
    assert_eq!(config.get("color"), Some("blue"));

    // The configuration record is not one of rep2's tasks.
    let all = rep2.all_tasks().await?;
    assert_eq!(all.keys().copied().collect::<Vec<_>>(), vec![task_uuid]);

    // A change on rep2 makes its way back to rep1.
    let mut ops = Operations::new();
    config.set("color", Some("green".into()), &mut ops)?;
    rep2.commit_operations(ops).await?;
    rep2.sync(&mut server, false).await?;
    rep1.sync(&mut server, false).await?;
    assert_eq!(rep1.get_config("_test").await?.get("color"), Some("green"));

    Ok(())
}
