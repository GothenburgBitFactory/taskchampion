use std::collections::HashSet;
use std::sync::Arc;

use taskchampion::storage::{inmemory::InMemoryStorage, Storage, TaskMap};
use taskchampion::{Operation, Operations, Replica, TaskData, Uuid};

async fn map_edits(storage: impl Storage) -> anyhow::Result<()> {
    let [a, b, c, d] = std::array::from_fn(|_| Uuid::new_v4());
    let deps = [(a, b), (b, d), (c, d)];
    let mut replica = Replica::new(storage);
    let mut ops = Operations::new();
    for uuid in [a, b, c, d] {
        let mut task = TaskData::create(uuid, &mut ops);
        task.update("status", Some("pending".into()), &mut ops);
        for (_, target) in deps.iter().filter(|(source, _)| *source == uuid) {
            task.update(format!("dep_{target}"), Some("".into()), &mut ops);
        }
    }

    replica.commit_operations(ops).await?;

    let dep_b = format!("dep_{b}");
    let dep_c = format!("dep_{c}");
    let dep_d = format!("dep_{d}");

    for (case, edits, expected) in [
        ("initial", vec![], deps.to_vec()),
        (
            "misc edit",
            vec![(a, "description", Some("new_name"))],
            deps.to_vec(),
        ),
        (
            "add dependency",
            vec![(a, dep_c.as_str(), Some(""))],
            vec![(a, b), (a, c), (b, d), (c, d)],
        ),
        (
            "remove dependency",
            vec![(a, dep_b.as_str(), None)],
            vec![(a, c), (b, d), (c, d)],
        ),
        (
            "replace dependency",
            vec![(a, dep_c.as_str(), None), (a, dep_d.as_str(), Some(""))],
            vec![(a, d), (b, d), (c, d)],
        ),
        (
            "complete shared dependency",
            vec![(d, "status", Some("completed"))],
            vec![],
        ),
        (
            "reopen shared dependency",
            vec![(d, "status", Some("pending"))],
            vec![(a, d), (b, d), (c, d)],
        ),
        (
            "delete shared dependency",
            vec![(d, "status", Some("deleted"))],
            vec![],
        ),
    ] {
        let mut ops = Operations::new();

        for (uuid, property, value) in edits {
            replica.get_task_data(uuid).await?.unwrap().update(
                property,
                value.map(String::from),
                &mut ops,
            );
        }

        replica.commit_operations(ops).await?;

        let map = replica.dependency_map(false).await?;

        for uuid in [a, b, c, d] {
            let dependencies: HashSet<_> = expected
                .iter()
                .filter_map(|(source, target)| (*source == uuid).then_some(*target))
                .collect();
            let dependents: HashSet<_> = expected
                .iter()
                .filter_map(|(source, target)| (*target == uuid).then_some(*source))
                .collect();

            assert_eq!(
                map.dependencies(uuid).collect::<HashSet<_>>(),
                dependencies,
                "{case}: dependencies of {uuid}"
            );
            assert_eq!(
                map.dependents(uuid).collect::<HashSet<_>>(),
                dependents,
                "{case}: dependents of {uuid}"
            );
            let task = replica.get_task(uuid).await?.unwrap();
            assert_eq!(
                task.is_blocked(),
                !dependencies.is_empty(),
                "{case}: {uuid}"
            );
            assert_eq!(task.is_blocking(), !dependents.is_empty(), "{case}: {uuid}");
        }
    }

    Ok(())
}

#[tokio::test]
async fn map_edits_in_memory() -> anyhow::Result<()> {
    map_edits(InMemoryStorage::new()).await
}

#[cfg(feature = "storage-sqlite")]
#[tokio::test]
async fn map_edits_sqlite() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = taskchampion::SqliteStorage::new(
        dir.path(),
        taskchampion::storage::AccessMode::ReadWrite,
        true,
    )
    .await?;
    map_edits(storage).await
}

// Dependencies can exist outside the working set.
async fn stored_relations(mut storage: impl Storage) -> anyhow::Result<()> {
    let statuses = [
        None,
        Some("pending"),
        Some("recurring"),
        Some("iterative"),
        Some("completed"),
        Some("deleted"),
        Some("waiting"),
        Some("unknown"),
    ];

    let mut txn = storage.txn().await?;
    let mut targets = Vec::new();
    let mut expected = HashSet::new();
    for in_working_set in [false, true] {
        for status in statuses {
            let uuid = Uuid::new_v4();
            let mut task = TaskMap::new();
            if let Some(status) = status {
                task.insert("status".into(), status.into());
            }
            task.insert("wait".into(), "2000000000".into());
            txn.set_task(uuid, task).await?;
            if in_working_set {
                txn.add_to_working_set(uuid).await?;
            }
            if status == Some("pending")
                || (cfg!(feature = "iterative-tasks") && status == Some("iterative"))
            {
                expected.insert(uuid);
            }

            targets.push(uuid);
        }
    }

    // Missing tasks cannot block.
    targets.push(Uuid::new_v4());
    let mut sources = Vec::new();
    for status in statuses {
        let source = Uuid::new_v4();
        let mut task = TaskMap::new();
        if let Some(status) = status {
            task.insert("status".into(), status.into());
        }
        for target in &targets {
            task.insert(format!("dep_{target}"), "ignored".into());
        }
        task.insert("dep_invalid".into(), "".into());
        task.insert("dep_".into(), "".into());
        txn.set_task(source, task).await?;
        txn.add_to_working_set(source).await?;
        sources.push(source);
    }

    // Keep orders across missing tasks/duplicates.
    let missing = txn.get_working_set().await?.len();
    txn.add_to_working_set(Uuid::new_v4()).await?;
    txn.add_to_working_set(Uuid::new_v4()).await?;
    txn.set_working_set_item(missing, None).await?;
    txn.add_to_working_set(sources[0]).await?;
    sources.push(sources[0]);
    let outside_ws = Uuid::new_v4();
    txn.set_task(
        outside_ws,
        TaskMap::from([
            ("status".into(), "pending".into()),
            (format!("dep_{}", targets[1]), "".into()),
        ]),
    )
    .await?;
    txn.commit().await?;
    drop(txn);

    let mut replica = Replica::new(storage);
    let map = replica.dependency_map(false).await?;
    for source in &sources {
        assert_eq!(map.dependencies(*source).collect::<HashSet<_>>(), expected);
    }
    assert!(map.dependencies(outside_ws).next().is_none());
    for target in targets {
        let dependents: Vec<_> = map.dependents(target).collect();
        if expected.contains(&target) {
            assert_eq!(dependents, sources);
        } else {
            assert!(dependents.is_empty());
        }
    }
    assert!(Arc::ptr_eq(&map, &replica.dependency_map(false).await?));
    let rebuilt = replica.dependency_map(true).await?;
    for target in expected {
        assert_eq!(rebuilt.dependents(target).collect::<Vec<_>>(), sources);
    }
    Ok(())
}

#[tokio::test]
async fn stored_relations_in_memory() -> anyhow::Result<()> {
    stored_relations(InMemoryStorage::new()).await
}

#[cfg(feature = "storage-sqlite")]
#[tokio::test]
async fn stored_relations_sqlite() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = taskchampion::SqliteStorage::new(
        dir.path(),
        taskchampion::storage::AccessMode::ReadWrite,
        true,
    )
    .await?;
    stored_relations(storage).await
}

#[tokio::test]
async fn map_across_rep_commit_undo_rebuild() -> anyhow::Result<()> {
    let mut replica = Replica::new(InMemoryStorage::new());
    let (source, target) = (Uuid::new_v4(), Uuid::new_v4());
    let mut ops = Operations::new();
    for (uuid, dependency) in [(source, target), (target, source)] {
        let mut task = TaskData::create(uuid, &mut ops);
        task.update("status", Some("pending".into()), &mut ops);
        task.update(format!("dep_{dependency}"), Some("".into()), &mut ops);
    }
    replica.commit_operations(ops).await?;
    let original = replica.dependency_map(false).await?;
    let original_task = replica.get_task(source).await?.unwrap();
    assert!(original_task.is_blocked());
    assert!(original_task.is_blocking());
    let mut task = replica.get_task_data(target).await?.unwrap();
    let mut ops = vec![Operation::UndoPoint];
    task.update("status", Some("completed".into()), &mut ops);
    replica.commit_operations(ops).await?;
    let completed = replica.dependency_map(false).await?;
    assert!(completed.dependencies(source).next().is_none());
    // Completed tasks remain in the working set until it is rebuilt.
    assert_eq!(completed.dependencies(target).collect::<Vec<_>>(), [source]);
    assert!(original_task.is_blocked());
    assert_eq!(original.dependencies(source).collect::<Vec<_>>(), [target]);
    assert!(!replica.get_task(source).await?.unwrap().is_blocked());

    replica.rebuild_working_set(false).await?;
    let rebuilt = replica.dependency_map(true).await?;
    assert!(rebuilt.dependencies(target).next().is_none());
    assert_eq!(completed.dependencies(target).collect::<Vec<_>>(), [source]);
    let undo = replica.get_undo_operations().await?;
    assert!(replica.commit_reversed_operations(undo).await?);
    let undone = replica.dependency_map(false).await?;
    assert_eq!(undone.dependencies(source).collect::<Vec<_>>(), [target]);
    assert_eq!(undone.dependents(source).collect::<Vec<_>>(), [target]);

    let mut ops = vec![Operation::UndoPoint];
    replica
        .get_task_data(target)
        .await?
        .unwrap()
        .delete(&mut ops);
    replica.commit_operations(ops).await?;
    let deleted = replica.dependency_map(false).await?;
    assert!(deleted.dependencies(source).next().is_none());
    assert!(deleted.dependents(source).next().is_none());
    assert_eq!(undone.dependencies(source).collect::<Vec<_>>(), [target]);

    let undo = replica.get_undo_operations().await?;
    assert!(replica.commit_reversed_operations(undo).await?);
    let restored = replica.dependency_map(false).await?;
    assert_eq!(restored.dependencies(source).collect::<Vec<_>>(), [target]);
    assert_eq!(restored.dependents(source).collect::<Vec<_>>(), [target]);
    Ok(())
}

#[cfg(feature = "server-local")]
#[tokio::test]
async fn map_rebuild_after_sync() -> anyhow::Result<()> {
    let mut first = Replica::new(InMemoryStorage::new());
    let mut second = Replica::new(InMemoryStorage::new());
    let dir = tempfile::tempdir()?;
    let mut server = taskchampion::ServerConfig::Local {
        server_dir: dir.path().to_owned(),
    }
    .into_server()
    .await?;
    let (source, target) = (Uuid::new_v4(), Uuid::new_v4());
    let mut ops = Operations::new();
    for uuid in [source, target] {
        let mut task = TaskData::create(uuid, &mut ops);
        task.update("status", Some("pending".into()), &mut ops);
        if uuid == source {
            task.update(format!("dep_{target}"), Some("".into()), &mut ops);
        }
    }
    first.commit_operations(ops).await?;
    first.sync(&mut server, false).await?;
    second.sync(&mut server, false).await?;
    let original = second.dependency_map(false).await?;
    assert_eq!(original.dependencies(source).collect::<Vec<_>>(), [target]);

    let mut ops = Operations::new();
    first.get_task_data(target).await?.unwrap().update(
        "status",
        Some("completed".into()),
        &mut ops,
    );
    first.commit_operations(ops).await?;
    first.sync(&mut server, false).await?;
    second.sync(&mut server, false).await?;
    let updated = second.dependency_map(true).await?;
    assert!(updated.dependencies(source).next().is_none());
    assert_eq!(original.dependencies(source).collect::<Vec<_>>(), [target]);
    Ok(())
}
