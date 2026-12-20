#![cfg(feature = "server-local")]

//! The later of two updates that set the same value must survive sync.
//!
//! Three replicas edit the same property before syncing:
//!   A sets "x" at t1, C sets "y" at t2, B sets "x" at t3 (t1 < t2 < t3).
//! The latest write is B's "x", so last-writer-wins should give "x" everywhere.

use chrono::{Duration, TimeZone, Utc};
use taskchampion::storage::inmemory::InMemoryStorage;
use taskchampion::{Operation, Operations, Replica, ServerConfig, Uuid};
use tempfile::TempDir;

fn set(uuid: Uuid, value: &str, secs: i64) -> Operations {
    let base = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    vec![Operation::Update {
        uuid,
        property: "prop".into(),
        old_value: Some("start".into()),
        value: Some(value.into()),
        timestamp: base + Duration::seconds(secs),
    }]
}

async fn run(order: [usize; 3]) -> anyhow::Result<Vec<Option<String>>> {
    let tmp_dir = TempDir::new()?;
    let mut server = ServerConfig::Local {
        server_dir: tmp_dir.path().to_path_buf(),
    }
    .into_server()
    .await?;
    let mut reps: Vec<Replica<InMemoryStorage>> = (0..3)
        .map(|_| Replica::new(InMemoryStorage::new()))
        .collect();

    // A task every replica has seen.
    let uuid = Uuid::new_v4();
    let mut ops = Operations::new();
    let mut t = reps[0].create_task(uuid, &mut ops).await?;
    t.set_value("prop", Some("start".into()), &mut ops)?;
    reps[0].commit_operations(ops).await?;
    for r in reps.iter_mut() {
        r.sync(&mut server, false).await?;
    }

    // A = 0: "x" at t1; B = 1: "x" at t3; C = 2: "y" at t2. No syncs in between.
    reps[0].commit_operations(set(uuid, "x", 1)).await?;
    reps[1].commit_operations(set(uuid, "x", 3)).await?;
    reps[2].commit_operations(set(uuid, "y", 2)).await?;

    // Sync in the given order, then once more so everyone has everything.
    for i in order {
        reps[i].sync(&mut server, false).await?;
    }
    let mut out = vec![];
    for r in reps.iter_mut() {
        r.sync(&mut server, false).await?;
        let t = r.get_task(uuid).await?.unwrap();
        out.push(t.get_value("prop").map(str::to_owned));
    }
    Ok(out)
}

#[tokio::test]
async fn later_equal_edit_wins() -> anyhow::Result<()> {
    // Every sync order should end with B's "x", the latest write.
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let mut failures = vec![];
    for order in orders {
        let got = run(order).await?;
        assert!(
            got.windows(2).all(|w| w[0] == w[1]),
            "replicas diverged: {got:?}"
        );
        if got[0].as_deref() != Some("x") {
            failures.push((order, got[0].clone()));
        }
    }
    assert!(
        failures.is_empty(),
        "latest write lost for orders: {failures:?}"
    );
    Ok(())
}
