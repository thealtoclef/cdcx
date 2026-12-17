//! snapshots read from a hot standby of the server changes are read from
use crate::fixture::{Fixture, rows};

#[tokio::test]
async fn reads_a_snapshot_on_a_standby_whatever_its_default_isolation() {
    let f = Fixture::new(
        "isolation",
        &[
            "CREATE TABLE isolation (id int PRIMARY KEY, label text)",
            "INSERT INTO isolation VALUES (1, 'a'), (2, 'b')",
            // a hot standby runs no serializable transaction
            "ALTER DATABASE postgres SET default_transaction_isolation = 'serializable'",
        ],
    )
    .await;
    let standby = f.start_standby().await;
    standby.wait_for(f.position().await).await;

    let batches = standby.snapshot("isolation").await;

    let all: Vec<String> = batches.iter().flat_map(|b| rows(b.batch(), &["id", "label"])).collect();
    assert_eq!(all, ["id=1 label=a", "id=2 label=b"]);
}
