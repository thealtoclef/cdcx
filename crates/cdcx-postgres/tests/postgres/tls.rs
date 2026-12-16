use std::time::Duration;

use cdcx_core::{BatchStream, TableRef};
use cdcx_postgres::{PostgresReader, ReadOptions, current_position};
use testcontainers::core::ExecCommand;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres;
use tokio_postgres::NoTls;

use crate::fixture::{Fixture, postgres_tag};

/// makes a CA and a server certificate for localhost and turns TLS on, as the image's init step
const TLS_INIT: &str = r#"(
set -e
cd "$PGDATA"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=cdcx-test-ca -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.ext
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 2 -extfile san.ext -out server.crt
chmod 600 server.key
psql -v ON_ERROR_STOP=1 -U postgres -c "ALTER SYSTEM SET ssl = on"
)
"#;

/// a Postgres container serving TLS with a certificate for localhost and 127.0.0.1, and the CA that signed it
struct TlsServer {
    port: u16,
    ca: std::path::PathBuf,
    _container: ContainerAsync<Postgres>,
}

impl TlsServer {
    async fn new(name: &str) -> Self {
        let container = Postgres::default()
            .with_tag(postgres_tag())
            .with_cmd(["-c", "fsync=off", "-c", "wal_level=logical"])
            .with_copy_to("/docker-entrypoint-initdb.d/tls.sh", TLS_INIT.as_bytes().to_vec())
            .start()
            .await
            .expect("Docker must be running for the Postgres tests");
        let port = container.get_host_port_ipv4(5432).await.unwrap();
        let ca = container
            .exec(ExecCommand::new(["sh", "-c", "cat \"$PGDATA/ca.crt\""]))
            .await
            .unwrap()
            .stdout_to_vec()
            .await
            .unwrap();
        assert!(
            ca.starts_with(b"-----BEGIN CERTIFICATE-----"),
            "{}",
            String::from_utf8_lossy(&ca)
        );
        let path = std::env::temp_dir().join(format!("cdcx-{name}-{port}-ca.crt"));
        std::fs::write(&path, ca).unwrap();
        Self {
            port,
            ca: path,
            _container: container,
        }
    }

    /// connects to 127.0.0.1 and checks the certificate against `host`
    fn connection(&self, host: &str, tls: &str) -> String {
        format!(
            "host={host} hostaddr=127.0.0.1 port={} user=postgres password=postgres dbname=postgres {tls}",
            self.port
        )
    }

    async fn client(&self) -> tokio_postgres::Client {
        let (client, task) = tokio_postgres::connect(&self.connection("127.0.0.1", "sslmode=disable"), NoTls)
            .await
            .unwrap();
        tokio::spawn(task);
        client
    }
}

#[tokio::test]
async fn reads_over_tls_verified_against_the_given_root_certificate() {
    let server = TlsServer::new("tls_full").await;
    let client = server.client().await;
    client
        .batch_execute("CREATE TABLE secret (id int PRIMARY KEY); CREATE PUBLICATION pub_secret FOR TABLE secret")
        .await
        .unwrap();
    client
        .batch_execute("SELECT pg_create_logical_replication_slot('slot_secret', 'pgoutput')")
        .await
        .unwrap();
    let connection = server.connection(
        "localhost",
        &format!("sslmode=verify-full sslrootcert={}", server.ca.display()),
    );
    let start = current_position(&connection).await.unwrap();
    client.batch_execute("INSERT INTO secret VALUES (1)").await.unwrap();
    let stop = current_position(&connection).await.unwrap();
    let options = ReadOptions {
        slot: "slot_secret".to_owned(),
        publication: "pub_secret".to_owned(),
        tables: vec![TableRef::new("public", "secret")],
        start,
        stop,
        stored: None,
        batch_rows: 100,
        batch_bytes: 1 << 20,
        slot_wait: Duration::from_secs(5),
    };
    let mut reader = PostgresReader::start(&connection, options).await.unwrap();

    let encrypted: bool = client
        .query_one(
            "SELECT s.ssl FROM pg_stat_ssl s JOIN pg_stat_activity a USING (pid) WHERE a.backend_type = 'walsender'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(encrypted, "the replication connection is not encrypted");
    let mut rows = 0;
    while let Some(batch) = reader.next_batch().await.unwrap() {
        rows += batch.batch().num_rows();
    }
    assert_eq!(rows, 1);
}

#[tokio::test]
async fn checks_the_certificate_as_sslmode_asks() {
    let server = TlsServer::new("tls_modes").await;
    let root = format!("sslrootcert={}", server.ca.display());
    let connect = |host: &str, tls: String| {
        let connection = server.connection(host, &tls);
        async move { current_position(&connection).await.map_err(|e| e.to_string()) }
    };

    // the certificate names localhost and 127.0.0.1, not other.example
    let err = connect("other.example", format!("sslmode=verify-full {root}"))
        .await
        .unwrap_err();
    assert!(err.contains("certificate"), "{err}");
    connect("other.example", format!("sslmode=verify-ca {root}"))
        .await
        .unwrap();
    // with a root certificate, require checks the chain as verify-ca does, as libpq does
    connect("other.example", format!("sslmode=require {root}"))
        .await
        .unwrap();
    connect("localhost", "sslmode=require".to_owned()).await.unwrap();
    let err = connect("localhost", "sslmode=verify-full".to_owned())
        .await
        .unwrap_err();
    assert!(err.contains("sslrootcert"), "{err}");
    // a certificate from another CA fails the chain
    let other = TlsServer::new("tls_other").await;
    let err = connect(
        "localhost",
        format!("sslmode=verify-ca sslrootcert={}", other.ca.display()),
    )
    .await
    .unwrap_err();
    assert!(err.contains("certificate"), "{err}");
}

#[tokio::test]
async fn connects_without_a_host_name_unless_tls_is_required() {
    // a bare hostaddr, as a Unix socket, gives no name to check a certificate against
    let f = Fixture::new("tls_no_host", &[]).await;
    let connection = f.connection.replace("host=", "hostaddr=");

    current_position(&format!("{connection} sslmode=disable"))
        .await
        .unwrap();
    current_position(&format!("{connection} sslmode=prefer")).await.unwrap();
}
