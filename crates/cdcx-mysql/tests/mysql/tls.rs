use cdcx_core::BatchStream;
use cdcx_mysql::{MysqlReader, PositionKind, PositionOptions, current_position};
use testcontainers::core::ExecCommand;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::mysql::Mysql;

use crate::fixture::{Fixture, mysql_tag};

/// makes a CA and a server certificate for localhost and 127.0.0.1, and has the running server use them
const TLS_SETUP: &str = r#"set -e
mkdir -p /tmp/tls && cd /tmp/tls
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=cdcx-test-ca -keyout ca.key -out ca.pem 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout server.key -out server.csr 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile san.ext -out server.pem 2>/dev/null
chmod 644 /tmp/tls/*
mysql -uroot -e "SET GLOBAL ssl_ca = '/tmp/tls/ca.pem'; SET GLOBAL ssl_cert = '/tmp/tls/server.pem'; \
  SET GLOBAL ssl_key = '/tmp/tls/server.key'; ALTER INSTANCE RELOAD TLS"
cat ca.pem
"#;

/// a MySQL server that accepts only TLS connections, with a certificate its own CA signed
struct TlsServer {
    port: u16,
    ca: std::path::PathBuf,
    container: ContainerAsync<Mysql>,
}

impl TlsServer {
    async fn new(name: &str) -> Self {
        let container = Mysql::default()
            .with_tag(mysql_tag())
            .with_cmd(["--require-secure-transport=ON"])
            .start()
            .await
            .expect("Docker must be running for the MySQL tests");
        let port = container.get_host_port_ipv4(3306).await.unwrap();
        let ca = container
            .exec(ExecCommand::new(["sh", "-c", TLS_SETUP]))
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
        let path = std::env::temp_dir().join(format!("cdcx-mysql-{name}-{port}-ca.pem"));
        std::fs::write(&path, ca).unwrap();
        Self {
            port,
            ca: path,
            container,
        }
    }

    fn connection(&self, host: &str, tls: &str) -> String {
        format!("mysql://root@{host}:{}/test?{tls}", self.port)
    }

    fn verified(&self) -> String {
        self.connection("localhost", &format!("require_ssl=true&ssl_ca={}", self.ca.display()))
    }

    /// runs `sql` through the container's client, over the socket a server requiring TLS still accepts
    async fn execute(&self, sql: &str) {
        let mut result = self
            .container
            .exec(ExecCommand::new(["mysql", "-uroot", "-D", "test", "-e", sql]))
            .await
            .unwrap();
        let errors = result.stderr_to_vec().await.unwrap();
        assert!(errors.is_empty(), "{sql}: {}", String::from_utf8_lossy(&errors));
    }
}

#[tokio::test]
async fn reads_over_tls_verified_against_the_given_ca() {
    let server = TlsServer::new("tls_full").await;
    server.execute("CREATE TABLE secret (id int PRIMARY KEY)").await;
    let connection = server.verified();
    let start = current_position(
        &connection,
        PositionOptions {
            kind: PositionKind::File,
            replica: false,
        },
    )
    .await
    .unwrap();
    server.execute("INSERT INTO secret VALUES (1)").await;
    let stop = current_position(
        &connection,
        PositionOptions {
            kind: PositionKind::File,
            replica: false,
        },
    )
    .await
    .unwrap();
    let mut options = Fixture::options_for(&["secret"], start, stop);
    options.batch_rows = 100;

    let mut reader = MysqlReader::start(&connection, options).await.unwrap();
    let mut rows = 0;
    while let Some(batch) = reader.next_batch().await.unwrap() {
        rows += batch.batch().num_rows();
    }

    // the server refuses plain connections, so the binlog dump ran over TLS too
    assert_eq!(rows, 1);
}

#[tokio::test]
async fn checks_the_certificate_as_the_connection_asks() {
    let server = TlsServer::new("tls_modes").await;
    let ca = format!("ssl_ca={}", server.ca.display());
    let connect = |host: &str, tls: String| {
        let connection = server.connection(host, &tls);
        async move {
            current_position(
                &connection,
                PositionOptions {
                    kind: PositionKind::File,
                    replica: false,
                },
            )
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
        }
    };

    // a server that requires TLS refuses a plain connection
    let plain = connect("127.0.0.1", String::new()).await.unwrap_err();
    // the CA is not among the built-in roots
    let unknown = connect("localhost", "require_ssl=true".to_owned()).await.unwrap_err();
    // the certificate names localhost and 127.0.0.1, not other.localhost
    let wrong_name = connect("other.localhost", format!("require_ssl=true&{ca}")).await;
    // skipping the name check still checks the CA
    let unknown_unnamed = connect("other.localhost", "require_ssl=true&verify_identity=false".to_owned())
        .await
        .unwrap_err();

    assert!(plain.contains("secure transport") || plain.contains("3159"), "{plain}");
    assert!(unknown.to_lowercase().contains("certificate"), "{unknown}");
    assert!(wrong_name.unwrap_err().to_lowercase().contains("certificate"));
    assert!(
        unknown_unnamed.to_lowercase().contains("certificate"),
        "{unknown_unnamed}"
    );
    connect("127.0.0.1", format!("require_ssl=true&{ca}")).await.unwrap();
    // verify_identity=false accepts a certificate of the given CA that does not name the host
    connect(
        "other.localhost",
        format!("require_ssl=true&{ca}&verify_identity=false"),
    )
    .await
    .unwrap();
    // verify_ca=false accepts any certificate, still over TLS
    connect("other.localhost", "require_ssl=true&verify_ca=false".to_owned())
        .await
        .unwrap();
}
