//! A native Cloud SQL transport built on Google's official authentication and Admin API crates.
//!
//! The connector obtains connection metadata and an ephemeral client certificate over ADC, validates the server
//! against the instance CA, and returns the established TLS stream to a database driver. It does not replace the
//! database protocol or manage a local proxy listener.

mod verify;

use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::encoding::AsDer;
use aws_lc_rs::rsa::KeySize;
use aws_lc_rs::signature::{KeyPair as _, RsaKeyPair};
use base64::Engine as _;
use google_cloud_auth::credentials::{AccessTokenCredentials, Builder as CredentialsBuilder};
use google_cloud_sql_v1::client::SqlConnectService;
use google_cloud_sql_v1::model::SqlIpAddressType;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{CertificateError, ClientConfig, OtherError};
use thiserror::Error;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

pub use crate::verify::{CloudSqlServerVerifier, ServerVerificationError};

/// Cloud SQL's server-side proxy port for direct language connectors.
const SERVER_PROXY_PORT: u16 = 3307;
const SQL_LOGIN_SCOPE: &str = "https://www.googleapis.com/auth/sqlservice.login";
const LOG_TARGET: &str = "cdcx.cloud_sql";

/// A Cloud SQL instance connection name, `project:region:instance`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectionName {
    pub project: String,
    pub region: String,
    pub instance: String,
}

impl FromStr for ConnectionName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let mut parts = value.split(':');
        let (Some(project), Some(region), Some(instance), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(Error::InvalidConnectionName(value.to_owned()));
        };
        if [project, region, instance]
            .iter()
            .any(|part| part.is_empty() || part.chars().any(char::is_whitespace))
        {
            return Err(Error::InvalidConnectionName(value.to_owned()));
        }
        Ok(Self {
            project: project.to_owned(),
            region: region.to_owned(),
            instance: instance.to_owned(),
        })
    }
}

impl ConnectionName {
    /// Fails unless `region`, as the Admin API reports it for this instance, is the connection name's region.
    pub fn check_region(&self, region: &str) -> Result<(), Error> {
        if region == self.region {
            return Ok(());
        }
        Err(Error::RegionMismatch {
            instance: self.clone(),
            region: region.to_owned(),
        })
    }
}

impl fmt::Display for ConnectionName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}:{}", self.project, self.region, self.instance)
    }
}

/// The address type selected from instance metadata. Public means `PRIMARY`; Private means `PRIVATE`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IpType {
    Public,
    Private,
}

impl FromStr for IpType {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "public" => Ok(Self::Public),
            "private" => Ok(Self::Private),
            _ => Err(Error::InvalidIpType(value.to_owned())),
        }
    }
}

/// The connector's fixed instance and address selection.
#[derive(Clone, Debug)]
pub struct CloudSqlConfig {
    pub instance: ConnectionName,
    pub ip_type: IpType,
    /// Include a `sqlservice.login` token in the ephemeral certificate request. Use this with an IAM database
    /// user; the database driver must still use that user and no password.
    pub iam_database_authentication: bool,
}

/// The TLS stream a database driver reads and writes inside the Cloud SQL tunnel.
pub type CloudSqlStream = TlsStream<TcpStream>;

/// A native Cloud SQL connector. One connector can serve many connections and reuses its certificate until
/// shortly before expiry. The server certificate is verified by `CloudSqlServerVerifier` against the instance's
/// CA and identity, never against the IP address dialled.
pub struct CloudSqlConnector {
    instance: ConnectionName,
    ip_type: IpType,
    admin: SqlConnectService,
    login: Option<AccessTokenCredentials>,
    cache: Mutex<Option<CachedConnectionInfo>>,
}

#[derive(Clone)]
struct CachedConnectionInfo {
    ip: String,
    server_name: ServerName<'static>,
    tls: Arc<ClientConfig>,
    valid_until: u64,
}

impl fmt::Debug for CloudSqlConnector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CloudSqlConnector")
            .field("instance", &self.instance)
            .field("ip_type", &self.ip_type)
            .field("iam_database_authentication", &self.login.is_some())
            .finish_non_exhaustive()
    }
}

impl CloudSqlConnector {
    /// Builds a connector using Application Default Credentials for the Cloud SQL Admin API.
    pub async fn new(config: CloudSqlConfig) -> Result<Self, Error> {
        // user ADC tokens keep the scopes granted at login; requesting a scope they were not granted fails
        // with invalid_scope, while the default gcloud ADC already carries cloud-platform for the Admin API
        let admin_credentials = CredentialsBuilder::default()
            .build()
            .map_err(|error| Error::Credentials(error.to_string()))?;
        let admin = SqlConnectService::builder()
            .with_credentials(admin_credentials)
            .build()
            .await
            .map_err(|error| Error::Admin(error.to_string()))?;
        let login = if config.iam_database_authentication {
            Some(
                CredentialsBuilder::default()
                    .with_scopes([SQL_LOGIN_SCOPE])
                    .build_access_token_credentials()
                    .map_err(|error| Error::Credentials(error.to_string()))?,
            )
        } else {
            None
        };
        Ok(Self {
            instance: config.instance,
            ip_type: config.ip_type,
            admin,
            login,
            cache: Mutex::new(None),
        })
    }

    /// Opens one authenticated TLS connection to the Cloud SQL server-side proxy on port 3307.
    ///
    /// The returned stream still has the database's native protocol untouched. A database driver must perform
    /// its normal MySQL or PostgreSQL startup/handshake inside it.
    pub async fn connect(&self) -> Result<CloudSqlStream, Error> {
        let info = self.connection_info().await?;
        let tcp = TcpStream::connect((info.ip.as_str(), SERVER_PROXY_PORT))
            .await
            .map_err(Error::Io)?;
        TlsConnector::from(info.tls)
            .connect(info.server_name, tcp)
            .await
            .map_err(Error::from)
    }

    async fn connection_info(&self) -> Result<CachedConnectionInfo, Error> {
        let now = unix_seconds();
        if let Some(cached) = self.cache.lock().await.as_ref()
            && cached.valid_until > now
        {
            return Ok(cached.clone());
        }

        let settings = self
            .admin
            .get_connect_settings()
            .set_project(&self.instance.project)
            .set_instance(&self.instance.instance)
            .send()
            .await
            .map_err(|error| Error::Admin(error.to_string()))?;
        self.instance.check_region(&settings.region)?;

        let expected = match self.ip_type {
            IpType::Public => SqlIpAddressType::Primary,
            IpType::Private => SqlIpAddressType::Private,
        };
        let ip = settings
            .ip_addresses
            .iter()
            .find(|mapping| mapping.r#type == expected && !mapping.ip_address.is_empty())
            .map(|mapping| mapping.ip_address.clone())
            .ok_or(Error::MissingIp {
                instance: self.instance.clone(),
                ip_type: self.ip_type,
            })?;

        let verifier = CloudSqlServerVerifier::from_connect_settings(&self.instance, &settings)?;
        // the name is sent as SNI only; an IP address sends none, as Google's connectors do without a DNS name
        let server_name = verifier.server_name().map_or_else(|| ip.clone(), str::to_owned);
        let server_name =
            ServerName::try_from(server_name.clone()).map_err(|_| Error::InvalidServerName(server_name))?;

        let key_pair = RsaKeyPair::generate(KeySize::Rsa2048).map_err(|error| Error::Crypto(error.to_string()))?;
        let public_der = key_pair
            .public_key()
            .as_der()
            .map_err(|error| Error::Crypto(error.to_string()))?;
        let public_pem = encode_pem("PUBLIC KEY", public_der.as_ref());
        let private_der = key_pair.as_der().map_err(|error| Error::Crypto(error.to_string()))?;

        let mut request = self
            .admin
            .generate_ephemeral_cert()
            .set_project(&self.instance.project)
            .set_instance(&self.instance.instance)
            .set_public_key(public_pem);
        if let Some(login) = &self.login {
            let token = login
                .access_token()
                .await
                .map_err(|error| Error::Credentials(error.to_string()))?;
            request = request.set_access_token(token.token);
        }
        let response = request.send().await.map_err(|error| Error::Admin(error.to_string()))?;
        let cert = response.ephemeral_cert.ok_or(Error::MissingEphemeralCertificate)?;
        let client_cert = CertificateDer::from_pem_slice(cert.cert.as_bytes())
            .map_err(|error| Error::Certificate(error.to_string()))?
            .into_owned();
        let private_key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(private_der.as_ref().to_vec()));

        // the server-side proxy speaks TLS 1.3, the minimum Google's connectors accept
        let tls = ClientConfig::builder_with_provider(verifier.crypto_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| Error::Tls(error.to_string()))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_client_auth_cert(vec![client_cert], private_key)
            .map_err(|error| Error::Tls(error.to_string()))?;

        let valid_until = cert_expiry_window(cert.expiration_time.as_ref().map(|time| time.seconds()), now);
        let info = CachedConnectionInfo {
            ip,
            server_name,
            tls: Arc::new(tls),
            valid_until,
        };
        *self.cache.lock().await = Some(info.clone());
        Ok(info)
    }
}

/// An in-process loopback listener that relays accepted database connections through `CloudSqlConnector`.
/// This is for drivers such as the pinned `mysql_async`, which cannot accept an already-established stream.
/// The listener exists only on `127.0.0.1` and has no client authentication: any local process can use its
/// connector credentials, including automatic IAM database authentication. Run it only in a trusted environment.
/// The listener ends when the value is closed or dropped.
pub struct CloudSqlBridge {
    addr: SocketAddr,
    task: Option<JoinHandle<()>>,
}

impl CloudSqlBridge {
    /// Starts accepting local plain-TCP database connections and tunnels each one through the connector.
    pub async fn start(connector: Arc<CloudSqlConnector>) -> Result<Self, Error> {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.map_err(Error::Io)?;
        let addr = listener.local_addr().map_err(Error::Io)?;
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    Some(result) = connections.join_next(), if !connections.is_empty() => {
                        if let Err(error) = result
                            && !error.is_cancelled()
                        {
                            tracing::error!(target: LOG_TARGET, %error, "Cloud SQL bridge connection task failed");
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((local, _peer)) => {
                                let connector = Arc::clone(&connector);
                                connections.spawn(async move {
                                    // the driver sees only a closed socket, so the bridge is the one place that
                                    // can tell the caller why the tunnel failed
                                    let mut remote = match connector.connect().await {
                                        Ok(remote) => remote,
                                        Err(error) => {
                                            tracing::error!(
                                                target: LOG_TARGET,
                                                %error,
                                                "Cloud SQL bridge could not open a connection"
                                            );
                                            return;
                                        }
                                    };
                                    let mut local = local;
                                    if let Err(error) = tokio::io::copy_bidirectional(&mut local, &mut remote).await {
                                        tracing::debug!(
                                            target: LOG_TARGET,
                                            %error,
                                            "Cloud SQL bridge connection ended with an error"
                                        );
                                    }
                                });
                            }
                            Err(error) => {
                                tracing::debug!(target: LOG_TARGET, %error, "Cloud SQL bridge listener stopped");
                                break;
                            }
                        }
                    }
                }
            }
            connections.abort_all();
        });
        Ok(Self { addr, task: Some(task) })
    }

    /// The loopback address the bridge listens on.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The loopback port to use in a MySQL or PostgreSQL connection string.
    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Stops accepting connections and aborts all active relays.
    pub async fn close(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for CloudSqlBridge {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Returns a cache deadline at least four minutes before certificate expiry, capped at thirty minutes so an IAM
/// login token is refreshed regularly. Missing, expired, or too-short-lived certificates are not cached.
fn cert_expiry_window(expiration_seconds: Option<i64>, now: u64) -> u64 {
    let Some(expiration) = expiration_seconds.and_then(|seconds| u64::try_from(seconds).ok()) else {
        return now;
    };
    if expiration <= now.saturating_add(240) {
        return now;
    }
    expiration.saturating_sub(240).min(now.saturating_add(1800))
}

/// A TLS handshake that `CloudSqlServerVerifier` rejected becomes its typed rejection; any other I/O error stays as
/// it came.
impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        let rejection = error
            .get_ref()
            .and_then(|inner| inner.downcast_ref::<rustls::Error>())
            .and_then(|tls| match tls {
                rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(other))) => {
                    other.downcast_ref::<ServerVerificationError>()
                }
                _ => None,
            })
            .cloned();
        match rejection {
            Some(rejection) => Self::ServerVerification(rejection),
            None => Self::Io(error),
        }
    }
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs())
}

fn encode_pem(label: &str, der: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut pem = format!("-----BEGIN {label}-----\n");
    for chunk in encoded.as_bytes().chunks(64) {
        // base64 output is ASCII, so every chunk is valid UTF-8.
        pem.push_str(std::str::from_utf8(chunk).unwrap_or_default());
        pem.push('\n');
    }
    pem.push_str(&format!("-----END {label}-----\n"));
    pem
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("Invalid Cloud SQL connection name {0:?}: expected project:region:instance")]
    InvalidConnectionName(String),
    #[error("Invalid Cloud SQL IP type {0:?}: expected public or private")]
    InvalidIpType(String),
    #[error("Google Cloud credentials failed: {0}")]
    Credentials(String),
    #[error("Cloud SQL Admin API failed: {0}")]
    Admin(String),
    #[error("Cloud SQL instance {instance} has no {ip_type:?} IP address")]
    MissingIp { instance: ConnectionName, ip_type: IpType },
    #[error("Cloud SQL instance {instance} is in region {region:?}, not the region its connection name gives")]
    RegionMismatch { instance: ConnectionName, region: String },
    #[error("Cloud SQL instance metadata has no server CA certificate")]
    MissingServerCaCertificate,
    #[error("Cloud SQL certificate request returned no ephemeral certificate")]
    MissingEphemeralCertificate,
    #[error("Invalid Cloud SQL certificate: {0}")]
    Certificate(String),
    #[error("Invalid Cloud SQL server name: {0}")]
    InvalidServerName(String),
    #[error(transparent)]
    ServerVerification(#[from] ServerVerificationError),
    #[error("Cloud SQL TLS failed: {0}")]
    Tls(String),
    #[error("Cloud SQL key generation failed: {0}")]
    Crypto(String),
    #[error("Cloud SQL connection failed: {0}")]
    Io(io::Error),
}
