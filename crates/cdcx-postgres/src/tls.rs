//! TLS for Postgres connections on rustls, configured by the connection string's libpq settings. The stream
//! adapter follows tokio-postgres-rustls (https://github.com/jbg/tokio-postgres-rustls, MIT, Copyright Jasper
//! Hugo), which is built against crates.io tokio-postgres and so cannot serve the replication fork's traits.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{WebPkiSupportedAlgorithms, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, InvalidDnsNameError, PrivateKeyDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_postgres::Config;
use tokio_postgres::config::SslMode;
use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect, TlsStream};

use crate::{Error, Result};

/// How the server's certificate is checked, from `sslmode` and `sslrootcert` as libpq reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verification {
    /// `prefer` and `require` without a root certificate: encrypted, the certificate is not checked
    None,
    /// `verify-ca`, and `require` with a root certificate: the chain must lead to the root certificate
    Chain,
    /// `verify-full`: the chain, and the certificate must name the host
    Full,
}

/// The TLS connector for a connection's settings: `sslmode`, `sslrootcert` and the client certificate in `sslcert`
/// and `sslkey`. `verify-ca` and `verify-full` need `sslrootcert`; no system certificate store is read.
pub(crate) fn make_tls(config: &Config) -> Result<MakeRustlsConnect> {
    let root = config.get_ssl_root_cert();
    let verification = match (config.get_ssl_mode(), root) {
        (SslMode::VerifyFull, _) => Verification::Full,
        (SslMode::VerifyCa, _) | (SslMode::Require, Some(_)) => Verification::Chain,
        _ => Verification::None,
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier: Arc<dyn ServerCertVerifier> = match (verification, root) {
        (Verification::None, _) => Arc::new(AcceptAnyCertificate {
            algorithms: provider.signature_verification_algorithms,
        }),
        (_, None) => {
            return Err(Error::TlsConfig {
                message: "sslmode verify-ca and verify-full need the server's root certificate in sslrootcert"
                    .to_owned(),
            });
        }
        (verification, Some(root)) => {
            let webpki =
                WebPkiServerVerifier::builder_with_provider(Arc::new(read_roots(root)?), Arc::clone(&provider))
                    .build()
                    .map_err(|e| Error::TlsConfig {
                        message: format!("building the certificate verifier: {e}"),
                    })?;
            match verification {
                Verification::Full => webpki,
                _ => Arc::new(IgnoreHostName(webpki)),
            }
        }
    };
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::TlsConfig {
            message: format!("choosing TLS versions: {e}"),
        })?
        .dangerous()
        .with_custom_certificate_verifier(verifier);
    let config = match (config.get_ssl_cert(), config.get_ssl_key()) {
        (None, None) => builder.with_no_client_auth(),
        (Some(cert), Some(key)) => {
            let chain = read_certificates(cert, "sslcert")?;
            let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| Error::TlsConfig {
                message: format!("sslkey holds no PEM private key: {e}"),
            })?;
            builder
                .with_client_auth_cert(chain, key)
                .map_err(|e| Error::TlsConfig {
                    message: format!("sslcert and sslkey do not make a client certificate: {e}"),
                })?
        }
        _ => {
            return Err(Error::TlsConfig {
                message: "a client certificate needs both sslcert and sslkey".to_owned(),
            });
        }
    };
    Ok(MakeRustlsConnect(Arc::new(config)))
}

fn read_roots(pem: &[u8]) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for certificate in read_certificates(pem, "sslrootcert")? {
        roots.add(certificate).map_err(|e| Error::TlsConfig {
            message: format!("sslrootcert holds an unusable certificate: {e}"),
        })?;
    }
    Ok(roots)
}

fn read_certificates(pem: &[u8], setting: &str) -> Result<Vec<CertificateDer<'static>>> {
    let certificates = CertificateDer::pem_slice_iter(pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| Error::TlsConfig {
            message: format!("{setting} is not PEM: {e}"),
        })?;
    if certificates.is_empty() {
        return Err(Error::TlsConfig {
            message: format!("{setting} holds no certificate"),
        });
    }
    Ok(certificates)
}

/// `verify-ca`: the full check but for the host name.
#[derive(Debug)]
struct IgnoreHostName(Arc<WebPkiServerVerifier>);

impl ServerCertVerifier for IgnoreHostName {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        match self
            .0
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
        {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            verified => verified,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// `prefer` and `require` without a root certificate, as libpq does: any certificate, though the handshake's
/// signatures are still checked.
#[derive(Debug)]
struct AcceptAnyCertificate {
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for AcceptAnyCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// Makes a TLS session per connection, for the host the connection names; whether the certificate and the host are
/// checked depends on `sslmode`.
#[derive(Clone)]
pub(crate) struct MakeRustlsConnect(Arc<ClientConfig>);

impl<S> MakeTlsConnect<S> for MakeRustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsStream<S>;
    type TlsConnect = RustlsConnect;
    type Error = InvalidDnsNameError;

    // the driver passes an empty host for a Unix socket or a bare hostaddr, and then never starts TLS: it fails a
    // connection that needs TLS without a host name, and connects one that does not without TLS
    fn make_tls_connect(&mut self, host: &str) -> std::result::Result<RustlsConnect, InvalidDnsNameError> {
        let server_name = match host {
            "" => None,
            host => Some(ServerName::try_from(host.to_owned())?),
        };
        Ok(RustlsConnect {
            config: Arc::clone(&self.0),
            server_name,
        })
    }
}

pub(crate) struct RustlsConnect {
    config: Arc<ClientConfig>,
    server_name: Option<ServerName<'static>>,
}

impl<S> TlsConnect<S> for RustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = RustlsStream<S>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<RustlsStream<S>>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        let connector = tokio_rustls::TlsConnector::from(self.config);
        Box::pin(async move {
            let server_name = self.server_name.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "A TLS connection needs a host name to check",
                )
            })?;
            connector
                .connect(server_name, stream)
                .await
                .map(|stream| RustlsStream(Box::new(stream)))
        })
    }
}

pub(crate) struct RustlsStream<S>(Box<tokio_rustls::client::TlsStream<S>>);

impl<S> TlsStream for RustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // SCRAM channel binding needs the certificate's hash by its signature algorithm; without it, a connection
    // string that requires channel binding fails to connect instead of connecting without it
    fn channel_binding(&self) -> ChannelBinding {
        ChannelBinding::none()
    }
}

impl<S> AsyncRead for RustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_read(cx, buf)
    }
}

impl<S> AsyncWrite for RustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.0).poll_shutdown(cx)
    }
}
