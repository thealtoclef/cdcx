use std::fmt;
use std::sync::Arc;

use google_cloud_sql_v1::model::ConnectSettings;
use google_cloud_sql_v1::model::connect_settings::CaMode;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{verify_server_cert_signed_by_trust_anchor, verify_server_name};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::ParsedCertificate;
use rustls::{CertificateError, DigitallySignedStruct, OtherError, RootCertStore, SignatureScheme};
use thiserror::Error as ThisError;
use x509_parser::certificate::X509Certificate;
use x509_parser::extensions::GeneralName;
use x509_parser::prelude::FromDer as _;

use crate::{ConnectionName, Error};

/// Verifies a Cloud SQL server certificate the way Google's official connectors do.
///
/// The certificate must chain to the instance's server CA from `connectSettings`. Its identity is then checked
/// by the instance's CA mode, never against the address dialled:
///
/// - Every mode accepts a subject alternative name matching one of the instance's `dnsNames` or its `dnsName`.
/// - The legacy per-instance CA (`GOOGLE_MANAGED_INTERNAL_CA`, or no mode) also accepts a Subject CN equal to
///   `project:instance`. That CA signs certificates for this one instance only, and its certificates often carry
///   a SAN that the metadata does not list.
/// - A shared CA (`GOOGLE_MANAGED_CAS_CA`, `CUSTOMER_MANAGED_CAS_CA`, or a mode added later) signs certificates
///   for many instances, so only a SAN match is accepted.
#[derive(Debug)]
pub struct CloudSqlServerVerifier {
    instance: ConnectionName,
    authority: CertificateAuthority,
    dns_names: Vec<String>,
    roots: RootCertStore,
    provider: Arc<CryptoProvider>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CertificateAuthority {
    Instance,
    Shared,
}

impl CloudSqlServerVerifier {
    /// Builds the verifier for `instance` from its `connectSettings`. Fails when a DNS name is not a valid server
    /// name, or when a shared CA has no DNS name to verify against, before any connection is attempted.
    pub fn from_connect_settings(instance: &ConnectionName, settings: &ConnectSettings) -> Result<Self, Error> {
        let server_ca = settings
            .server_ca_cert
            .as_ref()
            .map(|cert| cert.cert.as_str())
            .filter(|cert| !cert.is_empty())
            .ok_or(Error::MissingServerCaCertificate)?;
        let mut roots = RootCertStore::empty();
        for certificate in CertificateDer::pem_slice_iter(server_ca.as_bytes()) {
            roots
                .add(certificate.map_err(|error| Error::Certificate(error.to_string()))?)
                .map_err(|error| Error::Certificate(error.to_string()))?;
        }
        if roots.is_empty() {
            return Err(Error::Certificate("server CA has no PEM certificate".to_owned()));
        }
        let authority = match settings.server_ca_mode {
            CaMode::Unspecified | CaMode::GoogleManagedInternalCa => CertificateAuthority::Instance,
            _ => CertificateAuthority::Shared,
        };
        let mut dns_names = Vec::new();
        for name in settings
            .dns_names
            .iter()
            .map(|mapping| mapping.name.as_str())
            .chain([settings.dns_name.as_str()])
        {
            let name = normalize_dns_name(name);
            if name.is_empty() || dns_names.contains(&name) {
                continue;
            }
            if !matches!(ServerName::try_from(name.as_str()), Ok(ServerName::DnsName(_))) {
                return Err(Error::InvalidServerName(name));
            }
            dns_names.push(name);
        }
        if authority == CertificateAuthority::Shared && dns_names.is_empty() {
            return Err(Error::ServerVerification(ServerVerificationError::MissingDnsName {
                instance: instance.clone(),
            }));
        }
        Ok(Self {
            instance: instance.clone(),
            authority,
            dns_names,
            roots,
            provider: Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
        })
    }

    /// The DNS name to send as TLS SNI: the first of `dnsNames`, else `dnsName`, else none.
    pub fn server_name(&self) -> Option<&str> {
        self.dns_names.first().map(String::as_str)
    }

    pub(crate) fn crypto_provider(&self) -> Arc<CryptoProvider> {
        Arc::clone(&self.provider)
    }

    fn verify_identity(
        &self,
        end_entity: &CertificateDer<'_>,
        cert: &ParsedCertificate<'_>,
    ) -> Result<(), ServerVerificationError> {
        // every name was checked to be a DNS name when the verifier was built
        let matches_dns_name = self
            .dns_names
            .iter()
            .any(|name| ServerName::try_from(name.as_str()).is_ok_and(|name| verify_server_name(cert, &name).is_ok()));
        if matches_dns_name {
            return Ok(());
        }
        let subject = read_subject(end_entity).map_err(|reason| ServerVerificationError::Unreadable {
            instance: self.instance.clone(),
            reason,
        })?;
        let expected_common_name = format!("{}:{}", self.instance.project, self.instance.instance);
        if self.authority == CertificateAuthority::Instance
            && subject.common_name.as_deref() == Some(expected_common_name.as_str())
        {
            return Ok(());
        }
        let mut expected = Vec::new();
        if !self.dns_names.is_empty() {
            expected.push(format!("a SAN in {:?}", self.dns_names));
        }
        if self.authority == CertificateAuthority::Instance {
            expected.push(format!("CN {expected_common_name:?}"));
        }
        Err(ServerVerificationError::IdentityMismatch {
            instance: self.instance.clone(),
            expected: expected.join(" or "),
            found: subject.to_string(),
        })
    }

    fn reject(error: ServerVerificationError) -> rustls::Error {
        rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(Arc::new(error))))
    }
}

impl ServerCertVerifier for CloudSqlServerVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let cert = ParsedCertificate::try_from(end_entity).map_err(|error| {
            Self::reject(ServerVerificationError::Unreadable {
                instance: self.instance.clone(),
                reason: error.to_string(),
            })
        })?;
        verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )
        .map_err(|error| {
            Self::reject(ServerVerificationError::Chain {
                instance: self.instance.clone(),
                reason: error.to_string(),
            })
        })?;
        self.verify_identity(end_entity, &cert).map_err(Self::reject)?;
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

/// Why a Cloud SQL server certificate was rejected.
#[derive(Clone, Debug, ThisError, PartialEq)]
pub enum ServerVerificationError {
    #[error(
        "Cloud SQL server certificate for {instance} failed verification against the instance's server CA: {reason}"
    )]
    Chain { instance: ConnectionName, reason: String },
    #[error("Cloud SQL server certificate does not identify instance {instance}: expected {expected}, found {found}")]
    IdentityMismatch {
        instance: ConnectionName,
        expected: String,
        found: String,
    },
    #[error("Cloud SQL instance {instance} uses a shared server CA but its metadata has no DNS name to verify against")]
    MissingDnsName { instance: ConnectionName },
    #[error("Cloud SQL server certificate for {instance} is unreadable: {reason}")]
    Unreadable { instance: ConnectionName, reason: String },
}

struct Subject {
    common_name: Option<String>,
    dns_names: Vec<String>,
}

impl fmt::Display for Subject {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.common_name {
            Some(common_name) => write!(formatter, "CN {common_name:?}")?,
            None => write!(formatter, "no CN")?,
        }
        write!(formatter, " and SANs {:?}", self.dns_names)
    }
}

fn read_subject(der: &CertificateDer<'_>) -> Result<Subject, String> {
    let (_, cert) = X509Certificate::from_der(der.as_ref()).map_err(|error| error.to_string())?;
    let common_name = match cert.subject().iter_common_name().next() {
        Some(attribute) => Some(attribute.as_str().map_err(|error| error.to_string())?.to_owned()),
        None => None,
    };
    let dns_names = cert
        .subject_alternative_name()
        .map_err(|error| error.to_string())?
        .map(|extension| {
            extension
                .value
                .general_names
                .iter()
                .filter_map(|name| match name {
                    GeneralName::DNSName(name) => Some((*name).to_owned()),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Subject { common_name, dns_names })
}

/// Drops one trailing root dot and lowercases, since DNS names compare case-insensitively.
fn normalize_dns_name(name: &str) -> String {
    name.trim()
        .strip_suffix('.')
        .unwrap_or(name.trim())
        .to_ascii_lowercase()
}
