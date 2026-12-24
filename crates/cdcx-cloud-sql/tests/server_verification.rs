#![allow(clippy::unwrap_used, clippy::expect_used)]
use std::str::FromStr;
use std::sync::Arc;

use cdcx_cloud_sql::{CloudSqlServerVerifier, ConnectionName, Error, ServerVerificationError};
use google_cloud_sql_v1::model::connect_settings::CaMode;
use google_cloud_sql_v1::model::{ConnectSettings, DnsNameMapping, SslCert};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair};
use rustls::client::danger::ServerCertVerifier as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{CertificateError, ClientConfig, OtherError, ServerConfig};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const INSTANCE: &str = "my-project:asia-southeast1:my-instance";
const INSTANCE_CN: &str = "my-project:my-instance";
const REGIONAL_SAN: &str = "0a1b2c3d4e5f.asia-southeast1.sql.goog";
const GLOBAL_PSA_NAME: &str = "0a1b2c3d4e5f.my-project-scope.global.sql-psa.goog.";

struct TestCa {
    issuer: CertifiedIssuer<'static, KeyPair>,
}

impl TestCa {
    fn new() -> Self {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(DnType::CommonName, "Test Cloud SQL Server CA");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let issuer = CertifiedIssuer::self_signed(params, KeyPair::generate().unwrap()).unwrap();
        Self { issuer }
    }

    fn pem(&self) -> String {
        self.issuer.pem()
    }

    fn server_cert(&self, common_name: &str, sans: &[&str]) -> CertificateDer<'static> {
        let mut params = CertificateParams::new(sans.iter().map(|san| (*san).to_owned()).collect::<Vec<_>>()).unwrap();
        params.distinguished_name.push(DnType::CommonName, common_name);
        let key = KeyPair::generate().unwrap();
        params.signed_by(&key, &self.issuer).unwrap().der().clone()
    }
}

fn settings(ca: &TestCa, mode: CaMode) -> ConnectSettings {
    ConnectSettings::new()
        .set_region("asia-southeast1")
        .set_server_ca_cert(SslCert::new().set_cert(ca.pem()))
        .set_server_ca_mode(mode)
}

fn verifier(settings: &ConnectSettings) -> CloudSqlServerVerifier {
    CloudSqlServerVerifier::from_connect_settings(&ConnectionName::from_str(INSTANCE).unwrap(), settings).unwrap()
}

fn verify(verifier: &CloudSqlServerVerifier, cert: &CertificateDer<'_>) -> Result<(), ServerVerificationError> {
    // the selected address is never used as the identity; pass one the certificate cannot match
    let address = ServerName::try_from("10.20.30.40").unwrap();
    match verifier.verify_server_cert(cert, &[], &address, &[], UnixTime::now()) {
        Ok(_) => Ok(()),
        Err(rustls::Error::InvalidCertificate(CertificateError::Other(OtherError(error)))) => Err(error
            .downcast_ref::<ServerVerificationError>()
            .expect("a Cloud SQL verification error")
            .clone()),
        Err(error) => panic!("unexpected rustls error: {error}"),
    }
}

#[test]
fn verifies_an_internal_ca_certificate_by_its_common_name_without_dns_names() {
    let ca = TestCa::new();
    let verifier = verifier(&settings(&ca, CaMode::GoogleManagedInternalCa));
    verify(&verifier, &ca.server_cert(INSTANCE_CN, &[REGIONAL_SAN])).unwrap();
    assert_eq!(verifier.server_name(), None);
}

#[test]
fn verifies_an_internal_ca_certificate_by_its_common_name_when_dns_names_do_not_match() {
    let ca = TestCa::new();
    let settings =
        settings(&ca, CaMode::GoogleManagedInternalCa).set_dns_names([DnsNameMapping::new().set_name(GLOBAL_PSA_NAME)]);
    let verifier = verifier(&settings);
    verify(&verifier, &ca.server_cert(INSTANCE_CN, &[REGIONAL_SAN])).unwrap();
    assert_eq!(
        verifier.server_name(),
        Some("0a1b2c3d4e5f.my-project-scope.global.sql-psa.goog")
    );
}

#[test]
fn verifies_a_certificate_whose_san_matches_a_dns_names_entry() {
    let ca = TestCa::new();
    let settings = settings(&ca, CaMode::GoogleManagedCasCa).set_dns_names([
        DnsNameMapping::new().set_name(GLOBAL_PSA_NAME),
        DnsNameMapping::new().set_name(format!("{REGIONAL_SAN}.")),
    ]);
    verify(&verifier(&settings), &ca.server_cert("unrelated", &[REGIONAL_SAN])).unwrap();
}

#[test]
fn verifies_a_certificate_whose_san_matches_the_dns_name() {
    let ca = TestCa::new();
    let settings = settings(&ca, CaMode::GoogleManagedCasCa).set_dns_name(format!("{REGIONAL_SAN}."));
    let verifier = verifier(&settings);
    verify(&verifier, &ca.server_cert("unrelated", &[REGIONAL_SAN])).unwrap();
    assert_eq!(verifier.server_name(), Some(REGIONAL_SAN));
}

#[test]
fn rejects_an_internal_ca_certificate_for_another_instance() {
    let ca = TestCa::new();
    let verifier = verifier(&settings(&ca, CaMode::GoogleManagedInternalCa).set_dns_name(REGIONAL_SAN));
    let error = verify(
        &verifier,
        &ca.server_cert("my-project:other-instance", &["other.asia-southeast1.sql.goog"]),
    )
    .unwrap_err();
    let ServerVerificationError::IdentityMismatch {
        instance,
        expected,
        found,
    } = &error
    else {
        panic!("expected an identity mismatch, got {error:?}");
    };
    assert_eq!(instance.to_string(), INSTANCE);
    assert!(
        expected.contains(REGIONAL_SAN) && expected.contains(INSTANCE_CN),
        "{expected}"
    );
    assert!(found.contains("my-project:other-instance"), "{found}");
}

#[test]
fn rejects_a_cas_certificate_matching_only_by_common_name() {
    let ca = TestCa::new();
    let verifier = verifier(&settings(&ca, CaMode::GoogleManagedCasCa).set_dns_name("mine.asia-southeast1.sql.goog"));
    let error = verify(&verifier, &ca.server_cert(INSTANCE_CN, &[REGIONAL_SAN])).unwrap_err();
    assert!(
        matches!(error, ServerVerificationError::IdentityMismatch { .. }),
        "{error:?}"
    );
}

#[test]
fn rejects_a_shared_ca_instance_without_a_dns_name_before_connecting() {
    let ca = TestCa::new();
    for mode in [CaMode::GoogleManagedCasCa, CaMode::CustomerManagedCasCa] {
        let error = CloudSqlServerVerifier::from_connect_settings(
            &ConnectionName::from_str(INSTANCE).unwrap(),
            &settings(&ca, mode),
        )
        .unwrap_err();
        assert!(
            matches!(
                error,
                Error::ServerVerification(ServerVerificationError::MissingDnsName { .. })
            ),
            "{error:?}"
        );
    }
}

#[test]
fn rejects_metadata_with_a_dns_name_that_is_not_a_server_name() {
    let ca = TestCa::new();
    let settings = settings(&ca, CaMode::GoogleManagedInternalCa)
        .set_dns_names([DnsNameMapping::new().set_name("not a dns name")]);
    let error = CloudSqlServerVerifier::from_connect_settings(&ConnectionName::from_str(INSTANCE).unwrap(), &settings)
        .unwrap_err();
    assert!(matches!(error, Error::InvalidServerName(_)), "{error:?}");
}

#[test]
fn rejects_a_certificate_from_another_ca() {
    let ca = TestCa::new();
    let other = TestCa::new();
    let verifier = verifier(&settings(&ca, CaMode::GoogleManagedInternalCa));
    let error = verify(&verifier, &other.server_cert(INSTANCE_CN, &[REGIONAL_SAN])).unwrap_err();
    assert!(matches!(error, ServerVerificationError::Chain { .. }), "{error:?}");
}

#[test]
fn rejects_metadata_for_another_region() {
    let instance = ConnectionName::from_str(INSTANCE).unwrap();
    instance.check_region("asia-southeast1").unwrap();
    let error = instance.check_region("us-central1").unwrap_err();
    assert!(matches!(error, Error::RegionMismatch { .. }), "{error:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn returns_a_rejected_handshake_as_its_typed_verification_error() {
    let ca = TestCa::new();
    let server_key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec!["other.asia-southeast1.sql.goog".to_owned()]).unwrap();
    params
        .distinguished_name
        .push(DnType::CommonName, "my-project:other-instance");
    let server_cert = params.signed_by(&server_key, &ca.issuer).unwrap().der().clone();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_config = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![server_cert],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server_key.serialize_der())),
        )
        .unwrap();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let _ = TlsAcceptor::from(Arc::new(server_config)).accept(tcp).await;
    });

    let verifier = verifier(&settings(&ca, CaMode::GoogleManagedInternalCa));
    let client_config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    let tcp = TcpStream::connect(address).await.unwrap();
    let handshake = TlsConnector::from(Arc::new(client_config))
        .connect(ServerName::try_from("10.20.30.40").unwrap(), tcp)
        .await
        .unwrap_err();
    server.await.unwrap();

    let error = Error::from(handshake);
    assert!(
        matches!(
            error,
            Error::ServerVerification(ServerVerificationError::IdentityMismatch { .. })
        ),
        "{error:?}"
    );
}
