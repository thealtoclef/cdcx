#![allow(clippy::unwrap_used)]
use std::str::FromStr;

use cdcx_cloud_sql::{ConnectionName, IpType};

#[test]
fn parses_a_cloud_sql_connection_name() {
    let name = ConnectionName::from_str("my-project:us-central1:my-instance").unwrap();
    assert_eq!(name.project, "my-project");
    assert_eq!(name.region, "us-central1");
    assert_eq!(name.instance, "my-instance");
    assert_eq!(name.to_string(), "my-project:us-central1:my-instance");
}

#[test]
fn rejects_malformed_connection_names() {
    for value in [
        "",
        "project:region",
        "project:region:instance:extra",
        "project::instance",
        "project:region:",
    ] {
        assert!(ConnectionName::from_str(value).is_err(), "{value:?} should be rejected");
    }
}

#[test]
fn parses_explicit_ip_types() {
    assert_eq!(IpType::from_str("public").unwrap(), IpType::Public);
    assert_eq!(IpType::from_str("private").unwrap(), IpType::Private);
    assert!(IpType::from_str("psc").is_err());
}
