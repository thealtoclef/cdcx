#![allow(clippy::unwrap_used)]

use cdcx_postgres::Lsn;

#[test]
fn formats_and_parses_the_postgres_notation() {
    let lsn: Lsn = "16/B374D848".parse().unwrap();
    assert_eq!(lsn.as_u64(), 0x16_B374_D848);
    assert_eq!(lsn.to_string(), "16/B374D848");
    assert_eq!(Lsn::from(0).to_string(), "0/0");
}

#[test]
fn rejects_malformed_lsn() {
    for text in ["", "16", "16/", "/1", "G/1", "1/2/3", "100000000/0"] {
        let err = text.parse::<Lsn>().unwrap_err();
        assert!(err.to_string().contains(text), "{text}: {err}");
    }
}

#[test]
fn serializes_as_a_string() {
    let lsn = Lsn::from(0x16_B374_D848);
    let json = serde_json::to_string(&lsn).unwrap();
    assert_eq!(json, "\"16/B374D848\"");
    assert_eq!(serde_json::from_str::<Lsn>(&json).unwrap(), lsn);
}

#[test]
fn orders_by_wal_position() {
    assert!("1/0".parse::<Lsn>().unwrap() > "0/FFFFFFFF".parse::<Lsn>().unwrap());
}
