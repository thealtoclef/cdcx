//! Postgres COPY text row parsing, ported from supabase/etl
//! (`crates/etl/src/postgres/codec/table_row.rs` at commit 7fff9d7b, Apache-2.0, Copyright Supabase).
//! Changed for cdcx: fields go to a callback as unescaped text, for conversion in bulk with the change reader's
//! decoder, the scan is a plain byte scan, and errors are plain messages.

/// Largest unescape buffer kept between rows, so one oversized field does not pin its capacity for the copy.
const MAX_RETAINED_FIELD_BUFFER_BYTES: usize = 1024 * 1024;

/// Splits one COPY text row (tab-separated fields ending in a newline) into its `field_count` fields: `None` for
/// the null marker `\N`, the unescaped text otherwise. `buffer` is scratch space for escaped fields; pass the same
/// one for every row of a copy.
pub(crate) fn split_copy_row(
    row: &[u8],
    field_count: usize,
    buffer: &mut String,
    mut field: impl FnMut(Option<&str>),
) -> Result<(), String> {
    let text = std::str::from_utf8(row).map_err(|e| format!("COPY row is not UTF-8: {e}"))?;
    let bytes = text.as_bytes();
    buffer.clear();
    let mut pos = 0;
    let mut count = 0;
    loop {
        let field_start = pos;
        // copy escapes are ASCII, so these offsets stay on UTF-8 boundaries
        let mut literal_start = field_start;
        let mut escaped = false;
        let (field_end, last) = loop {
            let Some(offset) = bytes[pos..].iter().position(|&b| matches!(b, b'\t' | b'\n' | b'\\')) else {
                return Err("COPY row is not terminated by a newline".to_owned());
            };
            let special = pos + offset;
            if escaped && special > literal_start {
                buffer.push_str(&text[literal_start..special]);
            }
            match bytes[special] {
                b'\t' => {
                    pos = special + 1;
                    break (special, false);
                }
                b'\n' => {
                    pos = special + 1;
                    break (special, true);
                }
                _ => {
                    if !escaped {
                        buffer.push_str(&text[field_start..special]);
                        escaped = true;
                    }
                    pos = special + 1;
                    let Some(next) = text[pos..].chars().next() else {
                        return Err("COPY row ends inside an escape".to_owned());
                    };
                    buffer.push(match next {
                        'b' => '\u{8}',
                        'f' => '\u{c}',
                        'n' => '\n',
                        'r' => '\r',
                        't' => '\t',
                        'v' => '\u{b}',
                        // any other character is kept without its backslash
                        other => other,
                    });
                    pos += next.len_utf8();
                    literal_start = pos;
                }
            }
        };
        count += 1;
        if count > field_count {
            return Err(format!("COPY row has more than {field_count} fields"));
        }
        let raw = &text[field_start..field_end];
        // Postgres matches the null marker before removing backslashes, so `\\N` is the text `\N`
        if raw == "\\N" {
            field(None);
        } else if escaped {
            field(Some(buffer.as_str()));
        } else {
            field(Some(raw));
        }
        if escaped {
            buffer.clear();
        }
        if last {
            break;
        }
    }
    if pos != bytes.len() {
        return Err("COPY row continues after its newline".to_owned());
    }
    if count != field_count {
        return Err(format!("COPY row has {count} fields, but the table has {field_count}"));
    }
    if buffer.capacity() > MAX_RETAINED_FIELD_BUFFER_BYTES {
        *buffer = String::new();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(row: &str, count: usize) -> Result<Vec<Option<String>>, String> {
        let mut buffer = String::new();
        let mut out = Vec::new();
        split_copy_row(row.as_bytes(), count, &mut buffer, |field| {
            out.push(field.map(str::to_owned))
        })?;
        Ok(out)
    }

    #[test]
    fn splits_fields_and_null_markers() {
        assert_eq!(
            fields("1\t\\N\t\tx\n", 4).unwrap(),
            [Some("1".to_owned()), None, Some(String::new()), Some("x".to_owned())]
        );
    }

    #[test]
    fn unescapes_postgres_escape_sequences() {
        assert_eq!(
            fields("a\\tb\\nc\\\\d\t\\\\N\t\\b\\f\\r\\v\tcaf\u{e9}\\\\x\n", 4).unwrap(),
            [
                Some("a\tb\nc\\d".to_owned()),
                Some("\\N".to_owned()),
                Some("\u{8}\u{c}\r\u{b}".to_owned()),
                Some("caf\u{e9}\\x".to_owned()),
            ]
        );
    }

    #[test]
    fn keeps_a_reused_buffer_from_leaking_between_rows() {
        let mut buffer = String::new();
        let mut out = Vec::new();
        for row in ["a\\tb\n", "plain\n"] {
            split_copy_row(row.as_bytes(), 1, &mut buffer, |f| out.push(f.map(str::to_owned))).unwrap();
        }
        assert_eq!(out, [Some("a\tb".to_owned()), Some("plain".to_owned())]);
    }

    #[test]
    fn rejects_malformed_rows() {
        assert!(fields("1\t2", 2).unwrap_err().contains("not terminated"));
        assert!(fields("1\t2\n", 3).unwrap_err().contains("2 fields"));
        assert!(fields("1\t2\t3\n", 2).unwrap_err().contains("more than 2"));
        assert!(fields("1\\", 1).unwrap_err().contains("escape"));
        assert!(fields("1\n2\n", 1).unwrap_err().contains("after its newline"));
        let invalid = [b'a', 0xff, b'\n'];
        let mut buffer = String::new();
        assert!(
            split_copy_row(&invalid, 1, &mut buffer, |_| {})
                .unwrap_err()
                .contains("UTF-8")
        );
    }
}
