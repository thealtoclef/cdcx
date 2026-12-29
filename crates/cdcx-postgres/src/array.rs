//! Postgres array literal parsing, ported from supabase/etl
//! (`etl/src/postgres/codec/text.rs` at commit 91e207e0, Apache-2.0, Copyright Supabase).
//! Changed for cdcx: elements go to a callback as text, for conversion in bulk, the delimiter is the element
//! type's, errors are plain messages, and a multidimensional array is its own error, found before any element.

/// Splits a one-dimensional array literal (`{1,NULL,"a b"}`, optionally prefixed with bounds such as `[0:1]=`)
/// into its elements: `None` for an unquoted NULL, unquoted and unescaped text otherwise. The delimiter is the
/// element type's `typdelim`: a comma for every built-in type except `box`, which uses a semicolon. A
/// multidimensional array is found before any element is given.
pub(crate) fn split_array(text: &str, delimiter: u8, mut element: impl FnMut(Option<&str>)) -> Result<(), ArrayError> {
    let text = strip_bounds_prefix(text)?;
    if text.len() < 2 || !text.starts_with('{') || !text.ends_with('}') {
        return Err(ArrayError::Malformed(format!("Array {text} is not enclosed in braces")));
    }
    // Postgres writes the elements of a multidimensional array as arrays themselves, and no element of a
    // one-dimensional one starts with an unquoted brace
    if text.starts_with("{{") {
        return Err(ArrayError::Multidimensional);
    }
    let body = &text[1..text.len() - 1];
    if body.is_empty() {
        return Ok(());
    }
    let bytes = body.as_bytes();
    // quoted or escaped elements are decoded into this buffer; plain ones borrow from `body`
    let mut buffer = String::new();
    let mut pos = 0;
    loop {
        let element_start = pos;
        // quotes, escapes and delimiters are ASCII, so these offsets stay on UTF-8 boundaries
        let mut literal_start = element_start;
        let mut buffered = false;
        let mut in_quotes = false;
        let mut quoted = false;
        let element_end = loop {
            let Some(&byte) = bytes.get(pos) else {
                break pos;
            };
            match byte {
                b'"' | b'\\' => {
                    if !buffered {
                        buffer.clear();
                        buffered = true;
                    }
                    buffer.push_str(&body[literal_start..pos]);
                    pos += 1;
                    if byte == b'"' {
                        quoted |= !in_quotes;
                        in_quotes = !in_quotes;
                    } else {
                        // the escaped character is kept as is, even a quote, a delimiter or a non-ASCII character
                        let escaped = body[pos..]
                            .chars()
                            .next()
                            .ok_or_else(|| ArrayError::Malformed(format!("Array {text} ends inside an escape")))?;
                        buffer.push(escaped);
                        pos += escaped.len_utf8();
                    }
                    literal_start = pos;
                }
                // the outer braces are gone, and a nested array was found above
                b'{' | b'}' if !in_quotes => {
                    return Err(ArrayError::Malformed(format!("Array {text} has an unquoted brace")));
                }
                byte if byte == delimiter && !in_quotes => break pos,
                _ => pos += 1,
            }
        };
        if in_quotes {
            return Err(ArrayError::Malformed(format!("Array {text} has an unterminated quote")));
        }
        let value = if buffered {
            buffer.push_str(&body[literal_start..element_end]);
            buffer.as_str()
        } else {
            &body[element_start..element_end]
        };
        // an unquoted NULL is a null element, a quoted "NULL" is text
        if !quoted && value.eq_ignore_ascii_case("null") {
            element(None);
        } else {
            element(Some(value));
        }
        if element_end == bytes.len() {
            return Ok(());
        }
        pos = element_end + 1;
    }
}

/// Postgres prefixes an array with its bounds when a lower bound is not 1 (`[0:1]={7,8}`). The elements keep their
/// order and the bounds are dropped; more than one bounds group means a multidimensional array.
fn strip_bounds_prefix(text: &str) -> Result<&str, ArrayError> {
    fn skip_integer(bytes: &[u8], mut index: usize) -> Option<usize> {
        if bytes.get(index) == Some(&b'-') {
            index += 1;
        }
        let digits_start = index;
        while matches!(bytes.get(index), Some(b'0'..=b'9')) {
            index += 1;
        }
        (index > digits_start).then_some(index)
    }

    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'[') {
        return Ok(text);
    }
    let malformed = || ArrayError::Malformed(format!("Array {text} has a malformed bounds prefix"));
    let mut groups = 0usize;
    let mut index = 0usize;
    while bytes.get(index) == Some(&b'[') {
        let after_lower = skip_integer(bytes, index + 1).ok_or_else(malformed)?;
        if bytes.get(after_lower) != Some(&b':') {
            return Err(malformed());
        }
        let after_upper = skip_integer(bytes, after_lower + 1).ok_or_else(malformed)?;
        if bytes.get(after_upper) != Some(&b']') {
            return Err(malformed());
        }
        index = after_upper + 1;
        groups += 1;
    }
    if bytes.get(index) != Some(&b'=') {
        return Err(malformed());
    }
    if groups > 1 {
        return Err(ArrayError::Multidimensional);
    }
    text.get(index + 1..).ok_or_else(malformed)
}

/// Why an array literal does not split into one dimension of elements.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ArrayError {
    /// an array of arrays, which a one-dimensional list column does not hold: Postgres lets any array column
    /// hold one, whatever dimensions it declares
    Multidimensional,
    /// text that is not Postgres's array output
    Malformed(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    fn elements(text: &str) -> Result<Vec<Option<String>>, ArrayError> {
        let mut out = Vec::new();
        split_array(text, b',', |element| out.push(element.map(str::to_owned)))?;
        Ok(out)
    }

    #[test]
    fn splits_plain_and_null_elements() {
        assert_eq!(
            elements("{1,NULL,3}").unwrap(),
            [Some("1".into()), None, Some("3".into())]
        );
        assert_eq!(elements("{a,null}").unwrap(), [Some("a".into()), None]);
        assert_eq!(elements("{}").unwrap(), Vec::<Option<String>>::new());
    }

    #[test]
    fn keeps_quoted_null_and_unescapes_quoted_elements() {
        assert_eq!(
            elements(r#"{"a","null"}"#).unwrap(),
            [Some("a".into()), Some("null".into())]
        );
        assert_eq!(
            elements(r#"{"a,b","c\"d","e\\f",""}"#).unwrap(),
            [
                Some("a,b".into()),
                Some("c\"d".into()),
                Some("e\\f".into()),
                Some(String::new())
            ]
        );
        assert_eq!(elements(r#"{"{","}"}"#).unwrap(), [Some("{".into()), Some("}".into())]);
        assert_eq!(elements(r#"{"{a,b}"}"#).unwrap(), [Some("{a,b}".into())]);
    }

    #[test]
    fn splits_on_the_element_type_delimiter() {
        let mut out = Vec::new();
        split_array("{(1,1),(0,0);(2,2),(1,1)}", b';', |element| {
            out.push(element.map(str::to_owned))
        })
        .unwrap();
        assert_eq!(out, [Some("(1,1),(0,0)".to_owned()), Some("(2,2),(1,1)".to_owned())]);
    }

    #[test]
    fn strips_a_one_dimension_bounds_prefix() {
        assert_eq!(elements("[0:1]={7,8}").unwrap(), [Some("7".into()), Some("8".into())]);
        assert_eq!(elements("[-3:-2]={7,NULL}").unwrap(), [Some("7".into()), None]);
    }

    #[test]
    fn rejects_multidimensional_and_malformed_arrays() {
        assert_eq!(elements("{{1,2},{3,4}}"), Err(ArrayError::Multidimensional));
        assert_eq!(elements("[1:2][1:2]={{1,2},{3,4}}"), Err(ArrayError::Multidimensional));
        assert!(matches!(elements("{1,{2}}"), Err(ArrayError::Malformed(_))));
        assert!(elements("[1:2={1,2}").is_err());
        assert!(elements("1,2").is_err());
        assert!(elements(r#"{"a}"#).is_err());
        assert!(elements(r#"{a\"#).is_err());
    }
}
