//! A partial JSON update, which a server or session with `binlog_row_value_options=PARTIAL_JSON` writes for a
//! `JSON_SET`, `JSON_REPLACE` or `JSON_REMOVE`: the binlog carries only the edits to the document, and the full
//! before image carries the document they apply to, so the read rebuilds the whole new value from both, as the
//! server does when it applies the event on a replica.

use mysql_async::binlog::jsondiff::{JsonDiff, JsonDiffOperation};

/// One edit of a JSON document, at a path MySQL writes as `$`, then `.key`, `."quoted key"` or `[index]` legs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct JsonEdit {
    path: String,
    operation: JsonDiffOperation,
    /// the new value, as JSON; none for a removal
    value: Option<serde_json::Value>,
}

impl JsonEdit {
    /// The edit a binlog diff describes; `value` is its binary JSON value, already converted.
    pub(crate) fn new(diff: &JsonDiff<'_>, value: Option<serde_json::Value>) -> Self {
        Self {
            path: diff.path_str().into_owned(),
            operation: diff.operation(),
            value,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Leg {
    Key(String),
    Index(usize),
}

/// The document `before`, as JSON text, with `edits` applied in order, as compact JSON text; why not, when an edit
/// does not fit the document.
pub(crate) fn apply_json_edits(before: &str, edits: &[JsonEdit]) -> Result<String, String> {
    let mut document: serde_json::Value =
        serde_json::from_str(before).map_err(|e| format!("before image is not JSON: {e}"))?;
    for edit in edits {
        apply_edit(&mut document, edit)?;
    }
    Ok(document.to_string())
}

fn apply_edit(document: &mut serde_json::Value, edit: &JsonEdit) -> Result<(), String> {
    let legs = parse_path(&edit.path)?;
    let unfit = || format!("{:?} at {} does not fit the document", edit.operation, edit.path);
    let Some((last, parents)) = legs.split_last() else {
        // the whole document: only a replacement names it
        return match (edit.operation, &edit.value) {
            (JsonDiffOperation::REPLACE, Some(value)) => {
                *document = value.clone();
                Ok(())
            }
            _ => Err(unfit()),
        };
    };
    let mut parent = &mut *document;
    for leg in parents {
        parent = match (leg, parent) {
            (Leg::Key(key), serde_json::Value::Object(object)) => object.get_mut(key),
            (Leg::Index(index), serde_json::Value::Array(array)) => array.get_mut(*index),
            _ => None,
        }
        .ok_or_else(unfit)?;
    }
    match (edit.operation, last, parent, edit.value.clone()) {
        (JsonDiffOperation::REPLACE, Leg::Key(key), serde_json::Value::Object(object), Some(value)) => {
            *object.get_mut(key).ok_or_else(unfit)? = value;
        }
        (JsonDiffOperation::REPLACE, Leg::Index(index), serde_json::Value::Array(array), Some(value)) => {
            *array.get_mut(*index).ok_or_else(unfit)? = value;
        }
        (JsonDiffOperation::INSERT, Leg::Key(key), serde_json::Value::Object(object), Some(value)) => {
            object.insert(key.clone(), value);
        }
        // an index past the end appends, as the server's insert into an array does
        (JsonDiffOperation::INSERT, Leg::Index(index), serde_json::Value::Array(array), Some(value)) => {
            array.insert((*index).min(array.len()), value);
        }
        (JsonDiffOperation::REMOVE, Leg::Key(key), serde_json::Value::Object(object), None) => {
            object.remove(key).ok_or_else(unfit)?;
        }
        (JsonDiffOperation::REMOVE, Leg::Index(index), serde_json::Value::Array(array), None) => {
            if *index >= array.len() {
                return Err(unfit());
            }
            array.remove(*index);
        }
        _ => return Err(unfit()),
    }
    Ok(())
}

/// The legs of a path the server wrote for a diff, which names one value: no wildcard, range or `last`.
fn parse_path(path: &str) -> Result<Vec<Leg>, String> {
    let invalid = || format!("JSON path {path} is not one cdcx reads");
    let mut rest = path.trim().strip_prefix('$').ok_or_else(invalid)?.trim_start();
    let mut legs = Vec::new();
    while !rest.is_empty() {
        if let Some(after) = rest.strip_prefix('[') {
            let (index, after) = after.split_once(']').ok_or_else(invalid)?;
            legs.push(Leg::Index(index.trim().parse().map_err(|_| invalid())?));
            rest = after;
        } else if let Some(after) = rest.strip_prefix('.') {
            let after = after.trim_start();
            if after.starts_with('"') {
                // a quoted key is a JSON string, escapes included
                let end = quoted_end(after).ok_or_else(invalid)?;
                legs.push(Leg::Key(serde_json::from_str(&after[..end]).map_err(|_| invalid())?));
                rest = &after[end..];
            } else {
                let end = after.find(['.', '[', ' ']).unwrap_or(after.len());
                if end == 0 {
                    return Err(invalid());
                }
                legs.push(Leg::Key(after[..end].to_owned()));
                rest = &after[end..];
            }
        } else {
            return Err(invalid());
        }
        rest = rest.trim_start();
    }
    Ok(legs)
}

/// The byte just past the closing quote of the JSON string `text` starts with.
fn quoted_end(text: &str) -> Option<usize> {
    let mut escaped = false;
    for (index, char) in text.char_indices().skip(1) {
        match (escaped, char) {
            (true, _) => escaped = false,
            (false, '\\') => escaped = true,
            (false, '"') => return Some(index + 1),
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn edit(path: &str, operation: JsonDiffOperation, value: Option<serde_json::Value>) -> JsonEdit {
        JsonEdit {
            path: path.to_owned(),
            operation,
            value,
        }
    }

    #[test]
    fn applies_replacements_insertions_and_removals_in_order() {
        let before = r#"{"a":1,"list":[1,2,3],"nested":{"key with space":"x"},"gone":true}"#;
        let edits = [
            edit("$.a", JsonDiffOperation::REPLACE, Some(json!({"b": 2}))),
            edit("$.list[1]", JsonDiffOperation::REMOVE, None),
            edit("$.list[9]", JsonDiffOperation::INSERT, Some(json!(4))),
            edit("$.list[0]", JsonDiffOperation::INSERT, Some(json!(0))),
            edit(
                r#"$.nested."key with space""#,
                JsonDiffOperation::REPLACE,
                Some(json!("y")),
            ),
            edit("$.added", JsonDiffOperation::INSERT, Some(json!(null))),
            edit("$.gone", JsonDiffOperation::REMOVE, None),
        ];

        let after: serde_json::Value = serde_json::from_str(&apply_json_edits(before, &edits).unwrap()).unwrap();

        assert_eq!(
            after,
            json!({"a": {"b": 2}, "list": [0, 1, 3, 4], "nested": {"key with space": "y"}, "added": null})
        );
    }

    #[test]
    fn replaces_the_whole_document_at_its_root() {
        assert_eq!(
            apply_json_edits("[1]", &[edit("$", JsonDiffOperation::REPLACE, Some(json!("new")))]).unwrap(),
            r#""new""#
        );
    }

    #[test]
    fn refuses_an_edit_that_does_not_fit_the_document() {
        for edit in [
            edit("$.missing", JsonDiffOperation::REPLACE, Some(json!(1))),
            edit("$.a[0]", JsonDiffOperation::REPLACE, Some(json!(1))),
            edit("$.a.b", JsonDiffOperation::REMOVE, None),
            edit("$[*]", JsonDiffOperation::REMOVE, None),
        ] {
            assert!(
                apply_json_edits(r#"{"a":1}"#, std::slice::from_ref(&edit)).is_err(),
                "{edit:?}"
            );
        }
    }
}
