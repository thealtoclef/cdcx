//! The records of a change stream query: each row holds one `ChangeRecord`, an array of structs whose fields hold
//! data changes, heartbeats and child partitions.

use google_cloud_spanner::types::{Type, TypeCode};
use google_cloud_spanner::value::Value;
use serde_json::{Map, Value as Json};

use crate::SpannerPosition;

/// What one row of a change stream query holds.
#[derive(Debug, Default)]
pub(crate) struct ChangeRecord {
    pub(crate) data: Vec<DataChange>,
    pub(crate) heartbeats: Vec<SpannerPosition>,
    pub(crate) children: Vec<ChildPartitions>,
}

/// The changes of one transaction to one table, within one partition.
#[derive(Debug, Clone)]
pub(crate) struct DataChange {
    pub(crate) commit: SpannerPosition,
    pub(crate) record_sequence: String,
    pub(crate) server_transaction_id: String,
    /// the table's name, after its named schema and a dot when it has one
    pub(crate) table_name: String,
    /// the table's tracked columns at the commit, in no particular order
    pub(crate) column_types: Vec<RecordColumn>,
    pub(crate) mod_type: String,
    pub(crate) mods: Vec<Mod>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RecordColumn {
    pub(crate) name: String,
    /// the column's type as Spanner describes it, such as `{"code":"INT64"}`
    pub(crate) spanner_type: Json,
    pub(crate) ordinal_position: i64,
    pub(crate) is_primary_key: bool,
}

/// One changed row: its key, and its values after and before the change, by column name.
#[derive(Debug, Clone)]
pub(crate) struct Mod {
    pub(crate) keys: Map<String, Json>,
    pub(crate) new_values: Map<String, Json>,
    pub(crate) old_values: Map<String, Json>,
}

/// The partitions a partition splits or merges into from a time on.
#[derive(Debug, Clone)]
pub(crate) struct ChildPartitions {
    pub(crate) start: SpannerPosition,
    pub(crate) partitions: Vec<ChildPartition>,
}

#[derive(Debug, Clone)]
pub(crate) struct ChildPartition {
    pub(crate) token: String,
    pub(crate) parents: Vec<String>,
}

/// The records a `ChangeRecord` element holds; a stream in `MUTABLE_KEY_RANGE` mode adds others, which fail the
/// read.
const RECORD_FIELDS: [&str; 3] = ["data_change_record", "heartbeat_record", "child_partitions_record"];

/// Decodes the `ChangeRecord` column of a change stream query's row, of type `record_type`.
pub(crate) fn decode_change_record(value: &Value, record_type: &Type) -> Result<ChangeRecord, String> {
    decode_elements(&to_json(value, record_type)?)
}

fn decode_elements(json: &Json) -> Result<ChangeRecord, String> {
    let elements = json.as_array().ok_or("ChangeRecord is not an array")?;
    let mut record = ChangeRecord::default();
    for element in elements {
        let fields = element.as_object().ok_or("a ChangeRecord element is not a STRUCT")?;
        if let Some((name, _)) = fields
            .iter()
            .find(|(name, value)| !RECORD_FIELDS.contains(&name.as_str()) && !is_empty(value))
        {
            return Err(format!("a record of unknown kind {name}"));
        }
        for data in array(element, "data_change_record")? {
            record.data.push(decode_data_change(data)?);
        }
        for heartbeat in array(element, "heartbeat_record")? {
            record.heartbeats.push(timestamp(heartbeat, "timestamp")?);
        }
        for children in array(element, "child_partitions_record")? {
            record.children.push(ChildPartitions {
                start: timestamp(children, "start_timestamp")?,
                partitions: array(children, "child_partitions")?
                    .iter()
                    .map(|child| {
                        Ok(ChildPartition {
                            token: text(child, "token")?.to_owned(),
                            parents: array(child, "parent_partition_tokens")?
                                .iter()
                                .map(|parent| {
                                    parent
                                        .as_str()
                                        .map(str::to_owned)
                                        .ok_or("a parent token is not a string")
                                })
                                .collect::<Result<_, _>>()?,
                        })
                    })
                    .collect::<Result<_, String>>()?,
            });
        }
    }
    Ok(record)
}

fn decode_data_change(json: &Json) -> Result<DataChange, String> {
    let column_types = array(json, "column_types")?
        .iter()
        .map(|column| {
            let type_text = text(column, "type")?;
            Ok(RecordColumn {
                name: text(column, "name")?.to_owned(),
                spanner_type: serde_json::from_str(type_text)
                    .map_err(|err| format!("column type {type_text:?} is not JSON: {err}"))?,
                ordinal_position: text(column, "ordinal_position")?
                    .parse()
                    .map_err(|_| "ordinal_position is not an integer".to_owned())?,
                is_primary_key: field(column, "is_primary_key")?
                    .as_bool()
                    .ok_or("field is_primary_key is not a bool")?,
            })
        })
        .collect::<Result<_, String>>()?;
    let mods = array(json, "mods")?
        .iter()
        .map(|change| {
            Ok(Mod {
                keys: json_object(change, "keys")?,
                new_values: json_object(change, "new_values")?,
                old_values: json_object(change, "old_values")?,
            })
        })
        .collect::<Result<_, String>>()?;
    Ok(DataChange {
        commit: timestamp(json, "commit_timestamp")?,
        record_sequence: text(json, "record_sequence")?.to_owned(),
        server_transaction_id: text(json, "server_transaction_id")?.to_owned(),
        table_name: text(json, "table_name")?.to_owned(),
        column_types,
        mod_type: text(json, "mod_type")?.to_owned(),
        mods,
    })
}

fn is_empty(json: &Json) -> bool {
    match json {
        Json::Null => true,
        Json::Array(items) => items.is_empty(),
        _ => false,
    }
}

fn field<'a>(json: &'a Json, name: &str) -> Result<&'a Json, String> {
    json.get(name).ok_or_else(|| format!("field {name} is missing"))
}

fn text<'a>(json: &'a Json, name: &str) -> Result<&'a str, String> {
    field(json, name)?
        .as_str()
        .ok_or_else(|| format!("field {name} is not a string"))
}

fn array<'a>(json: &'a Json, name: &str) -> Result<&'a [Json], String> {
    match field(json, name)? {
        Json::Array(items) => Ok(items),
        Json::Null => Ok(&[]),
        _ => Err(format!("field {name} is not an array")),
    }
}

fn timestamp(json: &Json, name: &str) -> Result<SpannerPosition, String> {
    text(json, name)?.parse().map_err(|err| format!("field {name}: {err}"))
}

/// A JSON column holding an object, which an empty one or NULL leaves empty.
fn json_object(json: &Json, name: &str) -> Result<Map<String, Json>, String> {
    match field(json, name)? {
        Json::Null => Ok(Map::new()),
        Json::String(text) => match serde_json::from_str(text) {
            Ok(Json::Object(object)) => Ok(object),
            Ok(Json::Null) => Ok(Map::new()),
            _ => Err(format!("field {name} is not a JSON object: {text}")),
        },
        _ => Err(format!("field {name} is not JSON text")),
    }
}

/// A query value as JSON, with each struct as an object keyed by its field names, which the query's metadata gives.
fn to_json(value: &Value, value_type: &Type) -> Result<Json, String> {
    if value.is_null() {
        return Ok(Json::Null);
    }
    match value_type.code() {
        TypeCode::Array => {
            let element = value_type
                .array_element_type()
                .ok_or("an ARRAY without an element type")?;
            let items = value.as_list().ok_or("an ARRAY value that is not a list")?;
            Ok(Json::Array(
                items
                    .iter()
                    .map(|item| to_json(item, element))
                    .collect::<Result<_, _>>()?,
            ))
        }
        TypeCode::Struct => {
            let fields = &value_type.struct_type().ok_or("a STRUCT without fields")?.fields;
            let items = value.as_list().ok_or("a STRUCT value that is not a list")?;
            if fields.len() != items.len() {
                return Err(format!(
                    "a STRUCT of {} fields with {} values",
                    fields.len(),
                    items.len()
                ));
            }
            fields
                .iter()
                .zip(items.iter())
                .map(|(field, item)| {
                    let field_type: Type = field
                        .r#type
                        .as_deref()
                        .cloned()
                        .ok_or_else(|| format!("STRUCT field {} has no type", field.name))?
                        .into();
                    Ok((field.name.clone(), to_json(item, &field_type)?))
                })
                .collect::<Result<Map<_, _>, String>>()
                .map(Json::Object)
        }
        TypeCode::Bool => Ok(Json::Bool(value.as_bool().ok_or("a BOOL value that is not a bool")?)),
        _ => Ok(Json::String(
            value
                .as_str()
                .ok_or_else(|| format!("a {:?} value that is not a string", value_type.code()))?
                .to_owned(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_a_record_of_a_kind_it_does_not_read() {
        let record = serde_json::json!([{
            "data_change_record": [],
            "heartbeat_record": [],
            "child_partitions_record": [],
            "partition_start_record": [{"start_timestamp": "2024-01-01T00:00:00Z"}],
        }]);

        let err = decode_elements(&record).unwrap_err();

        assert!(err.contains("partition_start_record"), "{err}");
    }

    #[test]
    fn reads_an_empty_values_object_and_a_null_one_as_empty() {
        let change = serde_json::json!({"keys": "{\"id\":\"1\"}", "new_values": "{}", "old_values": null});

        assert_eq!(json_object(&change, "keys").unwrap()["id"], "1");
        assert!(json_object(&change, "new_values").unwrap().is_empty());
        assert!(json_object(&change, "old_values").unwrap().is_empty());
        assert!(json_object(&serde_json::json!({"keys": "[1]"}), "keys").is_err());
    }
}
