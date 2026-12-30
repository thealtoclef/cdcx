//! Each requested table's name and columns at any position of a read, from the catalog read when the read starts
//! and the DDL the binlog holds between the start and the catalog read.
//!
//! The binlog's default minimal row metadata names no column, so the catalog names them; a row written before a
//! DDL is named by undoing, from the catalog, every DDL written after it, latest first. A DDL that cannot be undone
//! (a dropped or moved column, a column redefined as an enum or a set, an `ALTER TABLE` that does not parse)
//! leaves the columns before it unknown: a row of the table written before it fails the read, naming the DDL,
//! rather than being read under the wrong columns.

use std::sync::Arc;

use cdcx_core::TableRef;

use crate::ddl::{ColumnChange, Ddl, IdentityChange};
use crate::table::Relation;
use crate::types::MysqlType;

/// A table at one point of the binlog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TableState {
    /// the table, under the name it had, with the columns it had
    Present(Arc<Relation>),
    /// the table did not exist yet under `0`: a row under that name then belongs to another table
    Absent(TableRef),
    /// the table existed under `name`, but its columns cannot be told: `reason`, at the DDL at `position`
    Unknown {
        name: TableRef,
        reason: String,
        position: u64,
    },
}

impl TableState {
    fn name(&self) -> &TableRef {
        match self {
            Self::Present(relation) => &relation.table,
            Self::Absent(name) | Self::Unknown { name, .. } => name,
        }
    }
}

/// A requested table's states through the read: the current one, and the one before each DDL that changed it.
#[derive(Debug, Clone)]
pub(crate) struct TableHistory {
    /// the table as the caller requested it, by its current name
    pub(crate) requested: TableRef,
    current: TableState,
    /// the state before each DDL, by the DDL's position, latest first
    before: Vec<(u64, TableState)>,
    /// the position of the latest DDL that dropped the table under the name it had then
    dropped: Option<u64>,
}

impl TableHistory {
    /// The history of a table from its current definition and the DDL after the read's start, in binlog order,
    /// each with its position.
    pub(crate) fn new(current: Arc<Relation>, ddl: &[(u64, Ddl)]) -> Self {
        let requested = current.table.clone();
        let current = TableState::Present(current);
        let mut state = current.clone();
        let mut before = Vec::new();
        let mut dropped = None;
        for (index, (position, statement)) in ddl.iter().enumerate().rev() {
            let statement = match statement {
                Ddl::CreateIfNotExists(table) if existed_before(&ddl[..index], table) => continue,
                Ddl::CreateIfNotExists(table) => &Ddl::Create(table.clone()),
                other => other,
            };
            let name = state.name();
            let drops = match statement {
                Ddl::Drop(table) => table == name,
                Ddl::DropDatabase(database) => *database == name.schema,
                _ => false,
            };
            if drops && dropped.is_none() {
                dropped = Some(*position);
            }
            let earlier = undo(&state, statement, *position);
            if earlier != state {
                before.push((*position, earlier.clone()));
                state = earlier;
            }
        }
        Self {
            requested,
            current,
            before,
            dropped,
        }
    }

    /// The position of a DDL after the read's start that dropped the table, under the name it had then. Its rows
    /// before were another table's, which a destination holding them must drop: a table renamed away and dropped,
    /// as an online schema change does with the original, is not this table.
    pub(crate) fn dropped(&self) -> Option<u64> {
        self.dropped
    }

    /// The table as it was at `position`: before every DDL after it.
    pub(crate) fn at(&self, position: u64) -> &TableState {
        self.before
            .iter()
            .rev()
            .find(|(ddl, _)| position < *ddl)
            .map_or(&self.current, |(_, state)| state)
    }
}

/// Whether a table existed under `name` after the DDL `earlier`: as the latest of them that names it left it. With
/// none, a `CREATE TABLE IF NOT EXISTS` after them reads as creating nothing: had the table not existed, no row was
/// written under its name before the statement, so no row is read under the wrong state.
fn existed_before(earlier: &[(u64, Ddl)], name: &TableRef) -> bool {
    earlier
        .iter()
        .rev()
        .find_map(|(_, ddl)| match ddl {
            Ddl::Create(table) | Ddl::CreateIfNotExists(table) if table == name => Some(true),
            Ddl::Drop(table) if table == name => Some(false),
            Ddl::DropDatabase(database) if *database == name.schema => Some(false),
            Ddl::Rename { to, .. } if to == name => Some(true),
            Ddl::Rename { from, .. } if from == name => Some(false),
            Ddl::Alter { table, changes } => {
                let renamed_to = changes.iter().rev().find_map(|change| match change {
                    ColumnChange::RenameTable(to) => Some(to),
                    _ => None,
                })?;
                match (renamed_to == name, table == name) {
                    (true, _) => Some(true),
                    (false, true) => Some(false),
                    (false, false) => None,
                }
            }
            _ => None,
        })
        .unwrap_or(true)
}

/// The state of a table before `ddl`, given its state after.
fn undo(after: &TableState, ddl: &Ddl, position: u64) -> TableState {
    let TableState::Present(relation) = after else {
        // nothing before an unknown state is known, and before a table's creation it does not exist
        return after.clone();
    };
    let name = &relation.table;
    let unknown = |reason: String| TableState::Unknown {
        name: name.clone(),
        reason,
        position,
    };
    match ddl {
        Ddl::Create(table) if table == name => TableState::Absent(name.clone()),
        Ddl::Rename { from, to } if to == name => {
            let mut earlier = (**relation).clone();
            earlier.table = from.clone();
            TableState::Present(Arc::new(earlier))
        }
        Ddl::Alter { table, changes } => {
            let renamed_to = changes.iter().rev().find_map(|change| match change {
                ColumnChange::RenameTable(to) => Some(to),
                _ => None,
            });
            if renamed_to.unwrap_or(table) != name {
                return after.clone();
            }
            let mut earlier = (**relation).clone();
            earlier.table = table.clone();
            for change in changes.iter().rev() {
                if let Err(reason) = undo_column_change(&mut earlier, change, position) {
                    return unknown(reason);
                }
            }
            TableState::Present(Arc::new(earlier))
        }
        _ => after.clone(),
    }
}

fn undo_column_change(relation: &mut Relation, change: &ColumnChange, position: u64) -> Result<(), String> {
    let find = |relation: &Relation, name: &str| {
        relation
            .columns
            .iter()
            .position(|column| column.name == name)
            .ok_or_else(|| format!("column {name} is not in the table's later definition"))
    };
    match change {
        ColumnChange::Add(name) => {
            let index = find(relation, name)?;
            // the identity before a column of it was added is unknown
            if relation.key.contains(&index) {
                forget_identity(relation);
            }
            relation.columns.remove(index);
            relation.key = relation
                .key
                .iter()
                .filter(|&&key| key != index)
                .map(|&key| if key > index { key - 1 } else { key })
                .collect();
        }
        ColumnChange::Rename { from, to } => {
            let index = find(relation, to)?;
            relation.columns[index].name = from.clone();
        }
        ColumnChange::Change { from, to, moved } => {
            let index = find(relation, to)?;
            // a column's nullability decides whether a unique index on it can identify a row, so which one did
            // before is unknown in a table without a primary key
            if !relation.primary_key {
                forget_identity(relation);
            }
            if *moved {
                return Err(format!(
                    "column {to} was moved, so the order of the columns before is unknown"
                ));
            }
            if matches!(
                relation.columns[index].mysql_type,
                MysqlType::Enum(_) | MysqlType::Set(_)
            ) {
                return Err(format!(
                    "column {to} was redefined as an enum or a set, whose labels before are unknown"
                ));
            }
            relation.columns[index].name = from.clone();
            relation.columns[index].redefined = Some(position);
        }
        ColumnChange::Drop(name) => {
            return Err(format!(
                "column {name} was dropped, so where it stood before is unknown"
            ));
        }
        ColumnChange::Identity(change) => undo_identity_change(relation, change),
        ColumnChange::Unknown(reason) => return Err(reason.clone()),
        ColumnChange::RenameTable(_) | ColumnChange::Other | ColumnChange::RowsBypassed { .. } => {}
    }
    Ok(())
}

/// Undoes a change of the indexes that may identify a row. A primary key outranks every unique index, so only a
/// change of the primary key itself changes the identity of a table that has one; a unique index added to a table
/// without one comes after the indexes it already had, so only adding the identity's own index changes it, while a
/// dropped index may have been the identity. Where the identity before is unknown, the rows before are read without
/// one, as a table without a row identity's are: that keeps every row, where a guessed identity could merge
/// distinct rows into one.
fn undo_identity_change(relation: &mut Relation, change: &IdentityChange) {
    let unknown = match change {
        IdentityChange::PrimaryKey => true,
        IdentityChange::Unique(columns) => {
            let identity: Vec<&str> = relation
                .key
                .iter()
                .filter_map(|&index| relation.columns.get(index).map(|column| column.name.as_str()))
                .collect();
            !relation.primary_key && identity == *columns
        }
        IdentityChange::IndexDropped => !relation.primary_key,
    };
    if unknown {
        // a primary key added or dropped means the table had one on one side of the DDL, so its rows before lost
        // an identity a caller may have merged on
        if matches!(change, IdentityChange::PrimaryKey) {
            relation.identity_unknown = true;
        }
        forget_identity(relation);
    }
}

/// Reads the rows before a DDL without an identity, since which one they had is unknown. A table that has an
/// identity in its later definition is marked, for a warning, as a caller merging its later rows must append these;
/// so is one whose primary key the DDL dropped. A table that never had one is not. Undoing several DDLs keeps the
/// mark.
fn forget_identity(relation: &mut Relation) {
    relation.identity_unknown |= !relation.key.is_empty();
    relation.key.clear();
    relation.primary_key = false;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::RelationColumn;

    fn int() -> MysqlType {
        MysqlType::Int {
            bytes: 4,
            unsigned: false,
        }
    }

    fn relation(name: &str, columns: &[&str]) -> Arc<Relation> {
        Arc::new(Relation {
            table: TableRef::new("app", name),
            columns: columns
                .iter()
                .map(|name| RelationColumn {
                    name: (*name).to_owned(),
                    mysql_type: int(),
                    redefined: None,
                })
                .collect(),
            key: vec![0],
            primary_key: true,
            identity_unknown: false,
        })
    }

    fn columns(state: &TableState) -> Vec<String> {
        match state {
            TableState::Present(relation) => relation.columns.iter().map(|c| c.name.clone()).collect(),
            other => panic!("{other:?}"),
        }
    }

    fn alter(table: &str, changes: Vec<ColumnChange>) -> Ddl {
        Ddl::Alter {
            table: TableRef::new("app", table),
            changes,
        }
    }

    #[test]
    fn names_rows_before_an_added_and_a_renamed_column_as_they_were() {
        let history = TableHistory::new(
            relation("items", &["id", "title", "size"]),
            &[
                (100, alter("items", vec![ColumnChange::Add("size".into())])),
                (
                    200,
                    alter(
                        "items",
                        vec![ColumnChange::Rename {
                            from: "label".into(),
                            to: "title".into(),
                        }],
                    ),
                ),
            ],
        );

        assert_eq!(columns(history.at(50)), ["id", "label"]);
        assert_eq!(columns(history.at(150)), ["id", "label", "size"]);
        assert_eq!(columns(history.at(250)), ["id", "title", "size"]);
    }

    #[test]
    fn follows_a_table_swapped_in_under_the_requested_name() {
        // an online schema change: the copy is created, altered, then swapped in for the original
        let history = TableHistory::new(
            relation("items", &["id", "label", "size"]),
            &[
                (100, Ddl::Create(TableRef::new("app", "_items_gho"))),
                (110, alter("_items_gho", vec![ColumnChange::Add("size".into())])),
                (
                    200,
                    Ddl::Rename {
                        from: TableRef::new("app", "items"),
                        to: TableRef::new("app", "_items_del"),
                    },
                ),
                (
                    200,
                    Ddl::Rename {
                        from: TableRef::new("app", "_items_gho"),
                        to: TableRef::new("app", "items"),
                    },
                ),
            ],
        );

        assert_eq!(Some(history.at(150).name()), Some(&TableRef::new("app", "_items_gho")));
        assert_eq!(columns(history.at(105)), ["id", "label"]);
        assert_eq!(history.at(50), &TableState::Absent(TableRef::new("app", "_items_gho")));
        assert_eq!(Some(history.at(250).name()), Some(&TableRef::new("app", "items")));
    }

    #[test]
    fn leaves_the_columns_before_a_dropped_or_moved_column_unknown() {
        let history = TableHistory::new(
            relation("items", &["id", "label"]),
            &[
                (100, alter("items", vec![ColumnChange::Drop("old".into())])),
                (
                    200,
                    alter(
                        "items",
                        vec![ColumnChange::Change {
                            from: "label".into(),
                            to: "label".into(),
                            moved: false,
                        }],
                    ),
                ),
            ],
        );

        let TableState::Unknown { reason, position, .. } = history.at(50) else {
            panic!("{:?}", history.at(50));
        };
        assert_eq!(*position, 100);
        assert!(reason.contains("old"), "{reason}");
        assert_eq!(columns(history.at(150)), ["id", "label"]);
    }

    #[test]
    fn records_a_drop_of_the_table_under_its_name_then_but_not_of_a_swapped_out_original() {
        let recreated = TableHistory::new(
            relation("items", &["id"]),
            &[
                (100, Ddl::Drop(TableRef::new("app", "items"))),
                (110, Ddl::Create(TableRef::new("app", "items"))),
            ],
        );
        let swapped = TableHistory::new(
            relation("items", &["id"]),
            &[
                (100, Ddl::Create(TableRef::new("app", "_items_gho"))),
                (
                    200,
                    Ddl::Rename {
                        from: TableRef::new("app", "items"),
                        to: TableRef::new("app", "_items_del"),
                    },
                ),
                (
                    200,
                    Ddl::Rename {
                        from: TableRef::new("app", "_items_gho"),
                        to: TableRef::new("app", "items"),
                    },
                ),
                (300, Ddl::Drop(TableRef::new("app", "_items_del"))),
            ],
        );

        assert_eq!(recreated.dropped(), Some(100));
        assert_eq!(swapped.dropped(), None);
    }

    #[test]
    fn follows_a_table_renamed_by_alter_table() {
        let history = TableHistory::new(
            relation("items", &["id"]),
            &[(
                100,
                alter("goods", vec![ColumnChange::RenameTable(TableRef::new("app", "items"))]),
            )],
        );

        assert_eq!(Some(history.at(50).name()), Some(&TableRef::new("app", "goods")));
    }

    #[test]
    fn keeps_the_table_before_a_create_if_not_exists_unless_it_was_dropped_before() {
        let existing = TableHistory::new(
            relation("items", &["id"]),
            &[(100, Ddl::CreateIfNotExists(TableRef::new("app", "items")))],
        );
        let recreated = TableHistory::new(
            relation("items", &["id"]),
            &[
                (100, Ddl::Drop(TableRef::new("app", "items"))),
                (110, Ddl::CreateIfNotExists(TableRef::new("app", "items"))),
                (120, Ddl::CreateIfNotExists(TableRef::new("app", "items"))),
            ],
        );

        assert_eq!(columns(existing.at(50)), ["id"]);
        assert_eq!(recreated.at(105), &TableState::Absent(TableRef::new("app", "items")));
        assert_eq!(columns(recreated.at(115)), ["id"]);
    }

    #[test]
    fn marks_a_redefined_column_with_its_ddl_for_the_rows_before_it() {
        let history = TableHistory::new(
            relation("items", &["id", "label"]),
            &[(
                100,
                alter(
                    "items",
                    vec![ColumnChange::Change {
                        from: "title".into(),
                        to: "label".into(),
                        moved: false,
                    }],
                ),
            )],
        );

        let TableState::Present(before) = history.at(50) else {
            panic!("{:?}", history.at(50));
        };
        assert_eq!(before.columns[1].name, "title");
        assert_eq!(before.columns[1].redefined, Some(100));
        assert_eq!(before.columns[0].redefined, None);
    }

    #[test]
    fn reads_rows_before_a_change_of_the_identity_without_one_and_keeps_a_primary_key_across_other_indexes() {
        let keyed = relation("items", &["id", "code"]);
        let mut unkeyed = (*relation("items", &["id", "code"])).clone();
        unkeyed.key = vec![1];
        unkeyed.primary_key = false;
        let unkeyed = Arc::new(unkeyed);
        let identity = |change| alter("items", vec![ColumnChange::Identity(change)]);
        // the identity's columns before the change, or none when they are unknown
        let key_before =
            |relation: &Arc<Relation>, ddl: Ddl| match TableHistory::new(Arc::clone(relation), &[(100, ddl)]).at(50) {
                TableState::Present(before) => before.key.clone(),
                other => panic!("{other:?}"),
            };
        let redefined = alter(
            "items",
            vec![ColumnChange::Change {
                from: "id".into(),
                to: "id".into(),
                moved: false,
            }],
        );

        assert!(key_before(&keyed, identity(IdentityChange::PrimaryKey)).is_empty());
        assert_eq!(key_before(&keyed, identity(IdentityChange::IndexDropped)), [0]);
        assert_eq!(
            key_before(&keyed, identity(IdentityChange::Unique(vec!["id".into()]))),
            [0]
        );
        assert!(key_before(&keyed, alter("items", vec![ColumnChange::Add("id".into())])).is_empty());
        assert!(key_before(&unkeyed, identity(IdentityChange::IndexDropped)).is_empty());
        assert!(key_before(&unkeyed, identity(IdentityChange::Unique(vec!["code".into()]))).is_empty());
        assert_eq!(
            key_before(&unkeyed, identity(IdentityChange::Unique(vec!["id".into()]))),
            [1]
        );
        assert!(key_before(&unkeyed, redefined).is_empty());
    }

    #[test]
    fn ignores_ddl_of_other_tables() {
        let history = TableHistory::new(
            relation("items", &["id"]),
            &[(100, alter("other", vec![ColumnChange::Drop("x".into())]))],
        );

        assert_eq!(columns(history.at(50)), ["id"]);
    }
}
