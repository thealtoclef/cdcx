//! The DDL statements in the binlog that change a table's columns or name, parsed with sqlparser's MySQL dialect.
//!
//! The binlog's default minimal row metadata gives each column's type but not its name, so a read names columns
//! from the catalog and undoes, from it, the DDL written after a row: this module tells which tables a statement
//! changes and how, and which `ALTER TABLE` operations move rows without binlog rows. A table DDL statement whose
//! table cannot be told is an error; an `ALTER TABLE` whose operations do not parse is an unknown change of its
//! table, never a skipped change.

use cdcx_core::TableRef;
use sqlparser::ast::{
    AlterTableOperation, AlterTablePartitionOperation, ColumnOption, CreateIndex, Expr, IndexColumn, ObjectName,
    ObjectType, RenameTableNameKind, Statement, TableConstraint, Truncate,
};
use sqlparser::dialect::MySqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Token, Tokenizer};

/// A table DDL statement's effect on one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ddl {
    Create(TableRef),
    /// `CREATE TABLE IF NOT EXISTS`, which the binlog logs whether or not the table existed
    CreateIfNotExists(TableRef),
    Drop(TableRef),
    /// every table of the database
    DropDatabase(String),
    Rename {
        from: TableRef,
        to: TableRef,
    },
    Alter {
        table: TableRef,
        changes: Vec<ColumnChange>,
    },
    Truncate(TableRef),
}

/// One change an `ALTER TABLE` makes, in statement order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColumnChange {
    /// a column added, at any position
    Add(String),
    Drop(String),
    Rename {
        from: String,
        to: String,
    },
    /// a column's definition changed; `moved` when it also moved with `FIRST` or `AFTER`
    Change {
        from: String,
        to: String,
        moved: bool,
    },
    /// the table renamed
    RenameTable(TableRef),
    /// a change of an index that may be the table's row identity
    Identity(IdentityChange),
    /// a change of something other than the columns' names, order or types, or the indexes that may identify a
    /// row: a plain index, a default, an option
    Other,
    /// an operation that adds or removes rows without writing them to the binlog, such as `DROP PARTITION`, named
    /// as the statement wrote it; it leaves the columns as they were. `EXCHANGE PARTITION` also swaps the rows of
    /// the table it names, `exchanged`
    RowsBypassed {
        operation: String,
        exchanged: Option<TableRef>,
    },
    /// operations that do not parse: the table's columns before them cannot be told
    Unknown(String),
}

/// A change of the indexes that may be a table's row identity: its primary key, or a unique index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IdentityChange {
    /// the primary key added or dropped
    PrimaryKey,
    /// a unique index added, on these columns, each written as the statement wrote it
    Unique(Vec<String>),
    /// an index dropped, which the statement names without saying whether it was unique
    IndexDropped,
}

/// The table DDL in a statement the binlog logged, with unqualified names in `schema`, the statement's default
/// database. A statement that is not table DDL (a `GRANT`, a plain `CREATE INDEX`, a temporary table) has none.
pub(crate) fn parse_ddl(sql: &str, schema: &str) -> Result<Vec<Ddl>, String> {
    let cannot_parse = |e: ParserError| format!("cannot parse `{sql}`: {e}");
    let parsed = match leading_words(sql).as_slice() {
        [a, b] if a == "ALTER" && b == "TABLE" => parse_alter(sql, schema).map_err(cannot_parse)?,
        [a, b] if a == "CREATE" && b == "TABLE" => parse_create(sql, schema).map_err(cannot_parse)?,
        [a, b] if is_other_table_ddl(a, b) => {
            let statements = Parser::parse_sql(&MySqlDialect {}, sql).map_err(cannot_parse)?;
            let mut ddl = Vec::new();
            for statement in statements {
                ddl.extend(statement_ddl(statement, schema).map_err(|message| format!("{message} in `{sql}`"))?);
            }
            ddl
        }
        _ => return Ok(Vec::new()),
    };
    Ok(parsed)
}

/// A statement's first two words, upper case, past comments. A statement that does not even tokenize cannot be
/// told apart, so it reads as an `ALTER TABLE`, whose parse fails naming it.
fn leading_words(sql: &str) -> Vec<String> {
    let Ok(tokens) = Tokenizer::new(&MySqlDialect {}, sql).tokenize() else {
        return vec!["ALTER".to_owned(), "TABLE".to_owned()];
    };
    tokens
        .iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .take(2)
        .map(|token| match token {
            Token::Word(word) => word.value.to_ascii_uppercase(),
            _ => String::new(),
        })
        .collect()
}

/// Whether a statement the binlog logged is a row change written as SQL: a session with `binlog_format` set to
/// `STATEMENT` or `MIXED` logs its changes so, and their rows are not in the binlog. The binlog logs no query that
/// changes nothing, so a statement that starts with a common table expression is an `UPDATE` or a `DELETE`.
pub(crate) fn is_statement_change(sql: &str) -> bool {
    matches!(
        leading_words(sql).first().map(String::as_str),
        Some("INSERT" | "REPLACE" | "UPDATE" | "DELETE" | "WITH")
    )
}

fn is_other_table_ddl(first: &str, second: &str) -> bool {
    matches!(
        (first, second),
        ("RENAME", "TABLE")
            | ("DROP", "TABLE" | "DATABASE" | "SCHEMA" | "INDEX")
            | ("CREATE", "UNIQUE")
            | ("TRUNCATE", _)
    )
}

/// `CREATE TABLE name ...`: only the name, as the catalog gives the columns, so the definition's options,
/// partitions or `SELECT` are not read.
fn parse_create(sql: &str, schema: &str) -> Result<Vec<Ddl>, ParserError> {
    let dialect = MySqlDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(sql)?;
    parser.expect_keyword(Keyword::CREATE)?;
    parser.expect_keyword(Keyword::TABLE)?;
    let if_not_exists = parser.parse_keywords(&[Keyword::IF, Keyword::NOT, Keyword::EXISTS]);
    let name = parser.parse_object_name(false)?;
    let table = table_ref(&name, schema).map_err(ParserError::ParserError)?;
    Ok(vec![match if_not_exists {
        true => Ddl::CreateIfNotExists(table),
        false => Ddl::Create(table),
    }])
}

/// `ALTER TABLE name` and the changes of its operations.
fn parse_alter(sql: &str, schema: &str) -> Result<Vec<Ddl>, ParserError> {
    let dialect = MySqlDialect {};
    let mut parser = Parser::new(&dialect).try_with_sql(sql)?;
    parser.expect_keyword(Keyword::ALTER)?;
    parser.expect_keyword(Keyword::TABLE)?;
    let name = parser.parse_object_name(false)?;
    let table = table_ref(&name, schema).map_err(ParserError::ParserError)?;
    // operations that do not parse leave only this table's earlier columns unknown, never another table's read
    let changes = alter_changes(sql, schema)
        .unwrap_or_else(|e| vec![ColumnChange::Unknown(format!("cannot parse `{sql}`: {e}"))]);
    Ok(vec![Ddl::Alter { table, changes }])
}

fn alter_changes(sql: &str, schema: &str) -> Result<Vec<ColumnChange>, String> {
    let statements = Parser::parse_sql(&MySqlDialect {}, sql).map_err(|e| e.to_string())?;
    let [Statement::AlterTable(alter)] = statements.as_slice() else {
        return Err("not one ALTER TABLE statement".to_owned());
    };
    let mut changes = Vec::new();
    for operation in &alter.operations {
        changes.extend(column_changes(operation, schema)?);
    }
    // a partition operation after the others, without a comma, changes partitions, not columns
    if let Some(operation) = &alter.partition_options {
        changes.push(partition_change(operation, schema)?);
    }
    Ok(changes)
}

fn statement_ddl(statement: Statement, schema: &str) -> Result<Vec<Ddl>, String> {
    let table = |name: &ObjectName| table_ref(name, schema);
    Ok(match statement {
        Statement::Drop {
            object_type: ObjectType::Table,
            names,
            temporary: false,
            ..
        } => names
            .iter()
            .map(|name| table(name).map(Ddl::Drop))
            .collect::<Result<_, _>>()?,
        Statement::Drop {
            object_type: ObjectType::Table,
            temporary: true,
            ..
        } => Vec::new(),
        Statement::Drop {
            object_type: ObjectType::Schema | ObjectType::Database,
            names,
            ..
        } => names
            .iter()
            .map(|name| single_ident(name).map(Ddl::DropDatabase))
            .collect::<Result<_, _>>()?,
        Statement::Drop {
            object_type: ObjectType::Index,
            table: Some(name),
            ..
        } => vec![Ddl::Alter {
            table: table(&name)?,
            changes: vec![ColumnChange::Identity(IdentityChange::IndexDropped)],
        }],
        Statement::CreateIndex(CreateIndex {
            table_name,
            columns,
            unique: true,
            ..
        }) => vec![Ddl::Alter {
            table: table(&table_name)?,
            changes: vec![ColumnChange::Identity(IdentityChange::Unique(index_columns(&columns)))],
        }],
        Statement::RenameTable(renames) => renames
            .iter()
            .map(|rename| {
                Ok(Ddl::Rename {
                    from: table(&rename.old_name)?,
                    to: table(&rename.new_name)?,
                })
            })
            .collect::<Result<_, String>>()?,
        Statement::Truncate(Truncate { table_names, .. }) => table_names
            .iter()
            .map(|target| table(&target.name).map(Ddl::Truncate))
            .collect::<Result<_, _>>()?,
        other => return Err(format!("unexpected statement {other}")),
    })
}

fn column_changes(operation: &AlterTableOperation, schema: &str) -> Result<Vec<ColumnChange>, String> {
    use AlterTableOperation as Op;
    let inline = |name: &str, options: &mut dyn Iterator<Item = &ColumnOption>| -> Vec<ColumnChange> {
        options
            .filter_map(|option| match option {
                ColumnOption::PrimaryKey(_) => Some(ColumnChange::Identity(IdentityChange::PrimaryKey)),
                ColumnOption::Unique(_) => Some(ColumnChange::Identity(IdentityChange::Unique(vec![name.to_owned()]))),
                _ => None,
            })
            .collect()
    };
    let change = match operation {
        Op::AddColumn { column_def, .. } => {
            let name = &column_def.name.value;
            let mut changes = vec![ColumnChange::Add(name.clone())];
            changes.extend(inline(
                name,
                &mut column_def.options.iter().map(|option| &option.option),
            ));
            return Ok(changes);
        }
        Op::AddColumns { column_defs, .. } => {
            let mut changes = Vec::new();
            for column in column_defs {
                let name = &column.name.value;
                changes.push(ColumnChange::Add(name.clone()));
                changes.extend(inline(name, &mut column.options.iter().map(|option| &option.option)));
            }
            return Ok(changes);
        }
        Op::DropColumn { column_names, .. } => match column_names.as_slice() {
            [name] => ColumnChange::Drop(name.value.clone()),
            _ => return Err("a DROP COLUMN of several columns".to_owned()),
        },
        Op::RenameColumn {
            old_column_name,
            new_column_name,
        } => ColumnChange::Rename {
            from: old_column_name.value.clone(),
            to: new_column_name.value.clone(),
        },
        Op::ChangeColumn {
            old_name,
            new_name,
            column_position,
            options,
            ..
        } => {
            let mut changes = vec![ColumnChange::Change {
                from: old_name.value.clone(),
                to: new_name.value.clone(),
                moved: column_position.is_some(),
            }];
            changes.extend(inline(&new_name.value, &mut options.iter()));
            return Ok(changes);
        }
        Op::ModifyColumn {
            col_name,
            column_position,
            options,
            ..
        } => {
            let mut changes = vec![ColumnChange::Change {
                from: col_name.value.clone(),
                to: col_name.value.clone(),
                moved: column_position.is_some(),
            }];
            changes.extend(inline(&col_name.value, &mut options.iter()));
            return Ok(changes);
        }
        Op::AddConstraint { constraint, .. } => match constraint {
            TableConstraint::PrimaryKey(_) => ColumnChange::Identity(IdentityChange::PrimaryKey),
            TableConstraint::Unique(unique) => {
                ColumnChange::Identity(IdentityChange::Unique(index_columns(&unique.columns)))
            }
            _ => ColumnChange::Other,
        },
        Op::DropPrimaryKey { .. } => ColumnChange::Identity(IdentityChange::PrimaryKey),
        // MySQL's DROP CONSTRAINT drops a unique index as well as a check or a foreign key
        Op::DropIndex { .. } | Op::DropConstraint { .. } => ColumnChange::Identity(IdentityChange::IndexDropped),
        Op::RenameTable { table_name } => {
            let name = match table_name {
                RenameTableNameKind::As(name) | RenameTableNameKind::To(name) => name,
            };
            ColumnChange::RenameTable(table_ref(name, schema)?)
        }
        // a character set conversion keeps the columns; the binlog gives the character set each row was written in
        Op::ConvertToCharacterSet { .. }
        | Op::DropForeignKey { .. }
        | Op::RenameConstraint { .. }
        | Op::RenameIndex { .. }
        | Op::AlterColumn { .. }
        | Op::AlterIndexVisibility { .. }
        | Op::AlterConstraintEnforcement { .. }
        | Op::Algorithm { .. }
        | Op::Lock { .. }
        | Op::AutoIncrement { .. }
        | Op::ValidateConstraint { .. }
        | Op::Force
        | Op::OrderBy { .. }
        | Op::Keys { .. }
        | Op::Validation { .. }
        | Op::TableOptions { .. }
        | Op::AddPartitions { .. }
        | Op::RenamePartitions { .. }
        | Op::SetOptionsParens { .. } => ColumnChange::Other,
        Op::Partition(operation) => partition_change(operation, schema)?,
        Op::DropPartitions { .. } => bypassed(operation),
        // the table's rows leave with its tablespace, or arrive with an imported one, without a delete or insert
        Op::DiscardTablespace | Op::ImportTablespace => bypassed(operation),
        other => return Err(format!("unexpected ALTER TABLE operation {other}")),
    };
    Ok(vec![change])
}

/// A partition operation's effect: those that drop, empty, swap or import a partition move rows in or out of the
/// table with no row in the binlog; the others move rows between partitions, or none.
fn partition_change(operation: &AlterTablePartitionOperation, schema: &str) -> Result<ColumnChange, String> {
    use AlterTablePartitionOperation as Op;
    Ok(match operation {
        Op::Exchange { table, .. } => ColumnChange::RowsBypassed {
            operation: operation.to_string(),
            exchanged: Some(table_ref(table, schema)?),
        },
        Op::Drop(_) | Op::Truncate(_) | Op::DiscardTablespace(_) | Op::ImportTablespace(_) => bypassed(operation),
        _ => ColumnChange::Other,
    })
}

/// An index's columns as the statement wrote them: a column's name, or a prefix or expression as its text.
fn index_columns(columns: &[IndexColumn]) -> Vec<String> {
    columns
        .iter()
        .map(|column| match &column.column.expr {
            Expr::Identifier(ident) => ident.value.clone(),
            other => other.to_string(),
        })
        .collect()
}

fn bypassed(operation: &impl std::fmt::Display) -> ColumnChange {
    ColumnChange::RowsBypassed {
        operation: operation.to_string(),
        exchanged: None,
    }
}

fn table_ref(name: &ObjectName, schema: &str) -> Result<TableRef, String> {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|part| {
            part.as_ident()
                .map(|ident| ident.value.clone())
                .ok_or_else(|| format!("table name {name}"))
        })
        .collect::<Result<_, _>>()?;
    match parts.as_slice() {
        [table] => Ok(TableRef::new(schema, table.as_str())),
        [database, table] => Ok(TableRef::new(database.as_str(), table.as_str())),
        _ => Err(format!("table name {name}")),
    }
}

fn single_ident(name: &ObjectName) -> Result<String, String> {
    match name.0.as_slice() {
        [part] => part
            .as_ident()
            .map(|ident| ident.value.clone())
            .ok_or_else(|| format!("database name {name}")),
        _ => Err(format!("database name {name}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(name: &str) -> TableRef {
        TableRef::new("app", name)
    }

    #[test]
    fn ignores_statements_that_are_not_table_ddl() {
        for sql in [
            "BEGIN",
            "GRANT SELECT ON app.* TO 'reader'@'%'",
            "CREATE INDEX by_label ON items (label)",
            "CREATE USER 'x'@'%' IDENTIFIED BY 'y'",
            "CREATE TEMPORARY TABLE scratch (id int)",
        ] {
            assert_eq!(parse_ddl(sql, "app").unwrap(), [], "{sql}");
        }
    }

    #[test]
    fn reads_the_changes_of_the_indexes_that_may_identify_a_row() {
        let identity = |change| ColumnChange::Identity(change);
        let alter = |changes| {
            vec![Ddl::Alter {
                table: t("items"),
                changes,
            }]
        };

        assert_eq!(
            parse_ddl("CREATE UNIQUE INDEX by_code ON items (code, part)", "app").unwrap(),
            alter(vec![identity(IdentityChange::Unique(vec![
                "code".into(),
                "part".into()
            ]))])
        );
        assert_eq!(
            parse_ddl("DROP INDEX by_code ON items", "app").unwrap(),
            alter(vec![identity(IdentityChange::IndexDropped)])
        );
        assert_eq!(
            parse_ddl(
                "ALTER TABLE items DROP PRIMARY KEY, ADD PRIMARY KEY (code), ADD UNIQUE KEY u (part), ADD KEY k (part)",
                "app"
            )
            .unwrap(),
            alter(vec![
                identity(IdentityChange::PrimaryKey),
                identity(IdentityChange::PrimaryKey),
                identity(IdentityChange::Unique(vec!["part".into()])),
                ColumnChange::Other,
            ])
        );
        assert_eq!(
            parse_ddl(
                "ALTER TABLE items ADD COLUMN serial int NOT NULL UNIQUE, DROP INDEX u",
                "app"
            )
            .unwrap(),
            alter(vec![
                ColumnChange::Add("serial".into()),
                identity(IdentityChange::Unique(vec!["serial".into()])),
                identity(IdentityChange::IndexDropped),
            ])
        );
    }

    #[test]
    fn reads_trailing_algorithm_and_lock_clauses_and_a_whole_statement_in_a_version_comment() {
        let trailing = parse_ddl(
            "ALTER TABLE t ADD COLUMN c int AFTER id, ALGORITHM=INPLACE, LOCK=NONE",
            "app",
        )
        .unwrap();
        let wrapped = parse_ddl("/*!80000 ALTER TABLE t ADD COLUMN v json */", "app").unwrap();

        let added = |name: &str| Ddl::Alter {
            table: t("t"),
            changes: vec![ColumnChange::Add(name.into()), ColumnChange::Other, ColumnChange::Other],
        };
        assert_eq!(trailing, [added("c")]);
        assert_eq!(
            wrapped,
            [Ddl::Alter {
                table: t("t"),
                changes: vec![ColumnChange::Add("v".into())]
            }]
        );
    }

    #[test]
    fn reads_a_foreign_key_as_no_change_of_the_referenced_table_and_qualifies_other_databases() {
        let fk = parse_ddl("ALTER TABLE t ADD CONSTRAINT f FOREIGN KEY (a) REFERENCES u (a)", "app").unwrap();
        let other = parse_ddl("TRUNCATE other.t", "app").unwrap();

        assert_eq!(
            fk,
            [Ddl::Alter {
                table: t("t"),
                changes: vec![ColumnChange::Other]
            }]
        );
        assert_eq!(other, [Ddl::Truncate(TableRef::new("other", "t"))]);
    }

    #[test]
    fn reads_table_options_as_no_column_change() {
        let ddl = parse_ddl("ALTER TABLE items ENGINE=InnoDB AUTO_INCREMENT=5", "app").unwrap();

        assert!(
            matches!(&ddl[..], [Ddl::Alter { table, changes }] if *table == t("items")
                && changes.iter().all(|change| *change == ColumnChange::Other)),
            "{ddl:?}"
        );
    }

    #[test]
    fn reads_ddl_with_the_version_comments_mysql_writes() {
        let create = parse_ddl(
            "CREATE TABLE `items` (`id` int NOT NULL, PRIMARY KEY (`id`)) ENGINE=InnoDB \
             /*!80016 DEFAULT ENCRYPTION='N' */",
            "app",
        )
        .unwrap();
        let alter = parse_ddl("ALTER TABLE items /*!80013 ADD COLUMN size int */", "app").unwrap();

        assert_eq!(create, [Ddl::Create(t("items"))]);
        assert_eq!(
            alter,
            [Ddl::Alter {
                table: t("items"),
                changes: vec![ColumnChange::Add("size".into())]
            }]
        );
    }

    #[test]
    fn reads_column_changes_in_statement_order() {
        let ddl = parse_ddl(
            "ALTER TABLE items ADD COLUMN size int AFTER id, RENAME COLUMN label TO title, \
             CHANGE note memo text, MODIFY code bigint FIRST, DROP COLUMN old, ADD INDEX by_size (size)",
            "app",
        )
        .unwrap();

        assert_eq!(
            ddl,
            [Ddl::Alter {
                table: t("items"),
                changes: vec![
                    ColumnChange::Add("size".into()),
                    ColumnChange::Rename {
                        from: "label".into(),
                        to: "title".into()
                    },
                    ColumnChange::Change {
                        from: "note".into(),
                        to: "memo".into(),
                        moved: false
                    },
                    ColumnChange::Change {
                        from: "code".into(),
                        to: "code".into(),
                        moved: true
                    },
                    ColumnChange::Drop("old".into()),
                    ColumnChange::Other,
                ]
            }]
        );
    }

    #[test]
    fn reads_tables_as_the_binlog_writes_them_qualified_or_in_the_default_database() {
        let ddl = parse_ddl(
            "RENAME TABLE `items` TO `items_old`, `other`.`items_new` TO `items`",
            "app",
        )
        .unwrap();

        assert_eq!(
            ddl,
            [
                Ddl::Rename {
                    from: t("items"),
                    to: t("items_old")
                },
                Ddl::Rename {
                    from: TableRef::new("other", "items_new"),
                    to: t("items")
                },
            ]
        );
    }

    #[test]
    fn reads_drops_creates_and_truncates() {
        assert_eq!(
            parse_ddl("DROP TABLE `items`,`other` /* generated by server */", "app").unwrap(),
            [Ddl::Drop(t("items")), Ddl::Drop(t("other"))]
        );
        assert_eq!(
            parse_ddl("CREATE TABLE items (id int PRIMARY KEY)", "app").unwrap(),
            [Ddl::Create(t("items"))]
        );
        assert_eq!(
            parse_ddl("CREATE TABLE IF NOT EXISTS items (id int PRIMARY KEY)", "app").unwrap(),
            [Ddl::CreateIfNotExists(t("items"))]
        );
        assert_eq!(
            parse_ddl("TRUNCATE TABLE items", "app").unwrap(),
            [Ddl::Truncate(t("items"))]
        );
        assert_eq!(
            parse_ddl("DROP DATABASE app", "app").unwrap(),
            [Ddl::DropDatabase("app".into())]
        );
    }

    #[test]
    fn fails_on_table_ddl_whose_table_it_cannot_tell() {
        let err = parse_ddl("ALTER TABLE", "app").unwrap_err();

        assert!(err.contains("ALTER TABLE"), "{err}");
    }

    #[test]
    fn reads_partition_maintenance_rebuilds_and_index_changes_as_no_column_change() {
        for sql in [
            "ALTER TABLE items ADD PARTITION (PARTITION p2027 VALUES LESS THAN (2028))",
            "ALTER TABLE items REORGANIZE PARTITION pmax INTO (PARTITION p1 VALUES LESS THAN (5), \
             PARTITION pmax VALUES LESS THAN MAXVALUE)",
            "ALTER TABLE items COALESCE PARTITION 2",
            "ALTER TABLE items REMOVE PARTITIONING",
            "ALTER TABLE items PARTITION BY RANGE (YEAR(made)) (PARTITION p0 VALUES LESS THAN (2020))",
            "ALTER TABLE items CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
            "ALTER TABLE items CHARACTER SET utf8mb4",
            "ALTER TABLE items FORCE, ALGORITHM=INPLACE",
            "ALTER TABLE items RENAME INDEX by_label TO by_title",
            "ALTER TABLE items ALTER INDEX by_label INVISIBLE",
            "ALTER TABLE items ALTER CHECK positive NOT ENFORCED",
            "ALTER TABLE items ORDER BY label",
            "ALTER TABLE items ENGINE=InnoDB PARTITION BY HASH(id)",
            "ALTER TABLE items ADD INDEX by_label (label), ALGORITHM=INPLACE REMOVE PARTITIONING",
        ] {
            let ddl = parse_ddl(sql, "app").unwrap();

            assert!(
                matches!(&ddl[..], [Ddl::Alter { table, changes }]
                    if *table == t("items") && changes.iter().all(|change| *change == ColumnChange::Other)),
                "{sql}: {ddl:?}"
            );
        }
    }

    #[test]
    fn reads_operations_that_move_rows_without_binlog_rows_as_bypassing_rows() {
        for (sql, operation) in [
            (
                "ALTER TABLE items DROP PARTITION p2020, p2021",
                "DROP PARTITION p2020, p2021",
            ),
            ("ALTER TABLE items TRUNCATE PARTITION ALL", "TRUNCATE PARTITION ALL"),
            (
                "ALTER TABLE items EXCHANGE PARTITION p1 WITH TABLE other.items_archive WITHOUT VALIDATION",
                "EXCHANGE PARTITION p1 WITH TABLE other.items_archive WITHOUT VALIDATION",
            ),
            (
                "ALTER TABLE items DISCARD PARTITION p1 TABLESPACE",
                "DISCARD PARTITION p1 TABLESPACE",
            ),
            (
                "ALTER TABLE items IMPORT PARTITION ALL TABLESPACE",
                "IMPORT PARTITION ALL TABLESPACE",
            ),
            ("ALTER TABLE items DISCARD TABLESPACE", "DISCARD TABLESPACE"),
            ("ALTER TABLE items IMPORT TABLESPACE", "IMPORT TABLESPACE"),
            (
                "ALTER TABLE items ALGORITHM=INPLACE DROP PARTITION p1",
                "DROP PARTITION p1",
            ),
        ] {
            let ddl = parse_ddl(sql, "app").unwrap();

            assert!(
                matches!(&ddl[..], [Ddl::Alter { table, changes }]
                    if *table == t("items")
                        && changes.iter().any(|change| matches!(change,
                            ColumnChange::RowsBypassed { operation: then, .. } if then == operation))),
                "{sql}: {ddl:?}"
            );
        }
    }

    #[test]
    fn names_the_table_a_partition_is_exchanged_with() {
        let ddl = parse_ddl(
            "ALTER TABLE items EXCHANGE PARTITION p1 WITH TABLE items_archive",
            "app",
        )
        .unwrap();

        assert!(
            matches!(&ddl[..], [Ddl::Alter { changes, .. }]
                if matches!(&changes[..], [ColumnChange::RowsBypassed { exchanged: Some(table), .. }]
                    if *table == t("items_archive"))),
            "{ddl:?}"
        );
    }

    #[test]
    fn tells_row_changes_written_as_statements() {
        for sql in [
            "INSERT INTO items VALUES (1)",
            "/* a comment */ replace into items values (1)",
            "UPDATE items SET size = 1",
            "DELETE FROM items",
            "WITH old AS (SELECT id FROM items) DELETE items FROM items JOIN old USING (id)",
        ] {
            assert!(is_statement_change(sql), "{sql}");
        }
        for sql in ["BEGIN", "ALTER TABLE items ADD COLUMN size int", "SAVEPOINT a"] {
            assert!(!is_statement_change(sql), "{sql}");
        }
    }

    #[test]
    fn reads_columns_added_in_parentheses_in_order() {
        let ddl = parse_ddl("ALTER TABLE items ADD COLUMN (size int, note text)", "app").unwrap();

        assert_eq!(
            ddl,
            [Ddl::Alter {
                table: t("items"),
                changes: vec![ColumnChange::Add("size".into()), ColumnChange::Add("note".into())]
            }]
        );
    }

    #[test]
    fn reads_an_alter_it_cannot_parse_as_an_unknown_change_of_its_table_only() {
        // the server rejects such a statement, so only a parser behind the server's grammar would meet one
        for sql in ["ALTER TABLE items FROBNICATE", "ALTER TABLE items ADD COLUMN"] {
            let ddl = parse_ddl(sql, "app").unwrap();

            assert!(
                matches!(&ddl[..], [Ddl::Alter { table, changes }]
                    if *table == t("items") && matches!(&changes[..], [ColumnChange::Unknown(reason)] if reason.contains(sql))),
                "{sql}: {ddl:?}"
            );
        }
    }
}
