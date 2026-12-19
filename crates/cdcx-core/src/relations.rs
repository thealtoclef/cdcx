use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::{Error, Result, TableRef};

/// A table in the requested source and any table-level blocker discovery found.
/// Discovery does not replace the checks at read time.
#[derive(Debug, Clone)]
pub struct DiscoveredTable {
    pub table: TableRef,
    pub rejection_reason: Option<String>,
}

/// The tables a change stream announced, by the engine's table id (a Postgres relation OID). A read resolves the requested tables to their ids when it starts and matches announcements by id, never
/// by name: a stream replays changes under the name a table had when they were made, so a table renamed since
/// still announces its old name, and a table dropped and recreated under the same name is another table.
#[derive(Debug)]
pub struct RelationMap<R> {
    requested: HashMap<u64, TableRef>,
    announced: HashMap<u64, Arc<R>>,
}

impl<R> RelationMap<R> {
    /// A map of the requested tables, by the id each has when the read starts.
    pub fn new(requested: HashMap<u64, TableRef>) -> Self {
        Self {
            requested,
            announced: HashMap::new(),
        }
    }

    /// The requested table an announcement is for, under the name the caller requested it by, or `None` for a
    /// table the read skips. A table announced under a requested name but another id was dropped and recreated, or
    /// renamed and replaced, since the change was made: its changes are not the requested table's, and reading on
    /// would mix two tables under one name.
    pub fn resolve(&self, id: u64, announced: &TableRef) -> Result<Option<TableRef>> {
        if let Some(table) = self.requested.get(&id) {
            return Ok(Some(table.clone()));
        }
        match self.requested.values().find(|table| *table == announced) {
            Some(table) => Err(Error::TableReplaced {
                table: table.to_string(),
                relation: id,
            }),
            None => Ok(None),
        }
    }

    /// Records the definition of a requested table, or its new one.
    pub fn announce(&mut self, id: u64, relation: Arc<R>) {
        self.announced.insert(id, relation);
    }

    /// The definition of the table a change at `position` belongs to, or `None` for a table the read skips. A
    /// stream announces a table before its first change, so a change of a requested table it did not announce is
    /// an error.
    pub fn get(&self, id: u64, position: impl fmt::Display) -> Result<Option<Arc<R>>> {
        if !self.requested.contains_key(&id) {
            return Ok(None);
        }
        self.announced
            .get(&id)
            .cloned()
            .map(Some)
            .ok_or_else(|| Error::UnannouncedRelation {
                relation: id,
                position: position.to_string(),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wanted() -> RelationMap<&'static str> {
        RelationMap::new(HashMap::from([(7, TableRef::new("public", "wanted"))]))
    }

    #[test]
    fn resolves_a_requested_table_by_id_whatever_name_it_is_announced_under() {
        let relations = wanted();

        let renamed = relations.resolve(7, &TableRef::new("public", "renamed")).unwrap();
        let other = relations.resolve(8, &TableRef::new("public", "other")).unwrap();

        assert_eq!(renamed, Some(TableRef::new("public", "wanted")));
        assert_eq!(other, None);
    }

    #[test]
    fn fails_on_another_table_announced_under_a_requested_name() {
        let err = wanted()
            .resolve(8, &TableRef::new("public", "wanted"))
            .unwrap_err()
            .to_string();

        assert!(err.contains("public.wanted") && err.contains('8'), "{err}");
    }

    #[test]
    fn fails_on_a_change_before_its_table_was_announced_and_skips_other_tables() {
        let mut relations = wanted();

        let err = relations.get(7, "0/10").unwrap_err().to_string();
        relations.announce(7, Arc::new("definition"));

        assert!(err.contains('7') && err.contains("0/10"), "{err}");
        assert!(relations.get(8, "0/10").unwrap().is_none());
        assert_eq!(*relations.get(7, "0/10").unwrap().unwrap(), "definition");
    }
}
