use crate::ast::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

#[derive(Serialize, Deserialize, Default, Clone)]
pub struct Database {
    pub tables: HashMap<String, Table>,
    pub indexes: HashMap<String, Index>,
    #[serde(default)]
    pub views: HashMap<String, View>,
    #[serde(default)]
    pub composite_indexes: HashMap<String, CompositeIndex>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowId(pub u64);

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct View {
    pub name: String,
    pub query_sql: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Index {
    pub name: String,
    pub table: String,
    pub column: String,
    #[serde(with = "index_entries")]
    pub entries: BTreeMap<Value, Vec<RowId>>,
    #[serde(default, with = "optional_filter_expression")]
    pub filter_expr: Option<Expression>,
}

mod index_entries {
    use super::*;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(
        entries: &BTreeMap<Value, Vec<RowId>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serde_json::Map::new();
        for (key, value) in entries {
            let key_str = value_to_string(key);
            map.insert(
                key_str,
                serde_json::to_value(value).map_err(serde::ser::Error::custom)?,
            );
        }
        map.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<BTreeMap<Value, Vec<RowId>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let map: serde_json::Map<String, serde_json::Value> =
            serde_json::Map::deserialize(deserializer)?;
        let mut entries = BTreeMap::new();
        for (key_str, value) in map {
            let key = string_to_value(&key_str);
            let indices: Vec<RowId> =
                serde_json::from_value(value).map_err(serde::de::Error::custom)?;
            entries.insert(key, indices);
        }
        Ok(entries)
    }

    fn value_to_string(v: &Value) -> String {
        match v {
            Value::Null => "NULL".to_string(),
            Value::Integer(i) => format!("I:{}", i),
            Value::Float(f) => format!("F:{}", f),
            Value::Text(s) => format!("S:{}", s),
            Value::Boolean(b) => format!("B:{}", b),
            Value::Date(d) => format!("D:{}", d),
            Value::Time(t) => format!("TM:{}", t),
            Value::DateTime(dt) => format!("DT:{}", dt),
        }
    }

    fn string_to_value(s: &str) -> Value {
        if s == "NULL" {
            return Value::Null;
        }
        if let Some(rest) = s.strip_prefix("I:")
            && let Ok(i) = rest.parse::<i64>()
        {
            return Value::Integer(i);
        }
        if let Some(rest) = s.strip_prefix("F:")
            && let Ok(f) = rest.parse::<f64>()
        {
            return Value::Float(f);
        }
        if let Some(rest) = s.strip_prefix("S:") {
            return Value::Text(rest.to_string());
        }
        if let Some(rest) = s.strip_prefix("B:")
            && let Ok(b) = rest.parse::<bool>()
        {
            return Value::Boolean(b);
        }
        if let Some(rest) = s.strip_prefix("D:") {
            return Value::Date(rest.to_string());
        }
        if let Some(rest) = s.strip_prefix("TM:") {
            return Value::Time(rest.to_string());
        }
        if let Some(rest) = s.strip_prefix("DT:") {
            return Value::DateTime(rest.to_string());
        }
        Value::Text(s.to_string())
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct Table {
    pub columns: Vec<ColumnDefinition>,
    pub rows: Vec<Vec<Value>>,
    #[serde(default)]
    pub row_ids: Vec<RowId>,
    #[serde(default = "default_next_row_id")]
    pub next_row_id: u64,
    #[serde(default)]
    pub constraints: Vec<TableConstraint>,
    #[serde(skip)]
    row_id_positions: HashMap<RowId, usize>,
}

fn default_next_row_id() -> u64 {
    1
}

impl Table {
    pub fn with_rows_and_ids(
        columns: Vec<ColumnDefinition>,
        rows: Vec<Vec<Value>>,
        row_ids: Vec<RowId>,
        next_row_id: u64,
        constraints: Vec<TableConstraint>,
    ) -> Self {
        let row_count = rows.len();
        let mut table = Self {
            columns,
            rows,
            row_ids,
            next_row_id,
            constraints,
            row_id_positions: HashMap::with_capacity(row_count),
        };
        table.ensure_row_ids();
        table
    }

    pub fn new(
        columns: Vec<ColumnDefinition>,
        rows: Vec<Vec<Value>>,
        constraints: Vec<TableConstraint>,
    ) -> Self {
        Self::with_rows_and_ids(
            columns,
            rows,
            Vec::new(),
            default_next_row_id(),
            constraints,
        )
    }

    fn rebuild_row_id_positions(&mut self) {
        self.row_id_positions.clear();
        self.row_id_positions.reserve(self.row_ids.len());
        for (position, row_id) in self.row_ids.iter().copied().enumerate() {
            self.row_id_positions.insert(row_id, position);
        }
    }

    fn update_row_id_positions_from(&mut self, start: usize) {
        for position in start..self.row_ids.len() {
            self.row_id_positions
                .insert(self.row_ids[position], position);
        }
    }

    pub fn ensure_row_ids(&mut self) {
        if self.row_ids.len() != self.rows.len() {
            self.row_ids = (1..=self.rows.len() as u64).map(RowId).collect();
        }

        let max_existing = self
            .row_ids
            .iter()
            .map(|row_id| row_id.0)
            .max()
            .unwrap_or(0);
        if self.next_row_id <= max_existing {
            self.next_row_id = max_existing + 1;
        }
        if self.next_row_id == 0 {
            self.next_row_id = default_next_row_id();
        }
        self.rebuild_row_id_positions();
    }

    fn has_normalized_row_ids(&self) -> bool {
        if self.row_ids.len() != self.rows.len() || self.next_row_id == 0 {
            return false;
        }

        let max_existing = self
            .row_ids
            .iter()
            .map(|row_id| row_id.0)
            .max()
            .unwrap_or(0);
        self.next_row_id > max_existing
    }

    pub fn iter_rows_with_ids(&self) -> impl Iterator<Item = (RowId, &Vec<Value>)> {
        self.row_ids.iter().copied().zip(self.rows.iter())
    }

    pub fn row_id_at(&self, position: usize) -> Option<RowId> {
        self.row_ids.get(position).copied()
    }

    pub fn position_of_row_id(&self, row_id: RowId) -> Option<usize> {
        self.row_id_positions.get(&row_id).copied().or_else(|| {
            self.row_ids
                .iter()
                .position(|candidate| *candidate == row_id)
        })
    }

    pub fn row_by_id(&self, row_id: RowId) -> Option<&Vec<Value>> {
        self.position_of_row_id(row_id)
            .and_then(|position| self.rows.get(position))
    }

    pub fn row_mut_by_id(&mut self, row_id: RowId) -> Option<&mut Vec<Value>> {
        let position = self.position_of_row_id(row_id)?;
        self.rows.get_mut(position)
    }

    pub fn insert_row(&mut self, row: Vec<Value>) -> RowId {
        self.ensure_row_ids();
        let row_id = RowId(self.next_row_id);
        self.next_row_id += 1;
        self.rows.push(row);
        self.row_ids.push(row_id);
        self.row_id_positions.insert(row_id, self.rows.len() - 1);
        row_id
    }

    pub fn insert_row_at(&mut self, position: usize, row_id: RowId, row: Vec<Value>) {
        self.ensure_row_ids();
        let position = position.min(self.rows.len());
        self.rows.insert(position, row);
        self.row_ids.insert(position, row_id);
        if self.next_row_id <= row_id.0 {
            self.next_row_id = row_id.0 + 1;
        }
        self.update_row_id_positions_from(position);
    }

    pub fn remove_row_by_id(&mut self, row_id: RowId) -> Option<(usize, Vec<Value>)> {
        self.ensure_row_ids();
        let position = self.position_of_row_id(row_id)?;
        self.row_ids.remove(position);
        let row = self.rows.remove(position);
        self.row_id_positions.remove(&row_id);
        self.update_row_id_positions_from(position);
        Some((position, row))
    }

    pub fn set_row_by_id(&mut self, row_id: RowId, row: Vec<Value>) -> Option<()> {
        let position = self.position_of_row_id(row_id)?;
        self.rows[position] = row;
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(value: i64) -> Vec<Value> {
        vec![Value::Integer(value)]
    }

    #[test]
    fn insert_row_at_updates_shifted_row_id_positions() {
        let mut table = Table::with_rows_and_ids(
            Vec::new(),
            vec![row(10), row(30)],
            vec![RowId(10), RowId(30)],
            31,
            Vec::new(),
        );

        table.insert_row_at(1, RowId(20), row(20));

        assert_eq!(table.position_of_row_id(RowId(10)), Some(0));
        assert_eq!(table.position_of_row_id(RowId(20)), Some(1));
        assert_eq!(table.position_of_row_id(RowId(30)), Some(2));
        assert_eq!(table.row_by_id(RowId(30)), Some(&row(30)));
    }

    #[test]
    fn remove_row_by_id_updates_shifted_row_id_positions() {
        let mut table = Table::with_rows_and_ids(
            Vec::new(),
            vec![row(10), row(20), row(30)],
            vec![RowId(10), RowId(20), RowId(30)],
            31,
            Vec::new(),
        );

        assert_eq!(table.remove_row_by_id(RowId(20)), Some((1, row(20))));

        assert_eq!(table.position_of_row_id(RowId(10)), Some(0));
        assert_eq!(table.position_of_row_id(RowId(20)), None);
        assert_eq!(table.position_of_row_id(RowId(30)), Some(1));
        assert_eq!(table.row_by_id(RowId(30)), Some(&row(30)));
    }

    #[test]
    fn table_row_id_positions_remain_reserved_after_rebuilds() {
        let mut table = Table::with_rows_and_ids(
            Vec::new(),
            vec![row(10), row(30)],
            vec![RowId(10), RowId(30)],
            31,
            Vec::new(),
        );

        table.insert_row_at(1, RowId(20), row(20));

        assert_eq!(table.position_of_row_id(RowId(10)), Some(0));
        assert_eq!(table.position_of_row_id(RowId(20)), Some(1));
        assert_eq!(table.position_of_row_id(RowId(30)), Some(2));
        assert!(table.row_id_positions.capacity() >= table.row_ids.len());

        let (position, removed_row) = table.remove_row_by_id(RowId(20)).unwrap();

        assert_eq!(position, 1);
        assert_eq!(removed_row, row(20));
        assert_eq!(table.position_of_row_id(RowId(10)), Some(0));
        assert_eq!(table.position_of_row_id(RowId(30)), Some(1));
        assert!(table.row_id_positions.capacity() >= table.row_ids.len());
    }

    #[test]
    fn table_reports_normalized_row_ids_without_mutation() {
        let mut table = Table::new(Vec::new(), vec![Vec::new()], Vec::new());

        assert!(table.has_normalized_row_ids());

        table.next_row_id = 1;
        assert!(!table.has_normalized_row_ids());

        table.next_row_id = 2;
        table.row_ids.clear();
        assert!(!table.has_normalized_row_ids());
    }

    #[test]
    fn database_reports_stale_row_ids_until_normalized() {
        let mut db = Database::new();
        let mut table = Table::new(Vec::new(), vec![Vec::new(), Vec::new()], Vec::new());
        table.row_ids.pop();
        db.tables.insert("items".to_string(), table);

        assert!(!db.has_normalized_row_ids());

        db.normalize_row_ids();
        assert!(db.has_normalized_row_ids());
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CompositeIndex {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    #[serde(with = "composite_index_entries")]
    pub entries: BTreeMap<Vec<Value>, Vec<RowId>>,
    #[serde(default, with = "optional_filter_expression")]
    pub filter_expr: Option<Expression>,
}

mod optional_filter_expression {
    use super::*;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum StoredFilter {
        Expression(Expression),
        LegacyDebugString(String),
    }

    pub fn serialize<S>(filter: &Option<Expression>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        filter.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Expression>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Ok(match Option::<StoredFilter>::deserialize(deserializer)? {
            Some(StoredFilter::Expression(expr)) => Some(expr),
            Some(StoredFilter::LegacyDebugString(_)) | None => None,
        })
    }
}

mod composite_index_entries {
    use super::*;
    use serde::ser::SerializeSeq;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(
        entries: &BTreeMap<Vec<Value>, Vec<RowId>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut seq = serializer.serialize_seq(Some(entries.len()))?;
        for (key, row_ids) in entries {
            seq.serialize_element(&(key, row_ids))?;
        }
        seq.end()
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<BTreeMap<Vec<Value>, Vec<RowId>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let converted: Vec<(Vec<Value>, Vec<RowId>)> = Vec::deserialize(deserializer)?;
        Ok(converted.into_iter().collect())
    }
}

impl Database {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn normalize_row_ids(&mut self) {
        for table in self.tables.values_mut() {
            table.ensure_row_ids();
        }
    }

    pub(crate) fn has_normalized_row_ids(&self) -> bool {
        self.tables.values().all(Table::has_normalized_row_ids)
    }
}

pub trait DatabaseCatalog {
    fn get_table(&self, name: &str) -> Option<&Table>;
    fn get_index(&self, name: &str) -> Option<&Index>;
    fn get_view(&self, name: &str) -> Option<&View>;
    fn get_composite_index(&self, name: &str) -> Option<&CompositeIndex>;
    fn indexes_iter(&self) -> Box<dyn Iterator<Item = &Index> + '_>;
    fn composite_indexes_iter(&self) -> Box<dyn Iterator<Item = &CompositeIndex> + '_>;

    fn contains_table(&self, name: &str) -> bool {
        self.get_table(name).is_some()
    }

    fn contains_view(&self, name: &str) -> bool {
        self.get_view(name).is_some()
    }
}

impl DatabaseCatalog for Database {
    fn get_table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name)
    }

    fn get_index(&self, name: &str) -> Option<&Index> {
        self.indexes.get(name)
    }

    fn get_view(&self, name: &str) -> Option<&View> {
        self.views.get(name)
    }

    fn get_composite_index(&self, name: &str) -> Option<&CompositeIndex> {
        self.composite_indexes.get(name)
    }

    fn indexes_iter(&self) -> Box<dyn Iterator<Item = &Index> + '_> {
        Box::new(self.indexes.values())
    }

    fn composite_indexes_iter(&self) -> Box<dyn Iterator<Item = &CompositeIndex> + '_> {
        Box::new(self.composite_indexes.values())
    }
}

impl DatabaseCatalog for std::sync::RwLockReadGuard<'_, Database> {
    fn get_table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name)
    }

    fn get_index(&self, name: &str) -> Option<&Index> {
        self.indexes.get(name)
    }

    fn get_view(&self, name: &str) -> Option<&View> {
        self.views.get(name)
    }

    fn get_composite_index(&self, name: &str) -> Option<&CompositeIndex> {
        self.composite_indexes.get(name)
    }

    fn indexes_iter(&self) -> Box<dyn Iterator<Item = &Index> + '_> {
        Box::new(self.indexes.values())
    }

    fn composite_indexes_iter(&self) -> Box<dyn Iterator<Item = &CompositeIndex> + '_> {
        Box::new(self.composite_indexes.values())
    }
}

impl DatabaseCatalog for std::sync::RwLockWriteGuard<'_, Database> {
    fn get_table(&self, name: &str) -> Option<&Table> {
        self.tables.get(name)
    }

    fn get_index(&self, name: &str) -> Option<&Index> {
        self.indexes.get(name)
    }

    fn get_view(&self, name: &str) -> Option<&View> {
        self.views.get(name)
    }

    fn get_composite_index(&self, name: &str) -> Option<&CompositeIndex> {
        self.composite_indexes.get(name)
    }

    fn indexes_iter(&self) -> Box<dyn Iterator<Item = &Index> + '_> {
        Box::new(self.indexes.values())
    }

    fn composite_indexes_iter(&self) -> Box<dyn Iterator<Item = &CompositeIndex> + '_> {
        Box::new(self.composite_indexes.values())
    }
}

pub struct ScopedDatabase<'a> {
    base: &'a dyn DatabaseCatalog,
    temp_table_name: String,
    temp_table: Table,
}

impl<'a> ScopedDatabase<'a> {
    pub fn new(
        base: &'a dyn DatabaseCatalog,
        temp_table_name: String,
        columns: Vec<ColumnDefinition>,
    ) -> Self {
        let temp_table =
            Table::with_rows_and_ids(columns, vec![Vec::new()], vec![RowId(1)], 2, Vec::new());

        Self::with_table(base, temp_table_name, temp_table)
    }

    pub(crate) fn with_table(
        base: &'a dyn DatabaseCatalog,
        temp_table_name: String,
        temp_table: Table,
    ) -> Self {
        Self {
            base,
            temp_table_name,
            temp_table,
        }
    }

    pub fn update_temp_row(&mut self, row: &[Value]) {
        if self.temp_table.rows.is_empty() {
            self.temp_table.rows.push(row.to_vec());
        } else {
            self.temp_table.rows[0].clear();
            self.temp_table.rows[0].extend_from_slice(row);
        }
        self.temp_table.row_ids.clear();
        self.temp_table.row_ids.push(RowId(1));
        self.temp_table.next_row_id = 2;
        self.temp_table.ensure_row_ids();
    }
}

impl DatabaseCatalog for ScopedDatabase<'_> {
    fn get_table(&self, name: &str) -> Option<&Table> {
        if name == self.temp_table_name {
            Some(&self.temp_table)
        } else {
            self.base.get_table(name)
        }
    }

    fn get_index(&self, name: &str) -> Option<&Index> {
        self.base.get_index(name)
    }

    fn get_view(&self, name: &str) -> Option<&View> {
        self.base.get_view(name)
    }

    fn get_composite_index(&self, name: &str) -> Option<&CompositeIndex> {
        self.base.get_composite_index(name)
    }

    fn indexes_iter(&self) -> Box<dyn Iterator<Item = &Index> + '_> {
        self.base.indexes_iter()
    }

    fn composite_indexes_iter(&self) -> Box<dyn Iterator<Item = &CompositeIndex> + '_> {
        self.base.composite_indexes_iter()
    }
}
