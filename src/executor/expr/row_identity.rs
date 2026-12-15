use crate::ast::{BinaryOperator, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::compare::{compare_values, compare_values_for_sort};

/// Canonical form of a row cell under SQL identity. Identity-equal cells do
/// NOT always map to equal canonical forms, because epsilon-close numerics and
/// NaN payloads differ. Equal canonical forms always mean identity-equal
/// cells, so exact index hits are sound.
#[derive(Clone, PartialEq, Eq, Hash)]
enum IdentityCell {
    /// Finite numeric as its canonical f64 bit pattern (-0.0 collapsed onto
    /// 0.0, integers through their f64 cast like the comparison evaluator).
    Numeric(u64),
    /// All NaNs compare equal for sort identity regardless of payload.
    NanFloat,
    InfiniteFloat(bool),
    Text(String),
    Boolean(bool),
    Date(String),
    Time(String),
    DateTime(String),
    Null,
}

fn identity_cells(row: &[Value]) -> Vec<IdentityCell> {
    row.iter()
        .map(|value| match value {
            Value::Integer(value) => IdentityCell::Numeric(((*value as f64) + 0.0).to_bits()),
            Value::Float(value) if value.is_finite() => {
                IdentityCell::Numeric((value + 0.0).to_bits())
            }
            Value::Float(value) if value.is_nan() => IdentityCell::NanFloat,
            Value::Float(value) => IdentityCell::InfiniteFloat(value.is_sign_positive()),
            Value::Text(value) => IdentityCell::Text(value.clone()),
            Value::Boolean(value) => IdentityCell::Boolean(*value),
            Value::Date(value) => IdentityCell::Date(value.clone()),
            Value::Time(value) => IdentityCell::Time(value.clone()),
            Value::DateTime(value) => IdentityCell::DateTime(value.clone()),
            Value::Null => IdentityCell::Null,
        })
        .collect()
}

#[derive(Clone, Copy, PartialEq)]
struct OrderedF64(f64);

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            Ordering::Equal
        } else if self.0 < other.0 {
            Ordering::Less
        } else {
            Ordering::Greater
        }
    }
}

enum IdentityProbe {
    /// The row's canonical form was recorded before, at this position.
    Hit(usize),
    /// No previously recorded row can be identity-equal to this one.
    New,
    /// An epsilon-close candidate exists; the caller must compare linearly.
    MaybeEqual,
}

/// Index over rows compared with `rows_equal_for_sql_identity`. Exact
/// canonical matches resolve through a hash map; rows without any
/// epsilon-close numeric candidate are proven new through per-column value
/// trees, so the linear identity scan runs only for ambiguous, epsilon-close
/// keys.
struct RowIdentityIndex {
    exact: HashMap<Vec<IdentityCell>, usize>,
    numeric_columns: HashMap<usize, BTreeSet<OrderedF64>>,
}

impl RowIdentityIndex {
    fn new() -> Self {
        Self {
            exact: HashMap::new(),
            numeric_columns: HashMap::new(),
        }
    }

    fn probe(&self, row: &[Value]) -> IdentityProbe {
        if let Some(&index) = self.exact.get(&identity_cells(row)) {
            return IdentityProbe::Hit(index);
        }
        for (column, value) in row.iter().enumerate() {
            let Some(value) = finite_numeric_cell(value) else {
                continue;
            };
            let has_epsilon_candidate = self.numeric_columns.get(&column).is_some_and(|values| {
                values
                    .range(OrderedF64(value - f64::EPSILON)..=OrderedF64(value + f64::EPSILON))
                    .next()
                    .is_some()
            });
            if !has_epsilon_candidate {
                // This cell differs from every recorded row's cell by at
                // least epsilon, so no recorded row is identity-equal.
                return IdentityProbe::New;
            }
        }
        if self.exact.is_empty() {
            return IdentityProbe::New;
        }
        IdentityProbe::MaybeEqual
    }

    fn record(&mut self, row: &[Value], index: usize) {
        // Keep the first position for a canonical form, matching what a
        // linear scan over insertion order would find.
        self.exact.entry(identity_cells(row)).or_insert(index);
        for (column, value) in row.iter().enumerate() {
            if let Some(value) = finite_numeric_cell(value) {
                self.numeric_columns
                    .entry(column)
                    .or_default()
                    .insert(OrderedF64(value + 0.0));
            }
        }
    }
}

fn finite_numeric_cell(value: &Value) -> Option<f64> {
    match value {
        Value::Integer(value) => Some(*value as f64),
        Value::Float(value) if value.is_finite() => Some(*value),
        _ => None,
    }
}

pub(crate) struct SqlRowMap<V> {
    non_numeric: BTreeMap<Vec<Value>, V>,
    numeric: Vec<(Vec<Value>, V)>,
    numeric_index: RowIdentityIndex,
}

impl<V> SqlRowMap<V> {
    pub(crate) fn new() -> Self {
        Self::with_capacity(0)
    }

    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            non_numeric: BTreeMap::new(),
            numeric: Vec::with_capacity(capacity),
            numeric_index: RowIdentityIndex::new(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.non_numeric.is_empty() && self.numeric.is_empty()
    }

    pub(crate) fn entry_or_insert_with(
        &mut self,
        key: Vec<Value>,
        default: impl FnOnce() -> V,
    ) -> (&mut V, bool) {
        if row_has_finite_numeric_value(&key) {
            let existing = match self.numeric_index.probe(&key) {
                IdentityProbe::Hit(index) => return (&mut self.numeric[index].1, false),
                IdentityProbe::New => None,
                IdentityProbe::MaybeEqual => self
                    .numeric
                    .iter()
                    .position(|(candidate, _)| rows_equal_for_sql_identity(candidate, &key)),
            };
            match existing {
                Some(index) => {
                    self.numeric_index.record(&key, index);
                    (&mut self.numeric[index].1, false)
                }
                None => {
                    let index = self.numeric.len();
                    self.numeric_index.record(&key, index);
                    self.numeric.push((key, default()));
                    (&mut self.numeric[index].1, true)
                }
            }
        } else {
            let mut inserted = false;
            let value = self.non_numeric.entry(key).or_insert_with(|| {
                inserted = true;
                default()
            });
            (value, inserted)
        }
    }

    pub(crate) fn get(&self, key: &[Value]) -> Option<&V> {
        if row_has_finite_numeric_value(key) {
            let index = match self.numeric_index.probe(key) {
                IdentityProbe::Hit(index) => Some(index),
                IdentityProbe::New => None,
                IdentityProbe::MaybeEqual => self
                    .numeric
                    .iter()
                    .position(|(candidate, _)| rows_equal_for_sql_identity(candidate, key)),
            };
            index.map(|index| &self.numeric[index].1)
        } else {
            self.non_numeric.get(key)
        }
    }

    pub(crate) fn into_entries(self) -> Vec<(Vec<Value>, V)> {
        let mut entries = Vec::with_capacity(self.non_numeric.len() + self.numeric.len());
        entries.extend(self.non_numeric);
        entries.extend(self.numeric);
        entries
    }

    pub(crate) fn into_values(self) -> Vec<V> {
        let mut values = Vec::with_capacity(self.non_numeric.len() + self.numeric.len());
        values.extend(self.non_numeric.into_values());
        values.extend(self.numeric.into_iter().map(|(_, value)| value));
        values
    }
}

pub(crate) struct SqlRowSet(SqlRowMap<()>);

impl SqlRowSet {
    pub(crate) fn new() -> Self {
        Self(SqlRowMap::new())
    }

    pub(crate) fn insert(&mut self, row: Vec<Value>) -> bool {
        self.0.entry_or_insert_with(row, || ()).1
    }
}

pub(crate) struct SqlRowMultiset(SqlRowMap<usize>);

impl SqlRowMultiset {
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self(SqlRowMap::with_capacity(capacity))
    }

    pub(crate) fn add(&mut self, row: Vec<Value>) -> bool {
        let (count, is_new) = self.0.entry_or_insert_with(row, || 0);
        *count += 1;
        is_new
    }

    pub(crate) fn count(&self, row: &[Value]) -> usize {
        self.0.get(row).copied().unwrap_or(0)
    }

    pub(crate) fn contains(&self, row: &[Value]) -> bool {
        self.count(row) > 0
    }
}

fn row_has_finite_numeric_value(row: &[Value]) -> bool {
    row.iter().any(is_finite_numeric_value)
}

fn rows_equal_for_sql_identity(left: &[Value], right: &[Value]) -> bool {
    left.len() == right.len()
        && left
            .iter()
            .zip(right)
            .all(|(left, right)| values_equal_for_sql_identity(left, right))
}

pub(crate) fn values_equal_for_sql_identity(left: &Value, right: &Value) -> bool {
    if is_finite_numeric_value(left) && is_finite_numeric_value(right) {
        compare_values(left, &BinaryOperator::Equal, right).unwrap_or(false)
    } else {
        compare_values_for_sort(left, right) == Ordering::Equal
    }
}

fn is_finite_numeric_value(value: &Value) -> bool {
    match value {
        Value::Integer(_) => true,
        Value::Float(value) => value.is_finite(),
        _ => false,
    }
}
