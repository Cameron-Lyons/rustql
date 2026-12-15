use serde::de::{self, EnumAccess, VariantAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, fmt};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Statement {
    Select(SelectStatement),
    Insert(InsertStatement),
    Update(UpdateStatement),
    Delete(DeleteStatement),
    CreateTable(CreateTableStatement),
    DropTable(DropTableStatement),
    AlterTable(AlterTableStatement),
    CreateIndex(CreateIndexStatement),
    DropIndex(DropIndexStatement),
    TruncateTable { table_name: String },
    CreateView { name: String, query_sql: String },
    DropView { name: String, if_exists: bool },
    BeginTransaction,
    CommitTransaction,
    RollbackTransaction,
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
    Explain(SelectStatement),
    ExplainAnalyze(SelectStatement),
    Describe(String),
    ShowTables,
    Analyze(String),
    Merge(MergeStatement),
    Do { statements: Vec<Statement> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum SetOperation {
    Union,
    UnionAll,
    Intersect,
    IntersectAll,
    Except,
    ExceptAll,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SelectStatement {
    pub ctes: Vec<Cte>,
    pub distinct: bool,
    pub distinct_on: Option<Vec<Expression>>,
    pub columns: Vec<Column>,
    pub from: String,
    pub from_alias: Option<String>,
    pub from_subquery: Option<(Box<SelectStatement>, String)>,
    pub from_function: Option<TableFunction>,
    pub joins: Vec<Join>,
    pub where_clause: Option<Expression>,
    pub group_by: Option<GroupByClause>,
    pub having: Option<Expression>,
    pub order_by: Option<Vec<OrderByExpr>>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub fetch: Option<FetchClause>,
    pub set_op: Option<(SetOperation, Box<SelectStatement>)>,
    pub window_definitions: Vec<WindowDefinition>,
    pub from_values: Option<(Vec<Vec<Expression>>, String, Vec<String>)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FetchClause {
    pub count: usize,
    pub with_ties: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum GroupByClause {
    Simple(Vec<Expression>),
    GroupingSets(Vec<Vec<Expression>>),
    Rollup(Vec<Expression>),
    Cube(Vec<Expression>),
}

impl GroupByClause {
    pub fn exprs(&self) -> &[Expression] {
        match self {
            GroupByClause::Simple(exprs)
            | GroupByClause::Rollup(exprs)
            | GroupByClause::Cube(exprs) => exprs,
            GroupByClause::GroupingSets(sets) => sets.first().map(Vec::as_slice).unwrap_or(&[]),
        }
    }

    pub(crate) fn visit_mut_expressions(&mut self, f: &mut impl FnMut(&mut Expression)) {
        match self {
            GroupByClause::Simple(exprs)
            | GroupByClause::Rollup(exprs)
            | GroupByClause::Cube(exprs) => {
                for expr in exprs {
                    expr.visit_mut(f);
                }
            }
            GroupByClause::GroupingSets(sets) => {
                for set in sets {
                    for expr in set {
                        expr.visit_mut(f);
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TableFunction {
    pub name: String,
    pub args: Vec<Expression>,
    pub alias: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cte {
    pub name: String,
    pub query: SelectStatement,
    pub recursive: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Join {
    pub join_type: JoinType,
    pub table: String,
    pub table_alias: Option<String>,
    pub on: Option<Expression>,
    pub using_columns: Option<Vec<String>>,
    pub lateral: bool,
    pub subquery: Option<(Box<SelectStatement>, String)>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    Natural,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Column {
    All,
    Named {
        name: String,
        alias: Option<String>,
    },
    Function(AggregateFunction),
    Subquery(Box<SelectStatement>),
    Expression {
        expr: Expression,
        alias: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AggregateFunction {
    pub function: AggregateFunctionType,
    pub expr: Box<Expression>,
    pub distinct: bool,
    pub alias: Option<String>,
    pub separator: Option<String>,
    pub percentile: Option<f64>,
    pub filter: Option<Box<Expression>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AggregateFunctionType {
    Count,
    Sum,
    Avg,
    Min,
    Max,
    Stddev,
    Variance,
    GroupConcat,
    BoolAnd,
    BoolOr,
    Median,
    Mode,
    PercentileCont,
    PercentileDisc,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InsertStatement {
    pub table: String,
    pub columns: Option<Vec<String>>,
    pub values: Vec<Vec<Expression>>,
    pub source_query: Option<Box<SelectStatement>>,
    pub on_conflict: Option<OnConflictClause>,
    pub returning: Option<Vec<Column>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OnConflictClause {
    pub columns: Vec<String>,
    pub action: OnConflictAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum OnConflictAction {
    DoNothing,
    DoUpdate { assignments: Vec<Assignment> },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdateStatement {
    pub table: String,
    pub assignments: Vec<Assignment>,
    pub where_clause: Option<Expression>,
    pub from: Option<UpdateFrom>,
    pub returning: Option<Vec<Column>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UpdateFrom {
    pub table: String,
    pub alias: Option<String>,
    pub joins: Vec<Join>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Assignment {
    pub column: String,
    pub value: Expression,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeleteStatement {
    pub table: String,
    pub where_clause: Option<Expression>,
    pub using: Option<DeleteUsing>,
    pub returning: Option<Vec<Column>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DeleteUsing {
    pub table: String,
    pub alias: Option<String>,
    pub joins: Vec<Join>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum TableConstraint {
    PrimaryKey {
        name: Option<String>,
        columns: Vec<String>,
    },
    Unique {
        name: Option<String>,
        columns: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateTableStatement {
    pub name: String,
    pub columns: Vec<ColumnDefinition>,
    pub constraints: Vec<TableConstraint>,
    pub as_query: Option<Box<SelectStatement>>,
    pub if_not_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ColumnDefinition {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
    pub primary_key: bool,
    pub unique: bool,
    pub default_value: Option<Value>,
    pub foreign_key: Option<ForeignKeyConstraint>,
    #[serde(default)]
    pub check: Option<String>,
    #[serde(default)]
    pub auto_increment: bool,
    #[serde(default)]
    pub generated: Option<GeneratedColumn>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GeneratedColumn {
    pub expr_sql: String,
    pub always: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ForeignKeyConstraint {
    pub referenced_table: String,
    pub referenced_column: String,
    pub on_delete: ForeignKeyAction,
    pub on_update: ForeignKeyAction,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ForeignKeyAction {
    Restrict,
    Cascade,
    SetNull,
    NoAction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType {
    Integer,
    Float,
    Text,
    Boolean,
    Date,
    Time,
    DateTime,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DropTableStatement {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AlterTableStatement {
    pub table: String,
    pub operation: AlterOperation,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AlterOperation {
    AddColumn(ColumnDefinition),
    DropColumn(String),
    RenameColumn { old: String, new: String },
    RenameTable(String),
    AddConstraint(TableConstraint),
    DropConstraint(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CreateIndexStatement {
    pub name: String,
    pub table: String,
    pub columns: Vec<String>,
    pub if_not_exists: bool,
    pub where_clause: Option<Expression>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DropIndexStatement {
    pub name: String,
    pub if_exists: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowDefinition {
    pub name: String,
    pub partition_by: Vec<Expression>,
    pub order_by: Vec<OrderByExpr>,
    pub frame: Option<WindowFrame>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MergeStatement {
    pub target_table: String,
    pub source: MergeSource,
    pub on_condition: Expression,
    pub when_clauses: Vec<MergeWhenClause>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MergeSource {
    Table {
        name: String,
        alias: Option<String>,
    },
    Subquery {
        query: Box<SelectStatement>,
        alias: String,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MergeWhenClause {
    Matched {
        condition: Option<Expression>,
        action: MergeMatchedAction,
    },
    NotMatched {
        condition: Option<Expression>,
        action: MergeNotMatchedAction,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MergeMatchedAction {
    Update { assignments: Vec<Assignment> },
    Delete,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum MergeNotMatchedAction {
    Insert {
        columns: Option<Vec<String>>,
        values: Vec<Expression>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expression {
    Default,
    BinaryOp {
        left: Box<Expression>,
        op: BinaryOperator,
        right: Box<Expression>,
    },
    UnaryOp {
        op: UnaryOperator,
        expr: Box<Expression>,
    },
    In {
        left: Box<Expression>,
        values: Vec<Expression>,
    },
    IsNull {
        expr: Box<Expression>,
        not: bool,
    },
    Subquery(Box<SelectStatement>),
    Exists(Box<SelectStatement>),
    Any {
        left: Box<Expression>,
        op: BinaryOperator,
        subquery: Box<SelectStatement>,
    },
    All {
        left: Box<Expression>,
        op: BinaryOperator,
        subquery: Box<SelectStatement>,
    },
    Column(String),
    Value(Value),
    Function(AggregateFunction),
    Case {
        operand: Option<Box<Expression>>,
        when_clauses: Vec<(Expression, Expression)>,
        else_clause: Option<Box<Expression>>,
    },
    ScalarFunction {
        name: ScalarFunctionType,
        args: Vec<Expression>,
    },
    WindowFunction {
        function: WindowFunctionType,
        args: Vec<Expression>,
        partition_by: Vec<Expression>,
        order_by: Vec<OrderByExpr>,
        frame: Option<WindowFrame>,
    },
    Cast {
        expr: Box<Expression>,
        data_type: DataType,
    },
    IsDistinctFrom {
        left: Box<Expression>,
        right: Box<Expression>,
        not: bool,
    },
}

impl Expression {
    pub(crate) fn try_map_subexpressions<E>(
        &self,
        f: &mut impl FnMut(&Expression) -> Result<Expression, E>,
    ) -> Result<Expression, E> {
        Ok(match self {
            Expression::BinaryOp { left, op, right } => Expression::BinaryOp {
                left: Box::new(f(left)?),
                op: op.clone(),
                right: Box::new(f(right)?),
            },
            Expression::UnaryOp { op, expr } => Expression::UnaryOp {
                op: op.clone(),
                expr: Box::new(f(expr)?),
            },
            Expression::In { left, values } => Expression::In {
                left: Box::new(f(left)?),
                values: values.iter().map(&mut *f).collect::<Result<Vec<_>, _>>()?,
            },
            Expression::IsNull { expr, not } => Expression::IsNull {
                expr: Box::new(f(expr)?),
                not: *not,
            },
            Expression::Any { left, op, subquery } => Expression::Any {
                left: Box::new(f(left)?),
                op: op.clone(),
                subquery: subquery.clone(),
            },
            Expression::All { left, op, subquery } => Expression::All {
                left: Box::new(f(left)?),
                op: op.clone(),
                subquery: subquery.clone(),
            },
            Expression::Case {
                operand,
                when_clauses,
                else_clause,
            } => Expression::Case {
                operand: operand.as_deref().map(&mut *f).transpose()?.map(Box::new),
                when_clauses: when_clauses
                    .iter()
                    .map(|(condition, result)| Ok((f(condition)?, f(result)?)))
                    .collect::<Result<Vec<_>, _>>()?,
                else_clause: else_clause
                    .as_deref()
                    .map(&mut *f)
                    .transpose()?
                    .map(Box::new),
            },
            Expression::ScalarFunction { name, args } => Expression::ScalarFunction {
                name: name.clone(),
                args: args.iter().map(&mut *f).collect::<Result<Vec<_>, _>>()?,
            },
            Expression::Cast { expr, data_type } => Expression::Cast {
                expr: Box::new(f(expr)?),
                data_type: data_type.clone(),
            },
            Expression::IsDistinctFrom { left, right, not } => Expression::IsDistinctFrom {
                left: Box::new(f(left)?),
                right: Box::new(f(right)?),
                not: *not,
            },
            _ => self.clone(),
        })
    }

    pub(crate) fn visit_mut(&mut self, f: &mut impl FnMut(&mut Expression)) {
        f(self);
        match self {
            Expression::BinaryOp { left, right, .. }
            | Expression::IsDistinctFrom { left, right, .. } => {
                left.visit_mut(f);
                right.visit_mut(f);
            }
            Expression::UnaryOp { expr, .. }
            | Expression::IsNull { expr, .. }
            | Expression::Cast { expr, .. } => expr.visit_mut(f),
            Expression::In { left, values } => {
                left.visit_mut(f);
                for value in values {
                    value.visit_mut(f);
                }
            }
            Expression::Any { left, .. } | Expression::All { left, .. } => left.visit_mut(f),
            Expression::Function(aggregate) => {
                aggregate.expr.visit_mut(f);
                if let Some(filter) = aggregate.filter.as_mut() {
                    filter.visit_mut(f);
                }
            }
            Expression::Case {
                operand,
                when_clauses,
                else_clause,
            } => {
                if let Some(operand) = operand {
                    operand.visit_mut(f);
                }
                for (condition, result) in when_clauses {
                    condition.visit_mut(f);
                    result.visit_mut(f);
                }
                if let Some(else_clause) = else_clause {
                    else_clause.visit_mut(f);
                }
            }
            Expression::ScalarFunction { args, .. } => {
                for arg in args {
                    arg.visit_mut(f);
                }
            }
            Expression::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args {
                    arg.visit_mut(f);
                }
                for expr in partition_by {
                    expr.visit_mut(f);
                }
                for item in order_by {
                    item.expr.visit_mut(f);
                }
            }
            Expression::Column(_)
            | Expression::Subquery(_)
            | Expression::Exists(_)
            | Expression::Value(_)
            | Expression::Default => {}
        }
    }

    pub(crate) fn try_visit<B>(
        &self,
        f: &mut impl FnMut(&Expression) -> std::ops::ControlFlow<B>,
    ) -> std::ops::ControlFlow<B> {
        f(self)?;
        match self {
            Expression::BinaryOp { left, right, .. }
            | Expression::IsDistinctFrom { left, right, .. } => {
                left.try_visit(f)?;
                right.try_visit(f)
            }
            Expression::UnaryOp { expr, .. }
            | Expression::IsNull { expr, .. }
            | Expression::Cast { expr, .. } => expr.try_visit(f),
            Expression::In { left, values } => {
                left.try_visit(f)?;
                for value in values {
                    value.try_visit(f)?;
                }
                std::ops::ControlFlow::Continue(())
            }
            Expression::Any { left, .. } | Expression::All { left, .. } => left.try_visit(f),
            Expression::Function(aggregate) => {
                aggregate.expr.try_visit(f)?;
                if let Some(filter) = aggregate.filter.as_deref() {
                    filter.try_visit(f)?;
                }
                std::ops::ControlFlow::Continue(())
            }
            Expression::Case {
                operand,
                when_clauses,
                else_clause,
            } => {
                if let Some(operand) = operand.as_deref() {
                    operand.try_visit(f)?;
                }
                for (condition, result) in when_clauses {
                    condition.try_visit(f)?;
                    result.try_visit(f)?;
                }
                if let Some(else_clause) = else_clause.as_deref() {
                    else_clause.try_visit(f)?;
                }
                std::ops::ControlFlow::Continue(())
            }
            Expression::ScalarFunction { args, .. } => {
                for arg in args {
                    arg.try_visit(f)?;
                }
                std::ops::ControlFlow::Continue(())
            }
            Expression::WindowFunction {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args {
                    arg.try_visit(f)?;
                }
                for expr in partition_by {
                    expr.try_visit(f)?;
                }
                for item in order_by {
                    item.expr.try_visit(f)?;
                }
                std::ops::ControlFlow::Continue(())
            }
            Expression::Column(_)
            | Expression::Subquery(_)
            | Expression::Exists(_)
            | Expression::Value(_)
            | Expression::Default => std::ops::ControlFlow::Continue(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ScalarFunctionType {
    Upper,
    Lower,
    Length,
    Substring,
    Abs,
    Round,
    Coalesce,
    Trim,
    Replace,
    ConcatFn,
    Position,
    Instr,
    Ceil,
    Floor,
    Sqrt,
    Power,
    Mod,
    Now,
    Year,
    Month,
    Day,
    DateAdd,
    Datediff,
    Nullif,
    Greatest,
    Least,
    Lpad,
    Rpad,
    LeftFn,
    RightFn,
    Reverse,
    Repeat,
    Log,
    Exp,
    Sign,
    DateTrunc,
    Extract,
    Ltrim,
    Rtrim,
    Ascii,
    Chr,
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Atan2,
    Random,
    Degrees,
    Radians,
    Quarter,
    Week,
    DayOfWeek,
    Pi,
    Trunc,
    Log10,
    Log2,
    Cbrt,
    Gcd,
    Lcm,
    Initcap,
    SplitPart,
    Translate,
    RegexpMatch,
    RegexpReplace,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WindowFunctionType {
    RowNumber,
    Rank,
    DenseRank,
    Aggregate(AggregateFunctionType),
    Lag,
    Lead,
    Ntile,
    FirstValue,
    LastValue,
    NthValue,
    PercentRank,
    CumeDist,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WindowFrame {
    pub mode: WindowFrameMode,
    pub start: WindowFrameBound,
    pub end: WindowFrameBound,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WindowFrameMode {
    Rows,
    Range,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum WindowFrameBound {
    UnboundedPreceding,
    Preceding(usize),
    CurrentRow,
    Following(usize),
    UnboundedFollowing,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum BinaryOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
    And,
    Or,
    Plus,
    Minus,
    Multiply,
    Divide,
    Like,
    ILike,
    Escape,
    Between,
    In,
    Concat,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum UnaryOperator {
    Not,
    Minus,
}

#[derive(Debug, Clone)]
pub enum Value {
    Null,
    Integer(i64),
    Float(f64),
    Text(String),
    Boolean(bool),
    Date(String),
    Time(String),
    DateTime(String),
}

const VALUE_VARIANTS: &[&str] = &[
    "Null", "Integer", "Float", "Text", "Boolean", "Date", "Time", "DateTime",
];

impl Serialize for Value {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Value::Null => serializer.serialize_unit_variant("Value", 0, "Null"),
            Value::Integer(value) => {
                serializer.serialize_newtype_variant("Value", 1, "Integer", value)
            }
            Value::Float(value) => {
                let value = format!("{value:?}");
                serializer.serialize_newtype_variant("Value", 2, "Float", &value)
            }
            Value::Text(value) => serializer.serialize_newtype_variant("Value", 3, "Text", value),
            Value::Boolean(value) => {
                serializer.serialize_newtype_variant("Value", 4, "Boolean", value)
            }
            Value::Date(value) => serializer.serialize_newtype_variant("Value", 5, "Date", value),
            Value::Time(value) => serializer.serialize_newtype_variant("Value", 6, "Time", value),
            Value::DateTime(value) => {
                serializer.serialize_newtype_variant("Value", 7, "DateTime", value)
            }
        }
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_enum("Value", VALUE_VARIANTS, ValueVisitor)
    }
}

struct ValueVisitor;

impl<'de> Visitor<'de> for ValueVisitor {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a SQL value")
    }

    fn visit_enum<A>(self, data: A) -> Result<Self::Value, A::Error>
    where
        A: EnumAccess<'de>,
    {
        let (variant, value) = data.variant::<ValueVariant>()?;
        match variant {
            ValueVariant::Null => {
                value.unit_variant()?;
                Ok(Value::Null)
            }
            ValueVariant::Integer => Ok(Value::Integer(value.newtype_variant::<i64>()?)),
            ValueVariant::Float => Ok(Value::Float(value.newtype_variant::<StoredFloat>()?.0)),
            ValueVariant::Text => Ok(Value::Text(value.newtype_variant::<String>()?)),
            ValueVariant::Boolean => Ok(Value::Boolean(value.newtype_variant::<bool>()?)),
            ValueVariant::Date => Ok(Value::Date(value.newtype_variant::<String>()?)),
            ValueVariant::Time => Ok(Value::Time(value.newtype_variant::<String>()?)),
            ValueVariant::DateTime => Ok(Value::DateTime(value.newtype_variant::<String>()?)),
        }
    }
}

enum ValueVariant {
    Null,
    Integer,
    Float,
    Text,
    Boolean,
    Date,
    Time,
    DateTime,
}

impl<'de> Deserialize<'de> for ValueVariant {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_identifier(ValueVariantVisitor)
    }
}

struct ValueVariantVisitor;

impl<'de> Visitor<'de> for ValueVariantVisitor {
    type Value = ValueVariant;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a SQL value variant")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        match value {
            "Null" => Ok(ValueVariant::Null),
            "Integer" => Ok(ValueVariant::Integer),
            "Float" => Ok(ValueVariant::Float),
            "Text" => Ok(ValueVariant::Text),
            "Boolean" => Ok(ValueVariant::Boolean),
            "Date" => Ok(ValueVariant::Date),
            "Time" => Ok(ValueVariant::Time),
            "DateTime" => Ok(ValueVariant::DateTime),
            _ => Err(de::Error::unknown_variant(value, VALUE_VARIANTS)),
        }
    }
}

struct StoredFloat(f64);

impl<'de> Deserialize<'de> for StoredFloat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(StoredFloatVisitor)
    }
}

struct StoredFloatVisitor;

impl<'de> Visitor<'de> for StoredFloatVisitor {
    type Value = StoredFloat;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a float as a number or round-trippable string")
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(StoredFloat(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(StoredFloat(value as f64))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(StoredFloat(value as f64))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        value
            .parse::<f64>()
            .map(StoredFloat)
            .map_err(de::Error::custom)
    }
}

impl Value {
    /// Integer and float values participate in numeric index/selectivity paths.
    pub(crate) fn is_numeric(&self) -> bool {
        matches!(self, Value::Integer(_) | Value::Float(_))
    }

    fn sort_rank(&self) -> u8 {
        match self {
            Value::Null => 0,
            Value::Integer(_) => 1,
            Value::Float(_) => 2,
            Value::Text(_) => 3,
            Value::Boolean(_) => 4,
            Value::Date(_) => 5,
            Value::Time(_) => 6,
            Value::DateTime(_) => 7,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("NULL"),
            Value::Integer(value) => write!(f, "{}", value),
            Value::Float(value) => write!(f, "{}", value),
            Value::Text(value) => f.write_str(value),
            Value::Boolean(value) => write!(f, "{}", value),
            Value::Date(value) => f.write_str(value),
            Value::Time(value) => f.write_str(value),
            Value::DateTime(value) => f.write_str(value),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderByExpr {
    pub expr: Expression,
    pub asc: bool,
    pub nulls_first: Option<bool>,
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Value {}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Integer(a), Value::Integer(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => compare_floats(*a, *b),
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            (Value::Boolean(a), Value::Boolean(b)) => a.cmp(b),
            (Value::Date(a), Value::Date(b)) => a.cmp(b),
            (Value::Time(a), Value::Time(b)) => a.cmp(b),
            (Value::DateTime(a), Value::DateTime(b)) => a.cmp(b),
            _ => self.sort_rank().cmp(&other.sort_rank()),
        }
    }
}

fn compare_floats(left: f64, right: f64) -> Ordering {
    if left == right || (left.is_nan() && right.is_nan()) {
        return Ordering::Equal;
    }

    match (left.is_nan(), right.is_nan()) {
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ if left < right => Ordering::Less,
        _ => Ordering::Greater,
    }
}

#[cfg(test)]
mod tests {
    use super::Value;

    #[test]
    fn is_numeric_matches_integer_and_float_only() {
        assert!(Value::Integer(1).is_numeric());
        assert!(Value::Float(1.5).is_numeric());
        assert!(!Value::Text("1".into()).is_numeric());
        assert!(!Value::Boolean(true).is_numeric());
        assert!(!Value::Null.is_numeric());
    }
}
