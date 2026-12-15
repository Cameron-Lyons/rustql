use super::*;
use std::collections::HashMap;

pub(super) fn execute_planned_select(
    db: &dyn DatabaseCatalog,
    stmt: &SelectStatement,
) -> Result<ExecutionResult, RustqlError> {
    let plan = planner::plan_query(db, stmt)?;
    PlanExecutor::new(db).execute(&plan, stmt)
}

pub(crate) fn evaluate_planned_scalar_subquery_with_outer(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
    outer_columns: &[ColumnDefinition],
    outer_row: &[Value],
) -> Result<Value, RustqlError> {
    if subquery.columns.len() != 1 {
        return Err(RustqlError::Internal(
            "Scalar subquery must select exactly one column".to_string(),
        ));
    }

    let result = execute_scoped_select(db, subquery, outer_columns, outer_row)?;
    if result.columns.len() != 1 {
        return Err(RustqlError::Internal(
            "Scalar subquery must return exactly one column".to_string(),
        ));
    }

    match result.rows.len() {
        0 => Ok(Value::Null),
        1 => result.rows[0].first().cloned().ok_or_else(|| {
            RustqlError::Internal("Scalar subquery must return exactly one column".to_string())
        }),
        _ => Err(RustqlError::Internal(
            "Scalar subquery returned more than one row".to_string(),
        )),
    }
}

pub(crate) fn evaluate_planned_subquery_values_with_outer(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
    outer_columns: &[ColumnDefinition],
    outer_row: &[Value],
) -> Result<Vec<Value>, RustqlError> {
    if subquery.columns.len() != 1 {
        return Err(RustqlError::Internal(
            "Subquery in IN must select exactly one column".to_string(),
        ));
    }

    let result = execute_scoped_select(db, subquery, outer_columns, outer_row)?;
    if result.columns.len() != 1 {
        return Err(RustqlError::Internal(
            "Subquery in IN must return exactly one column".to_string(),
        ));
    }

    Ok(result
        .rows
        .into_iter()
        .map(|row| row.first().cloned().unwrap_or(Value::Null))
        .collect())
}

pub(crate) fn evaluate_planned_subquery_exists_with_outer(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
    outer_columns: &[ColumnDefinition],
    outer_row: &[Value],
) -> Result<bool, RustqlError> {
    Ok(
        !execute_scoped_select(db, subquery, outer_columns, outer_row)?
            .rows
            .is_empty(),
    )
}

fn execute_scoped_select(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
    outer_columns: &[ColumnDefinition],
    outer_row: &[Value],
) -> Result<ExecutionResult, RustqlError> {
    let local_columns = subquery_local_column_names(db, subquery);
    let needs_outer_scope = !outer_columns.is_empty()
        && subquery_needs_outer_scope(subquery, &local_columns, outer_columns);
    if !needs_outer_scope {
        return execute_planned_select(db, subquery);
    }

    if let Some(binding) = outer_value_binding(db, subquery, outer_columns) {
        return execute_planned_select(db, &binding.bind(subquery, outer_row));
    }

    let temp_table_name = "__lateral_outer_scalar".to_string();
    let (scoped_outer_columns, outer_column_mappings) = scoped_outer_columns(outer_columns);
    let rewritten_subquery = scoped_subquery_with_outer_scope(
        subquery,
        &temp_table_name,
        &outer_column_mappings,
        &local_columns,
    );
    let mut scoped_db = ScopedDatabase::new(db, temp_table_name, scoped_outer_columns);
    scoped_db.update_temp_row(outer_row);
    execute_planned_select(&scoped_db, &rewritten_subquery)
}

fn subquery_needs_outer_scope(
    subquery: &SelectStatement,
    local_columns: &HashSet<String>,
    outer_columns: &[ColumnDefinition],
) -> bool {
    subquery_expression_refs(subquery)
        .into_iter()
        .any(|expr| expression_needs_outer_scope(expr, local_columns, outer_columns))
}

fn subquery_expression_refs(subquery: &SelectStatement) -> Vec<&Expression> {
    let mut expressions = Vec::new();

    for column in &subquery.columns {
        match column {
            Column::Named { name, .. } => {
                // Treat SELECT-list names as local unless another expression proves correlation.
                let _ = name;
            }
            Column::Function(aggregate) => {
                expressions.push(aggregate.expr.as_ref());
                if let Some(filter) = aggregate.filter.as_deref() {
                    expressions.push(filter);
                }
            }
            Column::Expression { expr, .. } => expressions.push(expr),
            Column::All | Column::Subquery(_) => {}
        }
    }

    if let Some(where_clause) = subquery.where_clause.as_ref() {
        expressions.push(where_clause);
    }
    if let Some(group_by) = subquery.group_by.as_ref() {
        expressions.extend(group_by.exprs());
    }
    if let Some(having) = subquery.having.as_ref() {
        expressions.push(having);
    }
    if let Some(distinct_on) = subquery.distinct_on.as_ref() {
        expressions.extend(distinct_on);
    }
    if let Some(order_by) = subquery.order_by.as_ref() {
        expressions.extend(order_by.iter().map(|item| &item.expr));
    }
    for join in &subquery.joins {
        if let Some(on) = join.on.as_ref() {
            expressions.push(on);
        }
    }

    expressions
}

fn expression_needs_outer_scope(
    expr: &Expression,
    local_columns: &HashSet<String>,
    outer_columns: &[ColumnDefinition],
) -> bool {
    expr.try_visit(&mut |node| match node {
        Expression::Column(name)
            if column_needs_outer_scope(name, local_columns, outer_columns) =>
        {
            std::ops::ControlFlow::Break(())
        }
        _ => std::ops::ControlFlow::Continue(()),
    })
    .is_break()
}

fn column_needs_outer_scope(
    reference: &str,
    local_columns: &HashSet<String>,
    outer_columns: &[ColumnDefinition],
) -> bool {
    if reference.contains('.') {
        if outer_columns.iter().any(|column| column.name == reference) {
            return true;
        }

        if local_columns.contains(reference) {
            return false;
        }

        let unqualified = unqualified_column_name(reference);
        return outer_columns.iter().any(|column| {
            column.name == reference || unqualified_column_name(&column.name) == unqualified
        });
    }

    let unqualified = unqualified_column_name(reference);
    if local_columns.contains(reference) || local_columns.contains(unqualified) {
        return false;
    }

    outer_columns.iter().any(|column| {
        column.name == reference || unqualified_column_name(&column.name) == unqualified
    })
}

fn subquery_local_column_names(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
) -> HashSet<String> {
    let mut columns = HashSet::new();
    collect_table_column_names(
        db,
        &subquery.from,
        subquery.from_alias.as_deref(),
        &mut columns,
    );

    for join in &subquery.joins {
        collect_table_column_names(db, &join.table, join.table_alias.as_deref(), &mut columns);
    }

    if let Some((_, alias, column_aliases)) = subquery.from_values.as_ref() {
        for column in column_aliases {
            columns.insert(column.clone());
            columns.insert(format!("{}.{}", alias, column));
        }
    }

    columns
}

fn collect_table_column_names(
    db: &dyn DatabaseCatalog,
    table_name: &str,
    alias: Option<&str>,
    output: &mut HashSet<String>,
) {
    if table_name.is_empty() {
        return;
    }
    if let Some(table) = db.get_table(table_name) {
        let label = alias.unwrap_or(table_name);
        for column in &table.columns {
            output.insert(column.name.clone());
            output.insert(format!("{}.{}", label, column.name));
        }
    }
}

/// Binding plan for executing a LATERAL subquery without the temp-table outer
/// scope: every outer column reference is replaced with the current outer
/// row's literal value, so the planner sees constant predicates and can use
/// indexes on the inner table.
pub(super) struct OuterValueBinding {
    /// Column-reference strings in the subquery mapped to outer-row indices.
    references: HashMap<String, usize>,
}

impl OuterValueBinding {
    pub(super) fn is_correlated(&self) -> bool {
        !self.references.is_empty()
    }

    pub(super) fn outer_index_of(&self, reference: &str) -> Option<usize> {
        self.references.get(reference).copied()
    }

    pub(super) fn bind(&self, subquery: &SelectStatement, outer_row: &[Value]) -> SelectStatement {
        let mut bound = subquery.clone();
        for column in &mut bound.columns {
            self.bind_column(column, outer_row);
        }
        if let Some(where_clause) = bound.where_clause.as_mut() {
            self.bind_expression(where_clause, outer_row);
        }
        if let Some(group_by) = bound.group_by.as_mut() {
            group_by.visit_mut_expressions(&mut |expr| self.bind_expression_leaf(expr, outer_row));
        }
        if let Some(having) = bound.having.as_mut() {
            self.bind_expression(having, outer_row);
        }
        if let Some(order_by) = bound.order_by.as_mut() {
            for item in order_by {
                self.bind_expression(&mut item.expr, outer_row);
            }
        }
        // Join ON and DISTINCT ON clauses are guaranteed free of outer
        // references by `outer_value_binding`, so they are not rewritten.
        bound
    }

    fn bind_column(&self, column: &mut Column, outer_row: &[Value]) {
        match column {
            Column::Named { name, alias } => {
                if let Some(&index) = self.references.get(name.as_str()) {
                    let label = alias
                        .clone()
                        .unwrap_or_else(|| unqualified_column_name(name).to_string());
                    *column = Column::Expression {
                        expr: Expression::Value(outer_row_value(outer_row, index)),
                        alias: Some(label),
                    };
                }
            }
            Column::Function(aggregate) => {
                self.bind_expression(&mut aggregate.expr, outer_row);
                if let Some(filter) = aggregate.filter.as_mut() {
                    self.bind_expression(filter, outer_row);
                }
            }
            Column::Expression { expr, .. } => self.bind_expression(expr, outer_row),
            Column::All | Column::Subquery(_) => {}
        }
    }

    fn bind_expression(&self, expr: &mut Expression, outer_row: &[Value]) {
        expr.visit_mut(&mut |node| self.bind_expression_leaf(node, outer_row));
    }

    fn bind_expression_leaf(&self, expr: &mut Expression, outer_row: &[Value]) {
        if let Expression::Column(name) = expr
            && let Some(&index) = self.references.get(name.as_str())
        {
            *expr = Expression::Value(outer_row_value(outer_row, index));
        }
    }
}

fn outer_row_value(outer_row: &[Value], index: usize) -> Value {
    outer_row.get(index).cloned().unwrap_or(Value::Null)
}

/// Decide whether a correlated subquery can run by binding outer references
/// to literal values. Returns `None` for shapes where the rewrite is not
/// known to be safe (nested subqueries, CTEs, set operations, derived tables,
/// outer references inside join ON or DISTINCT ON clauses, names that are
/// ambiguous between the outer and inner scope, ...); callers fall back to
/// the temp-table outer scope in that case.
pub(super) fn outer_value_binding(
    db: &dyn DatabaseCatalog,
    subquery: &SelectStatement,
    outer_columns: &[ColumnDefinition],
) -> Option<OuterValueBinding> {
    if !subquery.ctes.is_empty()
        || subquery.from_subquery.is_some()
        || subquery.from_function.is_some()
        || subquery.from_values.is_some()
        || subquery.set_op.is_some()
        || !subquery.window_definitions.is_empty()
    {
        return None;
    }
    if subquery
        .joins
        .iter()
        .any(|join| join.lateral || join.subquery.is_some())
    {
        return None;
    }

    let local_columns = subquery_local_column_names(db, subquery);
    let mut references = HashMap::new();

    for column in &subquery.columns {
        match column {
            Column::Named { name, .. } => {
                if !record_outer_reference(name, outer_columns, &local_columns, &mut references) {
                    return None;
                }
            }
            Column::Function(aggregate) => {
                if !scan_expression_references(
                    &aggregate.expr,
                    outer_columns,
                    &local_columns,
                    &mut references,
                ) {
                    return None;
                }
                if let Some(filter) = aggregate.filter.as_deref()
                    && !scan_expression_references(
                        filter,
                        outer_columns,
                        &local_columns,
                        &mut references,
                    )
                {
                    return None;
                }
            }
            Column::Expression { expr, .. } => {
                if !scan_expression_references(expr, outer_columns, &local_columns, &mut references)
                {
                    return None;
                }
            }
            Column::All => {}
            Column::Subquery(_) => return None,
        }
    }

    let mut clause_refs: Vec<&Expression> = Vec::new();
    if let Some(where_clause) = subquery.where_clause.as_ref() {
        clause_refs.push(where_clause);
    }
    if let Some(group_by) = subquery.group_by.as_ref() {
        clause_refs.extend(group_by.exprs());
    }
    if let Some(having) = subquery.having.as_ref() {
        clause_refs.push(having);
    }
    if let Some(order_by) = subquery.order_by.as_ref() {
        clause_refs.extend(order_by.iter().map(|item| &item.expr));
    }
    for expr in clause_refs {
        if !scan_expression_references(expr, outer_columns, &local_columns, &mut references) {
            return None;
        }
    }

    // The temp-table rewrite never substitutes outer references inside join
    // ON or DISTINCT ON clauses; keep those subqueries on the fallback path.
    let mut strictly_local: Vec<&Expression> = Vec::new();
    strictly_local.extend(subquery.joins.iter().filter_map(|join| join.on.as_ref()));
    if let Some(distinct_on) = subquery.distinct_on.as_ref() {
        strictly_local.extend(distinct_on);
    }
    for expr in strictly_local {
        let mut disallowed = HashMap::new();
        if !scan_expression_references(expr, outer_columns, &local_columns, &mut disallowed)
            || !disallowed.is_empty()
        {
            return None;
        }
    }

    Some(OuterValueBinding { references })
}

/// Collect outer references from `expr` into `references`. Returns `false`
/// when the expression contains a construct the literal-binding rewrite does
/// not cover (nested subqueries) or an outer reference that cannot be
/// resolved to a single outer column.
fn scan_expression_references(
    expr: &Expression,
    outer_columns: &[ColumnDefinition],
    local_columns: &HashSet<String>,
    references: &mut HashMap<String, usize>,
) -> bool {
    expr.try_visit(&mut |node| match node {
        Expression::Column(name)
            if !record_outer_reference(name, outer_columns, local_columns, references) =>
        {
            std::ops::ControlFlow::Break(())
        }
        Expression::Subquery(_)
        | Expression::Exists(_)
        | Expression::Any { .. }
        | Expression::All { .. } => std::ops::ControlFlow::Break(()),
        _ => std::ops::ControlFlow::Continue(()),
    })
    .is_continue()
}

fn record_outer_reference(
    reference: &str,
    outer_columns: &[ColumnDefinition],
    local_columns: &HashSet<String>,
    references: &mut HashMap<String, usize>,
) -> bool {
    if !column_needs_outer_scope(reference, local_columns, outer_columns) {
        return true;
    }
    // A name that matches the outer scope but is also resolvable locally is
    // ambiguous; leave those subqueries on the temp-table fallback path.
    if local_columns.contains(reference) {
        return false;
    }
    match resolve_outer_column_index(reference, outer_columns, local_columns) {
        Some(index) => {
            references.insert(reference.to_string(), index);
            true
        }
        None => false,
    }
}

/// Resolution mirror of [`column_needs_outer_scope`]: exact qualified matches
/// win, then local shadowing, then unqualified matches against the outer row.
fn resolve_outer_column_index(
    reference: &str,
    outer_columns: &[ColumnDefinition],
    local_columns: &HashSet<String>,
) -> Option<usize> {
    if reference.contains('.') {
        if let Some(index) = outer_columns
            .iter()
            .position(|column| column.name == reference)
        {
            return Some(index);
        }
        if local_columns.contains(reference) {
            return None;
        }
        let unqualified = unqualified_column_name(reference);
        return outer_columns
            .iter()
            .position(|column| unqualified_column_name(&column.name) == unqualified);
    }

    if local_columns.contains(reference)
        || local_columns.contains(unqualified_column_name(reference))
    {
        return None;
    }
    let unqualified = unqualified_column_name(reference);
    outer_columns.iter().position(|column| {
        column.name == reference || unqualified_column_name(&column.name) == unqualified
    })
}

pub(super) fn lateral_subquery_with_outer_scope(
    subquery: &SelectStatement,
    outer_table_name: &str,
) -> SelectStatement {
    let mut rewritten = subquery.clone();
    if rewritten.from.is_empty()
        && rewritten.from_subquery.is_none()
        && rewritten.from_function.is_none()
        && rewritten.from_values.is_none()
    {
        rewritten.from = outer_table_name.to_string();
    } else {
        rewritten.joins.push(Join {
            join_type: JoinType::Cross,
            table: outer_table_name.to_string(),
            table_alias: None,
            on: None,
            using_columns: None,
            lateral: false,
            subquery: None,
        });
    }
    rewritten
}

struct OuterColumnMapping {
    original_name: String,
    unqualified_name: String,
    scoped_name: String,
}

fn scoped_outer_columns(
    outer_columns: &[ColumnDefinition],
) -> (Vec<ColumnDefinition>, Vec<OuterColumnMapping>) {
    let mut scoped_columns = Vec::with_capacity(outer_columns.len());
    let mut mappings = Vec::with_capacity(outer_columns.len());

    for (idx, column) in outer_columns.iter().enumerate() {
        let scoped_name = format!("__outer_col_{}", idx);
        let mut scoped_column = column.clone();
        scoped_column.name = scoped_name.clone();
        scoped_columns.push(scoped_column);
        mappings.push(OuterColumnMapping {
            original_name: column.name.clone(),
            unqualified_name: unqualified_column_name(&column.name).to_string(),
            scoped_name,
        });
    }

    (scoped_columns, mappings)
}

fn scoped_subquery_with_outer_scope(
    subquery: &SelectStatement,
    outer_table_name: &str,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) -> SelectStatement {
    let mut rewritten = lateral_subquery_with_outer_scope(subquery, outer_table_name);
    rewrite_select_outer_references(&mut rewritten, outer_column_mappings, local_columns);
    rewritten
}

fn rewrite_select_outer_references(
    stmt: &mut SelectStatement,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) {
    for column in &mut stmt.columns {
        rewrite_column_outer_references(column, outer_column_mappings, local_columns);
    }
    if let Some(where_clause) = stmt.where_clause.as_mut() {
        rewrite_expression_outer_references(where_clause, outer_column_mappings, local_columns);
    }
    if let Some(group_by) = stmt.group_by.as_mut() {
        group_by.visit_mut_expressions(&mut |expr| {
            rewrite_expression_outer_reference_leaf(expr, outer_column_mappings, local_columns);
        });
    }
    if let Some(having) = stmt.having.as_mut() {
        rewrite_expression_outer_references(having, outer_column_mappings, local_columns);
    }
    if let Some(order_by) = stmt.order_by.as_mut() {
        for order_expr in order_by {
            rewrite_expression_outer_references(
                &mut order_expr.expr,
                outer_column_mappings,
                local_columns,
            );
        }
    }
    if let Some((_, right_select)) = stmt.set_op.as_mut() {
        rewrite_select_outer_references(right_select, outer_column_mappings, local_columns);
    }
}

fn rewrite_column_outer_references(
    column: &mut Column,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) {
    match column {
        Column::Named { name, .. } => {
            if let Some(scoped_name) =
                scoped_outer_column_name(name, outer_column_mappings, local_columns)
            {
                *name = scoped_name;
            }
        }
        Column::Function(aggregate) => {
            rewrite_expression_outer_references(
                &mut aggregate.expr,
                outer_column_mappings,
                local_columns,
            );
            if let Some(filter) = aggregate.filter.as_mut() {
                rewrite_expression_outer_references(filter, outer_column_mappings, local_columns);
            }
        }
        Column::Expression { expr, .. } => {
            rewrite_expression_outer_references(expr, outer_column_mappings, local_columns);
        }
        Column::All | Column::Subquery(_) => {}
    }
}

fn rewrite_expression_outer_references(
    expr: &mut Expression,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) {
    expr.visit_mut(&mut |node| {
        rewrite_expression_outer_reference_leaf(node, outer_column_mappings, local_columns);
    });
}

fn rewrite_expression_outer_reference_leaf(
    expr: &mut Expression,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) {
    if let Expression::Column(name) = expr
        && let Some(scoped_name) =
            scoped_outer_column_name(name, outer_column_mappings, local_columns)
    {
        *name = scoped_name;
    }
}

fn scoped_outer_column_name(
    reference: &str,
    outer_column_mappings: &[OuterColumnMapping],
    local_columns: &HashSet<String>,
) -> Option<String> {
    if reference.contains('.') {
        if let Some(mapping) = outer_column_mappings
            .iter()
            .find(|mapping| mapping.original_name == reference)
        {
            return Some(mapping.scoped_name.clone());
        }

        if local_columns.contains(reference) {
            return None;
        }

        let unqualified = unqualified_column_name(reference);
        return outer_column_mappings
            .iter()
            .find(|mapping| mapping.unqualified_name == unqualified)
            .map(|mapping| mapping.scoped_name.clone());
    }

    if local_columns.contains(reference) {
        return None;
    }

    let unqualified = unqualified_column_name(reference);
    outer_column_mappings
        .iter()
        .find(|mapping| mapping.unqualified_name == unqualified)
        .map(|mapping| mapping.scoped_name.clone())
}
