use super::*;

impl<'a> QueryPlanner<'a> {
    pub(super) fn qualified_column_definitions(
        &self,
        columns: &[ColumnDefinition],
        label: &str,
    ) -> Vec<ColumnDefinition> {
        columns
            .iter()
            .map(|column| {
                let mut qualified = column.clone();
                qualified.name = format!("{}.{}", label, column.name);
                qualified
            })
            .collect()
    }

    pub(super) fn qualified_column_names(
        &self,
        columns: &[ColumnDefinition],
        label: &str,
    ) -> Vec<String> {
        columns
            .iter()
            .map(|column| format!("{}.{}", label, column.name))
            .collect()
    }

    pub(super) fn unqualified_column_name<'b>(&self, name: &'b str) -> &'b str {
        name.split('.').next_back().unwrap_or(name)
    }

    pub(super) fn extract_conjuncts(&self, expr: &Expression) -> Vec<Expression> {
        match expr {
            Expression::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                let mut result = self.extract_conjuncts(left);
                result.extend(self.extract_conjuncts(right));
                result
            }
            other => vec![other.clone()],
        }
    }

    pub(super) fn referenced_tables(&self, expr: &Expression) -> HashSet<String> {
        let mut tables = HashSet::new();
        self.collect_table_refs(expr, &mut tables);
        tables
    }

    pub(super) fn collect_table_refs(&self, expr: &Expression, tables: &mut HashSet<String>) {
        let _ = expr.try_visit(&mut |node| {
            if let Expression::Column(name) = node
                && let Some(dot_pos) = name.find('.')
            {
                tables.insert(name[..dot_pos].to_string());
            }
            std::ops::ControlFlow::<()>::Continue(())
        });
    }

    pub(super) fn base_column_names(
        &self,
        stmt: &SelectStatement,
    ) -> Result<HashSet<String>, RustqlError> {
        Ok(self
            .infer_base_source_columns(stmt)?
            .into_iter()
            .map(|column| self.unqualified_column_name(&column.name).to_string())
            .collect())
    }

    pub(super) fn unqualified_columns_resolve_to_base(
        &self,
        expr: &Expression,
        base_column_names: &HashSet<String>,
    ) -> bool {
        expr.try_visit(&mut |node| {
            if let Expression::Column(name) = node
                && !name.contains('.')
                && name != "*"
                && !base_column_names.contains(name)
            {
                return std::ops::ControlFlow::Break(());
            }
            std::ops::ControlFlow::Continue(())
        })
        .is_continue()
    }

    pub(super) fn combine_conjuncts(&self, exprs: Vec<Expression>) -> Option<Expression> {
        let mut iter = exprs.into_iter();
        let first = iter.next()?;
        Some(iter.fold(first, |acc, e| Expression::BinaryOp {
            left: Box::new(acc),
            op: BinaryOperator::And,
            right: Box::new(e),
        }))
    }
}
