// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Ballista-specific logical optimizer rules.
//!
//! [`NotInSubqueryRewrite`](crate::optimizer::NotInSubqueryRewrite) rewrites
//! uncorrelated `NOT IN (subquery)` filter
//! predicates into a plain anti join combined with a one-row count aggregate,
//! so the query never needs DataFusion's null-aware hash join. That join
//! coordinates probe-side state through in-process atomics, which forces
//! Ballista to execute it in a single task (see the discussion on
//! <https://github.com/apache/datafusion-ballista/issues/2198>). The rewritten
//! plan uses only ordinary joins and aggregates and distributes normally.
//!
//! [`SemiJoinPushdown`](crate::optimizer::SemiJoinPushdown) moves semi and anti joins below the inner joins they
//! were decorrelated above, so a subquery filters one join input instead of
//! the joined result. [`SemiJoinReduction`](crate::optimizer::SemiJoinReduction) adds such a semi join for a join
//! against a small, selectively filtered dimension table, so its filter
//! applies before the joins in between; the scheduler runs it through
//! [`apply_semi_join_reduction`](crate::optimizer::apply_semi_join_reduction)
//! before physical planning.

mod semi_join_pushdown;
mod semi_join_reduction;

pub use semi_join_pushdown::SemiJoinPushdown;
pub use semi_join_reduction::{SemiJoinReduction, apply_semi_join_reduction};

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, DFSchemaRef, Result};
use datafusion::functions_aggregate::expr_fn::count;
use datafusion::logical_expr::Volatility;
use datafusion::logical_expr::expr::InSubquery;
use datafusion::logical_expr::utils::{conjunction, split_conjunction_owned};
use datafusion::logical_expr::{
    Distinct, Expr, ExprSchemable, Filter, JoinType, LogicalPlan, LogicalPlanBuilder,
};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::prelude::lit;

use crate::config::BallistaConfig;

/// Returns `existing` with Ballista's logical optimizer rules added.
///
/// [`NotInSubqueryRewrite`] is prepended: it must run before DataFusion's
/// `DecorrelatePredicateSubquery`, which would otherwise turn eligible `NOT IN`
/// predicates into null-aware anti joins first. [`SemiJoinPushdown`] is
/// appended, so it runs on the decorrelated joins. [`SemiJoinReduction`] needs
/// table sizes and runs separately, through [`apply_semi_join_reduction`]. A
/// rule with the same name in `existing` is dropped so repeated session
/// upgrades stay idempotent.
pub fn with_ballista_optimizer_rules(
    existing: &[Arc<dyn OptimizerRule + Send + Sync>],
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let first: Arc<dyn OptimizerRule + Send + Sync> =
        Arc::new(NotInSubqueryRewrite::new());
    // Runs after DataFusion's rules in each pass, so it sees decorrelated
    // semi joins whose filters have already been pushed down.
    let last: Arc<dyn OptimizerRule + Send + Sync> = Arc::new(SemiJoinPushdown::new());
    let names = [first.name().to_owned(), last.name().to_owned()];
    let mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        Vec::with_capacity(existing.len() + 2);
    rules.push(first);
    rules.extend(
        existing
            .iter()
            .filter(|rule| !names.iter().any(|n| n == rule.name()))
            .cloned(),
    );
    rules.push(last);
    rules
}

/// Returns DataFusion's default logical optimizer rules with Ballista's rules
/// added. Used by every Ballista session builder.
pub fn ballista_default_optimizer_rules() -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    with_ballista_optimizer_rules(&datafusion::optimizer::Optimizer::default().rules)
}

/// Rewrites `expr NOT IN (subquery)` filter conjuncts into a distributable
/// plan shape before DataFusion's `DecorrelatePredicateSubquery` can turn them
/// into null-aware anti joins.
///
/// For a filter `... WHERE e NOT IN (SELECT b FROM s)` the rewrite produces:
///
/// ```text
/// Projection: <original input columns>
///   Filter: __cnt = 0 OR (e IS NOT NULL AND __cnt = __cnt_non_null)
///     CrossJoin
///       Aggregate: count(1) AS __cnt, count(b) AS __cnt_non_null  (over s)
///       LeftAnti Join: e = b
///         <input>
///         SubqueryAlias: s
/// ```
///
/// which is equivalent under SQL three-valued `NOT IN` semantics evaluated in
/// a `WHERE` context:
///
/// - `s` empty: every input row passes (`__cnt = 0`).
/// - `e` matches some `b`: the anti join drops the row.
/// - `e` is NULL and `s` is non-empty: the row is dropped.
/// - `s` contains a NULL `b`: every remaining row is dropped
///   (`__cnt <> __cnt_non_null`).
///
/// The rewrite only fires for predicates where DataFusion would otherwise
/// need null-aware semantics: uncorrelated subqueries with a single output
/// column where either side of the comparison is nullable. Everything else is
/// left for DataFusion's own subquery decorrelation, which already produces
/// distributable plans for those cases.
///
/// The rule is enabled by default and controlled by the
/// `ballista.optimizer.not_in_subquery_rewrite` configuration key.
#[derive(Debug, Default)]
pub struct NotInSubqueryRewrite {}

impl NotInSubqueryRewrite {
    /// Creates a new instance of the rewrite rule.
    pub fn new() -> Self {
        Self {}
    }
}

impl OptimizerRule for NotInSubqueryRewrite {
    fn name(&self) -> &str {
        "not_in_subquery_rewrite"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let enabled = config
            .options()
            .extensions
            .get::<BallistaConfig>()
            .map(|c| c.not_in_subquery_rewrite_enabled())
            .unwrap_or_else(|| {
                BallistaConfig::default().not_in_subquery_rewrite_enabled()
            });
        if !enabled {
            return Ok(Transformed::no(plan));
        }

        let LogicalPlan::Filter(filter) = plan else {
            return Ok(Transformed::no(plan));
        };
        rewrite_filter(filter, config)
    }
}

/// Returns the [`InSubquery`] when the expression is a negated `IN` predicate,
/// in either its `expr NOT IN (subquery)` or `NOT (expr IN (subquery))` form.
fn as_negated_in_subquery(expr: &Expr) -> Option<&InSubquery> {
    match expr {
        Expr::InSubquery(in_subquery) if in_subquery.negated => Some(in_subquery),
        Expr::Not(inner) => match inner.as_ref() {
            Expr::InSubquery(in_subquery) if !in_subquery.negated => Some(in_subquery),
            _ => None,
        },
        _ => None,
    }
}

/// Returns the negated `IN` subquery to rewrite, or `None` when the conjunct
/// should be left for DataFusion's own subquery decorrelation: correlated
/// subqueries, multi-column subqueries, probe expressions that are volatile or
/// read a subquery or an enclosing query, subqueries whose rows can differ
/// between reads, and predicates whose keys are provably non-nullable (those
/// never become null-aware joins in the first place).
fn rewritable_in_subquery<'a>(
    conjunct: &'a Expr,
    input_schema: &DFSchemaRef,
) -> Option<&'a InSubquery> {
    let in_subquery = as_negated_in_subquery(conjunct)?;
    if !in_subquery.subquery.outer_ref_columns.is_empty() {
        return None;
    }
    let subquery_schema = in_subquery.subquery.subquery.schema();
    if subquery_schema.fields().len() != 1 {
        return None;
    }
    if !probe_is_plain(&in_subquery.expr) {
        return None;
    }
    if !yields_the_same_rows_each_time(&in_subquery.subquery.subquery) {
        return None;
    }
    let expr_nullable = in_subquery
        .expr
        .nullable(input_schema.as_ref())
        .unwrap_or(true);
    if !expr_nullable && !subquery_schema.field(0).is_nullable() {
        // Both sides are non-nullable: DataFusion plans a plain anti join for
        // this case already, so the rewrite would only add an aggregate scan.
        return None;
    }
    Some(in_subquery)
}

/// Whether every read of `plan` yields the same rows.
///
/// The rewrite reads the subquery twice, once for the anti join and once for
/// the count aggregate, and the distributed planner can run each read on its
/// own tasks. The answer is right only when both reads agree on whether the
/// subquery is empty and whether it holds a NULL. So the rewrite takes only
/// subqueries built from operators whose output does not depend on row arrival
/// order or on chance: no limit, window function, `DISTINCT ON`, extension
/// node, aggregate outside `ORDER_INDEPENDENT_AGGREGATES` (such as
/// `first_value` or `any_value`), or volatile expression, in the subquery or in
/// any subquery nested in it.
fn yields_the_same_rows_each_time(plan: &LogicalPlan) -> bool {
    let mut same_rows = true;
    let visited = plan.apply_with_subqueries(|node| {
        let order_independent = match node {
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Distinct(Distinct::All(_))
            | LogicalPlan::Values(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Unnest(_) => true,
            LogicalPlan::Sort(sort) => sort.fetch.is_none(),
            LogicalPlan::TableScan(scan) => scan.fetch.is_none(),
            LogicalPlan::Aggregate(aggregate) => {
                let schema = aggregate.input.schema();
                aggregate
                    .aggr_expr
                    .iter()
                    .all(|expr| aggregates_are_order_independent(expr, schema))
            }
            _ => false,
        };
        if !order_independent || node.expressions().iter().any(Expr::is_volatile) {
            same_rows = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    visited.is_ok() && same_rows
}

/// Aggregate functions whose result does not depend on which input row arrives
/// first. Order sensitivity as DataFusion reports it is not enough: `any_value`
/// reports itself insensitive and returns whichever value arrives first. All
/// but `count` are taken only over non-floating-point arguments, because a
/// floating-point sum depends on the order it adds in, and a grouped
/// `min`/`max` over a `NaN` on the order it compares in.
const ORDER_INDEPENDENT_AGGREGATES: &[&str] =
    &["count", "sum", "min", "max", "avg", "bool_and", "bool_or"];

/// Whether every aggregate function in `expr`, over rows of `schema`, gives the
/// same result whatever order its input rows arrive in, and on every call.
fn aggregates_are_order_independent(expr: &Expr, schema: &DFSchema) -> bool {
    !expr
        .exists(|e| {
            let Expr::AggregateFunction(aggregate) = e else {
                return Ok(false);
            };
            let name = aggregate.func.name();
            let order_dependent = !ORDER_INDEPENDENT_AGGREGATES.contains(&name)
                || aggregate.func.signature().volatility == Volatility::Volatile
                || (name != "count"
                    && aggregate.params.args.iter().any(|arg| {
                        arg.get_type(schema).map_or(true, |t| t.is_floating())
                    }));
            Ok(order_dependent)
        })
        .unwrap_or(true)
}

/// Whether the probe expression can be evaluated twice, once in the anti join
/// and once in the filter above it, with the same result: it must not be
/// volatile, read a subquery, or refer to an enclosing query.
fn probe_is_plain(expr: &Expr) -> bool {
    !expr.is_volatile()
        && !expr.contains_outer()
        && !expr
            .exists(|e| {
                Ok(matches!(
                    e,
                    Expr::ScalarSubquery(_)
                        | Expr::Exists(_)
                        | Expr::InSubquery(_)
                        | Expr::SetComparison(_)
                ))
            })
            .unwrap_or(true)
}

/// Rewrites every eligible `NOT IN` conjunct of `filter`, returning the
/// original filter untouched when there is nothing to do.
fn rewrite_filter(
    filter: Filter,
    config: &dyn OptimizerConfig,
) -> Result<Transformed<LogicalPlan>> {
    let input_schema = filter.input.schema().clone();
    let has_candidate = split_conjunction_owned(filter.predicate.clone())
        .iter()
        .any(|conjunct| rewritable_in_subquery(conjunct, &input_schema).is_some());
    if !has_candidate {
        return Ok(Transformed::no(LogicalPlan::Filter(filter)));
    }

    let mut current = Arc::unwrap_or_clone(filter.input);
    let mut conjuncts = Vec::new();
    for conjunct in split_conjunction_owned(filter.predicate) {
        let Some(in_subquery) = rewritable_in_subquery(&conjunct, &input_schema) else {
            conjuncts.push(conjunct);
            continue;
        };

        let probe_expr = in_subquery.expr.as_ref().clone();
        let subquery_plan =
            Arc::unwrap_or_clone(Arc::clone(&in_subquery.subquery.subquery));

        let alias = config.alias_generator().next("__ballista_not_in");
        let count_all_name = format!("{alias}_cnt");
        let count_non_null_name = format!("{alias}_cnt_non_null");

        // Anti join drops the rows whose probe expression matches a subquery
        // value. The subquery side is aliased so a self-`NOT IN` does not
        // produce ambiguous column names in the join predicate.
        let aliased_subquery = LogicalPlanBuilder::from(subquery_plan.clone())
            .alias(alias.clone())?
            .build()?;
        let subquery_column = Expr::Column(Column::new(
            Some(alias),
            aliased_subquery.schema().field(0).name(),
        ));
        let anti_join = LogicalPlanBuilder::from(current)
            .join_on(
                aliased_subquery,
                JoinType::LeftAnti,
                [probe_expr.clone().eq(subquery_column)],
            )?
            .build()?;

        // One-row aggregate capturing the two global facts three-valued
        // `NOT IN` semantics need: whether the subquery is empty and whether
        // it contains a NULL. Placed on the build (left) side of the cross
        // join so only a single row is collected.
        let count_column =
            Expr::Column(Column::from(subquery_plan.schema().qualified_field(0)));
        let aggregate = LogicalPlanBuilder::from(subquery_plan)
            .aggregate(
                Vec::<Expr>::new(),
                vec![
                    count(lit(1)).alias(&count_all_name),
                    count(count_column).alias(&count_non_null_name),
                ],
            )?
            .build()?;
        current = LogicalPlanBuilder::from(aggregate)
            .cross_join(anti_join)?
            .build()?;

        // Rows surviving the anti join pass when the subquery is empty, or
        // when the probe value is non-NULL and the subquery contains no NULL.
        let count_all = Expr::Column(Column::new_unqualified(&count_all_name));
        let count_non_null = Expr::Column(Column::new_unqualified(&count_non_null_name));
        conjuncts.push(
            count_all
                .clone()
                .eq(lit(0i64))
                .or(probe_expr.is_not_null().and(count_all.eq(count_non_null))),
        );
    }

    let predicate =
        conjunction(conjuncts).expect("at least one rewritten conjunct must exist");
    let restore_columns: Vec<Expr> = input_schema
        .iter()
        .map(|qualified_field| Expr::Column(Column::from(qualified_field)))
        .collect();
    let new_plan = LogicalPlanBuilder::from(current)
        .filter(predicate)?
        .project(restore_columns)?
        .build()?;
    Ok(Transformed::yes(new_plan))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::execution::SessionStateBuilder;
    use datafusion::functions::math::expr_fn::random;
    use datafusion::functions_aggregate::expr_fn::{any_value, avg, first_value, sum};
    use datafusion::functions_window::expr_fn::row_number;
    use datafusion::logical_expr::Operator;
    use datafusion::logical_expr::builder::LogicalTableSource;
    use datafusion::logical_expr::expr::{SetComparison, SetQuantifier};
    use datafusion::logical_expr::expr_fn::{cast, out_ref_col, scalar_subquery};
    use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
    use datafusion::optimizer::Optimizer;
    use datafusion::prelude::{SessionConfig, SessionContext, col, lit, not_in_subquery};

    use super::NotInSubqueryRewrite;
    use crate::config::{BALLISTA_NOT_IN_SUBQUERY_REWRITE, BallistaConfig};

    fn scan(table: &str, field: &str, nullable: bool) -> LogicalPlan {
        let schema = Schema::new(vec![Field::new(field, DataType::Int32, nullable)]);
        LogicalPlanBuilder::scan(
            table,
            Arc::new(LogicalTableSource::new(Arc::new(schema))),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    fn optimize_with_config(plan: LogicalPlan, config: BallistaConfig) -> LogicalPlan {
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_option_extension(config))
            .build();
        Optimizer::with_rules(vec![Arc::new(NotInSubqueryRewrite::new())])
            .optimize(plan, &state, |_, _| {})
            .unwrap()
    }

    fn optimize(plan: LogicalPlan) -> LogicalPlan {
        optimize_with_config(plan, BallistaConfig::default())
    }

    fn not_in_plan(nullable: bool) -> LogicalPlan {
        let subquery = scan("t2", "b", nullable);
        LogicalPlanBuilder::from(scan("t1", "a", nullable))
            .filter(not_in_subquery(col("a"), Arc::new(subquery)))
            .unwrap()
            .build()
            .unwrap()
    }

    /// TPC-H q18's shape through the rules every Ballista session installs:
    /// the `IN` subquery filters `orders` before it is joined to `lineitem`.
    #[tokio::test]
    async fn session_rules_push_an_in_subquery_below_the_join() {
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(
                SessionConfig::new().with_option_extension(BallistaConfig::default()),
            )
            .with_optimizer_rules(super::ballista_default_optimizer_rules())
            .build();
        let ctx = SessionContext::new_with_state(state);
        for ddl in [
            "CREATE TABLE orders (o_orderkey INT, o_custkey INT)",
            "CREATE TABLE lineitem (l_orderkey INT, l_quantity INT)",
        ] {
            ctx.sql(ddl).await.unwrap();
        }
        let plan = ctx
            .sql(
                "SELECT o_custkey, l_quantity FROM orders \
                 JOIN lineitem ON o_orderkey = l_orderkey \
                 WHERE o_orderkey IN (SELECT l_orderkey FROM lineitem \
                                      GROUP BY l_orderkey HAVING sum(l_quantity) > 300)",
            )
            .await
            .unwrap()
            .into_optimized_plan()
            .unwrap();
        let display = format!("{}", plan.display_indent());
        let expected = [
            "Projection: orders.o_custkey, lineitem.l_quantity",
            "  Inner Join: orders.o_orderkey = lineitem.l_orderkey",
            "    LeftSemi Join: orders.o_orderkey = __correlated_sq_1.l_orderkey",
            "      TableScan: orders projection=[o_orderkey, o_custkey]",
            "      SubqueryAlias: __correlated_sq_1",
            "        Projection: lineitem.l_orderkey",
            "          Filter: sum(lineitem.l_quantity) > Int64(300)",
            "            Aggregate: groupBy=[[lineitem.l_orderkey]], aggr=[[sum(CAST(lineitem.l_quantity AS Int64))]]",
            "              TableScan: lineitem projection=[l_orderkey, l_quantity]",
            "    TableScan: lineitem projection=[l_orderkey, l_quantity]",
        ]
        .join("\n");
        assert_eq!(
            display, expected,
            "the semi join must sit below the inner join:\n{display}"
        );
    }

    /// A session with every Ballista rule, `semi_join_pushdown` on or off,
    /// and small tables with NULL keys and duplicate join matches.
    async fn semi_join_session(pushdown: bool) -> SessionContext {
        use datafusion::config::ExtensionOptions;

        let mut config = BallistaConfig::default();
        config
            .set(
                crate::config::BALLISTA_SEMI_JOIN_PUSHDOWN
                    .strip_prefix("ballista.")
                    .unwrap(),
                &pushdown.to_string(),
            )
            .unwrap();
        let state = SessionStateBuilder::new()
            .with_default_features()
            .with_config(SessionConfig::new().with_option_extension(config))
            .with_optimizer_rules(super::ballista_default_optimizer_rules())
            .build();
        let ctx = SessionContext::new_with_state(state);
        for ddl in [
            "CREATE TABLE o AS SELECT * FROM (VALUES \
             (1, 10), (2, 20), (3, NULL), (4, 40), (5, 50)) AS t(k, c)",
            "CREATE TABLE l AS SELECT * FROM (VALUES \
             (1, 100), (1, 101), (2, 200), (3, 300), (4, 400), (NULL, 500)) AS t(k, q)",
            "CREATE TABLE s AS SELECT * FROM (VALUES \
             (10, 1), (40, 500), (NULL, 2), (60, 200)) AS t(c, d)",
        ] {
            ctx.sql(ddl).await.unwrap().collect().await.unwrap();
        }
        ctx
    }

    async fn sorted_rows(ctx: &SessionContext, sql: &str) -> (Vec<String>, String) {
        let df = ctx.sql(sql).await.unwrap();
        let plan = format!(
            "{}",
            df.clone().into_optimized_plan().unwrap().display_indent()
        );
        let batches = df.collect().await.unwrap();
        let mut rows: Vec<String> =
            datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                .unwrap()
                .to_string()
                .lines()
                .skip(3)
                .filter(|l| !l.starts_with('+'))
                .map(str::to_string)
                .collect();
        rows.sort();
        (rows, plan)
    }

    /// `IN`, `EXISTS` and `NOT EXISTS` over joins, with NULL keys on both the
    /// outer and the subquery side, return the same rows with the rule on and
    /// off. The bool says whether the rule is expected to move the semi join
    /// below the `o`/`l` join.
    #[tokio::test]
    async fn semi_join_pushdown_preserves_results() {
        let on = semi_join_session(true).await;
        let off = semi_join_session(false).await;
        let join = "SELECT o.k, o.c, l.q FROM o JOIN l ON o.k = l.k";
        let left_join = "SELECT o.k, o.c, l.q FROM o LEFT JOIN l ON o.k = l.k";
        let cases = [
            (format!("{join} WHERE o.c IN (SELECT c FROM s)"), true),
            (
                format!("{join} WHERE EXISTS (SELECT 1 FROM s WHERE s.c = o.c)"),
                true,
            ),
            (
                format!("{join} WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.c = o.c)"),
                true,
            ),
            (
                format!("{left_join} WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.c = o.c)"),
                true,
            ),
            // The anti join reads the null-supplying side, so it must stay.
            (
                format!("{left_join} WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.d = l.q)"),
                false,
            ),
            // The correlated filter reads both join sides, so it must stay.
            (
                format!(
                    "{join} WHERE EXISTS (SELECT 1 FROM s WHERE s.c = o.c AND s.d < l.q)"
                ),
                false,
            ),
        ];
        for (sql, pushed) in cases {
            let (rows_on, plan_on) = sorted_rows(&on, &sql).await;
            let (rows_off, plan_off) = sorted_rows(&off, &sql).await;
            assert_eq!(
                rows_on, rows_off,
                "{sql}\nwith the rule:\n{plan_on}\nwithout:\n{plan_off}"
            );
            let below_join = |plan: &str| {
                let line =
                    |pred: &dyn Fn(&str) -> bool| plan.lines().position(pred).unwrap();
                line(&|l| l.contains("LeftSemi Join") || l.contains("LeftAnti Join"))
                    > line(&|l| l.contains("Join: o.k = l.k"))
            };
            assert!(!below_join(&plan_off), "{sql}\n{plan_off}");
            assert_eq!(below_join(&plan_on), pushed, "{sql}\n{plan_on}");
        }
    }

    #[test]
    fn rewrites_nullable_not_in_to_anti_join_with_count_aggregate() {
        let plan = not_in_plan(true);
        let schema = plan.schema().clone();

        let optimized = optimize(plan);
        let display = format!("{}", optimized.display_indent());

        assert!(
            !display.contains("IN (<subquery>)"),
            "InSubquery must be rewritten away:\n{display}"
        );
        assert!(
            display.contains("LeftAnti"),
            "rewrite must produce an anti join:\n{display}"
        );
        assert!(
            display.contains("count("),
            "rewrite must produce a count aggregate:\n{display}"
        );
        assert_eq!(
            optimized.schema().as_ref(),
            schema.as_ref(),
            "rewrite must preserve the plan schema"
        );
    }

    #[test]
    fn rewrites_negated_in_subquery_wrapped_in_not() {
        let subquery = scan("t2", "b", true);
        let in_expr = datafusion::prelude::in_subquery(col("a"), Arc::new(subquery));
        let plan = LogicalPlanBuilder::from(scan("t1", "a", true))
            .filter(Expr::Not(Box::new(in_expr)))
            .unwrap()
            .build()
            .unwrap();

        let display = format!("{}", optimize(plan).display_indent());
        assert!(
            !display.contains("IN (<subquery>)"),
            "NOT (IN subquery) must be rewritten away:\n{display}"
        );
        assert!(display.contains("LeftAnti"), "{display}");
    }

    #[test]
    fn preserves_other_filter_conjuncts() {
        let subquery = scan("t2", "b", true);
        let plan = LogicalPlanBuilder::from(scan("t1", "a", true))
            .filter(
                col("a")
                    .gt(lit(5))
                    .and(not_in_subquery(col("a"), Arc::new(subquery))),
            )
            .unwrap()
            .build()
            .unwrap();

        let display = format!("{}", optimize(plan).display_indent());
        assert!(!display.contains("IN (<subquery>)"), "{display}");
        assert!(
            display.contains("t1.a > Int32(5)"),
            "other conjuncts must survive the rewrite:\n{display}"
        );
    }

    #[test]
    fn keeps_correlated_not_in_subquery() {
        let sub = scan("t2", "b", true);
        let mut expr = not_in_subquery(col("a"), Arc::new(sub));
        if let Expr::InSubquery(ref mut in_subquery) = expr {
            in_subquery.subquery.outer_ref_columns.push(
                datafusion::logical_expr::expr_fn::out_ref_col(DataType::Int32, "t1.a"),
            );
        } else {
            unreachable!("not_in_subquery must build an InSubquery expression");
        }
        let plan = LogicalPlanBuilder::from(scan("t1", "a", true))
            .filter(expr)
            .unwrap()
            .build()
            .unwrap();

        let display = format!("{}", optimize(plan).display_indent());
        assert!(
            display.contains("IN (<subquery>)"),
            "correlated subqueries must be left to DataFusion:\n{display}"
        );
    }

    #[test]
    fn keeps_not_in_when_keys_are_not_nullable() {
        let display = format!("{}", optimize(not_in_plan(false)).display_indent());
        assert!(
            display.contains("IN (<subquery>)"),
            "non-nullable keys do not need the rewrite:\n{display}"
        );
    }

    fn not_in_plan_over(subquery: LogicalPlan) -> LogicalPlan {
        LogicalPlanBuilder::from(scan("t1", "a", true))
            .filter(not_in_subquery(col("a"), Arc::new(subquery)))
            .unwrap()
            .build()
            .unwrap()
    }

    fn is_rewritten(plan: LogicalPlan) -> (bool, String) {
        let display = format!("{}", optimize(plan).display_indent());
        (display.contains("__ballista_not_in"), display)
    }

    fn assert_kept(subquery: LogicalPlan, why: &str) {
        let (rewritten, display) = is_rewritten(not_in_plan_over(subquery));
        assert!(!rewritten, "{why}:\n{display}");
    }

    fn assert_rewritten(subquery: LogicalPlan, why: &str) {
        let (rewritten, display) = is_rewritten(not_in_plan_over(subquery));
        assert!(rewritten, "{why}:\n{display}");
        assert!(display.contains("LeftAnti"), "{display}");
    }

    #[test]
    fn keeps_not_in_when_the_subquery_is_volatile() {
        let subquery = LogicalPlanBuilder::from(scan("t2", "b", true))
            .filter(random().lt(lit(0.5)))
            .unwrap()
            .build()
            .unwrap();
        assert_kept(subquery, "a volatile subquery must not be read twice");
    }

    #[test]
    fn keeps_not_in_when_a_nested_subquery_is_volatile() {
        let inner = LogicalPlanBuilder::from(scan("t3", "c", true))
            .filter(random().lt(lit(0.5)))
            .unwrap()
            .build()
            .unwrap();
        let subquery = LogicalPlanBuilder::from(scan("t2", "b", true))
            .filter(datafusion::prelude::in_subquery(col("b"), Arc::new(inner)))
            .unwrap()
            .build()
            .unwrap();
        assert_kept(
            subquery,
            "a volatile subquery nested in the subquery must not be read twice",
        );
    }

    #[test]
    fn keeps_not_in_when_the_subquery_keeps_only_some_rows() {
        let limited = LogicalPlanBuilder::from(scan("t2", "b", true))
            .limit(0, Some(10))
            .unwrap()
            .build()
            .unwrap();
        let sorted_with_fetch = LogicalPlanBuilder::from(scan("t2", "b", true))
            .sort_with_limit(vec![col("b").sort(true, false)], Some(10))
            .unwrap()
            .build()
            .unwrap();
        let schema = Schema::new(vec![Field::new("b", DataType::Int32, true)]);
        #[expect(deprecated)]
        let scan_with_fetch = LogicalPlanBuilder::scan_with_filters_fetch(
            "t2",
            Arc::new(LogicalTableSource::new(Arc::new(schema))),
            None,
            vec![],
            Some(10),
        )
        .unwrap()
        .build()
        .unwrap();

        for subquery in [limited, sorted_with_fetch, scan_with_fetch] {
            assert_kept(
                subquery,
                "a subquery that keeps only some rows must not be read twice",
            );
        }
    }

    #[test]
    fn keeps_not_in_when_the_subquery_picks_rows_by_their_order() {
        let windowed = LogicalPlanBuilder::from(scan("t2", "b", true))
            .window(vec![row_number()])
            .unwrap()
            .project(vec![col("b")])
            .unwrap()
            .build()
            .unwrap();
        let first = LogicalPlanBuilder::from(scan("t2", "b", true))
            .aggregate(Vec::<Expr>::new(), vec![first_value(col("b"), vec![])])
            .unwrap()
            .build()
            .unwrap();
        let any = LogicalPlanBuilder::from(scan("t2", "b", true))
            .aggregate(Vec::<Expr>::new(), vec![any_value(col("b"))])
            .unwrap()
            .build()
            .unwrap();

        let float_schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
        let float_sum = LogicalPlanBuilder::scan(
            "t2",
            Arc::new(LogicalTableSource::new(Arc::new(float_schema))),
            None,
        )
        .unwrap()
        .aggregate(Vec::<Expr>::new(), vec![sum(col("f"))])
        .unwrap()
        .build()
        .unwrap();

        for subquery in [windowed, first, any, float_sum] {
            assert_kept(
                subquery,
                "a subquery whose rows depend on input order must not be read twice",
            );
        }
    }

    #[test]
    fn keeps_not_in_when_the_probe_is_not_plain() {
        let not_in_t2 =
            |probe: Expr| not_in_subquery(probe, Arc::new(scan("t2", "b", true)));
        let reads_a_subquery =
            not_in_t2(scalar_subquery(Arc::new(scan("t3", "c", true))));
        let refers_to_an_enclosing_query =
            not_in_t2(out_ref_col(DataType::Int32, "outer.a"));
        let volatile = not_in_t2(col("a") + cast(random(), DataType::Int32));
        let Expr::ScalarSubquery(t3) = scalar_subquery(Arc::new(scan("t3", "c", true)))
        else {
            unreachable!("scalar_subquery builds a ScalarSubquery expression");
        };
        let compares_with_a_set = not_in_t2(cast(
            Expr::SetComparison(SetComparison::new(
                Box::new(col("a")),
                t3,
                Operator::Gt,
                SetQuantifier::All,
            )),
            DataType::Int32,
        ));

        for predicate in [
            reads_a_subquery,
            refers_to_an_enclosing_query,
            volatile,
            compares_with_a_set,
        ] {
            let plan = LogicalPlanBuilder::from(scan("t1", "a", true))
                .filter(predicate)
                .unwrap()
                .build()
                .unwrap();
            let (rewritten, display) = is_rewritten(plan);
            assert!(
                !rewritten,
                "a probe that is not evaluated the same way twice must not be duplicated:\n{display}"
            );
        }
    }

    #[test]
    fn rewrites_not_in_over_subqueries_whose_rows_are_fixed() {
        let filtered = LogicalPlanBuilder::from(scan("t2", "b", true))
            .filter(col("b").gt(lit(5)))
            .unwrap()
            .build()
            .unwrap();
        let sorted = LogicalPlanBuilder::from(scan("t2", "b", true))
            .sort(vec![col("b").sort(true, false)])
            .unwrap()
            .build()
            .unwrap();
        let summed = LogicalPlanBuilder::from(scan("t2", "b", true))
            .aggregate(Vec::<Expr>::new(), vec![sum(col("b"))])
            .unwrap()
            .build()
            .unwrap();

        let nested = LogicalPlanBuilder::from(scan("t2", "b", true))
            .filter(datafusion::prelude::in_subquery(
                col("b"),
                Arc::new(scan("t3", "c", true)),
            ))
            .unwrap()
            .build()
            .unwrap();

        let averaged = LogicalPlanBuilder::from(scan("t2", "b", true))
            .aggregate(Vec::<Expr>::new(), vec![avg(col("b"))])
            .unwrap()
            .build()
            .unwrap();

        for subquery in [filtered, sorted, summed, averaged, nested] {
            assert_rewritten(subquery, "a subquery whose rows are fixed is rewritten");
        }
    }

    #[test]
    fn keeps_positive_in_subquery() {
        let subquery = scan("t2", "b", true);
        let plan = LogicalPlanBuilder::from(scan("t1", "a", true))
            .filter(datafusion::prelude::in_subquery(
                col("a"),
                Arc::new(subquery),
            ))
            .unwrap()
            .build()
            .unwrap();

        let display = format!("{}", optimize(plan).display_indent());
        assert!(
            display.contains("IN (<subquery>)"),
            "positive IN subqueries must not be rewritten:\n{display}"
        );
    }

    #[test]
    fn disabled_by_configuration() {
        use datafusion::config::ExtensionOptions;

        let mut config = BallistaConfig::default();
        config
            .set(
                BALLISTA_NOT_IN_SUBQUERY_REWRITE
                    .strip_prefix("ballista.")
                    .unwrap(),
                "false",
            )
            .unwrap();

        let display = format!(
            "{}",
            optimize_with_config(not_in_plan(true), config).display_indent()
        );
        assert!(
            display.contains("IN (<subquery>)"),
            "disabling the config key must skip the rewrite:\n{display}"
        );
    }
}
