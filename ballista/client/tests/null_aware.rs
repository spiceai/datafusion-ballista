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

mod common;

#[cfg(test)]
#[cfg(feature = "standalone")]
mod null_aware {
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;

    use crate::common::{
        ballista_state, check_matches, collect_lines, collect_text, datafusion_context,
        register_csv_tables, set_option, setup_test_cluster_with_executors,
        write_parquet_file,
    };
    use ballista::prelude::SessionContextExt;
    use ballista_core::config::BALLISTA_EXECUTION_MODE;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::prelude::*;
    use tempfile::TempDir;

    fn write_tables(dir: &Path, t2_has_null: bool) {
        // t1: 4 files -> 4 partitions, values 0..19
        let t1 = dir.join("t1");
        fs::create_dir_all(&t1).unwrap();
        for i in 0..4i32 {
            let mut s = String::from("a\n");
            for v in 0..5i32 {
                s.push_str(&format!("{}\n", i * 5 + v));
            }
            fs::write(t1.join(format!("p{i}.csv")), s).unwrap();
        }

        // t2: 4 files -> 4 partitions. One file optionally holds a NULL key.
        // The second column keeps the empty field unambiguous, since a bare
        // blank line is skipped by the CSV reader rather than read as NULL.
        let t2 = dir.join("t2");
        fs::create_dir_all(&t2).unwrap();
        fs::write(t2.join("p0.csv"), "b,tag\n0,x\n1,x\n").unwrap();
        fs::write(
            t2.join("p1.csv"),
            if t2_has_null {
                "b,tag\n,x\n"
            } else {
                "b,tag\n2,x\n"
            },
        )
        .unwrap();
        fs::write(t2.join("p2.csv"), "b,tag\n3,x\n").unwrap();
        fs::write(t2.join("p3.csv"), "b,tag\n4,x\n").unwrap();
    }

    const QUERIES: &[(&str, &str)] = &[
        (
            "order_by",
            "select a from t1 where a not in (select b from t2) order by a",
        ),
        // An aggregate above the join, so `EnsureRequirements` reruns over its stage.
        (
            "group_by",
            "select a % 3, count(*) from t1 where a not in (select b from t2) \
             group by a % 3 order by 1",
        ),
        // The same predicate as "order_by" over a subquery the NOT IN rewrite
        // refuses, because a limit can keep different rows on each read. The
        // limit keeps every row, so the expected answer is the same. It takes
        // the "rewrite_disabled" fallback in every variant.
        (
            "limited",
            "select a from t1 where a not in (select b from t2 limit 100) order by a",
        ),
    ];

    async fn run_case(case: &str, t2_has_null: bool) {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        write_tables(dir, t2_has_null);

        let df_ctx = datafusion_context();
        register_csv_tables(&df_ctx, dir, &["t1", "t2"]).await;
        let mut expected = vec![];
        for (_, sql) in QUERIES {
            expected.push(collect_text(&df_ctx, sql).await);
        }

        let mut mismatches = vec![];
        // "default" exercises the NOT IN logical rewrite under Ballista's
        // stock configuration (sort-merge joins): the rewrite removes the
        // subquery before decorrelation, so no null-aware join is planned at
        // all. "prefer_hash_join" and "aqe" exercise the rewrite under the
        // hash-join planning paths. "rewrite_disabled" turns the rewrite off
        // with hash joins preferred, covering the fallback path where the
        // null-aware join survives and is lowered to a single task, under the
        // default adaptive planner; "rewrite_disabled_static" and
        // "rewrite_disabled_pipelined" do the same under the static planner,
        // which pipelined mode always uses. All three run one partition per
        // task, as on a cluster. "rewrite_disabled_sort_merge" also turns the
        // rewrite off, but under the stock configuration, where a null-aware
        // join must still be planned as a hash join rather than a sort-merge
        // join.
        for variant in [
            "default",
            "prefer_hash_join",
            "aqe",
            "rewrite_disabled",
            "rewrite_disabled_static",
            "rewrite_disabled_pipelined",
            "rewrite_disabled_sort_merge",
        ] {
            // A standalone cluster started pipelined runs push-staged. Its
            // placement doesn't pick up a later `SET` of the task cap.
            let ctx = if variant == "rewrite_disabled_pipelined" {
                let state = ballista_state(&[
                    (BALLISTA_EXECUTION_MODE, "pipelined"),
                    ("ballista.scheduler.max_partitions_per_task", "1"),
                ]);
                SessionContext::standalone_with_state(state).await.unwrap()
            } else {
                SessionContext::standalone().await.unwrap()
            };
            if variant == "aqe" {
                set_option(&ctx, "ballista.planner.adaptive.enabled", "true").await;
            }
            if variant != "default" && variant != "rewrite_disabled_sort_merge" {
                set_option(&ctx, "datafusion.optimizer.prefer_hash_join", "true").await;
            }
            if variant.starts_with("rewrite_disabled") {
                set_option(&ctx, "ballista.optimizer.not_in_subquery_rewrite", "false")
                    .await;
                set_option(&ctx, "ballista.scheduler.max_partitions_per_task", "1").await;
            }
            if variant == "rewrite_disabled_static" {
                set_option(&ctx, "ballista.planner.adaptive.enabled", "false").await;
            }
            register_csv_tables(&ctx, dir, &["t1", "t2"]).await;

            for ((name, sql), expected) in QUERIES.iter().zip(&expected) {
                let label = format!("{case}/{variant}/{name}");
                check_matches(&ctx, &label, sql, expected, &mut mismatches).await;
            }
        }

        assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    }

    #[tokio::test]
    async fn not_in_with_null_in_subquery() {
        run_case("with_null", true).await;
    }

    #[tokio::test]
    async fn not_in_without_null_in_subquery() {
        run_case("without_null", false).await;
    }

    /// `probes` is four files that each hold every fourth `id`, so only a merge
    /// of the four gives the order of `id`, or of `rev`, which orders the files
    /// the other way round. It is much larger than `vals`, so
    /// DataFusion builds the join on `vals` and streams `probes` through it.
    fn write_probes_and_vals(dir: &Path) {
        for table in ["probes", "vals"] {
            fs::create_dir_all(dir.join(table)).unwrap();
        }
        for file in 0..4i64 {
            let ids: Vec<i64> = (0..5000).map(|row| row * 4 + file).collect();
            let batch = RecordBatch::try_from_iter([
                (
                    "grp",
                    Arc::new(Int64Array::from_iter_values(ids.iter().map(|id| id % 3)))
                        as ArrayRef,
                ),
                (
                    "k",
                    Arc::new(Int64Array::from_iter(
                        ids.iter().map(|id| (id % 11 != 0).then_some(id % 100)),
                    )),
                ),
                (
                    "rev",
                    Arc::new(Int64Array::from_iter_values(
                        ids.iter().map(|id| id + 3 - 2 * file),
                    )),
                ),
                ("id", Arc::new(Int64Array::from(ids))),
            ])
            .unwrap();
            write_parquet_file(&dir.join(format!("probes/p{file}.parquet")), &batch);
        }
        let vals = RecordBatch::try_from_iter([
            (
                "grp",
                Arc::new(Int64Array::from(vec![0, 0, 1, 1, 1])) as ArrayRef,
            ),
            (
                "v",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(2),
                    Some(3),
                    None,
                    Some(5),
                ])),
            ),
        ])
        .unwrap();
        write_parquet_file(&dir.join("vals/p0.parquet"), &vals);
    }

    /// A `NOT IN` below an `ORDER BY` returns its rows in order when each
    /// executor runs one task of the sort at a time. DataFusion sorts the outer
    /// rows below the join, which keeps their order, and only merges above it.
    #[tokio::test]
    async fn not_in_returns_ordered_rows() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        write_probes_and_vals(dir);
        let df_ctx = datafusion_context();
        register_parquet_tables(&df_ctx, dir).await;

        const CORRELATED: &str = "SELECT id, k FROM probes WHERE k NOT IN \
             (SELECT v FROM vals WHERE vals.grp = probes.grp AND v IS NOT NULL) \
             ORDER BY id";
        const LIMITED: &str = "SELECT id, k FROM probes WHERE k NOT IN \
             (SELECT v FROM vals WHERE v IS NOT NULL ORDER BY v LIMIT 50) \
             ORDER BY id";
        // `c` is constant within each partition, so DataFusion doesn't sort by it.
        const UNION: &str = "SELECT c, id FROM \
             (SELECT 2 AS c, id, k FROM probes UNION ALL SELECT 1, id, k FROM probes) \
             WHERE k NOT IN (SELECT v FROM vals WHERE v IS NOT NULL ORDER BY v LIMIT 50) \
             ORDER BY c, id";
        // Each file is sorted by `id` and by `rev`, but one merge gives one order.
        const TWO_ORDERS: &str = "SELECT id, rev FROM probes_two_orders WHERE k NOT IN \
             (SELECT v FROM vals WHERE v IS NOT NULL ORDER BY v LIMIT 50) \
             ORDER BY id";
        // DataFusion pushes this limit into the join.
        const TOP: &str = "SELECT id, rev FROM probes_two_orders WHERE k NOT IN \
             (SELECT v FROM vals WHERE v IS NOT NULL ORDER BY v LIMIT 50) \
             ORDER BY id LIMIT 6001";
        let mut wrong = vec![];
        // The adaptive planner refuses the others with a planning error.
        for (adaptive, queries) in [
            (
                "false",
                &[
                    ("correlated", CORRELATED),
                    ("limited", LIMITED),
                    ("union", UNION),
                    ("two_orders", TWO_ORDERS),
                    ("top", TOP),
                ][..],
            ),
            ("true", &[("limited", LIMITED)][..]),
        ] {
            let state = ballista_state(&[
                ("ballista.planner.adaptive.enabled", adaptive),
                ("ballista.scheduler.max_partitions_per_task", "1"),
            ]);
            let (host, port) = setup_test_cluster_with_executors(&state, 2, 1).await;
            let ctx =
                SessionContext::remote_with_state(&format!("df://{host}:{port}"), state)
                    .await
                    .unwrap();
            register_parquet_tables(&ctx, dir).await;

            for (name, sql) in queries {
                let mut expected = collect_lines(&df_ctx, sql).await;
                assert!(expected.len() > 6_000, "{name}: {}", expected.len());
                let problem = match ctx.sql(sql).await.unwrap().collect().await {
                    Ok(batches) => {
                        let text = pretty_format_batches(&batches).unwrap().to_string();
                        let mut actual: Vec<_> =
                            text.lines().map(str::to_owned).collect();
                        if actual == expected {
                            continue;
                        }
                        actual.sort();
                        expected.sort();
                        if actual == expected {
                            "right rows in the wrong order".to_owned()
                        } else {
                            "wrong rows".to_owned()
                        }
                    }
                    Err(error) => format!("failed: {error}"),
                };
                wrong.push(format!("{name}, adaptive={adaptive}: {problem}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A limit that DataFusion pushes through a `UNION ALL` into the join can't be
    /// told from the query's own, so the query fails rather than drop rows.
    #[tokio::test]
    async fn not_in_refuses_a_limit_by_a_lost_order() {
        let tmp = TempDir::new().unwrap();
        write_probes_and_vals(tmp.path());
        let ctx = SessionContext::standalone_with_state(ballista_state(&[(
            "ballista.planner.adaptive.enabled",
            "false",
        )]))
        .await
        .unwrap();
        register_parquet_tables(&ctx, tmp.path()).await;

        const NOT_IN: &str = "SELECT id, rev FROM probes_two_orders WHERE k NOT IN \
             (SELECT v FROM vals WHERE v IS NOT NULL ORDER BY v LIMIT 50)";
        let sql = format!("{NOT_IN} UNION ALL {NOT_IN} ORDER BY id LIMIT 6001");
        let error = ctx.sql(&sql).await.unwrap().collect().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("a distributed NOT IN with a LIMIT below ORDER BY id@0"),
            "{error}"
        );
    }

    async fn register_parquet_tables(ctx: &SessionContext, dir: &Path) {
        let by = |column| vec![col(column).sort(true, false)];
        for (name, table, orders) in [
            ("vals", "vals", vec![]),
            ("probes", "probes", vec![]),
            ("probes_two_orders", "probes", vec![by("id"), by("rev")]),
        ] {
            ctx.register_parquet(
                name,
                dir.join(table).to_str().unwrap(),
                ParquetReadOptions::default().file_sort_order(orders),
            )
            .await
            .unwrap();
        }
    }
}
