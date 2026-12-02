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

#[cfg(test)]
#[cfg(feature = "standalone")]
mod union_join_swap {
    use std::fs;
    use std::path::Path;

    use ballista::prelude::SessionContextExt;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::prelude::*;

    // `orders` (four CSV files: four partitions, no statistics) joined to
    // `small` (one Parquet file: one partition, exact statistics) by a
    // nested-loop or cross join, as one branch of a UNION ALL. The 200 `orders`
    // rows the join reads come from a shuffle whose statistics show them
    // larger than `small`, so the join's inputs are swapped when its stage
    // resolves.
    const BRANCHES: &[&str] = &[
        "SELECT o.o_id, s.k FROM orders o LEFT JOIN small s ON s.k > o.o_id WHERE o.o_id < 200",
        "SELECT o.o_id, s.k FROM orders o JOIN small s ON s.k > o.o_id WHERE o.o_id < 200",
        "SELECT o.o_id, s.k FROM orders o CROSS JOIN small s WHERE o.o_id < 200",
    ];

    // Each branch under UNION ALL with a scan, with no ORDER BY (a sort pushed
    // into the branch gives it a stage of its own), and under an aggregate.
    fn queries() -> Vec<String> {
        let mut queries = vec![];
        for branch in BRANCHES {
            let union = format!(
                "{branch} UNION ALL SELECT o_id, o_cust FROM orders WHERE o_id < 2"
            );
            queries.push(format!(
                "SELECT count(*) AS n, sum(o_id) AS so, sum(k) AS sk FROM ({union}) u"
            ));
            queries.push(union);
        }
        queries
    }

    fn write_orders(dir: &Path) {
        let orders = dir.join("orders");
        fs::create_dir_all(&orders).unwrap();
        for file in 0..4 {
            let mut out = String::from("o_id,o_cust,o_amount\n");
            for i in 0..250 {
                let id = file * 250 + i;
                out.push_str(&format!("{id},{},{}\n", id % 97, (id * 7) % 1000));
            }
            fs::write(orders.join(format!("part-{file}.csv")), out).unwrap();
        }
    }

    async fn register(ctx: &SessionContext, dir: &Path) {
        ctx.register_csv(
            "orders",
            dir.join("orders").to_str().unwrap(),
            CsvReadOptions::new()
                .has_header(true)
                .file_extension(".csv"),
        )
        .await
        .unwrap();
        ctx.register_parquet(
            "small",
            dir.join("small").to_str().unwrap(),
            ParquetReadOptions::default(),
        )
        .await
        .unwrap();
    }

    async fn run(ctx: &SessionContext, sql: &str) {
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }

    async fn collect_text(ctx: &SessionContext, sql: &str) -> Result<String, String> {
        let batches = ctx
            .sql(sql)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        // Rows in a stable order, since the queries have no ORDER BY.
        let text = pretty_format_batches(&batches).unwrap().to_string();
        let mut lines: Vec<&str> = text.lines().collect();
        lines.sort_unstable();
        Ok(lines.join("\n"))
    }

    #[tokio::test]
    async fn union_branch_rows_appear_once() {
        let dir = std::env::temp_dir()
            .join(format!("ballista_union_join_swap_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        write_orders(&dir);
        fs::create_dir_all(dir.join("small")).unwrap();

        let df_ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(4),
        );
        let small = dir.join("small").join("small.parquet");
        run(
            &df_ctx,
            &format!(
                "COPY (SELECT column1 AS k FROM (VALUES (0), (1), (2), (3), (4), (5))) \
                 TO '{}' STORED AS PARQUET",
                small.display()
            ),
        )
        .await;
        register(&df_ctx, &dir).await;

        // The static planner gives such a branch a stage of its own. The
        // adaptive planner runs the same queries because both planners share
        // the task building that restricts union branches.
        let mut mismatches = vec![];
        for (variant, adaptive) in [("static", "false"), ("adaptive", "true")] {
            let ctx = SessionContext::standalone().await.unwrap();
            run(&ctx, "SET datafusion.execution.target_partitions = '4'").await;
            run(&ctx, "SET ballista.scheduler.max_partitions_per_task = '1'").await;
            run(
                &ctx,
                &format!("SET ballista.planner.adaptive.enabled = '{adaptive}'"),
            )
            .await;
            register(&ctx, &dir).await;
            for (i, sql) in queries().iter().enumerate() {
                let expected = collect_text(&df_ctx, sql).await.unwrap();
                match collect_text(&ctx, sql).await {
                    Ok(actual) if actual.trim() == expected.trim() => {}
                    Ok(actual) => mismatches.push(format!(
                        "[{variant}/{i}] expected:\n{expected}\nactual:\n{actual}"
                    )),
                    Err(error) => {
                        mismatches.push(format!("[{variant}/{i}] failed: {error}"))
                    }
                }
            }
        }
        let _ = fs::remove_dir_all(&dir);
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n\n"));
    }
}
