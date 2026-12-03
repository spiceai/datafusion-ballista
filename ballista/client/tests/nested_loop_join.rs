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
mod nested_loop_join {
    use std::fs;
    use std::path::Path;

    use ballista::prelude::SessionContextExt;
    use datafusion::arrow::util::pretty::pretty_format_batches;
    use datafusion::prelude::*;

    // Non-equi self-joins of the four-partition `orders`, so DataFusion plans a
    // nested-loop join whose probe side has several partitions, for each join
    // type that emits build-side rows.
    const QUERIES: &[&str] = &[
        "SELECT a.o_id, b.o_id FROM orders a LEFT JOIN orders b \
         ON b.o_id < a.o_id AND b.o_id < 2 WHERE a.o_id < 3 ORDER BY 1, 2",
        "SELECT a.o_id, b.o_id FROM (SELECT * FROM orders WHERE o_id < 3) a \
         FULL JOIN (SELECT * FROM orders WHERE o_id < 3) b ON b.o_id + 1 < a.o_id \
         ORDER BY 1, 2",
        // One `b` row per file, so each `a` row matches in every task.
        "SELECT o_id FROM orders a WHERE o_id % 100 = 7 AND EXISTS \
         (SELECT 1 FROM orders b WHERE b.o_id < a.o_id AND b.o_id % 250 = 3) \
         ORDER BY 1",
        "SELECT o_id FROM orders a WHERE o_id < 3 OR EXISTS \
         (SELECT 1 FROM orders b WHERE b.o_id < a.o_id AND b.o_id < 2 \
         AND a.o_id > 997) ORDER BY 1",
        "SELECT o_id FROM orders a WHERE o_id < 3 AND NOT EXISTS \
         (SELECT 1 FROM orders b WHERE b.o_id < a.o_id AND b.o_id < 2) ORDER BY 1",
        // An aggregate above the join, so `EnsureRequirements` reruns over its stage.
        "SELECT a.o_cust, count(*) FROM orders a LEFT JOIN orders b \
         ON b.o_id < a.o_id AND b.o_id < 2 WHERE a.o_id < 300 \
         GROUP BY a.o_cust ORDER BY 1",
    ];

    /// The join as one branch of a union, whose tasks each own a slice of the
    /// union's partitions. Static planner only: the adaptive planner does not give
    /// such a union branch a stage of its own.
    const STATIC_QUERIES: &[&str] =
        &["SELECT a.o_id, b.o_id FROM orders a LEFT JOIN orders b \
         ON b.o_id < a.o_id AND b.o_id < 2 WHERE a.o_id < 3 \
         UNION ALL SELECT o_id, o_cust FROM orders WHERE o_id < 2 ORDER BY 1, 2"];

    /// Writes an `orders` table of four files, so its scan has four partitions.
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
    }

    async fn set(ctx: &SessionContext, key: &str, value: &str) {
        ctx.sql(&format!("SET {key} = '{value}'"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    async fn collect_text(ctx: &SessionContext, sql: &str) -> Result<String, String> {
        let batches = ctx
            .sql(sql)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        Ok(pretty_format_batches(&batches).unwrap().to_string())
    }

    #[tokio::test]
    async fn emits_build_rows_once() {
        let dir = std::env::temp_dir()
            .join(format!("ballista_nested_loop_join_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        write_orders(&dir);

        let df_ctx = SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(4),
        );
        register(&df_ctx, &dir).await;

        let mut mismatches = vec![];
        for (variant, adaptive) in [("adaptive", "true"), ("static", "false")] {
            let ctx = SessionContext::standalone().await.unwrap();
            set(&ctx, "datafusion.execution.target_partitions", "4").await;
            // One partition per task, as on a cluster whose executors each take
            // a slice of the stage.
            set(&ctx, "ballista.scheduler.max_partitions_per_task", "1").await;
            set(&ctx, "ballista.planner.adaptive.enabled", adaptive).await;
            register(&ctx, &dir).await;
            let queries = QUERIES.iter().chain(if adaptive == "false" {
                STATIC_QUERIES
            } else {
                &[]
            });
            for (i, sql) in queries.enumerate() {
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
