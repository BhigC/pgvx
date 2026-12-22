use std::sync::Arc;

use pgvx::backend::mock::MockVirtaxBackend;
use pgvx::backend::{ExecResult, VirtaxBackend};
use pgvx::cluster::ClusterController;
use pgvx::config::PgvxConfig;
use pgvx::error::PgvxError;
use pgvx::lab::{
    LabSpec, MigrationLab, VariantSpec, format_lab_table, parse_explain_json,
};
use pgvx::store::Store;

const SAMPLE_EXPLAIN_JSON: &str = r#"[
  {
    "Plan": {
      "Node Type": "Limit",
      "Parallel Aware": false,
      "Startup Cost": 0.43,
      "Total Cost": 42.10,
      "Plan Rows": 100,
      "Plan Width": 64,
      "Actual Startup Time": 0.02,
      "Actual Total Time": 3.10,
      "Actual Rows": 100,
      "Actual Loops": 1,
      "Shared Hit Blocks": 980,
      "Shared Read Blocks": 20,
      "Plans": [
        {
          "Node Type": "Index Scan",
          "Parent Relationship": "Outer",
          "Index Name": "orders_created_at_idx",
          "Shared Hit Blocks": 900,
          "Shared Read Blocks": 20
        }
      ]
    },
    "Planning Time": 0.4,
    "Execution Time": 3.2
  }
]"#;

async fn setup_lab() -> (
    MigrationLab,
    ClusterController,
    Arc<MockVirtaxBackend>,
    Store,
    String,
) {
    let config = PgvxConfig::default();
    let mock = Arc::new(MockVirtaxBackend::new());
    let store = Store::open_in_memory().expect("open in-memory store");
    let controller = ClusterController::new(config.clone(), mock.clone(), store.clone());
    let network_id = mock
        .ensure_network(&config.network_name)
        .await
        .expect("ensure network");
    let main = controller.init_cluster().await.expect("init main");
    let lab = MigrationLab::new(controller.clone(), mock.clone(), store.clone(), network_id);
    (lab, controller, mock, store, main.vm_id)
}

#[test]
fn test_parse_explain_json_sums_hit_and_read_ratio() {
    let metrics = parse_explain_json(SAMPLE_EXPLAIN_JSON).expect("parse explain json");

    assert_eq!(metrics.shared_blks_hit, 980);
    assert_eq!(metrics.shared_blks_read, 20);
    assert!(
        (metrics.cache_hit_ratio - 0.98).abs() < 1e-6,
        "expected cache_hit_ratio ~0.98, got {}",
        metrics.cache_hit_ratio
    );
    assert!(
        (metrics.planning_time_ms - 0.4).abs() < 1e-6,
        "expected planning_time_ms ~0.4, got {}",
        metrics.planning_time_ms
    );
    assert!(
        (metrics.execution_time_ms - 3.2).abs() < 1e-6,
        "expected execution_time_ms ~3.2, got {}",
        metrics.execution_time_ms
    );
}

#[test]
fn test_parse_explain_json_handles_zero_blocks_and_invalid_input() {
    let zero_json = r#"[
      {
        "Plan": { "Node Type": "Result" },
        "Planning Time": 0.1,
        "Execution Time": 0.2
      }
    ]"#;
    let metrics = parse_explain_json(zero_json).expect("parse zero-block explain");
    assert_eq!(metrics.shared_blks_hit, 0);
    assert_eq!(metrics.shared_blks_read, 0);
    assert_eq!(metrics.cache_hit_ratio, 0.0);
    assert!(!metrics.cache_hit_ratio.is_nan());

    let empty_err = parse_explain_json("[]").expect_err("empty array must fail");
    assert!(matches!(empty_err, PgvxError::Sql(_)));

    let missing_plan_err = parse_explain_json("[{}]").expect_err("missing Plan must fail");
    assert!(matches!(missing_plan_err, PgvxError::Json(_)));

    let invalid_err = parse_explain_json("not json").expect_err("invalid JSON must fail");
    assert!(matches!(invalid_err, PgvxError::Json(_)));
}

#[tokio::test]
async fn test_lab_runs_variants_in_parallel_and_persists_report() {
    let (lab, _controller, mock, store, main_vm_id) = setup_lab().await;

    mock.set_exec_handler(|_vm_id, cmd| {
        let joined = cmd.join(" ");
        if joined.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)") {
            ExecResult {
                exit_code: 0,
                stdout: SAMPLE_EXPLAIN_JSON.to_string(),
                stderr: String::new(),
            }
        } else {
            ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }
        }
    });

    let spec = LabSpec {
        source_branch: "main".to_string(),
        point_id: None,
        variants: vec![
            VariantSpec {
                name: "baseline".to_string(),
                migration_sql: String::new(),
            },
            VariantSpec {
                name: "btree".to_string(),
                migration_sql: "CREATE INDEX idx_orders_ts ON orders (created_at);".to_string(),
            },
            VariantSpec {
                name: "concurrent".to_string(),
                migration_sql: "CREATE INDEX CONCURRENTLY idx_orders_ts ON orders (created_at);"
                    .to_string(),
            },
        ],
        workload_sql: "SELECT * FROM orders ORDER BY created_at DESC LIMIT 100;".to_string(),
        keep_vms: false,
    };

    let report = lab.run(spec).await.expect("run lab");
    assert_eq!(report.source_branch, "main");
    assert!(!report.run_id.is_empty());
    assert!(!report.point_id.is_empty());
    assert!(report.total_wall_ms >= 0.0);
    assert_eq!(report.variants.len(), 3);

    let names: Vec<&str> = report.variants.iter().map(|v| v.name.as_str()).collect();
    assert_eq!(names, vec!["baseline", "btree", "concurrent"]);

    let deleted = mock.deleted_vms();
    assert_eq!(deleted.len(), 3, "expected 3 deleted temp VMs, got {deleted:?}");
    assert!(
        !deleted.contains(&main_vm_id),
        "parent main VM must never be deleted"
    );

    let history = mock.exec_history();
    for variant in &report.variants {
        assert!(
            variant.error.is_none(),
            "unexpected error for {}: {:?}",
            variant.name,
            variant.error
        );
        assert!(variant.ddl_ms.is_some());
        let explain = variant.explain.as_ref().expect("explain metrics present");
        assert!((explain.cache_hit_ratio - 0.98).abs() < 1e-6);
        assert_eq!(variant.ram_delta_mib, Some(0));
        assert!(
            deleted.contains(&variant.vm_id),
            "temp VM {} for {} should be deleted",
            variant.vm_id,
            variant.name
        );

        let ran_cleanup = history
            .iter()
            .filter(|(vm_id, _)| vm_id == &variant.vm_id)
            .any(|(_, cmd)| cmd.join(" ").contains("pg_terminate_backend"));
        assert!(
            ran_cleanup,
            "expected orphan backend cleanup on variant VM {}",
            variant.vm_id
        );

        let explain_cmd = history
            .iter()
            .find(|(vm_id, cmd)| {
                vm_id == &variant.vm_id
                    && cmd
                        .iter()
                        .any(|arg| arg.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)"))
            })
            .expect("EXPLAIN command recorded");
        assert!(
            explain_cmd.1.iter().any(|arg| arg == "-At"),
            "EXPLAIN psql command should pass -At for raw JSON output: {:?}",
            explain_cmd.1
        );
    }

    // Empty baseline migration must not invoke psql with no -c argument.
    let baseline_vm_id = &report.variants[0].vm_id;
    assert!(
        history
            .iter()
            .filter(|(vm_id, _)| vm_id == baseline_vm_id)
            .all(|(_, cmd)| cmd.iter().any(|arg| arg == "-c")),
        "psql must never be invoked without -c on empty baseline migration"
    );
    assert_eq!(report.variants[0].ddl_ms, Some(0.0));

    let runs = store.list_lab_runs().expect("list lab runs");
    assert_eq!(runs.len(), 1);
    let (saved_run, saved_variants) = &runs[0];
    assert_eq!(saved_run.id, report.run_id);
    assert_eq!(saved_run.source_branch, "main");
    assert_eq!(saved_run.point_id, report.point_id);
    assert_eq!(saved_variants.len(), 3);
    assert!(saved_variants.iter().all(|v| v.error.is_none()));
    assert!(saved_variants.iter().all(|v| v.shared_blks_hit == Some(980)));
    assert!(saved_variants.iter().all(|v| v.shared_blks_read == Some(20)));

    let table = format_lab_table(&report);
    assert!(table.contains("baseline"), "table:\n{table}");
    assert!(table.contains("btree"), "table:\n{table}");
    assert!(table.contains("concurrent"), "table:\n{table}");
    assert!(table.contains("98.0%"), "table:\n{table}");
}

#[tokio::test]
async fn test_lab_cleans_up_all_variant_vms_on_migration_error() {
    let (lab, _controller, mock, store, _main_vm_id) = setup_lab().await;

    mock.set_exec_handler(|_vm_id, cmd| {
        let joined = cmd.join(" ");
        if joined.contains("BROKEN DDL") {
            ExecResult {
                exit_code: 1,
                stdout: String::new(),
                stderr: "ERROR: syntax error at or near \"BROKEN\"".to_string(),
            }
        } else if joined.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)") {
            ExecResult {
                exit_code: 0,
                stdout: SAMPLE_EXPLAIN_JSON.to_string(),
                stderr: String::new(),
            }
        } else {
            ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }
        }
    });

    let spec = LabSpec {
        source_branch: "main".to_string(),
        point_id: None,
        variants: vec![
            VariantSpec {
                name: "good".to_string(),
                migration_sql: "CREATE INDEX idx_ok ON orders (id);".to_string(),
            },
            VariantSpec {
                name: "bad-ddl".to_string(),
                migration_sql: "BROKEN DDL SYNTAX;".to_string(),
            },
        ],
        workload_sql: "SELECT * FROM orders WHERE id = 1".to_string(),
        keep_vms: false,
    };

    let report = lab.run(spec).await.expect("lab run returns report with variant error");
    assert_eq!(report.variants.len(), 2);

    let good = report.variants.iter().find(|v| v.name == "good").unwrap();
    let bad = report.variants.iter().find(|v| v.name == "bad-ddl").unwrap();

    assert!(good.error.is_none(), "expected good to succeed, got {:?}", good.error);
    assert!(good.explain.is_some());

    let bad_err = bad.error.as_deref().expect("bad-ddl must carry error");
    assert!(
        bad_err.contains("syntax error"),
        "expected syntax error message, got: {bad_err}"
    );
    assert!(bad.explain.is_none());
    assert!(bad.ddl_ms.is_none());

    let deleted = mock.deleted_vms();
    assert_eq!(
        deleted.len(),
        2,
        "expected BOTH variant VMs to be deleted even on migration error, got {deleted:?}"
    );
    assert!(deleted.contains(&good.vm_id));
    assert!(deleted.contains(&bad.vm_id));

    let runs = store.list_lab_runs().expect("list lab runs");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].1.len(), 2);
    let stored_bad = runs[0].1.iter().find(|v| v.name == "bad-ddl").unwrap();
    assert!(stored_bad.error.as_deref().unwrap_or("").contains("syntax error"));

    let table = format_lab_table(&report);
    assert!(table.contains("ERR:"), "table:\n{table}");
}

#[test]
fn test_format_lab_table_collapses_multiline_error() {
    use pgvx::lab::{LabRunReport, VariantResult};

    let report = LabRunReport {
        run_id: "run-1".to_string(),
        source_branch: "main".to_string(),
        point_id: "pt-1".to_string(),
        total_wall_ms: 12.5,
        variants: vec![VariantResult {
            name: "broken".to_string(),
            vm_id: "vm-1".to_string(),
            ddl_ms: None,
            explain: None,
            ram_delta_mib: None,
            error: Some("ERROR: syntax error\nLINE 1: BAD\t\tSQL\r\nDETAIL: bad token".to_string()),
        }],
    };

    let table = format_lab_table(&report);
    let broken_line = table
        .lines()
        .find(|line| line.starts_with("broken"))
        .expect("broken row present");
    assert!(
        broken_line.contains("ERR: ERROR: syntax error LINE 1: BAD SQL DETAIL: bad token"),
        "expected collapsed error in row, got: {broken_line}"
    );
    assert_eq!(table.lines().count(), 4, "expected header + title + sep + 1 row:\n{table}");
}

#[tokio::test]
async fn test_lab_keep_vms_and_explicit_point_id() {
    let (lab, controller, mock, _store, _main_vm_id) = setup_lab().await;
    let point = controller
        .capture_point("main", "baseline-pt")
        .await
        .expect("capture point");

    mock.set_exec_handler(|_vm_id, cmd| {
        if cmd
            .iter()
            .any(|arg| arg.contains("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)"))
        {
            ExecResult {
                exit_code: 0,
                stdout: SAMPLE_EXPLAIN_JSON.to_string(),
                stderr: String::new(),
            }
        } else {
            ExecResult {
                exit_code: 0,
                stdout: String::new(),
                stderr: String::new(),
            }
        }
    });

    let spec = LabSpec {
        source_branch: "main".to_string(),
        point_id: Some(point.id.clone()),
        variants: vec![VariantSpec {
            name: "kept".to_string(),
            migration_sql: "CREATE INDEX idx_kept ON orders (id);".to_string(),
        }],
        workload_sql: "SELECT 1".to_string(),
        keep_vms: true,
    };

    let report = lab.run(spec).await.expect("run lab with keep_vms");
    assert_eq!(report.point_id, point.id);
    assert_eq!(report.variants.len(), 1);
    assert!(report.variants[0].error.is_none());
    assert!(
        mock.deleted_vms().is_empty(),
        "expected no deleted VMs when keep_vms is true"
    );
    assert!(
        mock.get_vm(&report.variants[0].vm_id)
            .await
            .unwrap()
            .is_some()
    );
}
