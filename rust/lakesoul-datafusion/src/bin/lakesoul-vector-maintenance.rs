// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
// SPDX-License-Identifier: Apache-2.0

//! Durable vector maintenance daemon. No service starts merely by linking the library.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use lakesoul_datafusion::MetaDataClient;
use lakesoul_datafusion::vector_maintenance::vector_maintenance_stats;
use lakesoul_datafusion::vector_worker::{
    VectorWorkerConfig, run_vector_maintenance_once, run_vector_maintenance_worker,
};
use lakesoul_metadata::maintenance::{
    MaintenanceActions, MaintenanceRequest, VectorMicrobatchPolicy,
};

#[derive(Debug, Parser)]
#[command(
    about = "Run durable balanced-vector maintenance from the primary metadata queue"
)]
struct Args {
    /// Reconcile and process one bounded claim batch, then exit.
    #[arg(long)]
    once: bool,
    /// Durable lease owner. Defaults to a unique process identity.
    #[arg(long)]
    owner: Option<String>,
    /// Restrict reconciliation and claims to one metadata table ID.
    #[arg(long)]
    table_id: Option<String>,
    /// Print the read-only vector maintenance watermark view and exit.
    #[arg(long)]
    stats: bool,
    /// Include current-shard physical watermarks (<=4096 shards) in --stats.
    /// Requires --table-id; 0 (default) reports queue watermarks only.
    #[arg(long, requires = "stats", default_value_t = 0)]
    stats_shard_limit: usize,
    /// Enqueue one bounded consolidation request for every partition of
    /// --table-id and exit. This is a vector-side trigger; native writes and
    /// the native commit path are not involved.
    #[arg(long, requires = "table_id")]
    trigger_consolidation: bool,
    /// Explicitly sweep bounded pages of expired VECTOR INDEX objects. Runs
    /// only with --apply-vector-gc and never from the periodic worker.
    #[arg(long, requires_all = ["table_id", "apply_vector_gc", "gc_cursor_file"], conflicts_with_all = ["once", "stats", "trigger_consolidation"])]
    gc_vector_index_pages: bool,
    /// Required second confirmation for physical vector-object deletion.
    #[arg(long, requires = "gc_vector_index_pages")]
    apply_vector_gc: bool,
    /// Resume the explicit bounded vector GC sweep for this table.
    #[arg(long, requires = "gc_vector_index_pages")]
    gc_cursor_file: Option<PathBuf>,
    /// Maximum object-list pages per invocation (1..=100).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=100))]
    gc_pages: u16,
    /// Maximum shard prefixes visited per invocation (1..=16).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..=16))]
    gc_page_shards: u8,
    /// Maximum object entries scanned per shard page (1..=4096).
    #[arg(long, requires = "gc_vector_index_pages", default_value_t = 256, value_parser = clap::value_parser!(u16).range(1..=4096))]
    gc_page_objects: u16,
    #[arg(long, default_value_t = 1)]
    claim_limit: usize,
    #[arg(long, default_value_t = 120)]
    lease_seconds: u64,
    #[arg(long, default_value_t = 5)]
    poll_seconds: u64,
    /// Optional sub-second poll interval (20..=3600000 ms); overrides
    /// --poll-seconds when set. A write burst can outrun a 100 ms cadence by an
    /// order of magnitude, which pushes the whole backlog into the drain window.
    #[arg(long, value_parser = clap::value_parser!(u64).range(20..=3_600_000))]
    poll_millis: Option<u64>,
    #[arg(long, default_value_t = 8)]
    max_segments_per_cluster: usize,
    /// Opt in only after every vector reader/builder uses exact-CID read pins.
    #[arg(long)]
    bounded_consolidation: bool,
    /// Encoded runs per bounded catalog publication; claim resource limits remain fixed.
    #[arg(long, default_value_t = 1)]
    consolidation_runs_per_publication: usize,
    /// Share row and byte budgets across runs in a bounded publication.
    #[arg(long, requires = "bounded_consolidation")]
    aggregate_run_budget: bool,
    /// Merge automatically from real shard watermarks (segments/bytes/mutations)
    /// with larger bounded passes while a backlog remains. Off by default.
    #[arg(long, requires = "bounded_consolidation")]
    watermark_consolidation: bool,
    #[arg(long, requires = "bounded_consolidation")]
    microbatch: bool,
    /// Estimate only proved local append files for one vector partition at a time.
    #[arg(long, requires = "microbatch")]
    microbatch_bounded_suffix: bool,
    /// Minimum pending input rows; omit to disable the row threshold.
    #[arg(long, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..))]
    microbatch_min_rows: Option<u64>,
    /// Minimum pending stored file bytes; omit to disable the byte threshold.
    #[arg(long, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..))]
    microbatch_min_bytes: Option<u64>,
    /// Maximum eligibility wait in milliseconds; defaults to 1000 when enabled.
    #[arg(long, requires = "microbatch", value_parser = clap::value_parser!(u64).range(1..=60_000))]
    microbatch_max_wait_ms: Option<u64>,
    /// Drive automatic expired-vector-object reclamation from this worker.
    #[arg(long, requires_all = ["table_id"], conflicts_with = "once")]
    vector_gc_auto: bool,
    /// Short poll delay after a productive claim leaves consolidation-only debt.
    #[arg(long, requires_all = ["bounded_consolidation", "table_id"], conflicts_with = "once", value_parser = clap::value_parser!(u64).range(100..=1000))]
    ready_consolidation_poll_ms: Option<u64>,
    /// JSON object of native object-store options. Contents are never logged.
    #[arg(long, value_name = "FILE")]
    object_store_options: Option<PathBuf>,
}

impl Args {
    fn microbatch_policy(&self) -> Option<VectorMicrobatchPolicy> {
        self.microbatch.then(|| VectorMicrobatchPolicy {
            min_rows: self.microbatch_min_rows,
            min_bytes: self.microbatch_min_bytes,
            max_wait: Duration::from_millis(self.microbatch_max_wait_ms.unwrap_or(1000)),
        })
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("vector maintenance failed: {error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), rootcause::Report> {
    let args = Args::parse();
    let microbatch = args.microbatch_policy();
    let owner = args.owner.unwrap_or_else(|| {
        format!(
            "vector-worker-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4().simple()
        )
    });
    let options: HashMap<String, String> = if let Some(path) = args.object_store_options {
        serde_json::from_slice(&tokio::fs::read(path).await?)?
    } else {
        HashMap::new()
    };
    let config = VectorWorkerConfig {
        table_id: args.table_id.clone(),
        vector_gc_auto: args.vector_gc_auto,
        claim_limit: args.claim_limit,
        lease_ttl: Duration::from_secs(args.lease_seconds),
        poll_interval_seconds: args.poll_seconds,
        poll_interval_millis: args.poll_millis,
        max_segments_per_cluster: args.max_segments_per_cluster,
        bounded_consolidation: args.bounded_consolidation,
        consolidation_runs_per_publication: args.consolidation_runs_per_publication,
        aggregate_run_budget: args.aggregate_run_budget,
        watermark_consolidation: args.watermark_consolidation,
        microbatch,
        microbatch_bounded_suffix: args.microbatch_bounded_suffix,
        ready_consolidation_poll: args
            .ready_consolidation_poll_ms
            .map(Duration::from_millis),
    };
    let client = Arc::new(MetaDataClient::from_env().await?);
    if args.stats {
        let stats = vector_maintenance_stats(
            &client,
            args.table_id.as_deref(),
            args.stats_shard_limit.min(4096),
        )
        .await?;
        println!("{}", serde_json::to_string_pretty(&stats)?);
        return Ok(());
    }
    if args.gc_vector_index_pages {
        if !args.apply_vector_gc {
            return Err(rootcause::report!(
                "explicit vector GC requires --apply-vector-gc"
            ));
        }
        let table_id = args.table_id.as_deref().expect("clap requires --table-id");
        let cursor_path = args
            .gc_cursor_file
            .as_ref()
            .expect("clap requires --gc-cursor-file");
        let mut cursor = if tokio::fs::try_exists(cursor_path).await? {
            serde_json::from_slice::<lakesoul_datafusion::vector_gc::VectorGcCursor>(
                &tokio::fs::read(cursor_path).await?,
            )?
        } else {
            lakesoul_datafusion::vector_gc::VectorGcCursor::default()
        };
        if cursor
            .table_id
            .as_deref()
            .is_some_and(|existing| existing != table_id)
        {
            return Err(rootcause::report!(
                "vector GC cursor belongs to a different table"
            ));
        }
        cursor.table_id = Some(table_id.to_owned());
        let mut total = lakesoul_datafusion::vector_gc::VectorGcPageReport {
            cursor: cursor.clone(),
            ..Default::default()
        };
        for _ in 0..usize::from(args.gc_pages) {
            let page = lakesoul_datafusion::vector_gc::sweep_vector_index_pages(
                Arc::clone(&client),
                &options,
                &mut cursor,
                1,
                usize::from(args.gc_page_shards),
                usize::from(args.gc_page_objects),
            )
            .await?;
            total.pages_scanned += page.pages_scanned;
            total.shards_scanned += page.shards_scanned;
            total.shards_deferred += page.shards_deferred;
            total.objects_scanned += page.objects_scanned;
            total.objects_deleted =
                total.objects_deleted.saturating_add(page.objects_deleted);
            total.bytes_deleted = total.bytes_deleted.saturating_add(page.bytes_deleted);
            total.effective_grace_seconds = total
                .effective_grace_seconds
                .max(page.effective_grace_seconds);
            total.complete = page.complete;
            cursor = page.cursor;
            // Write then rename: a crash cannot leave a truncated cursor which
            // could be mistaken for a completed physical sweep.
            let cursor_tmp = cursor_path
                .with_extension(format!("{}.tmp", uuid::Uuid::new_v4().simple()));
            tokio::fs::write(&cursor_tmp, serde_json::to_vec_pretty(&cursor)?).await?;
            tokio::fs::rename(&cursor_tmp, cursor_path).await?;
            if page.complete {
                break;
            }
        }
        total.cursor = cursor;
        println!("{}", serde_json::to_string_pretty(&total)?);
        return Ok(());
    }
    if args.trigger_consolidation {
        let table_id = args.table_id.as_deref().expect("clap requires --table-id");
        let info = client
            .get_table_info_by_table_id(table_id)
            .await?
            .ok_or_else(|| rootcause::report!("table '{table_id}' not found"))?;
        let properties: serde_json::Value = serde_json::from_str(&info.properties)?;
        if properties
            .get("vector_index_columns")
            .is_none_or(|value| value.is_null())
        {
            return Err(rootcause::report!("table '{table_id}' has no vector index"));
        }
        let epoch = match properties.get("vector_index_epoch") {
            None => 0i64,
            Some(serde_json::Value::String(value)) => value
                .parse()
                .map_err(|_| rootcause::report!("invalid vector_index_epoch"))?,
            Some(value) => value
                .as_i64()
                .ok_or_else(|| rootcause::report!("invalid vector_index_epoch"))?,
        };
        if epoch < 0 {
            return Err(rootcause::report!("negative vector_index_epoch"));
        }
        let partitions = client.get_all_partition_info(table_id).await?;
        let mut enqueued = 0usize;
        for partition in &partitions {
            client
                .enqueue_maintenance(&MaintenanceRequest::new(
                    table_id,
                    &partition.partition_desc,
                    partition.version,
                    epoch,
                    MaintenanceActions::CONSOLIDATE,
                    i32::MAX,
                )?)
                .await?;
            enqueued += 1;
        }
        println!("{}", serde_json::json!({ "enqueued": enqueued }));
        return Ok(());
    }
    if args.once {
        let report =
            run_vector_maintenance_once(client, &owner, options, &config).await?;
        println!("{report:?}");
    } else {
        let (stop, shutdown) = tokio::sync::watch::channel(false);
        let signal = tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = stop.send(true);
        });
        let result = run_vector_maintenance_worker(
            client,
            &owner,
            options,
            config,
            Some(shutdown),
        )
        .await;
        signal.abort();
        let _ = signal.await;
        println!("{:?}", result?);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vector_gc_is_explicit_bounded_and_requires_apply_and_cursor() {
        assert!(Args::try_parse_from(["worker", "--gc-vector-index-pages"]).is_err());
        assert!(
            Args::try_parse_from([
                "worker",
                "--gc-vector-index-pages",
                "--table-id",
                "table_a",
                "--gc-cursor-file",
                "/tmp/gc.json"
            ])
            .is_err(),
            "physical deletion requires a separate apply confirmation"
        );
        let parsed = Args::try_parse_from([
            "worker",
            "--gc-vector-index-pages",
            "--apply-vector-gc",
            "--table-id",
            "table_a",
            "--gc-cursor-file",
            "/tmp/gc.json",
            "--gc-page-objects",
            "128",
            "--gc-pages",
            "2",
        ])
        .unwrap();
        assert!(parsed.gc_vector_index_pages);
        assert!(parsed.apply_vector_gc);
        assert_eq!(parsed.gc_pages, 2);
        assert_eq!(parsed.gc_page_shards, 1);
        assert_eq!(parsed.gc_page_objects, 128);
        assert!(
            Args::try_parse_from([
                "worker",
                "--gc-vector-index-pages",
                "--apply-vector-gc",
                "--table-id",
                "table_a",
                "--gc-cursor-file",
                "/tmp/gc.json",
                "--gc-page-objects",
                "4097"
            ])
            .is_err()
        );
    }

    #[test]
    fn stats_and_trigger_consolidation_are_explicit_modes() {
        let default = Args::try_parse_from(["worker"]).unwrap();
        assert!(!default.stats);
        assert!(!default.trigger_consolidation);
        let stats = Args::try_parse_from(["worker", "--stats"]).unwrap();
        assert!(stats.stats);
        assert_eq!(stats.table_id, None);
        assert!(
            Args::try_parse_from([
                "worker",
                "--trigger-consolidation",
                "--table-id",
                "table_a",
            ])
            .unwrap()
            .trigger_consolidation
        );
        assert!(
            Args::try_parse_from(["worker", "--trigger-consolidation"]).is_err(),
            "manual consolidation trigger requires a table id"
        );
        assert_eq!(default.stats_shard_limit, 0);
        assert!(
            Args::try_parse_from(["worker", "--stats-shard-limit", "8"]).is_err(),
            "shard statistics require --stats"
        );
        assert_eq!(
            Args::try_parse_from([
                "worker",
                "--stats",
                "--table-id",
                "table_a",
                "--stats-shard-limit",
                "8",
            ])
            .unwrap()
            .stats_shard_limit,
            8
        );
        // The CLI clamps the requested shard limit to 4096 before querying.
    }

    #[test]
    fn bounded_suffix_requires_microbatch_opt_in() {
        let flag = "--microbatch-bounded-suffix";
        assert!(
            !Args::try_parse_from(["worker"])
                .unwrap()
                .microbatch_bounded_suffix
        );
        assert!(
            Args::try_parse_from(["worker", "--bounded-consolidation", flag]).is_err()
        );
        assert!(
            Args::try_parse_from([
                "worker",
                "--bounded-consolidation",
                "--microbatch",
                flag,
            ])
            .unwrap()
            .microbatch_bounded_suffix
        );
    }

    #[test]
    fn ready_consolidation_poll_is_scoped_to_the_daemon() {
        assert_eq!(
            Args::try_parse_from(["worker"])
                .unwrap()
                .ready_consolidation_poll_ms,
            None
        );
        assert!(
            Args::try_parse_from(["worker", "--ready-consolidation-poll-ms", "250"])
                .is_err()
        );
        let mut args = vec![
            "worker",
            "--bounded-consolidation",
            "--table-id",
            "table_a",
            "--ready-consolidation-poll-ms",
            "250",
        ];
        assert_eq!(
            Args::try_parse_from(args.clone())
                .unwrap()
                .ready_consolidation_poll_ms,
            Some(250)
        );
        args.push("--once");
        assert!(Args::try_parse_from(args).is_err());
    }

    #[test]
    fn microbatch_is_explicit_and_allows_time_only_or_threshold_policies() {
        let default = Args::try_parse_from(["worker"]).unwrap();
        assert!(default.microbatch_policy().is_none());
        assert!(!default.bounded_consolidation);
        let time_only =
            Args::try_parse_from(["worker", "--bounded-consolidation", "--microbatch"])
                .unwrap()
                .microbatch_policy()
                .unwrap();
        assert_eq!(time_only.min_rows, None);
        assert_eq!(time_only.min_bytes, None);
        assert_eq!(time_only.max_wait, Duration::from_millis(1000));
        let thresholds = Args::try_parse_from([
            "worker",
            "--bounded-consolidation",
            "--microbatch",
            "--microbatch-min-rows",
            "256",
            "--microbatch-min-bytes",
            "4096",
            "--microbatch-max-wait-ms",
            "60000",
        ])
        .unwrap()
        .microbatch_policy()
        .unwrap();
        assert_eq!(thresholds.min_rows, Some(256));
        assert_eq!(thresholds.min_bytes, Some(4096));
        assert_eq!(thresholds.max_wait, Duration::from_secs(60));
    }

    #[test]
    fn microbatch_rejects_unenabled_options_and_invalid_limits() {
        assert!(Args::try_parse_from(["worker", "--microbatch"]).is_err());
        for option in [
            "--microbatch-min-rows",
            "--microbatch-min-bytes",
            "--microbatch-max-wait-ms",
        ] {
            assert!(Args::try_parse_from(["worker", option, "1"]).is_err());
            assert!(
                Args::try_parse_from([
                    "worker",
                    "--bounded-consolidation",
                    "--microbatch",
                    option,
                    "0",
                ])
                .is_err()
            );
        }
        assert!(
            Args::try_parse_from([
                "worker",
                "--bounded-consolidation",
                "--microbatch",
                "--microbatch-max-wait-ms",
                "60001",
            ])
            .is_err()
        );
    }
}
