//! Single-node durability and unified hot/flushed reads use the same table implementation.
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use std::{path::Path, sync::Arc};
use walleye_lance::{LanceDurability, LanceStorageOptions, Table, TableConfig};

fn contains_filename(root: &Path, wanted: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(root) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        path.file_name().and_then(|name| name.to_str()) == Some(wanted)
            || (path.is_dir() && contains_filename(&path, wanted))
    })
}
#[tokio::test]
async fn object_store_wal_survives_checkpoint_and_reopen_without_duplicate_rows() {
    let d = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let config = TableConfig::new(
        "table",
        format!("file://{}/table", d.path().display()),
        schema.clone(),
        vec!["id".into()],
    )
    .unwrap();
    let mut table = Table::open(
        config.clone(),
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    table
        .append(vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
            )
            .unwrap(),
        ])
        .await
        .unwrap();
    assert_eq!(
        table
            .scan(None, 100)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        3
    );
    table.checkpoint().await.unwrap();
    assert_eq!(
        table
            .scan(None, 100)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        3
    );
    table.close().await.unwrap();
    let mut reopened = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        Table::open(
            config,
            LanceStorageOptions::default(),
            LanceDurability::ObjectStore,
        ),
    )
    .await
    .expect("MemWAL reopen must complete within the bounded test deadline")
    .unwrap();
    assert_eq!(
        reopened
            .scan(Some("id > 1"), 100)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>(),
        2
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn composite_checkpoint_flush_supports_multi_key_query_without_duplicates() {
    let d = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("scope", DataType::Utf8, false),
        Field::new("entry", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let config = TableConfig::new(
        "table",
        format!("file://{}/table", d.path().display()),
        schema.clone(),
        vec!["scope".into(), "entry".into()],
    )
    .unwrap();
    let mut table = Table::open(
        config,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();

    table
        .append(vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["scan", "scan", "other"])),
                    Arc::new(StringArray::from(vec!["one", "two", "one"])),
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                ],
            )
            .unwrap(),
        ])
        .await
        .unwrap();
    // This is the production MemTableFlusher path: the persisted generation
    // and its PK sidecar are created before the multi-key read below.
    table.checkpoint().await.unwrap();
    assert!(
        contains_filename(&d.path().join("table"), "page_lookup.lance"),
        "checkpoint must persist the composite PK sidecar before it is queried"
    );

    let result = table
        .scan(Some("scope IN ('scan') AND entry IN ('one', 'two')"), 100)
        .await
        .unwrap();
    let rows: usize = result.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 2, "each composite key should be returned once");

    // Rewrite one key in a fresh generation and ensure the same multi-key
    // query returns the newest row while retaining the untouched key.
    table
        .append(vec![
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["scan"])),
                    Arc::new(StringArray::from(vec!["one"])),
                    Arc::new(Int64Array::from(vec![11])),
                ],
            )
            .unwrap(),
        ])
        .await
        .unwrap();
    let result = table
        .scan(Some("scope IN ('scan') AND entry IN ('one', 'two')"), 100)
        .await
        .unwrap();
    let mut values = result
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect::<Vec<_>>();
    values.sort_unstable();
    assert_eq!(values, vec![2, 11]);
    table.close().await.unwrap();
}

#[tokio::test]
async fn append_rejects_relabelled_columns_and_foreign_owner_metadata() {
    let d = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let config = TableConfig::new(
        "table",
        format!("file://{}/table", d.path().display()),
        schema.clone(),
        vec!["id".into()],
    )
    .unwrap();
    let mut table = Table::open(
        config,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    let other = Arc::new(Schema::new(vec![Field::new(
        "different",
        DataType::Int64,
        false,
    )]));
    let wrong = RecordBatch::try_new(other, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    assert!(
        table.append(vec![wrong]).await.is_err(),
        "columns must not be silently relabelled"
    );
    let foreign = walleye_lance::with_owner(
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![2]))]).unwrap(),
        "other/table",
    )
    .unwrap();
    assert!(
        table.append(vec![foreign]).await.is_err(),
        "owner metadata must survive validation"
    );
    assert!(
        table
            .scan(None, 100)
            .await
            .unwrap()
            .iter()
            .all(|b| b.num_rows() == 0)
    );
    table.close().await.unwrap();
}

#[tokio::test]
async fn opening_a_different_stream_on_an_existing_dataset_fails_closed() {
    let d = tempfile::tempdir().unwrap();
    let uri = format!("file://{}/table", d.path().display());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let first = TableConfig::new("a", &uri, schema.clone(), vec!["id".into()]).unwrap();
    Table::open(
        first,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap()
    .close()
    .await
    .unwrap();
    let other = TableConfig::new("b", &uri, schema, vec!["id".into()]).unwrap();
    assert!(
        Table::open(
            other,
            LanceStorageOptions::default(),
            LanceDurability::ObjectStore
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn returned_query_batches_keep_their_memory_reservation_until_dropped() {
    use datafusion_execution::memory_pool::MemoryPool;
    let d = tempfile::tempdir().unwrap();
    let cache = walleye_lance::CachedStorage::open(
        d.path().join("cache"),
        "tenant",
        8 * 1024 * 1024,
        16 * 1024 * 1024,
        lance_io::object_store::ObjectStoreParams::default(),
        None,
    )
    .await
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let config = TableConfig::new(
        "table",
        format!("file://{}/table", d.path().display()),
        schema.clone(),
        vec!["id".into()],
    )
    .unwrap();
    let mut table = Table::open(config, cache.storage.clone(), LanceDurability::ObjectStore)
        .await
        .unwrap();
    table
        .append(vec![
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap(),
        ])
        .await
        .unwrap();
    let rows = table.scan(None, 100).await.unwrap();
    assert!(
        cache.resources.reserved() > 0,
        "caller-held query results remain accounted"
    );
    drop(rows);
    assert_eq!(cache.resources.reserved(), 0);
    table.close().await.unwrap();
    cache.backend.close().await.unwrap();
}

async fn keyed_table(dir: &Path) -> (Table, Arc<Schema>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]));
    let config = TableConfig::new(
        "tiers",
        format!("file://{}/tiers", dir.display()),
        schema.clone(),
        vec!["id".into()],
    )
    .unwrap();
    let table = Table::open(
        config,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    (table, schema)
}

async fn flush_rows(table: &mut Table, schema: &Arc<Schema>, ids: std::ops::Range<i64>, v: &str) {
    let values: Vec<String> = ids.clone().map(|_| v.to_string()).collect();
    table
        .append(vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids.collect::<Vec<_>>())),
                    Arc::new(StringArray::from(values)),
                ],
            )
            .unwrap(),
        ])
        .await
        .unwrap();
    table.checkpoint().await.unwrap();
}

#[tokio::test]
async fn tiered_compaction_merges_small_generations_and_leaves_a_large_one() {
    let d = tempfile::tempdir().unwrap();
    let (mut table, schema) = keyed_table(d.path()).await;
    // One large generation, then two small ones; the second small one
    // rewrites a key the large one holds.
    flush_rows(&mut table, &schema, 0..64, "old").await;
    flush_rows(&mut table, &schema, 64..68, "new").await;
    flush_rows(&mut table, &schema, 0..4, "new").await;
    let before = table.lsm_stats().await.unwrap().sstables;
    assert_eq!(before.len(), 3);
    let large = before.iter().find(|s| s.rows == 64).unwrap().path.clone();

    let compactor = table.compactor().unwrap();
    let result = compactor
        .compact_tier(2)
        .await
        .unwrap()
        .expect("two small generations form a tier");
    assert_eq!(result.merged.len(), 2, "only the small generations merge");
    assert_eq!(result.rows, 8);
    assert!(result.merged.iter().all(|s| s.path != large));

    let after = table.lsm_stats().await.unwrap().sstables;
    assert_eq!(after.len(), 2);
    assert!(
        after.iter().any(|s| s.path == large),
        "the large generation is not rewritten"
    );
    // A lone pair of unequal tiers is not a tier: nothing more to do.
    assert!(compactor.compact_tier(2).await.unwrap().is_none());

    let batches = table.scan(None, 1000).await.unwrap();
    let mut rows: Vec<(i64, String)> = Vec::new();
    for b in batches.iter() {
        let ids = b
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let vs = b
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..b.num_rows() {
            rows.push((ids.value(i), vs.value(i).to_string()));
        }
    }
    rows.sort();
    assert_eq!(rows.len(), 68, "every key once");
    for (id, v) in &rows {
        let expected = if *id < 4 || *id >= 64 { "new" } else { "old" };
        assert_eq!(v, expected, "id {id} reads its newest version");
    }

    // Merging everything still folds the rest into one generation.
    let all = compactor
        .compact(2)
        .await
        .unwrap()
        .expect("two generations merge");
    assert_eq!(all.rows, 68);
    assert_eq!(table.lsm_stats().await.unwrap().sstables.len(), 1);
}

#[test]
fn a_primary_key_lance_cannot_hash_is_refused_at_create() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "at",
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
        false,
    )]));
    let Err(error) = TableConfig::new("t", "file:///tmp/never", schema, vec!["at".into()]) else {
        panic!("a timestamp key is refused");
    };
    assert!(
        error
            .to_string()
            .contains("must be an integer, boolean, string or binary"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_share_the_writer_and_every_row_lands_once() {
    let d = tempfile::tempdir().unwrap();
    let (table, schema) = keyed_table(d.path()).await;
    let appends = (0..16i64).map(|n| {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    (n * 100..n * 100 + 100).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(vec!["x"; 100])),
            ],
        )
        .unwrap();
        table.append(vec![batch])
    });
    for outcome in futures::future::join_all(appends).await {
        outcome.unwrap();
    }
    let mut table = table;
    table.checkpoint().await.unwrap();
    let rows: usize = table
        .scan(None, 10_000)
        .await
        .unwrap()
        .iter()
        .map(|b| b.num_rows())
        .sum();
    assert_eq!(rows, 1600);
}

/// Trades-like rows: repetitive symbols and chain ids, as a tape is.
fn trade_rows(schema: &Arc<Schema>, n: i64) -> RecordBatch {
    let ids: Vec<i64> = (0..n).collect();
    let chains: Vec<String> = (0..n)
        .map(|i| format!("SPY240119C00{:03}000", 400 + i % 60))
        .collect();
    RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(chains)),
        ],
    )
    .unwrap()
}

async fn flushed_size(dir: &Path, schema: Arc<Schema>) -> u64 {
    let config = TableConfig::new(
        "sized",
        format!("file://{}/sized", dir.display()),
        schema.clone(),
        vec!["id".into()],
    )
    .unwrap();
    let mut table = Table::open(
        config,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    table
        .append(vec![trade_rows(&schema, 200_000)])
        .await
        .unwrap();
    table.checkpoint().await.unwrap();
    let generation = table.lsm_stats().await.unwrap().sstables[0].path.clone();
    table.close().await.unwrap();
    let mut found = 0;
    for entry in walk(&dir.join("sized")) {
        if entry.to_string_lossy().contains(&generation)
            && entry.extension().is_some_and(|e| e == "lance")
            && entry.to_string_lossy().contains("/data/")
        {
            found += std::fs::metadata(&entry).unwrap().len();
        }
    }
    assert!(found > 0, "generation data files exist");
    found
}

fn walk(root: &Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(root) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                out.extend(walk(&p));
            } else {
                out.push(p);
            }
        }
    }
    out
}

#[tokio::test]
async fn generations_are_compressed_unless_a_column_says_otherwise() {
    let chain = |compression: Option<&str>| {
        let field = Field::new("chain", DataType::Utf8, true);
        match compression {
            Some(c) => field
                .with_metadata([("lance-encoding:compression".to_string(), c.to_string())].into()),
            None => field,
        }
    };
    let id = Field::new("id", DataType::Int64, false);
    let plain = tempfile::tempdir().unwrap();
    let packed = tempfile::tempdir().unwrap();
    let uncompressed = flushed_size(
        plain.path(),
        Arc::new(Schema::new(vec![
            id.clone().with_metadata(
                [("lance-encoding:compression".to_string(), "none".to_string())].into(),
            ),
            chain(Some("none")),
        ])),
    )
    .await;
    let compressed =
        flushed_size(packed.path(), Arc::new(Schema::new(vec![id, chain(None)]))).await;
    assert!(
        compressed * 2 < uncompressed,
        "compressed {compressed} bytes vs uncompressed {uncompressed}"
    );
}

/// A table written before columns were compressed by default reopens under
/// the new default, takes new rows, merges old and new generations, and reads
/// every row back.
#[tokio::test]
async fn a_table_from_before_compression_reads_and_merges_under_it() {
    let d = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("chain", DataType::Utf8, true),
    ]));
    let uri = format!("file://{}/legacy", d.path().display());
    let current =
        TableConfig::new("legacy", uri.clone(), schema.clone(), vec!["id".into()]).unwrap();
    // The same configuration as an older node built it: no compression key.
    let mut legacy = current.clone();
    legacy.schema = Arc::new(Schema::new_with_metadata(
        current
            .schema
            .fields()
            .iter()
            .map(|f| {
                let mut m = f.metadata().clone();
                m.remove("lance-encoding:compression");
                f.as_ref().clone().with_metadata(m)
            })
            .collect::<Vec<_>>(),
        current.schema.metadata().clone(),
    ));
    let mut old = Table::open(
        legacy,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    old.append(vec![trade_rows(&schema, 1000)]).await.unwrap();
    old.checkpoint().await.unwrap();
    old.close().await.unwrap();

    let mut table = Table::open(
        current,
        LanceStorageOptions::default(),
        LanceDurability::ObjectStore,
    )
    .await
    .unwrap();
    let newer = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from((500..1500).collect::<Vec<i64>>())),
            Arc::new(StringArray::from(vec!["new"; 1000])),
        ],
    )
    .unwrap();
    table.append(vec![newer]).await.unwrap();
    table.checkpoint().await.unwrap();
    let count =
        |batches: &walleye_lance::ScanResult| batches.iter().map(|b| b.num_rows()).sum::<usize>();
    assert_eq!(count(&table.scan(None, 10_000).await.unwrap()), 1500);
    let merged = table
        .compactor()
        .unwrap()
        .compact(2)
        .await
        .unwrap()
        .expect("two generations");
    assert_eq!(merged.rows, 1500);
    assert_eq!(
        count(&table.scan(Some("chain = 'new'"), 10_000).await.unwrap()),
        1000
    );
    assert_eq!(count(&table.scan(None, 10_000).await.unwrap()), 1500);
}
