//! Origin-version, binding and recovery checks for ordinary Lance byte reads.

use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    memory::InMemory, path::Path,
};
use std::fmt;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tempfile::tempdir;
use walleye_cache::{LanceCachedObjectStore, LanceFoyerCacheBackend};

#[derive(Debug, Default)]
struct Origin {
    inner: InMemory,
    gets: AtomicUsize,
    heads: AtomicUsize,
    fail_get: AtomicBool,
    replace_on_get: AtomicBool,
}

impl fmt::Display for Origin {
    /// Identify the test origin without describing stored contents.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("test origin")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Origin {
    /// Preserve object-store mutation semantics for cache freshness checks.
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    /// Delegate multipart writes without involving the cache.
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    /// Distinguish metadata validation from data fills and simulate a write race.
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if options.head {
            self.heads.fetch_add(1, Ordering::SeqCst);
        } else {
            self.gets.fetch_add(1, Ordering::SeqCst);
            if self.fail_get.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "test",
                    source: "GET unavailable".into(),
                });
            }
            if self.replace_on_get.swap(false, Ordering::SeqCst) {
                self.inner
                    .put(path, Bytes::from(vec![9; 8192]).into())
                    .await?;
            }
        }
        self.inner.get_opts(path, options).await
    }

    /// Keep deletion authoritative in the origin.
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    /// Lists always describe current origin objects.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    /// Delegate directory-style listing.
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    /// Delegate conditional copies to the origin.
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn a_query_pins_one_object_version_but_a_new_query_revalidates_it() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    origin
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let query = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store")
        .for_query_snapshot();
    assert_eq!(
        query.get_range(&path, 0..100).await.expect("first"),
        Bytes::from(vec![1; 100])
    );
    assert_eq!(
        query.get_range(&path, 200..300).await.expect("same object"),
        Bytes::from(vec![1; 100])
    );
    assert_eq!(
        origin.heads.load(Ordering::SeqCst),
        1,
        "range reads in one query share the version check"
    );
    origin
        .put(&path, Bytes::from(vec![2; 8192]).into())
        .await
        .expect("overwrite");
    assert!(
        query.get_range(&path, 4096..4200).await.is_err(),
        "a miss cannot mix a newer object into the pinned version"
    );
    let next = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("next query")
        .for_query_snapshot();
    assert_eq!(
        next.get_range(&path, 0..100).await.expect("new version"),
        Bytes::from(vec![2; 100])
    );
    backend.close().await.expect("close");
}

#[tokio::test]
async fn ordinary_ranges_share_blocks_and_recover_without_data_gets() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    let expected = Bytes::from((0..8192).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    origin
        .put(&path, expected.clone().into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store");
    assert_eq!(
        store.get_range(&path, 100..5000).await.expect("cold range"),
        expected.slice(100..5000)
    );
    let cold_gets = origin.gets.load(Ordering::SeqCst);
    assert_eq!(
        store.get_range(&path, 200..4500).await.expect("overlap"),
        expected.slice(200..4500)
    );
    assert_eq!(
        origin.gets.load(Ordering::SeqCst),
        cold_gets,
        "overlapping ranges reuse physical blocks"
    );
    backend.flush().await;
    backend.close().await.expect("close");
    drop(store);
    drop(backend);
    let reopened = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("reopen"),
    );
    origin.fail_get.store(true, Ordering::SeqCst);
    let store = LanceCachedObjectStore::new(origin.clone(), reopened.clone(), "binding-a", 4096)
        .expect("store");
    assert_eq!(
        store.get_range(&path, 100..5000).await.expect("disk range"),
        expected.slice(100..5000)
    );
    assert_eq!(origin.gets.load(Ordering::SeqCst), cold_gets);
    reopened.close().await.expect("close");
}

#[tokio::test]
async fn changed_or_deleted_origins_cannot_reuse_stale_bytes() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    origin
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store");
    assert_eq!(
        store.get_range(&path, 0..100).await.expect("read"),
        Bytes::from(vec![1; 100])
    );
    origin
        .put(&path, Bytes::from(vec![2; 8192]).into())
        .await
        .expect("external overwrite");
    assert_eq!(
        store.get_range(&path, 0..100).await.expect("fresh read"),
        Bytes::from(vec![2; 100])
    );
    origin.delete(&path).await.expect("external delete");
    assert!(store.get_range(&path, 0..100).await.is_err());
    backend.close().await.expect("close");
}

#[tokio::test]
async fn an_origin_change_between_head_and_fill_is_rejected() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    origin
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store");
    origin.replace_on_get.store(true, Ordering::SeqCst);
    assert!(
        store.get_range(&path, 0..100).await.is_err(),
        "the fill must use a version precondition"
    );
    assert_eq!(
        store.get_range(&path, 0..100).await.expect("new version"),
        Bytes::from(vec![9; 100])
    );
    backend.close().await.expect("close");
}

#[tokio::test]
async fn binding_and_geometry_are_part_of_every_persistent_key() {
    let directory = tempdir().expect("directory");
    let first = Arc::new(Origin::default());
    let second = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    first
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("first");
    second
        .put(&path, Bytes::from(vec![2; 8192]).into())
        .await
        .expect("second");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let a = LanceCachedObjectStore::new(first.clone(), backend.clone(), "account-a/bucket", 4096)
        .expect("first store");
    let b = LanceCachedObjectStore::new(second.clone(), backend.clone(), "account-b/bucket", 4096)
        .expect("second store");
    assert_eq!(
        a.get_range(&path, 0..100).await.expect("first read"),
        Bytes::from(vec![1; 100])
    );
    assert_eq!(
        b.get_range(&path, 0..100).await.expect("second read"),
        Bytes::from(vec![2; 100])
    );
    let larger = LanceCachedObjectStore::new(first, backend.clone(), "account-a/bucket", 8192)
        .expect("geometry");
    assert_eq!(
        larger
            .get_range(&path, 4000..8000)
            .await
            .expect("other geometry"),
        Bytes::from(vec![1; 4000])
    );
    backend.close().await.expect("close");
}

#[tokio::test]
async fn immutable_lance_headers_survive_restart_but_mutable_objects_revalidate() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("table/data/550e8400-e29b-41d4-a716-446655440000.lance");
    let mutable = Path::from("table/_latest.manifest");
    origin
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("put");
    origin
        .put(&mutable, Bytes::from(vec![2; 8192]).into())
        .await
        .expect("put");
    for iteration in 0..2 {
        let backend = Arc::new(
            LanceFoyerCacheBackend::new(&directory, 128 * 1024, 8 * 1024 * 1024, "immutable")
                .await
                .expect("backend"),
        );
        let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding", 4096)
            .expect("store")
            .with_immutable_lance_files();
        assert_eq!(
            store.get_range(&path, 0..100).await.expect("read"),
            Bytes::from(vec![1; 100])
        );
        assert_eq!(
            origin.heads.load(Ordering::SeqCst),
            1 + iteration * 2,
            "immutable header is shared across cache restart"
        );
        store.get_range(&mutable, 0..100).await.expect("mutable");
        origin
            .put(&mutable, Bytes::from(vec![3; 8192]).into())
            .await
            .expect("update");
        assert_eq!(
            store.get_range(&mutable, 0..100).await.expect("fresh"),
            Bytes::from(vec![3; 100])
        );
        backend.flush().await;
        backend.close().await.expect("close");
    }
}

/// Capture the data-file path Lance actually emits at write time.
/// `Dataset::write` places one data file under `DATA_DIR = "data"` and names it
/// with `generate_random_filename()` (24 binary chars + 26 hex chars, plus the
/// `.lance` suffix). This is the production path shape `immutable_lance_path`
/// must classify as immutable; hand-built fixtures cannot prove that.
async fn lance_emitted_data_file_name() -> String {
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::Dataset;
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))])
        .expect("batch");
    let uri = format!("memory://lakeday-cache-repro-{}", std::process::id());
    let dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        None,
    )
    .await
    .expect("dataset");
    let fragment = &dataset.fragments()[0];
    assert_eq!(
        fragment.files.len(),
        1,
        "single-row write produces one data file"
    );
    fragment.files[0].path.clone()
}

#[tokio::test]
async fn production_lance_data_path_is_immutable_across_cache_restart() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let filename = lance_emitted_data_file_name().await;
    let path = Path::from(format!("table/data/{filename}"));
    origin
        .put(&path, Bytes::from(vec![1; 8192]).into())
        .await
        .expect("put");
    for iteration in 0..2 {
        let backend = Arc::new(
            LanceFoyerCacheBackend::new(&directory, 128 * 1024, 8 * 1024 * 1024, "immutable")
                .await
                .expect("backend"),
        );
        let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding", 4096)
            .expect("store")
            .with_immutable_lance_files();
        assert_eq!(
            store.get_range(&path, 0..100).await.expect("read"),
            Bytes::from(vec![1; 100])
        );
        assert_eq!(
            origin.heads.load(Ordering::SeqCst),
            1,
            "real Lance data-file headers persist across cache restart (no re-HEAD); iteration {iteration}"
        );
        backend.flush().await;
        backend.close().await.expect("close");
    }
}

#[tokio::test]
async fn a_cold_scan_fills_its_missing_blocks_with_one_request_per_span() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    let expected = Bytes::from((0..64 * 4096).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    origin
        .put(&path, expected.clone().into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 4 * 1024 * 1024, 16 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store");
    // Warm two scattered blocks; the scan below must reuse them, not refetch.
    store.get_range(&path, 8192..8200).await.expect("warm");
    store.get_range(&path, 40000..40010).await.expect("warm");
    let warm = origin.gets.load(Ordering::SeqCst);
    assert_eq!(warm, 2, "a lone miss is one block request");
    assert_eq!(
        store
            .get(&path)
            .await
            .expect("scan")
            .bytes()
            .await
            .expect("body"),
        expected
    );
    assert_eq!(
        origin.gets.load(Ordering::SeqCst) - warm,
        1,
        "64 blocks of 4 KiB fit one 8 MiB span, so the misses share one GET"
    );
    let filled = origin.gets.load(Ordering::SeqCst);
    assert_eq!(
        store.get_range(&path, 100..200_000).await.expect("hot"),
        expected.slice(100..200_000)
    );
    assert_eq!(
        origin.gets.load(Ordering::SeqCst),
        filled,
        "every block of the span was cached"
    );
    backend.close().await.expect("close");
}

#[tokio::test]
async fn wal_entries_bypass_the_cache_with_one_plain_read() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("t/_mem_wal/0b6c3f6e-1111-2222-3333-444455556666/wal/0101.arrow");
    let expected = Bytes::from(vec![7u8; 3 * 4096 + 5]);
    origin
        .put(&path, expected.clone().into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 64 * 1024, 8 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store")
        .with_immutable_lance_files();
    for _ in 0..2 {
        assert_eq!(
            store
                .get(&path)
                .await
                .expect("read")
                .bytes()
                .await
                .expect("body"),
            expected
        );
    }
    assert_eq!(origin.heads.load(Ordering::SeqCst), 0, "no validation HEAD");
    assert_eq!(
        origin.gets.load(Ordering::SeqCst),
        2,
        "one GET per read, never cached"
    );
    backend.close().await.expect("close");
}

#[tokio::test]
async fn a_reader_without_fill_uses_cached_blocks_and_stores_none() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let path = Path::from("data/file.lance");
    let expected = Bytes::from((0..16 * 4096).map(|i| (i % 241) as u8).collect::<Vec<_>>());
    origin
        .put(&path, expected.clone().into())
        .await
        .expect("put");
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 4 * 1024 * 1024, 16 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let filling = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store");
    let passing = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store")
        .without_fill();
    // One block warmed by an ordinary reader.
    filling.get_range(&path, 0..10).await.expect("warm");
    let warm = origin.gets.load(Ordering::SeqCst);

    // A lone cached block is served without the origin.
    assert_eq!(
        passing.get_range(&path, 0..10).await.expect("hit"),
        expected.slice(0..10)
    );
    assert_eq!(origin.gets.load(Ordering::SeqCst), warm, "a hit is served");

    // Misses, lone or in a run, come from the origin and are not kept.
    for _ in 0..2 {
        assert_eq!(
            passing
                .get_range(&path, 5000..5010)
                .await
                .expect("lone miss"),
            expected.slice(5000..5010)
        );
        assert_eq!(
            passing.get_range(&path, 100..60_000).await.expect("run"),
            expected.slice(100..60_000)
        );
    }
    let passed = origin.gets.load(Ordering::SeqCst);
    assert!(passed > warm, "misses went to the origin");
    assert_eq!(
        filling
            .get_range(&path, 5000..5010)
            .await
            .expect("still cold"),
        expected.slice(5000..5010)
    );
    assert_eq!(
        origin.gets.load(Ordering::SeqCst),
        passed + 1,
        "nothing the reader without fill fetched was stored"
    );
    backend.close().await.expect("close");
}

/// A generation's key index and blooms, and its data files, are written once,
/// so what a flush or merge writes is read back from the cache: one HEAD for
/// the file's size and no GET, whatever the part sizes were.
#[tokio::test]
async fn written_generation_files_are_read_from_the_cache() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 8 * 1024 * 1024, 16 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store")
        .with_immutable_lance_files();
    let generation = "t/_mem_wal/0b6c3f6e-1111-2222-3333-444455556666/0a1b2c3d_gen_7";
    let content = |seed: usize, length: usize| {
        Bytes::from(
            (0..length)
                .map(|i| ((i * 7 + seed) % 253) as u8)
                .collect::<Vec<_>>(),
        )
    };

    // One PUT, ending in a short block.
    let bloom = Path::from(format!("{generation}/pk_bloom.bin"));
    let small = content(1, 3 * 4096 + 17);
    store.put(&bloom, small.clone().into()).await.expect("put");

    // A multipart upload whose parts are not whole blocks and arrive as
    // several chunks, so blocks straddle parts.
    let index = Path::from(format!("{generation}/_pk_index/page_data.lance"));
    let large = content(2, 10 * 4096 + 1234);
    let mut upload = store.put_multipart(&index).await.expect("upload");
    let cuts = [0, 5000, 5001, 17_000, 30_000, large.len()];
    for window in cuts.windows(2) {
        let part = large.slice(window[0]..window[1]);
        let payload =
            PutPayload::from_iter([part.slice(..part.len() / 2), part.slice(part.len() / 2..)]);
        upload.put_part(payload).await.expect("part");
    }
    upload.complete().await.expect("complete");

    // The overlap verifier's records and filters are written once too.
    let record = Path::from(format!("{generation}/pk_overlap.bin"));
    let tiny = content(3, 33);
    store.put(&record, tiny.clone().into()).await.expect("put");

    for (path, expected) in [(&bloom, &small), (&index, &large), (&record, &tiny)] {
        assert_eq!(
            &store
                .get(path)
                .await
                .expect("read")
                .bytes()
                .await
                .expect("body"),
            expected
        );
        let range = 4000.min(expected.len() / 2)..9000.min(expected.len());
        assert_eq!(
            &store
                .get_range(path, range.start as u64..range.end as u64)
                .await
                .expect("range"),
            &expected.slice(range)
        );
    }
    assert_eq!(origin.gets.load(Ordering::SeqCst), 0, "no data GET");
    assert_eq!(origin.heads.load(Ordering::SeqCst), 3, "one HEAD per file");

    // A file that may be rewritten is not stored on write.
    let manifest = Path::from(format!("{generation}/_versions/1.manifest"));
    store
        .put(&manifest, small.clone().into())
        .await
        .expect("put");
    assert_eq!(
        store
            .get(&manifest)
            .await
            .expect("read")
            .bytes()
            .await
            .expect("body"),
        small
    );
    assert_eq!(
        origin.gets.load(Ordering::SeqCst),
        1,
        "read from the origin"
    );
    backend.close().await.expect("close");
}

/// A key index or bloom outside a generation directory is not trusted.
#[tokio::test]
async fn only_generation_directories_hold_write_once_files() {
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 8 * 1024 * 1024, 16 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin.clone(), backend.clone(), "binding-a", 4096)
        .expect("store")
        .with_immutable_lance_files();
    let shard = "t/_mem_wal/0b6c3f6e-1111-2222-3333-444455556666";
    for path in [
        format!("{shard}/gen_7/pk_bloom.bin"),
        format!("{shard}/0a1b2c3x_gen_7/pk_bloom.bin"),
        format!("{shard}/0a1b2c3d_gen_/pk_bloom.bin"),
        format!("{shard}/0a1b2c3d_gen_7/other.bin"),
        format!("{shard}/0a1b2c3d_gen_7/_pk_index/sub/page_data.lance"),
        "t/pk_bloom.bin".to_string(),
    ] {
        let path = Path::from(path);
        let before = origin.gets.load(Ordering::SeqCst);
        store
            .put(&path, Bytes::from_static(b"bytes").into())
            .await
            .expect("put");
        store
            .get(&path)
            .await
            .expect("read")
            .bytes()
            .await
            .expect("body");
        assert_eq!(
            origin.gets.load(Ordering::SeqCst),
            before + 1,
            "{path} read from origin"
        );
    }
    backend.close().await.expect("close");
}

#[tokio::test]
async fn a_missing_generation_file_reads_as_not_found() {
    // Generations written before key indexes existed have no `_pk_index`.
    // Readers rebuild the index when it reads as not found, so the cache must
    // not turn that into a generic error.
    let directory = tempdir().expect("directory");
    let origin = Arc::new(Origin::default());
    let backend = Arc::new(
        LanceFoyerCacheBackend::new(&directory, 8 * 1024 * 1024, 16 * 1024 * 1024, "cache")
            .await
            .expect("backend"),
    );
    let store = LanceCachedObjectStore::new(origin, backend, "binding-a", 4096)
        .expect("store")
        .with_immutable_lance_files();
    let path = Path::from(
        "t/_mem_wal/0b6c3f6e-1111-2222-3333-444455556666/0a1b2c3d_gen_7/_pk_index/page_lookup.lance",
    );
    for _ in 0..2 {
        let error = store.head(&path).await.expect_err("missing");
        assert!(
            matches!(error, object_store::Error::NotFound { .. }),
            "{error:?}"
        );
        let error = store.get(&path).await.expect_err("missing");
        assert!(
            matches!(error, object_store::Error::NotFound { .. }),
            "{error:?}"
        );
    }
}
