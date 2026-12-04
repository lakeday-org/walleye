// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! MemTable flush to persistent storage.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::Bytes;
use lance_core::cache::LanceCache;
use lance_core::utils::bloomfilter::sbbf::Sbbf;
use lance_core::utils::deletion::DeletionVector;
use lance_core::{Error, Result};
use lance_index::IndexType;
use lance_index::mem_wal::{ShardManifest, SsTable};
use lance_index::scalar::{IndexStore, ScalarIndexParams};
use lance_io::object_store::{ObjectStore, ObjectStoreParams};
use lance_table::format::IndexMetadata;
use lance_table::io::commit::write_manifest_file_to_path;
use lance_table::io::deletion::write_deletion_file;
use log::{info, warn};
use object_store::ObjectStoreExt;
use object_store::path::Path;
use roaring::RoaringBitmap;
use tracing::instrument;
use uuid::Uuid;

use super::super::index::MemIndexConfig;
use super::super::memtable::MemTable;
use crate::Dataset;
use crate::dataset::builder::DatasetBuilder;
use crate::dataset::mem_wal::manifest::ShardManifestStore;
use crate::dataset::mem_wal::scanner::SsTableWarmer;
use crate::dataset::mem_wal::scanner::exec::{compute_pk_hash, validate_pk_types};
use crate::dataset::mem_wal::util::{derived_store_params, generate_random_hash, sstable_path};
use crate::index::vector::details::vector_index_details_default;
use crate::session::Session;

#[derive(Debug, Clone)]
pub struct FlushResult {
    pub sstable: SsTable,
    pub rows_flushed: usize,
    pub covered_wal_entry_position: u64,
}

/// Build the within-generation deletion vector for forward-written flush data.
///
/// `batches` are in on-disk (insert) order, so the newest version of each
/// primary key is at the largest offset: the last occurrence of a PK hash is
/// kept and every earlier occurrence is marked deleted. Keys are hashed
/// (collisions accepted, consistent with the read path).
fn compute_dedup_deletions(batches: &[RecordBatch], pk_indices: &[usize]) -> RoaringBitmap {
    let mut deleted = RoaringBitmap::new();
    let mut latest: HashMap<u64, u32> = HashMap::new();
    let mut offset: u32 = 0;
    for batch in batches {
        for row in 0..batch.num_rows() {
            let pk_hash = compute_pk_hash(batch, pk_indices, row);
            if let Some(previous) = latest.insert(pk_hash, offset) {
                // An earlier (older) occurrence of this PK is now superseded.
                deleted.insert(previous);
            }
            offset += 1;
        }
    }
    deleted
}

/// Result of merging a shard's flushed generations into one.
#[derive(Debug, Clone)]
pub struct CompactionResult {
    /// Generations that were merged and removed from the manifest. Their
    /// directories still exist until [`Compactor::delete_generations`] runs,
    /// so in-flight snapshots that reference them keep working.
    pub merged: Vec<SsTable>,
    pub output: SsTable,
    pub rows: usize,
    /// How long each stage of the merge took, in the order they ran.
    pub stages: Vec<(&'static str, std::time::Duration)>,
}

mod overlap;
pub use overlap::{
    OverlapVerification, PK_FILTER_FILE, PK_OVERLAP_FILE, PROBE_CHECK_BUDGET, PkOverlap,
};
pub(crate) use overlap::{generation_key, load_pk_overlap};

/// A generation's exact key bloom: built from the rows it holds, sized to
/// them, and hashed with [`compute_pk_hash`], as the scanner hashes the keys
/// it checks. Only a bloom written under this name is trusted to say a key is
/// absent; the memtable's running bloom is sized for a few thousand keys and
/// hashes only some key types, so it cannot be.
pub const PK_BLOOM_FILE: &str = "pk_bloom.bin";

/// False-positive rate of [`PK_BLOOM_FILE`]: about thirty bits a key.
///
/// A key the bloom admits is looked up in the generation's key index, which
/// reads and decodes a whole index page. Deciding whether a new generation
/// shares any key with the older ones probes every key against every older
/// bloom, so at one in a hundred a flush would read most of every older
/// index; at one in a hundred thousand it reads a few pages of each.
const PK_BLOOM_FPP: f64 = 1e-5;

/// Bits a key a bloom needs for [`PK_BLOOM_FPP`]. A split-block bloom sets
/// eight bits in one 256-bit block per key, so its false-positive rate at
/// `b` bits a key is about `(1 - e^(-8/b))^8`.
fn pk_bloom_bits_per_key() -> f64 {
    -8.0 / (1.0 - PK_BLOOM_FPP.powf(1.0 / 8.0)).ln()
}

/// Bits a key below which a generation's bloom is too weak to decide cheaply
/// whether it shares keys with another: blooms written before
/// [`PK_BLOOM_FPP`] was lowered have at most twenty.
pub(crate) const PK_BLOOM_STRONG_BITS: f64 = 24.0;

/// Whether `bloom`, holding `rows` keys, meets [`PK_BLOOM_STRONG_BITS`].
pub(crate) fn pk_bloom_is_strong(bloom: &Sbbf, rows: u64) -> bool {
    bloom.size_bytes() as f64 * 8.0 >= PK_BLOOM_STRONG_BITS * rows.max(1) as f64
}

/// An empty exact bloom for `rows` keys, sized to [`PK_BLOOM_FPP`] exactly
/// rather than rounded up to a power of two, which would cost up to twice
/// the memory for nothing a caller needs.
pub(crate) fn empty_pk_bloom(rows: usize) -> Result<Sbbf> {
    let bits = rows.max(1024) as f64 * pk_bloom_bits_per_key();
    let blocks = (bits / 256.0).ceil() as usize;
    Sbbf::new(&vec![0u8; blocks * 32]).map_err(|e| Error::io(format!("bloom filter: {e:?}")))
}

fn pk_bloom(batches: &[RecordBatch], pk_indices: &[usize], rows: usize) -> Result<Sbbf> {
    let mut bloom = empty_pk_bloom(rows)?;
    for batch in batches {
        for row in 0..batch.num_rows() {
            bloom.insert_hash(compute_pk_hash(batch, pk_indices, row));
        }
    }
    Ok(bloom)
}

/// [`compute_pk_hash`] of a fixed key. It leads every [`PK_BLOOM_FILE`], so a
/// reader whose hasher differs from the writer's (the standard library may
/// change it between releases) treats the bloom as absent instead of
/// trusting it to rule keys out.
fn pk_hash_canary() -> u64 {
    static CANARY: std::sync::LazyLock<u64> = std::sync::LazyLock::new(|| {
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(arrow_array::Int64Array::from(vec![
                    0x5741_4c4c_4559_0001_i64,
                ])) as arrow_array::ArrayRef,
            ),
            (
                "name",
                Arc::new(arrow_array::StringArray::from(vec!["walleye"])) as arrow_array::ArrayRef,
            ),
        ])
        .expect("fixed canary batch");
        compute_pk_hash(&batch, &[0, 1], 0)
    });
    *CANARY
}

/// Serialize an exact bloom as [`PK_BLOOM_FILE`]: the hash canary, then the bitset.
pub(crate) fn encode_pk_bloom(bloom: &Sbbf) -> Vec<u8> {
    let mut bytes = pk_hash_canary().to_le_bytes().to_vec();
    bytes.extend_from_slice(&bloom.to_bytes());
    bytes
}

/// Read a [`PK_BLOOM_FILE`]. `None` when it was written by an earlier format
/// or another hasher, either of which could rule out a key that is present.
pub(crate) fn decode_pk_bloom(bytes: &[u8]) -> Option<Sbbf> {
    let (canary, bitset) = bytes.split_at_checked(8)?;
    if u64::from_le_bytes(canary.try_into().ok()?) != pk_hash_canary() {
        return None;
    }
    Sbbf::new(bitset).ok()
}

/// The most rows one compaction writes. A generation that would need a
/// larger merge to reach the next tier is left as it is. The bound is on the
/// merge's key index and bloom filter, which are held in memory while the rows
/// stream through; at this size they are a few gigabytes.
pub const MAX_COMPACTION_ROWS: u64 = 128_000_000;

/// Merges SSTable generations without holding the shard writer. Cloned out
/// of [`super::super::write::ShardWriter::compactor`].
#[derive(Clone)]
pub struct Compactor {
    pub(crate) flusher: Arc<MemTableFlusher>,
    pub(crate) epoch: u64,
    pub(crate) logical_schema: Arc<arrow_schema::Schema>,
    pub(crate) pk_columns: Vec<String>,
    pub(crate) index_configs: Vec<MemIndexConfig>,
}

impl Compactor {
    /// Merge every flushed generation into one when at least `min_sstables`
    /// exist. `1` rewrites a single generation, which is how a changed index
    /// configuration reaches already-flushed rows. Returns `None` when there
    /// is nothing to do.
    pub async fn compact(&self, min_sstables: usize) -> Result<Option<CompactionResult>> {
        self.flusher
            .compact(
                self.epoch,
                &self.logical_schema,
                &self.pk_columns,
                &self.index_configs,
                min_sstables,
                None,
            )
            .await
    }

    /// Merge one tier of generations: the newest run of `fanout` or more
    /// generations of about the same size, leaving larger, older ones as they
    /// are. This is the compaction to run as a table grows; see
    /// `MemTableFlusher::select_tier`. Returns `None` when no tier is full.
    pub async fn compact_tier(&self, fanout: usize) -> Result<Option<CompactionResult>> {
        self.flusher
            .compact(
                self.epoch,
                &self.logical_schema,
                &self.pk_columns,
                &self.index_configs,
                fanout.max(2),
                Some(fanout.max(2)),
            )
            .await
    }

    /// Remove the directories of generations that a compaction replaced. Call
    /// only after every reader that could hold a pre-compaction snapshot has
    /// finished.
    pub async fn delete_generations(&self, sstables: &[SsTable]) -> Result<()> {
        self.flusher.delete_generations(sstables).await
    }

    /// Delete generation directories the manifest no longer names and nothing
    /// has written to for `min_age`. See
    /// [`MemTableFlusher::delete_orphan_generations`].
    pub async fn delete_orphan_generations(
        &self,
        min_age: std::time::Duration,
    ) -> Result<OrphanSweep> {
        self.flusher.delete_orphan_generations(min_age).await
    }

    /// Record, for each generation without one, how many of its keys an
    /// older generation also holds. See [`MemTableFlusher::verify_overlaps`].
    pub async fn verify_overlaps(&self) -> Result<OverlapVerification> {
        self.flusher.verify_overlaps(&self.pk_columns).await
    }

    /// Record only the generations cheap to probe. See
    /// [`MemTableFlusher::probe_overlaps`].
    pub async fn probe_overlaps(&self, max_checks: u64) -> Result<OverlapVerification> {
        self.flusher
            .probe_overlaps(&self.pk_columns, max_checks)
            .await
    }

    /// Record every generation left without one in an ordered pass. See
    /// [`MemTableFlusher::order_overlaps`].
    pub async fn order_overlaps(&self) -> Result<OverlapVerification> {
        self.flusher.order_overlaps(&self.pk_columns).await
    }

    pub async fn sstable_count(&self) -> Result<usize> {
        Ok(self
            .flusher
            .manifest_store
            .read_latest()
            .await?
            .map(|m| m.sstables.len())
            .unwrap_or(0))
    }
}

/// What [`Compactor::delete_orphan_generations`] removed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OrphanSweep {
    pub generations: usize,
    pub bytes: u64,
}

/// Batches a merge's key thread may fall behind the writer by.
const KEY_BATCHES_IN_FLIGHT: usize = 64;

/// Generations a merge opens at once while it plans: each open is a few
/// object-store round trips, and a tier can name hundreds of generations.
const GENERATION_OPENS_IN_FLIGHT: usize = 16;

pub struct MemTableFlusher {
    object_store: Arc<ObjectStore>,
    base_path: Path,
    base_uri: String,
    shard_id: Uuid,
    manifest_store: Arc<ShardManifestStore>,
    wal_backend: Option<Arc<dyn crate::dataset::mem_wal::WalBackend>>,
    /// When present, each new generation is warmed before it is committed, so
    /// the first query sees zero cold reads. `None` => no warming.
    warmer: Option<Arc<dyn SsTableWarmer>>,
    /// Store params the base dataset was opened with, reused for the flusher's
    /// own opens + writes. Used verbatim only for the base's own URI; generation
    /// URIs go through [`derived_store_params`]. `None` opens by URI alone.
    store_params: Option<ObjectStoreParams>,
    /// Store params a merge reads its inputs with, when they differ from
    /// `store_params`.
    merge_store_params: Option<ObjectStoreParams>,
    /// Session for those opens, sharing the base's store registry. `None` opens
    /// with a fresh session.
    session: Option<Arc<Session>>,
    /// The writer's last committed manifest. This flusher is the only thing
    /// that commits under the writer's epoch, so readers on the owning node
    /// can take the manifest from here instead of probing object storage.
    manifest_cache: Option<Arc<tokio::sync::RwLock<Option<ShardManifest>>>>,
}

impl MemTableFlusher {
    pub fn new(
        object_store: Arc<ObjectStore>,
        base_path: Path,
        base_uri: impl Into<String>,
        shard_id: Uuid,
        manifest_store: Arc<ShardManifestStore>,
    ) -> Self {
        Self {
            object_store,
            base_path,
            base_uri: base_uri.into(),
            shard_id,
            manifest_store,
            wal_backend: None,
            warmer: None,
            store_params: None,
            merge_store_params: None,
            session: None,
            manifest_cache: None,
        }
    }

    pub fn with_manifest_cache(
        mut self,
        cache: Arc<tokio::sync::RwLock<Option<ShardManifest>>>,
    ) -> Self {
        self.manifest_cache = Some(cache);
        self
    }

    async fn publish_manifest(&self, manifest: &ShardManifest) {
        if let Some(cache) = &self.manifest_cache {
            *cache.write().await = Some(manifest.clone());
        }
    }

    /// Release backend replay buffers only after a generation's manifest commits.
    pub fn with_wal_backend(
        mut self,
        backend: Arc<dyn crate::dataset::mem_wal::WalBackend>,
    ) -> Self {
        self.wal_backend = Some(backend);
        self
    }

    /// Attach the warmer fired pre-commit for each new generation.
    pub fn with_warmer(mut self, warmer: Option<Arc<dyn SsTableWarmer>>) -> Self {
        self.warmer = warmer;
        self
    }

    /// Set the store params + session used for derived-URI opens. Injected by
    /// `mem_wal_writer` from the base `Dataset`.
    pub fn with_storage_context(
        mut self,
        store_params: Option<ObjectStoreParams>,
        session: Option<Arc<Session>>,
    ) -> Self {
        self.store_params = store_params;
        self.session = session;
        self
    }

    /// Read a merge's input generations with these store params.
    pub fn with_merge_store_params(mut self, params: Option<ObjectStoreParams>) -> Self {
        self.merge_store_params = params;
        self
    }

    /// Open the base table, reusing the injected store params verbatim — they
    /// were resolved for exactly this URI, so a path-bound `object_store`
    /// binding still points where it should.
    async fn open_base(&self) -> Result<Dataset> {
        self.open_uri(&self.base_uri, self.store_params.clone())
            .await
    }

    /// Open an SSTable under `_mem_wal/`. The params must be adapted
    /// first: a path-bound store binding would redirect the open at the base
    /// table (see [`derived_store_params`]).
    async fn open_generation(&self, uri: &str) -> Result<Dataset> {
        self.open_uri(uri, self.store_params.as_ref().map(derived_store_params))
            .await
    }

    /// Open `uri` with the injected session, or by URI alone when nothing was
    /// injected.
    async fn open_uri(
        &self,
        uri: &str,
        store_params: Option<ObjectStoreParams>,
    ) -> Result<Dataset> {
        let mut builder = DatasetBuilder::from_uri(uri);
        if let Some(params) = store_params {
            builder = builder.with_store_params(params);
        }
        if let Some(session) = &self.session {
            builder = builder.with_session(session.clone());
        }
        builder.load().await
    }

    /// Warm a just-written generation before it is committed. Best-effort: a
    /// failure is logged and the flush proceeds — warming is never a commit
    /// gate. No-op without a warmer. `uri` must be the resolved reader path
    /// (`path_to_uri(gen_path)`) so warmed entries key-match later queries.
    async fn warm_generation(&self, uri: &str) {
        let Some(warmer) = &self.warmer else {
            return;
        };
        if let Err(e) = warmer.warm(uri).await {
            warn!("pre-commit warm failed for generation {uri}; committing cold: {e}");
        }
    }

    /// Construct a full URI for a path within the base dataset.
    fn path_to_uri(&self, path: &Path) -> String {
        let path_str = path.as_ref();
        let base_str = self.base_path.as_ref();

        let relative = if let Some(stripped) = path_str.strip_prefix(base_str) {
            stripped.trim_start_matches('/')
        } else {
            path_str
        };

        let base = self.base_uri.trim_end_matches('/');
        if relative.is_empty() {
            base.to_string()
        } else {
            format!("{}/{}", base, relative)
        }
    }

    /// Storage file version of the shard's base dataset. SSTables
    /// (data fragments and index files) are written at this same version so the
    /// whole shard stays on one format (e.g. a 2.2 base => 2.2 SSTables).
    ///
    /// Falls back to the default selector's exact version when no base dataset exists at
    /// `base_uri` (e.g. flusher unit tests that run without a committed base).
    /// In production MemWAL is always initialized on a real dataset, so the base
    /// version is inherited; other open errors are propagated.
    async fn base_storage_version(&self) -> Result<lance_file::version::ConcreteFileVersion> {
        match self.open_base().await {
            Ok(dataset) => Ok(dataset.manifest().data_storage_format.lance_file_format()),
            Err(Error::DatasetNotFound { .. }) => Ok(lance_file::version::stable_file_version()),
            Err(e) => Err(e),
        }
    }

    /// Flush the MemTable to storage (data files, indexes, bloom filter).
    ///
    /// `covered_wal_entry_position` is stamped into the manifest's
    /// `replay_after_wal_entry_position` so post-restart replay skips the
    /// WAL entries this generation captures. Pass 0 only for shards that
    /// have not yet appended any WAL entry — non-zero positions are
    /// 1-based (see `FIRST_WAL_ENTRY_POSITION`).
    #[instrument(name = "mt_flush_storage", level = "info", skip_all, fields(shard_id = %self.shard_id, epoch, generation = memtable.generation(), row_count = memtable.row_count()))]
    pub async fn flush(
        &self,
        memtable: &MemTable,
        epoch: u64,
        covered_wal_entry_position: u64,
        durable: usize,
    ) -> Result<FlushResult> {
        self.manifest_store.check_fenced(epoch).await?;

        if memtable.row_count() == 0 {
            return Err(Error::invalid_input("Cannot flush empty MemTable"));
        }

        if !memtable.all_flushed_to_wal(durable) {
            return Err(Error::invalid_input(
                "MemTable has unflushed fragments - WAL flush required first",
            ));
        }

        let random_hash = generate_random_hash();
        let generation = memtable.generation();
        let gen_folder_name = format!("{}_gen_{}", random_hash, generation);
        let gen_path = sstable_path(&self.base_path, &self.shard_id, &random_hash, generation);

        info!(
            "Flushing MemTable generation {} to {} ({} rows, {} batches)",
            generation,
            gen_path,
            memtable.row_count(),
            memtable.batch_count()
        );

        let (rows_flushed, deleted, pk_bloom) = self.write_data_file(&gen_path, memtable).await?;

        // Persist the within-generation deletion vector so the
        // SSTable exposes newest-per-PK on every read path.
        if !deleted.is_empty() {
            let uri = self.path_to_uri(&gen_path);
            let dataset = self.open_generation(&uri).await?;
            self.finalize_generation(&dataset, &deleted, None).await?;
        }

        self.write_generation_blooms(&gen_path, pk_bloom.as_ref(), memtable.bloom_filter())
            .await?;

        // Write the standalone primary-key dedup sidecar. A primary key needs
        // no secondary index, so this is required on the plain-flush path too —
        // the LSM scanner opens it to dedup the generation. (`flush_with_indexes`
        // writes it on the indexed path.) No-op when the memtable has no PK.
        self.create_pk_index(&gen_path, memtable.indexes()).await?;

        // Warm before commit (zero cold window); no-op without a warmer.
        let warm_uri = self.path_to_uri(&gen_path);
        self.warm_generation(&warm_uri).await;

        let new_manifest = self
            .update_manifest(
                epoch,
                generation,
                &gen_folder_name,
                covered_wal_entry_position,
            )
            .await?;

        info!(
            "Flushed SSTable {} for shard {} (manifest version {})",
            generation, self.shard_id, new_manifest.version
        );

        Ok(FlushResult {
            sstable: SsTable {
                generation,
                path: gen_folder_name,
            },
            rows_flushed,
            covered_wal_entry_position,
        })
    }

    /// Write the data file in insert (forward) order.
    ///
    /// Returns the total number of rows written and the within-generation
    /// deletion vector marking every older duplicate of each primary key (see
    /// [`compute_dedup_deletions`]). Forward order keeps the data file, the
    /// incrementally-built indexes, and the deletion-vector offsets in one
    /// position space (newest = largest offset) with no remap.
    #[instrument(name = "mt_write_data_file", level = "debug", skip_all, fields(path = %path))]
    async fn write_data_file(
        &self,
        path: &Path,
        memtable: &MemTable,
    ) -> Result<(usize, RoaringBitmap, Option<Sbbf>)> {
        use arrow_array::RecordBatchIterator;

        use crate::dataset::WriteParams;

        if memtable.row_count() == 0 {
            return Ok((0, RoaringBitmap::new(), None));
        }

        let batches = memtable.scan_batches().await?;
        if batches.is_empty() {
            return Ok((0, RoaringBitmap::new(), None));
        }
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        // Build the deletion vector before `batches` is moved into the writer.
        let pk_columns: Vec<String> = memtable
            .lance_schema()
            .unenforced_primary_key()
            .iter()
            .map(|f| f.name.clone())
            .collect();
        let (deleted, bloom) = if pk_columns.is_empty() {
            (RoaringBitmap::new(), None)
        } else {
            let schema = batches[0].schema();
            // Match the read-path contract (create_dedup_plan): unsupported PK
            // types must error here rather than hit compute_pk_hash's
            // debug-format fallback, which can collapse distinct keys.
            validate_pk_types(schema.as_ref(), &pk_columns)?;
            let pk_indices = pk_columns
                .iter()
                .map(|c| {
                    schema.index_of(c).map_err(|_| {
                        Error::invalid_input(format!(
                            "Primary key column '{}' not found in flush schema",
                            c
                        ))
                    })
                })
                .collect::<Result<Vec<usize>>>()?;
            (
                compute_dedup_deletions(&batches, &pk_indices),
                Some(pk_bloom(&batches, &pk_indices, total_rows)?),
            )
        };

        let uri = self.path_to_uri(path);
        let reader =
            RecordBatchIterator::new(batches.into_iter().map(Ok), memtable.schema().clone());

        // Use very large max_rows_per_file to ensure 1 fragment per SSTable.
        // Inherit the base dataset's storage version so the SSTable
        // matches it (a 2.2 base also fixes the v2.1 miniblock 32 KiB chunk cap
        // that the dense HNSW graph List columns overflow at scale).
        let write_params = WriteParams {
            max_rows_per_file: usize::MAX,
            data_storage_version: Some(self.base_storage_version().await?.to_selector()),
            // Write the generation through the base's store params + session so it
            // uses the same store the base was opened with. Adapted for the
            // generation URI: a path-bound store binding would send this write at
            // the base table's own path (see [`derived_store_params`]).
            store_params: self.store_params.as_ref().map(derived_store_params),
            session: self.session.clone(),
            ..Default::default()
        };
        Dataset::write(reader, &uri, Some(write_params)).await?;

        Ok((total_rows, deleted, bloom))
    }

    /// Persist the within-generation deletion vector (and any indexes) onto the
    /// just-written generation by rewriting its manifest in place.
    ///
    /// The generation dataset is brand-new and not yet published in the shard
    /// manifest, so overwriting its v1 manifest is safe. A no-op when there is
    /// neither a deletion vector nor an index to record.
    async fn finalize_generation(
        &self,
        dataset: &Dataset,
        deleted: &RoaringBitmap,
        indexes: Option<Vec<IndexMetadata>>,
    ) -> Result<()> {
        let indexes = indexes.filter(|i| !i.is_empty());
        if deleted.is_empty() && indexes.is_none() {
            return Ok(());
        }

        let mut manifest = dataset.manifest().clone();
        let manifest_path = dataset.manifest_location().path.clone();

        if !deleted.is_empty() {
            let dv = DeletionVector::from(deleted.clone());
            let deletion_file = write_deletion_file(
                &dataset.base,
                0, // 1 fragment per SSTable
                dataset.version().version,
                &dv,
                dataset.object_store.as_ref(),
            )
            .await?;
            let fragments = Arc::make_mut(&mut manifest.fragments);
            if let Some(fragment) = fragments.first_mut() {
                fragment.deletion_file = deletion_file;
            }
        }

        // Clear stale section offsets from the v1 manifest since the rewritten
        // file has a different layout (added index/deletion metadata).
        manifest.index_section = None;
        manifest.transaction_section = None;
        manifest.transaction_file = None;
        write_manifest_file_to_path(
            &self.object_store,
            &mut manifest,
            indexes,
            &manifest_path,
            None,
        )
        .await
        .map_err(|e| Error::io(format!("Failed to write generation manifest: {}", e)))?;
        Ok(())
    }

    async fn write_bloom_filter(
        &self,
        path: &Path,
        bloom: &lance_core::utils::bloomfilter::sbbf::Sbbf,
    ) -> Result<()> {
        let data = bloom.to_bytes();
        self.object_store
            .inner
            .put(path, Bytes::from(data).into())
            .await
            .map_err(|e| Error::io(format!("Failed to write bloom filter: {}", e)))?;
        Ok(())
    }

    /// Write a generation's key blooms. `exact` is built from the rows the
    /// generation holds, sized to them and hashed as the scanner hashes
    /// keys; it is written as both the point-lookup bloom and the
    /// [`PK_BLOOM_FILE`] that the scan's block filter trusts to skip probes.
    /// Without a primary key there is only the memtable's own bloom.
    async fn write_generation_blooms(
        &self,
        gen_path: &Path,
        exact: Option<&Sbbf>,
        fallback: &Sbbf,
    ) -> Result<()> {
        self.write_bloom_filter(
            &gen_path.clone().join("bloom_filter.bin"),
            exact.unwrap_or(fallback),
        )
        .await?;
        if let Some(exact) = exact {
            let path = gen_path.clone().join(PK_BLOOM_FILE);
            self.object_store
                .inner
                .put(&path, Bytes::from(encode_pk_bloom(exact)).into())
                .await
                .map_err(|e| Error::io(format!("write {path}: {e}")))?;
        }
        Ok(())
    }

    /// Flush the MemTable to storage with indexes.
    ///
    /// See [`MemTableFlusher::flush`] for `covered_wal_entry_position`
    /// semantics.
    #[instrument(name = "mt_flush_with_indexes", level = "info", skip_all, fields(shard_id = %self.shard_id, epoch, generation = memtable.generation(), row_count = memtable.row_count(), index_count = index_configs.len()))]
    pub async fn flush_with_indexes(
        &self,
        memtable: &MemTable,
        epoch: u64,
        index_configs: &[MemIndexConfig],
        covered_wal_entry_position: u64,
        durable: usize,
    ) -> Result<FlushResult> {
        self.manifest_store.check_fenced(epoch).await?;

        if memtable.row_count() == 0 {
            return Err(Error::invalid_input("Cannot flush empty MemTable"));
        }

        if !memtable.all_flushed_to_wal(durable) {
            return Err(Error::invalid_input(
                "MemTable has unflushed fragments - WAL flush required first",
            ));
        }

        // A size-triggered freeze can outrun the index applier: every put has
        // queued an apply up to its batch position, but the graph may still
        // trail the batch store. Snapshotting it early would ship an index
        // whose node ids stop short of the generation's rows. Wait for the
        // queued applies to land, as checkpoint does before its flush.
        if let Some(registry) = memtable.indexes() {
            let target = memtable.batch_count();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
            while registry.indexed_count() < target {
                if std::time::Instant::now() > deadline {
                    return Err(Error::io(format!(
                        "index apply did not reach batch {} before flush of generation {}",
                        target,
                        memtable.generation()
                    )));
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }

        let random_hash = generate_random_hash();
        let generation = memtable.generation();
        let gen_folder_name = format!("{}_gen_{}", random_hash, generation);
        let gen_path = sstable_path(&self.base_path, &self.shard_id, &random_hash, generation);

        info!(
            "Flushing MemTable generation {} with indexes to {} ({} rows, {} batches)",
            generation,
            gen_path,
            memtable.row_count(),
            memtable.batch_count()
        );

        let (total_rows, deleted, pk_bloom) = self.write_data_file(&gen_path, memtable).await?;

        // Open the dataset once for all index building. Dataset::write already
        // created a v1 manifest with the fragment data.
        let uri = self.path_to_uri(&gen_path);
        let mut dataset = self.open_generation(&uri).await?;

        // Collect all index metadata without committing individually.
        // We write a single manifest containing both data and all indexes.
        let mut all_indexes: Vec<IndexMetadata> = Vec::new();

        let btree_indexes = self
            .create_indexes(&mut dataset, index_configs, memtable.indexes())
            .await?;
        if !btree_indexes.is_empty() {
            info!(
                "Created {} BTree indexes on SSTable {}",
                btree_indexes.len(),
                generation
            );
        }
        all_indexes.extend(btree_indexes);

        if let Some(registry) = memtable.indexes() {
            for config in index_configs {
                if let MemIndexConfig::Hnsw(hnsw_config) = config
                    && let Some(mem_index) = registry.get_hnsw(&hnsw_config.name)
                {
                    // `None` → the generation has no indexable vectors (e.g. all
                    // tombstones); flush the data without an HNSW index for it.
                    let Some(mut index_meta) = self
                        .create_hnsw_index(&gen_path, hnsw_config, mem_index)
                        .await?
                    else {
                        info!(
                            "Skipped empty HNSW index '{}' on SSTable {} (no vectors)",
                            hnsw_config.name, generation
                        );
                        continue;
                    };

                    let schema = dataset.schema();
                    let field_idx = schema
                        .field(&hnsw_config.column)
                        .map(|f| f.id)
                        .ok_or_else(|| {
                            Error::invalid_input(format!(
                                "HNSW index '{}' references column '{}' which is not in the dataset schema",
                                hnsw_config.name, hnsw_config.column
                            ))
                        })?;
                    index_meta.fields = vec![field_idx];
                    index_meta.dataset_version = dataset.version().version;
                    let fragment_ids: roaring::RoaringBitmap =
                        dataset.fragment_bitmap.as_ref().clone();
                    index_meta.fragment_bitmap = Some(fragment_ids);
                    all_indexes.push(index_meta);

                    info!(
                        "Created HNSW index '{}' on SSTable {}",
                        hnsw_config.name, generation
                    );
                }
            }

            let fts_indexes = self
                .create_fts_indexes(
                    &dataset,
                    &gen_path,
                    index_configs,
                    memtable.indexes(),
                    total_rows,
                )
                .await?;
            all_indexes.extend(fts_indexes);
        }

        // Write the standalone primary-key dedup index (sidecar, not a manifest
        // index — the block-list opens it directly by path).
        self.create_pk_index(&gen_path, memtable.indexes()).await?;

        // Write a single manifest that records the fragments, the
        // within-generation deletion vector, and all indexes, overwriting the
        // data-only v1 manifest created by Dataset::write.
        self.finalize_generation(&dataset, &deleted, Some(all_indexes))
            .await?;

        self.write_generation_blooms(&gen_path, pk_bloom.as_ref(), memtable.bloom_filter())
            .await?;

        // Warm before commit (zero cold window); no-op without a warmer.
        let warm_uri = self.path_to_uri(&gen_path);
        self.warm_generation(&warm_uri).await;

        let new_manifest = self
            .update_manifest(
                epoch,
                generation,
                &gen_folder_name,
                covered_wal_entry_position,
            )
            .await?;

        info!(
            "Flushed SSTable {} for shard {} (manifest version {})",
            generation, self.shard_id, new_manifest.version
        );

        Ok(FlushResult {
            sstable: SsTable {
                generation,
                path: gen_folder_name,
            },
            rows_flushed: memtable.row_count(),
            covered_wal_entry_position,
        })
    }

    /// Create BTree indexes on the SSTable dataset (uncommitted).
    ///
    /// Returns index metadata without committing to the dataset manifest.
    /// The caller is responsible for writing a single manifest with all indexes.
    async fn create_indexes(
        &self,
        dataset: &mut Dataset,
        index_configs: &[MemIndexConfig],
        mem_indexes: Option<&super::super::index::IndexStore>,
    ) -> Result<Vec<IndexMetadata>> {
        use arrow_array::RecordBatchIterator;

        use crate::index::CreateIndexBuilder;

        let btree_configs: Vec<_> = index_configs
            .iter()
            .filter_map(|c| match c {
                MemIndexConfig::BTree(cfg) => Some(cfg),
                MemIndexConfig::Hnsw(_) => None,
                MemIndexConfig::Fts(_) => None,
            })
            .collect();

        if btree_configs.is_empty() {
            return Ok(vec![]);
        }

        let mut created_indexes = Vec::new();

        for btree_cfg in btree_configs {
            let params = ScalarIndexParams::default();
            let mut builder = CreateIndexBuilder::new(
                dataset,
                &[btree_cfg.column.as_str()],
                IndexType::BTree,
                &params,
            )
            .name(btree_cfg.name.clone());

            if let Some(registry) = mem_indexes
                && let Some(btree_index) = registry.get_btree(&btree_cfg.name)
            {
                // Forward-written data: index row positions line up 1:1 with
                // the data file, no remap needed.
                let training_batches = btree_index.to_training_batches(8192)?;
                if !training_batches.is_empty() {
                    let schema = training_batches[0].schema();
                    let reader =
                        RecordBatchIterator::new(training_batches.into_iter().map(Ok), schema);
                    builder = builder.preprocessed_data(Box::new(reader));
                }
            }

            let index_meta = builder.execute_uncommitted().await?;
            created_indexes.push(index_meta);
        }

        Ok(created_indexes)
    }

    /// Write the standalone primary-key dedup index for this generation.
    ///
    /// Unlike user indexes, this is a **sidecar**: it is not registered in the
    /// manifest. The block-list opens it directly by path
    /// ([`pk_index_path`]) and probes it with `Equals`. Single-column primary
    /// keys index the typed value; composite keys index the order-preserving
    /// `Binary` encoded tuple (see [`super::super::index::encode_pk_tuple`]).
    /// Row positions line up 1:1 with the forward-written data file, so they are
    /// the SSTable row ids directly. No-op without a primary-key index.
    async fn create_pk_index(
        &self,
        gen_path: &Path,
        mem_indexes: Option<&super::super::index::IndexStore>,
    ) -> Result<()> {
        let Some(registry) = mem_indexes else {
            return Ok(());
        };
        self.write_pk_index(gen_path, registry.pk_training_batches(8192)?)
            .await
    }

    /// Write a generation's primary-key B-tree from sorted training batches.
    async fn write_pk_index(&self, gen_path: &Path, batches: Vec<RecordBatch>) -> Result<()> {
        use datafusion::physical_plan::SendableRecordBatchStream;
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use lance_index::scalar::btree::train_btree_index;
        use lance_index::scalar::lance_format::LanceIndexStore;

        use crate::dataset::mem_wal::util::pk_index_path;

        if batches.is_empty() {
            return Ok(());
        }

        let schema = batches[0].schema();
        let store = LanceIndexStore::new(
            self.object_store.clone(),
            pk_index_path(gen_path),
            Arc::new(LanceCache::no_cache()),
        );
        let stream: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches.into_iter().map(Ok)),
        ));
        train_btree_index(stream, &store, 8192, None, None).await?;
        Ok(())
    }

    /// Create FTS (Full-Text Search) indexes from in-memory data (uncommitted).
    ///
    /// Writes the FTS index files and returns index metadata without committing.
    /// The caller is responsible for writing a single manifest with all indexes.
    async fn create_fts_indexes(
        &self,
        dataset: &Dataset,
        gen_path: &Path,
        index_configs: &[MemIndexConfig],
        mem_indexes: Option<&super::super::index::IndexStore>,
        total_rows: usize,
    ) -> Result<Vec<IndexMetadata>> {
        use lance_index::pbold;
        use lance_index::scalar::lance_format::LanceIndexStore;

        let fts_configs: Vec<_> = index_configs
            .iter()
            .filter_map(|c| match c {
                MemIndexConfig::Fts(cfg) => Some(cfg),
                _ => None,
            })
            .collect();

        if fts_configs.is_empty() {
            return Ok(vec![]);
        }

        let Some(registry) = mem_indexes else {
            return Ok(vec![]);
        };

        let mut created_indexes = Vec::new();

        for fts_cfg in fts_configs {
            let Some(fts_index) = registry.get_fts(&fts_cfg.name) else {
                continue;
            };

            if fts_index.is_empty() {
                continue;
            }

            let partition_id = uuid::Uuid::new_v4().as_u64_pair().0;

            let mut inner_builder = fts_index.to_index_builder(partition_id, total_rows)?;

            let index_uuid = uuid::Uuid::new_v4();
            let index_dir = gen_path
                .clone()
                .join("_indices")
                .join(index_uuid.to_string());
            let index_store = LanceIndexStore::new(
                self.object_store.clone(),
                index_dir.clone(),
                Arc::new(LanceCache::no_cache()),
            );

            inner_builder.write(&index_store).await?;

            self.write_fts_metadata(&index_store, partition_id, fts_cfg)
                .await?;

            let details = pbold::InvertedIndexDetails::try_from(&fts_cfg.params)?;
            let index_details = prost_types::Any::from_msg(&details)
                .map_err(|e| Error::io(format!("Failed to serialize index details: {}", e)))?;

            let field_idx = fts_cfg.field_id;

            let fragment_ids: roaring::RoaringBitmap = dataset.fragment_bitmap.as_ref().clone();
            let format_version = fts_cfg.params.resolved_format_version();
            let index_version = if fts_cfg.params.get_document_granularity().is_list_element() {
                lance_index::scalar::inverted::INVERTED_INDEX_VERSION_V3
            } else {
                format_version.index_version()
            };

            let index_meta = IndexMetadata {
                uuid: index_uuid,
                name: fts_cfg.name.clone(),
                fields: vec![field_idx],
                covering_fields: vec![],
                dataset_version: dataset.version().version,
                fragment_bitmap: Some(fragment_ids),
                index_details: Some(Arc::new(index_details)),
                index_version: index_version as i32,
                created_at: None,
                base_id: None,
                files: None,
            };
            created_indexes.push(index_meta);

            info!(
                "Created FTS index '{}' on column '{}' (direct flush)",
                fts_cfg.name, fts_cfg.column
            );
        }

        Ok(created_indexes)
    }

    /// Write FTS index metadata file.
    async fn write_fts_metadata(
        &self,
        index_store: &lance_index::scalar::lance_format::LanceIndexStore,
        partition_id: u64,
        config: &super::super::index::FtsIndexConfig,
    ) -> Result<()> {
        use arrow_array::{RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::Arc;

        use lance_index::scalar::inverted::{
            FTS_FORMAT_VERSION_KEY, POSITIONS_CODEC_KEY, POSITIONS_CODEC_PACKED_DELTA_V1,
            POSITIONS_LAYOUT_KEY, POSITIONS_LAYOUT_SHARED_STREAM_V2, POSTING_BLOCK_SIZE_KEY,
            POSTING_TAIL_CODEC_KEY, TokenSetFormat,
        };

        // Create metadata with params and partitions in schema metadata (this is what InvertedIndex expects)
        let params_json = serde_json::to_string(&config.params)?;
        let partitions_json = serde_json::to_string(&[partition_id])?;
        let token_set_format = TokenSetFormat::default().to_string();
        let format_version = config.params.resolved_format_version();
        let mut metadata = [
            ("params".to_string(), params_json),
            ("partitions".to_string(), partitions_json),
            ("token_set_format".to_string(), token_set_format),
            (
                POSTING_TAIL_CODEC_KEY.to_string(),
                format_version.posting_tail_codec().as_str().to_string(),
            ),
            (
                FTS_FORMAT_VERSION_KEY.to_string(),
                format_version.index_version().to_string(),
            ),
            (
                POSTING_BLOCK_SIZE_KEY.to_string(),
                config.params.posting_block_size().to_string(),
            ),
        ]
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
        if config.params.has_positions() && format_version.uses_shared_position_stream() {
            metadata.insert(
                POSITIONS_LAYOUT_KEY.to_string(),
                POSITIONS_LAYOUT_SHARED_STREAM_V2.to_string(),
            );
            metadata.insert(
                POSITIONS_CODEC_KEY.to_string(),
                POSITIONS_CODEC_PACKED_DELTA_V1.to_string(),
            );
        }

        let schema = Arc::new(
            Schema::new(vec![Field::new("_placeholder", DataType::Utf8, true)])
                .with_metadata(metadata),
        );

        // Create a minimal batch (schema metadata is what matters)
        let placeholder_array = Arc::new(StringArray::from(vec![None::<&str>]));
        let batch = RecordBatch::try_new(schema.clone(), vec![placeholder_array])?;

        let mut writer = index_store.new_index_file("metadata.lance", schema).await?;
        writer.write_record_batch(batch).await?;
        writer.finish().await?;

        Ok(())
    }

    /// Create an HNSW + SQ8 index from the in-memory HNSW.
    ///
    /// Writes:
    /// - `auxiliary.idx`: SQ8-quantized vector storage (`_rowid`, `__sq_code`).
    ///   Bounds learned from the full memtable in one pass.
    /// - `index.idx`: HNSW graph (`__vector_id`, `__neighbors`, `_distance`).
    ///
    /// Both files use a single placeholder IVF partition so they conform to
    /// the existing Lance `IVF_HNSW_SQ` reader path.
    ///
    /// # Arguments
    /// * `gen_path` - Path to the SSTable folder
    /// * `config` - HNSW index configuration
    /// * `mem_index` - In-memory HNSW index (snapshotted, not consumed)
    ///
    /// # Returns
    ///
    /// `Ok(None)` when the memtable holds no indexable vectors — e.g. a
    /// generation of only tombstones (delete nulls the vector column and the
    /// HNSW skips nulls), or an all-null vector column. The generation still
    /// flushes its data; it simply carries no HNSW index, and an index-only
    /// (`fast_search`) query over it returns empty — no brute-force scan.
    /// Erroring here would fail the whole flush drain.
    async fn create_hnsw_index(
        &self,
        gen_path: &Path,
        config: &super::super::index::HnswIndexConfig,
        mem_index: &super::super::index::HnswMemIndex,
    ) -> Result<Option<IndexMetadata>> {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Float32Type;
        use arrow_array::{FixedSizeListArray, Float32Array, RecordBatch as ArrowRecordBatch};
        use arrow_schema::Schema as ArrowSchema;
        use lance_arrow::FixedSizeListArrayExt;
        use lance_core::ROW_ID;
        use lance_file::versions as file_versions;
        use lance_file::writer::FileWriterOptions;
        use lance_index::pb;
        use lance_index::vector::DISTANCE_TYPE_KEY;
        use lance_index::vector::SQ_CODE_COLUMN;
        use lance_index::vector::hnsw::HNSW;
        use lance_index::vector::ivf::storage::IVF_METADATA_KEY;
        use lance_index::vector::sq::ScalarQuantizer;
        use lance_index::vector::storage::STORAGE_METADATA_KEY;
        use lance_index::vector::v3::subindex::IvfSubIndex;
        use lance_index::{
            INDEX_AUXILIARY_FILE_NAME, INDEX_FILE_NAME, INDEX_METADATA_SCHEMA_KEY,
            IndexMetadata as IndexMetaSchema,
        };
        use prost::Message;
        use std::ops::Range;
        use std::sync::Arc;

        // Write the index files at the base dataset's storage version (matches
        // the flushed data fragments; 2.2 avoids the v2.1 miniblock chunk cap).
        let storage_version =
            crate::dataset::versions::index_file_version(self.base_storage_version().await?);

        let index_uuid = uuid::Uuid::new_v4();
        let index_dir = gen_path
            .clone()
            .join("_indices")
            .join(index_uuid.to_string());

        let distance_type = mem_index.distance_type();
        let dim = mem_index.dim();
        if dim == 0 {
            // No vector was ever inserted (e.g. an all-tombstone generation):
            // skip the index, keep the data flush.
            return Ok(None);
        }
        // Forward-written data: HNSW row ids line up 1:1 with the data file, so
        // no position reversal (pass `None`).
        let Some((hnsw, flat_storage_batch)) = mem_index.to_lance_hnsw(None)? else {
            // Every vector in the generation is null → empty graph; skip the
            // index rather than failing the flush.
            return Ok(None);
        };

        // Train SQ8 on the full memtable in one pass: learn global min/max
        // from every flushed vector, then quantize all rows in one shot.
        let row_id_col = flat_storage_batch
            .column_by_name(ROW_ID)
            .ok_or_else(|| Error::invalid_input("_rowid missing from HNSW storage batch"))?
            .clone();
        let flat_col = flat_storage_batch
            .column_by_name(lance_index::vector::flat::storage::FLAT_COLUMN)
            .ok_or_else(|| Error::invalid_input("flat column missing from HNSW storage batch"))?
            .clone();
        let flat_fsl = flat_col.as_fixed_size_list();
        let mut sq = ScalarQuantizer::new(8, dim);
        let bounds: Range<f64> = sq.update_bounds::<Float32Type>(flat_fsl)?;
        let sq_codes = sq.transform::<Float32Type>(flat_fsl as &dyn arrow_array::Array)?;

        let storage_schema = ArrowSchema::new(vec![
            arrow_schema::Field::new(ROW_ID, arrow_schema::DataType::UInt64, false),
            arrow_schema::Field::new(
                SQ_CODE_COLUMN,
                arrow_schema::DataType::FixedSizeList(
                    Arc::new(arrow_schema::Field::new(
                        "item",
                        arrow_schema::DataType::UInt8,
                        true,
                    )),
                    dim as i32,
                ),
                true,
            ),
        ]);
        let storage_batch = ArrowRecordBatch::try_new(
            Arc::new(storage_schema.clone()),
            vec![row_id_col, sq_codes],
        )?;

        // Single-partition IVF for both the storage and graph files. We need
        // *some* centroid because the on-disk read path routes every query
        // through `IvfModel::find_partitions` before HNSW search; that call
        // unwraps `centroids`. With one partition the centroid value is
        // irrelevant for routing — every query goes to partition 0 — so use
        // a zero vector.
        let zero_centroid_values = Float32Array::from(vec![0.0f32; dim]);
        let zero_centroid_fsl =
            FixedSizeListArray::try_new_from_values(zero_centroid_values, dim as i32)?;
        let mut storage_ivf =
            lance_index::vector::ivf::storage::IvfModel::new(zero_centroid_fsl.clone(), None);
        storage_ivf.add_partition(storage_batch.num_rows() as u32);

        let storage_path = index_dir.clone().join(INDEX_AUXILIARY_FILE_NAME);
        let mut storage_writer = file_versions::create_writer(
            storage_version,
            self.object_store.create(&storage_path).await?,
            (&storage_schema).try_into()?,
            FileWriterOptions::default(),
        )?;
        storage_writer.write_batch(&storage_batch).await?;

        let storage_ivf_pb = pb::Ivf::try_from(&storage_ivf)?;
        storage_writer.add_schema_metadata(DISTANCE_TYPE_KEY, distance_type.to_string());
        let ivf_buffer_pos = storage_writer
            .add_global_buffer(storage_ivf_pb.encode_to_vec().into())
            .await?;
        storage_writer.add_schema_metadata(IVF_METADATA_KEY, ivf_buffer_pos.to_string());

        // The reader needs the SQ metadata in two forms: a single
        // ScalarQuantizationMetadata under SQ_METADATA_KEY (whole-file path),
        // and a JSON array of per-partition ScalarQuantizationMetadata strings
        // under STORAGE_METADATA_KEY (per-partition path). With one partition
        // we serialize the same value twice.
        let sq_meta = lance_index::vector::sq::storage::ScalarQuantizationMetadata {
            dim,
            num_bits: 8,
            bounds,
        };
        let sq_meta_json = serde_json::to_string(&sq_meta)?;
        storage_writer.add_schema_metadata(
            STORAGE_METADATA_KEY,
            serde_json::to_string(&[&sq_meta_json])?,
        );
        storage_writer.add_schema_metadata(
            lance_index::vector::sq::storage::SQ_METADATA_KEY,
            sq_meta_json,
        );
        storage_writer.finish().await?;

        // Write the HNSW graph batch to index.idx. The graph file uses the
        // same single-partition IVF model with zero centroid for the same
        // reason as the storage file.
        let hnsw_batch = hnsw.to_batch()?;
        let hnsw_metadata_json = hnsw_batch
            .schema_ref()
            .metadata()
            .get(lance_index::vector::hnsw::builder::HNSW_METADATA_KEY)
            .cloned()
            .unwrap_or_default();
        // Force fullzip structural encoding for the graph's List<u32>/List<f32>
        // columns. The HNSW graph has dense level-0 neighbor lists followed by
        // many empty higher-level lists; the v2.x miniblock List codec decodes
        // the row count incorrectly for that shape at scale (the locally-sparse
        // empty block is not captured by the global levels-per-value average),
        // and at 2.1 it also overflows the 32 KiB miniblock cap. Fullzip
        // round-trips it correctly.
        let fullzip_meta = std::collections::HashMap::from([(
            lance_encoding::constants::STRUCTURAL_ENCODING_META_KEY.to_string(),
            lance_encoding::constants::STRUCTURAL_ENCODING_FULLZIP.to_string(),
        )]);
        let index_schema: ArrowSchema = {
            let base = HNSW::schema();
            let fields = base
                .fields()
                .iter()
                .map(|f| {
                    if matches!(f.data_type(), arrow_schema::DataType::List(_)) {
                        Arc::new(f.as_ref().clone().with_metadata(fullzip_meta.clone()))
                    } else {
                        f.clone()
                    }
                })
                .collect::<Vec<_>>();
            ArrowSchema::new(fields)
        };
        let index_path = index_dir.clone().join(INDEX_FILE_NAME);
        let mut index_writer = file_versions::create_writer(
            storage_version,
            self.object_store.create(&index_path).await?,
            (&index_schema).try_into()?,
            FileWriterOptions::default(),
        )?;
        index_writer.write_batch(&hnsw_batch).await?;

        let mut index_ivf =
            lance_index::vector::ivf::storage::IvfModel::new(zero_centroid_fsl, None);
        index_ivf.add_partition(hnsw_batch.num_rows() as u32);
        let index_ivf_pb = pb::Ivf::try_from(&index_ivf)?;
        // The on-disk type string matches Lance's index loader vocabulary —
        // an HNSW sub-index over SQ8-quantized vector storage, registered
        // under the same name as the standard IVF_HNSW_SQ path even though
        // our IVF layer is a single-partition placeholder.
        let index_metadata = IndexMetaSchema {
            index_type: "IVF_HNSW_SQ".to_string(),
            distance_type: distance_type.to_string(),
        };
        index_writer.add_schema_metadata(
            INDEX_METADATA_SCHEMA_KEY,
            serde_json::to_string(&index_metadata)?,
        );
        let ivf_buffer_pos = index_writer
            .add_global_buffer(index_ivf_pb.encode_to_vec().into())
            .await?;
        index_writer.add_schema_metadata(IVF_METADATA_KEY, ivf_buffer_pos.to_string());
        // Per-partition HNSW metadata: a JSON array with one entry.
        index_writer.add_schema_metadata(
            HNSW::metadata_key(),
            serde_json::to_string(&[hnsw_metadata_json])?,
        );
        index_writer.finish().await?;

        // Packed the same way index creation does; hand-building the `Any` here
        // produced a `type.googleapis.com/` url no other writer in lance emits.
        let index_details = Some(Arc::new(vector_index_details_default()));
        let index_meta = IndexMetadata {
            uuid: index_uuid,
            name: config.name.clone(),
            fields: vec![0], // updated by caller
            covering_fields: vec![],
            dataset_version: 0,
            fragment_bitmap: None,
            index_details,
            base_id: None,
            created_at: Some(chrono::Utc::now()),
            index_version: 1,
            files: None,
        };

        Ok(Some(index_meta))
    }

    /// Update the shard manifest with the new SSTable.
    /// Merge all flushed generations into one generation carrying the
    /// newest row per primary key, a fresh PK sidecar and bloom filter, and
    /// the shard's secondary indexes rebuilt over the merged rows. The output
    /// takes the highest merged generation number so newer memtables still
    /// shadow it. The manifest swap is one CAS under the writer's epoch.
    pub(crate) async fn compact(
        &self,
        epoch: u64,
        logical_schema: &Arc<arrow_schema::Schema>,
        pk_columns: &[String],
        index_configs: &[MemIndexConfig],
        min_sstables: usize,
        tier_fanout: Option<usize>,
    ) -> Result<Option<CompactionResult>> {
        use crate::dataset::WriteParams;
        use crate::dataset::mem_wal::TOMBSTONE;
        use crate::dataset::mem_wal::scanner::{LsmScanner, ShardSnapshot};
        use crate::index::DatasetIndexExt;
        use crate::index::vector::VectorIndexParams;
        use arrow_array::BooleanArray;
        use futures::TryStreamExt;
        use lance_index::vector::{ivf::IvfBuildParams, sq::builder::SQBuildParams};
        use std::collections::HashSet;

        let mut stages: Vec<(&'static str, std::time::Duration)> = Vec::new();
        let mut stage_started = std::time::Instant::now();
        let mut stage = |name: &'static str| {
            stages.push((name, stage_started.elapsed()));
            stage_started = std::time::Instant::now();
        };
        self.manifest_store.check_fenced(epoch).await?;
        let Some(manifest) = self.manifest_store.read_latest().await? else {
            return Ok(None);
        };
        if manifest.sstables.is_empty() || manifest.sstables.len() < min_sstables.max(1) {
            return Ok(None);
        }
        let mut all = manifest.sstables.clone();
        all.sort_by_key(|s| s.generation);
        let mut merged = match tier_fanout {
            None => all.clone(),
            Some(fanout) => match self.select_tier(&all, fanout).await? {
                Some(run) => run,
                None => return Ok(None),
            },
        };
        // A merge drops delete markers, because the scan below reads only
        // live rows. That is right when nothing older than the merged run
        // exists, and wrong otherwise: an older generation's copy of a deleted
        // key would come back. A run that leaves older generations behind
        // and holds a marker is widened to everything below its newest member.
        if merged.first().map(|s| s.generation) != all.first().map(|s| s.generation)
            && self.holds_tombstones(&merged).await?
        {
            let newest = merged.last().map(|s| s.generation).unwrap_or(0);
            merged = all
                .iter()
                .filter(|s| s.generation <= newest)
                .cloned()
                .collect();
        }
        let generation = merged.last().map(|s| s.generation).unwrap_or(0);
        let input_rows: u64 = self.generations_rows(&merged).await?.iter().sum();

        // Newest-per-key rows across the merged generations only.
        let snapshot = merged.iter().fold(
            ShardSnapshot::new(self.shard_id)
                .with_spec_id(manifest.shard_spec_id)
                .with_current_generation(manifest.current_generation),
            |s, t| s.with_sstable(t.generation, t.path.clone()),
        );
        let columns: Vec<String> = logical_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut scanner = LsmScanner::without_base_table(
            logical_schema.clone(),
            self.base_uri.clone(),
            vec![snapshot],
            pk_columns.to_vec(),
        )
        .project(&columns)?;
        if let Some(params) = self
            .merge_store_params
            .as_ref()
            .or(self.store_params.as_ref())
        {
            scanner = scanner.with_store_params(derived_store_params(params));
        }
        if let Some(session) = &self.session {
            scanner = scanner.with_session(session.clone());
        }

        // Storage layout matches a flushed generation: tombstone column,
        // relaxed nullability. Take it from the newest merged generation.
        let template_uri = format!(
            "{}/_mem_wal/{}/{}",
            self.base_uri.trim_end_matches('/'),
            self.shard_id,
            merged.last().map(|s| s.path.as_str()).unwrap_or_default()
        );
        let storage_schema: Arc<arrow_schema::Schema> =
            Arc::new(self.open_generation(&template_uri).await?.schema().into());

        // The rows stream from the scan to the new generation without being
        // held, so a merge's memory is its key index and bloom filter, not
        // its rows. Both are built on a thread of their own from each batch
        // as it passes, in the order the writer stores the rows, which is
        // what the key index's row offsets refer to. Inserting a key costs
        // microseconds, so built inline it would hold every batch on its way
        // to the writer for most of the merge.
        struct Keys {
            registry: super::super::index::IndexStore,
            bloom: Sbbf,
            rows: usize,
        }
        let pk_indices = pk_columns
            .iter()
            .map(|c| storage_schema.index_of(c))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let pk_field_ids = {
            let template = self.open_generation(&template_uri).await?;
            let lance_schema = template.schema();
            pk_columns
                .iter()
                .map(|c| {
                    lance_schema
                        .field(c)
                        .map(|f| (c.clone(), f.id))
                        .ok_or_else(|| Error::io(format!("primary key {c} missing")))
                })
                .collect::<Result<Vec<_>>>()?
        };
        let has_pk = !pk_columns.is_empty();
        let (key_batches, mut key_rx) =
            tokio::sync::mpsc::channel::<RecordBatch>(KEY_BATCHES_IN_FLIGHT);
        let keys = {
            let mut registry = super::super::index::IndexStore::new();
            if has_pk {
                registry.enable_pk_index(&pk_field_ids);
            }
            let mut bloom = empty_pk_bloom(input_rows as usize)?;
            let pk_indices = pk_indices.clone();
            tokio::task::spawn_blocking(move || -> Result<Keys> {
                let mut rows = 0usize;
                while let Some(batch) = key_rx.blocking_recv() {
                    if has_pk {
                        registry.insert(&batch, rows as u64)?;
                        for row in 0..batch.num_rows() {
                            bloom.insert_hash(compute_pk_hash(&batch, &pk_indices, row));
                        }
                    }
                    rows += batch.num_rows();
                }
                Ok(Keys {
                    registry,
                    bloom,
                    rows,
                })
            })
        };
        let conform_schema = storage_schema.clone();
        let rows_stream = scanner
            .try_into_stream()
            .await?
            .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))
            .and_then(move |batch| {
                let schema = conform_schema.clone();
                let key_batches = key_batches.clone();
                async move {
                    let mut cols = Vec::with_capacity(schema.fields().len());
                    for field in schema.fields() {
                        if field.name() == TOMBSTONE {
                            cols.push(Arc::new(BooleanArray::from(vec![false; batch.num_rows()]))
                                as Arc<dyn arrow_array::Array>);
                        } else {
                            let idx = batch.schema().index_of(field.name()).map_err(|_| {
                                datafusion::error::DataFusionError::Execution(format!(
                                    "compaction output is missing column {}",
                                    field.name()
                                ))
                            })?;
                            cols.push(batch.column(idx).clone());
                        }
                    }
                    let out = RecordBatch::try_new(schema, cols)?;
                    key_batches.send(out.clone()).await.map_err(|_| {
                        datafusion::error::DataFusionError::Execution(
                            "compaction key index stopped".into(),
                        )
                    })?;
                    Ok(out)
                }
            });
        let rows_stream: datafusion::physical_plan::SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                storage_schema.clone(),
                rows_stream,
            ),
        );

        let random_hash = generate_random_hash();
        let gen_folder_name = format!("{}_gen_{}", random_hash, generation);
        let gen_path = sstable_path(&self.base_path, &self.shard_id, &random_hash, generation);
        info!(
            "Compacting {} of {} generations of shard {} into {} ({} input rows)",
            merged.len(),
            all.len(),
            self.shard_id,
            gen_path,
            input_rows
        );
        let uri = self.path_to_uri(&gen_path);
        stage("plan");
        let write_params = WriteParams {
            max_rows_per_file: usize::MAX,
            data_storage_version: Some(self.base_storage_version().await?.to_selector()),
            store_params: self.store_params.as_ref().map(derived_store_params),
            session: self.session.clone(),
            ..Default::default()
        };
        crate::dataset::write::InsertBuilder::new(uri.as_str())
            .with_params(&write_params)
            .execute_stream(rows_stream)
            .await?;
        stage("scan_and_write");
        let mut dataset = self.open_generation(&uri).await?;
        // The stream, and with it the last sender, is gone once the write
        // returns, so the key thread has seen every row.
        let Keys {
            mut registry,
            bloom,
            rows,
        } = keys
            .await
            .map_err(|e| Error::io(format!("compaction key index: {e}")))??;

        if rows > 0 {
            for config in index_configs {
                match config {
                    MemIndexConfig::Hnsw(cfg) => {
                        let params = VectorIndexParams::with_ivf_hnsw_sq_params(
                            cfg.distance_type,
                            IvfBuildParams::new(1),
                            cfg.build_params.clone(),
                            SQBuildParams::default(),
                        );
                        dataset
                            .create_index(
                                &[cfg.column.as_str()],
                                IndexType::Vector,
                                Some(cfg.name.clone()),
                                &params,
                                true,
                            )
                            .await?;
                    }
                    MemIndexConfig::BTree(cfg) => {
                        dataset
                            .create_index(
                                &[cfg.column.as_str()],
                                IndexType::BTree,
                                Some(cfg.name.clone()),
                                &ScalarIndexParams::default(),
                                true,
                            )
                            .await?;
                    }
                    // Full-text indexes are only built from the memtable today.
                    MemIndexConfig::Fts(_) => {}
                }
            }

            stage("indexes");
            if has_pk {
                // Exporting a merge's keys is seconds of CPU; on an async
                // worker it would hold the runtime that serves the node.
                let (batches, kept) = tokio::task::spawn_blocking(move || {
                    let batches = registry.pk_training_batches(8192);
                    (batches, registry)
                })
                .await
                .map_err(|e| Error::io(format!("compaction key export: {e}")))?;
                registry = kept;
                self.write_pk_index(&gen_path, batches?).await?;
                stage("pk_index");
                self.write_generation_blooms(&gen_path, Some(&bloom), &bloom)
                    .await?;
                stage("blooms");
                if let Some(overlap) = self.merged_overlap(&merged, rows as u64).await? {
                    self.write_merged_overlap(&gen_path, &uri, overlap).await?;
                }
            }
        }
        // A merge's key index holds one allocation per row, up to
        // MAX_COMPACTION_ROWS of them, and freeing it takes minutes. Freed
        // here it would hold an async worker, and the merge, that long.
        drop(tokio::task::spawn_blocking(move || drop(registry)));

        self.warm_generation(&uri).await;
        stage("warm");

        let merged_paths: HashSet<String> = merged.iter().map(|s| s.path.clone()).collect();
        let output = SsTable {
            generation,
            path: gen_folder_name,
        };
        let new_manifest = self
            .manifest_store
            .commit_update(epoch, |current| {
                let mut sstables: Vec<SsTable> = current
                    .sstables
                    .iter()
                    .filter(|s| !merged_paths.contains(&s.path))
                    .cloned()
                    .collect();
                sstables.push(output.clone());
                sstables.sort_by_key(|s| s.generation);
                ShardManifest {
                    version: current.version + 1,
                    sstables,
                    ..current.clone()
                }
            })
            .await?;
        self.publish_manifest(&new_manifest).await;
        stage("commit");
        info!(
            "Compacted shard {} into generation {} (manifest version {})",
            self.shard_id, generation, new_manifest.version
        );
        Ok(Some(CompactionResult {
            merged,
            output,
            rows,
            stages,
        }))
    }

    /// Rows in one flushed generation. Generations never change once
    /// written, and the session caches their manifests, so this is a cached
    /// read after the first.
    async fn generation_rows(&self, sstable: &SsTable) -> Result<u64> {
        let uri = format!(
            "{}/_mem_wal/{}/{}",
            self.base_uri.trim_end_matches('/'),
            self.shard_id,
            sstable.path
        );
        Ok(self.open_generation(&uri).await?.count_rows(None).await? as u64)
    }

    /// Whether any of `sstables` holds a delete marker.
    async fn holds_tombstones(&self, sstables: &[SsTable]) -> Result<bool> {
        use crate::dataset::mem_wal::TOMBSTONE;
        use futures::{StreamExt, TryStreamExt};
        let mut held = futures::stream::iter(sstables.to_vec())
            .map(|sstable: SsTable| async move {
                let uri = format!(
                    "{}/_mem_wal/{}/{}",
                    self.base_uri.trim_end_matches('/'),
                    self.shard_id,
                    sstable.path
                );
                let dataset = self.open_generation(&uri).await?;
                if dataset.schema().field(TOMBSTONE).is_none() {
                    return Ok(false);
                }
                Ok::<bool, Error>(
                    dataset
                        .count_rows(Some(format!("{TOMBSTONE} = true")))
                        .await?
                        > 0,
                )
            })
            .buffer_unordered(GENERATION_OPENS_IN_FLIGHT);
        while let Some(holds) = held.try_next().await? {
            if holds {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Row counts of `sstables`, in order, opening several at once.
    async fn generations_rows(&self, sstables: &[SsTable]) -> Result<Vec<u64>> {
        use futures::{StreamExt, TryStreamExt};
        futures::stream::iter(sstables.to_vec())
            .map(|sstable: SsTable| async move { self.generation_rows(&sstable).await })
            .buffered(GENERATION_OPENS_IN_FLIGHT)
            .try_collect()
            .await
    }

    /// The generations one compaction should merge, oldest first, or `None`
    /// when no tier is full.
    ///
    /// Generations are sized in tiers that grow by `fanout`: a generation of
    /// `r` rows sits in tier `floor(log_fanout(r))`. A generation whose tier
    /// could not merge without exceeding [`MAX_COMPACTION_ROWS`] is finished
    /// and is never merged again; reads fan out over those, a few per
    /// billion rows. The finished generations split the rest into stretches,
    /// and each stretch is tiered on its own, newest stretch first: the
    /// candidates for tier `t` are the stretch's newest generations, back to
    /// the first one above tier `t`. A run is therefore always contiguous, so
    /// the merged generation can take its newest input's number, and a small
    /// generation (a memtable that rotated on age) is merged along with the
    /// larger ones around it rather than splitting them. The lowest tier
    /// with at least `fanout` generations of its own size among its
    /// candidates is merged.
    ///
    /// Merging only a tier, rather than everything, is what keeps compaction
    /// from rewriting the whole table each time: a row is rewritten once per
    /// tier it passes through, a handful of times over its life, instead of
    /// once per compaction.
    ///
    /// Runs used to be taken only from the newest end of the whole table.
    /// A run too large to merge whole gives up its older members, and the
    /// merge it does make is usually finished, so those older members ended
    /// up behind a finished generation where no run could reach them: a
    /// bulk load left 895 generations of 1.5M rows that were never merged.
    async fn select_tier(&self, all: &[SsTable], fanout: usize) -> Result<Option<Vec<SsTable>>> {
        let rows = self.generations_rows(all).await?;
        Ok(select_tier_run(&rows, fanout).map(|run| all[run].to_vec()))
    }

    pub(crate) async fn delete_generations(&self, sstables: &[SsTable]) -> Result<()> {
        use futures::{StreamExt, TryStreamExt};
        for sstable in sstables {
            let prefix =
                crate::dataset::mem_wal::util::shard_base_path(&self.base_path, &self.shard_id)
                    .join(sstable.path.as_str());
            let objects: Vec<_> = self
                .object_store
                .inner
                .list(Some(&prefix))
                .try_collect()
                .await
                .map_err(|e| Error::io(format!("list {prefix}: {e}")))?;
            let paths = objects
                .into_iter()
                .map(|o| Ok(o.location))
                .collect::<Vec<_>>();
            let mut deleted = self
                .object_store
                .inner
                .delete_stream(futures::stream::iter(paths).boxed());
            while let Some(result) = deleted.next().await {
                match result {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => warn!("could not delete in {prefix}: {e}"),
                }
            }
        }
        Ok(())
    }

    /// Delete generation directories that no manifest names: a merge or a
    /// flush cancelled before it committed, or a merged generation whose
    /// deferred delete was lost to a restart. A flush or merge writes its
    /// directory before committing it, so a directory counts as abandoned
    /// only once its newest object is `min_age` old, which must be longer
    /// than any flush or merge spends between its last write and its commit.
    pub(crate) async fn delete_orphan_generations(
        &self,
        min_age: std::time::Duration,
    ) -> Result<OrphanSweep> {
        use futures::{StreamExt, TryStreamExt};
        let Some(manifest) = self.manifest_store.read_latest().await? else {
            return Ok(OrphanSweep::default());
        };
        let live: std::collections::HashSet<&str> =
            manifest.sstables.iter().map(|s| s.path.as_str()).collect();
        let shard = crate::dataset::mem_wal::util::shard_base_path(&self.base_path, &self.shard_id);
        let listing = self
            .object_store
            .inner
            .list_with_delimiter(Some(&shard))
            .await
            .map_err(|e| Error::io(format!("list {shard}: {e}")))?;
        let cutoff = chrono::Utc::now()
            - chrono::Duration::from_std(min_age).unwrap_or(chrono::Duration::MAX);
        let mut swept = OrphanSweep::default();
        for dir in listing.common_prefixes {
            let Some(name) = dir.filename() else { continue };
            if !name.contains("_gen_") || live.contains(name) {
                continue;
            }
            let objects: Vec<_> = self
                .object_store
                .inner
                .list(Some(&dir))
                .try_collect()
                .await
                .map_err(|e| Error::io(format!("list {dir}: {e}")))?;
            if objects.iter().any(|o| o.last_modified > cutoff) {
                continue;
            }
            let bytes: u64 = objects.iter().map(|o| o.size).sum();
            let paths = objects
                .into_iter()
                .map(|o| Ok(o.location))
                .collect::<Vec<_>>();
            let mut deleted = self
                .object_store
                .inner
                .delete_stream(futures::stream::iter(paths).boxed());
            let mut failed = false;
            while let Some(result) = deleted.next().await {
                match result {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => {
                        warn!("could not delete orphaned generation {dir}: {e}");
                        failed = true;
                    }
                }
            }
            if !failed {
                swept.generations += 1;
                swept.bytes += bytes;
            }
        }
        Ok(swept)
    }

    async fn update_manifest(
        &self,
        epoch: u64,
        generation: u64,
        gen_path: &str,
        covered_wal_entry_position: u64,
    ) -> Result<ShardManifest> {
        let gen_path = gen_path.to_string();

        let manifest = self
            .manifest_store
            .commit_update(epoch, |current| {
                let mut sstables = current.sstables.clone();
                sstables.push(SsTable {
                    generation,
                    path: gen_path.clone(),
                });

                ShardManifest {
                    version: current.version + 1,
                    replay_after_wal_entry_position: covered_wal_entry_position,
                    wal_entry_position_last_seen: current
                        .wal_entry_position_last_seen
                        .max(covered_wal_entry_position),
                    current_generation: generation + 1,
                    sstables,
                    ..current.clone()
                }
            })
            .await?;
        self.publish_manifest(&manifest).await;
        if let Some(backend) = &self.wal_backend {
            backend
                .checkpointed(self.shard_id, manifest.replay_after_wal_entry_position)
                .await;
        }
        Ok(manifest)
    }
}

/// The indexes of the generations one tiered compaction should merge, given
/// each generation's rows oldest first. See `MemTableFlusher::select_tier`.
fn select_tier_run(rows: &[u64], fanout: usize) -> Option<std::ops::Range<usize>> {
    let fanout = fanout.max(2);
    let fanout_f = fanout as f64;
    let tier = |r: u64| -> u32 { ((r.max(1) as f64).ln() / fanout_f.ln()).floor() as u32 };
    let finished = |r: u64| r.saturating_mul(fanout as u64) > MAX_COMPACTION_ROWS;
    let mut stretch_end = rows.len();
    while stretch_end > 0 {
        let mut stretch_start = stretch_end;
        while stretch_start > 0 && !finished(rows[stretch_start - 1]) {
            stretch_start -= 1;
        }
        if let Some(run) = select_in_stretch(&rows[stretch_start..stretch_end], fanout, &tier) {
            return Some(stretch_start + run.start..stretch_start + run.end);
        }
        // Skip this stretch and the finished generations below it.
        stretch_end = stretch_start;
        while stretch_end > 0 && finished(rows[stretch_end - 1]) {
            stretch_end -= 1;
        }
    }
    None
}

/// The run to merge within one stretch of unfinished generations, as
/// indexes into the stretch.
fn select_in_stretch(
    rows: &[u64],
    fanout: usize,
    tier: &impl Fn(u64) -> u32,
) -> Option<std::ops::Range<usize>> {
    let top = rows.iter().map(|&r| tier(r)).max()?;
    for t in 0..=top {
        // Newest generations back to the first one above tier `t`.
        let mut start = rows.len();
        while start > 0 && tier(rows[start - 1]) <= t {
            start -= 1;
        }
        let run = start..rows.len();
        // A tier is full when `fanout` of its own generations are in the
        // run; smaller ones ride along. Counting the smaller ones too would
        // rewrite a large generation every time a few flushes landed after
        // it. Far more stragglers than that, spread over tiers that never
        // fill, are merged anyway so reads stay narrow.
        let own = rows[run.clone()].iter().filter(|&&r| tier(r) == t).count();
        if own < fanout && run.len() < fanout * 4 {
            continue;
        }
        let total: u64 = rows[run.clone()].iter().sum();
        if total > MAX_COMPACTION_ROWS {
            // Too large to merge whole: take the newest members that fit,
            // which keeps the run contiguous. The older members stay in this
            // stretch, behind the merge, and are merged by a later pass.
            let mut take = 0;
            let mut sum = 0u64;
            for &r in rows[run.clone()].iter().rev() {
                if sum + r > MAX_COMPACTION_ROWS {
                    break;
                }
                sum += r;
                take += 1;
            }
            if take < 2 {
                continue;
            }
            return Some(rows.len() - take..rows.len());
        }
        return Some(run);
    }
    None
}

/// Message driving the background memtable-flush task.
pub enum TriggerMemTableFlush {
    /// Flush a frozen memtable to Lance storage.
    Flush {
        /// The frozen memtable to flush.
        memtable: Arc<MemTable>,
        /// Optional channel to notify when flush completes.
        done: Option<tokio::sync::oneshot::Sender<Result<FlushResult>>>,
    },
    /// Periodic tick: evict frozen memtables whose post-flush grace has elapsed.
    SweepExpired,
}

impl std::fmt::Debug for TriggerMemTableFlush {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flush { memtable, done } => f
                .debug_struct("TriggerMemTableFlush::Flush")
                .field("memtable_gen", &memtable.generation())
                .field("memtable_rows", &memtable.row_count())
                .field("has_done", &done.is_some())
                .finish(),
            Self::SweepExpired => f.write_str("TriggerMemTableFlush::SweepExpired"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use lance_index::scalar::inverted::INVERTED_INDEX_VERSION_V2;
    use std::sync::Arc;
    use tempfile::TempDir;

    #[test]
    fn tier_runs_reach_generations_behind_a_finished_one() {
        const M: u64 = 1_000_000;
        // A bulk load's leftovers: small generations behind a finished
        // merge, then a few new flushes too few to fill a tier.
        let mut rows = vec![1_500_000; 100];
        rows.push(125 * M);
        rows.extend([1_500_000; 3]);
        let run = select_tier_run(&rows, 8).expect("the older stretch is full");
        // The newest members of the older stretch that fit in one merge.
        assert_eq!(run.end, 100);
        assert_eq!(run.len(), 85);
        assert!(rows[run].iter().sum::<u64>() <= MAX_COMPACTION_ROWS);

        // Once those are merged, the 15 left behind them still merge.
        let mut rows = vec![1_500_000; 15];
        rows.push(127_500_000);
        rows.push(125 * M);
        rows.extend([1_500_000; 3]);
        assert_eq!(select_tier_run(&rows, 8), Some(0..15));
    }

    #[test]
    fn tier_runs_prefer_the_newest_stretch_and_skip_short_ones() {
        let small = 1_500_000;
        // Newest stretch is full: it merges first.
        let mut rows = vec![small; 10];
        rows.push(100_000_000);
        rows.extend([small; 8]);
        assert_eq!(select_tier_run(&rows, 8), Some(11..19));
        // A stretch below the tier's fanout is left alone.
        let rows = vec![small, small, 100_000_000, small];
        assert_eq!(select_tier_run(&rows, 8), None);
        // Only finished generations: nothing to do.
        assert_eq!(select_tier_run(&[100_000_000, 120_000_000], 8), None);
        assert_eq!(select_tier_run(&[], 8), None);
    }

    async fn create_local_store() -> (Arc<ObjectStore>, Path, String, TempDir) {
        let temp_dir = tempfile::tempdir().unwrap();
        let uri = format!("file://{}", temp_dir.path().display());
        let (store, path) = ObjectStore::from_uri(&uri).await.unwrap();
        (store, path, uri, temp_dir)
    }

    fn create_test_schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    /// Schema with `id` marked as the unenforced primary key, so the flush
    /// computes a within-generation deletion vector.
    fn create_pk_schema() -> Arc<ArrowSchema> {
        let mut id_metadata = std::collections::HashMap::new();
        id_metadata.insert(
            "lance-schema:unenforced-primary-key".to_string(),
            "true".to_string(),
        );
        let id_field = Field::new("id", DataType::Int32, false).with_metadata(id_metadata);
        Arc::new(ArrowSchema::new(vec![
            id_field,
            Field::new("name", DataType::Utf8, true),
        ]))
    }

    fn create_test_batch(schema: &ArrowSchema, num_rows: usize) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![
                Arc::new(Int32Array::from_iter_values(0..num_rows as i32)),
                Arc::new(StringArray::from_iter_values(
                    (0..num_rows).map(|i| format!("name_{}", i)),
                )),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_flusher_requires_wal_flush() {
        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let schema = create_test_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();
        memtable
            .insert(create_test_batch(&schema, 10))
            .await
            .unwrap();

        // Nothing is durable yet, so the L0 flush must refuse.
        let durable = 0;
        assert!(!memtable.all_flushed_to_wal(durable));

        let flusher = MemTableFlusher::new(store, base_path, base_uri, shard_id, manifest_store);
        let result = flusher.flush(&memtable, epoch, 0, 0).await;

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("unflushed fragments")
        );
    }

    #[tokio::test]
    async fn test_flusher_empty_memtable() {
        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let schema = create_test_schema();
        let memtable = MemTable::new(schema, 1, vec![]).unwrap();

        let flusher = MemTableFlusher::new(store, base_path, base_uri, shard_id, manifest_store);
        let result = flusher.flush(&memtable, epoch, 0, 0).await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("empty MemTable"));
    }

    #[tokio::test]
    async fn test_flusher_success() {
        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let schema = create_test_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();
        let frag_id = memtable
            .insert(create_test_batch(&schema, 10))
            .await
            .unwrap();

        // Simulate WAL flush
        let durable = frag_id + 1;
        assert!(memtable.all_flushed_to_wal(durable));

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path,
            base_uri,
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher.flush(&memtable, epoch, 1, durable).await.unwrap();

        assert_eq!(result.sstable.generation, 1);
        assert_eq!(result.rows_flushed, 10);
        assert_eq!(result.covered_wal_entry_position, 1);

        // Verify manifest was updated
        let updated_manifest = manifest_store.read_latest().await.unwrap().unwrap();
        assert_eq!(updated_manifest.version, 2);
        assert_eq!(updated_manifest.replay_after_wal_entry_position, 1);
        assert_eq!(updated_manifest.current_generation, 2);
        assert_eq!(updated_manifest.sstables.len(), 1);
    }

    /// A `SsTableWarmer` that counts calls and optionally fails.
    #[derive(Debug)]
    struct CountingWarmer {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }

    #[async_trait::async_trait]
    impl SsTableWarmer for CountingWarmer {
        async fn warm(&self, _path: &str) -> Result<()> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                Err(Error::io("simulated warm failure".to_string()))
            } else {
                Ok(())
            }
        }
    }

    /// Warming is a best-effort optimization, never a commit gate: a warmer that
    /// errors pre-commit must still let the flush commit the generation. The
    /// warm fires exactly once on the pre-commit path.
    #[tokio::test]
    async fn test_flusher_commits_when_warm_fails() {
        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let schema = create_test_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();
        let frag_id = memtable
            .insert(create_test_batch(&schema, 10))
            .await
            .unwrap();
        let durable = frag_id + 1;

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let warmer: Arc<dyn SsTableWarmer> = Arc::new(CountingWarmer {
            calls: calls.clone(),
            fail: true,
        });

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path,
            base_uri,
            shard_id,
            manifest_store.clone(),
        )
        .with_warmer(Some(warmer));
        // Flush must succeed despite the warmer erroring.
        let result = flusher.flush(&memtable, epoch, 1, durable).await.unwrap();

        assert_eq!(result.sstable.generation, 1);
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "pre-commit warm fires exactly once"
        );
        let updated = manifest_store.read_latest().await.unwrap().unwrap();
        assert_eq!(
            updated.sstables.len(),
            1,
            "generation still committed after a failed warm"
        );
    }

    /// Flushing a generation with within-generation duplicate PKs writes a
    /// deletion vector so the SSTable dataset exposes newest-per-PK on scan.
    #[tokio::test]
    async fn test_flush_writes_dedup_deletion_vector() {
        use futures::TryStreamExt;

        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let schema = create_pk_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![0]).unwrap();
        // Append order (newest last): id=1 a->a2, id=2 b, id=3 c->c2.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 1, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "a2", "c2"])),
            ],
        )
        .unwrap();
        let frag_id = memtable.insert(batch).await.unwrap();
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path,
            base_uri.clone(),
            shard_id,
            manifest_store,
        );
        let result = flusher.flush(&memtable, epoch, 1, durable).await.unwrap();
        assert_eq!(result.rows_flushed, 5, "all physical rows are written");

        // Scanning the SSTable must honor the deletion vector and
        // return only the newest version of each PK.
        let gen_uri = format!(
            "{}/_mem_wal/{}/{}",
            base_uri.trim_end_matches('/'),
            shard_id,
            result.sstable.path
        );
        let dataset = Dataset::open(&gen_uri).await.unwrap();
        let batches: Vec<RecordBatch> = dataset
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        let mut rows = std::collections::HashMap::new();
        for b in &batches {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let names = b
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                rows.insert(ids.value(i), names.value(i).to_string());
            }
        }

        assert_eq!(
            rows.len(),
            3,
            "deletion vector should leave newest-per-PK, got {:?}",
            rows
        );
        assert_eq!(rows.get(&1), Some(&"a2".to_string()));
        assert_eq!(rows.get(&2), Some(&"b".to_string()));
        assert_eq!(rows.get(&3), Some(&"c2".to_string()));
    }

    /// Flushing a memtable with a primary-key index writes a standalone sidecar
    /// BTree at `{gen}/_pk_index` that the block-list can reopen by path and
    /// probe by value — including for a within-gen-superseded PK (existence,
    /// not visibility).
    #[tokio::test]
    async fn sstable_pk_index_sidecar_is_probeable() {
        use lance_core::cache::LanceCache;
        use lance_index::metrics::NoOpMetricsCollector;
        use lance_index::registry::IndexPluginRegistry;
        use lance_index::scalar::lance_format::LanceIndexStore;
        use lance_index::scalar::{SargableQuery, SearchResult};

        use super::super::super::index::IndexStore;
        use crate::dataset::mem_wal::util::pk_index_path;
        use datafusion::common::ScalarValue;

        let (store, base_path, _base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        // Primary-key index on `id`, no user indexes.
        let schema = create_pk_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![0]).unwrap();
        let mut registry = IndexStore::new();
        registry.enable_pk_index(&[("id".to_string(), 0)]);
        memtable.set_indexes(registry);

        // id=1 updated in-gen (a -> a2); id=2 unique.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 1])),
                Arc::new(StringArray::from(vec!["a", "b", "a2"])),
            ],
        )
        .unwrap();
        let frag_id = memtable.insert(batch).await.unwrap();
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            _base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher
            .flush_with_indexes(&memtable, epoch, &[], 1, durable)
            .await
            .unwrap();

        // Reopen the sidecar directly by path (the block-list's route).
        let gen_path = base_path
            .clone()
            .join("_mem_wal")
            .join(shard_id.to_string())
            .join(result.sstable.path.as_str());
        let index_store = Arc::new(LanceIndexStore::new(
            store.clone(),
            pk_index_path(&gen_path),
            Arc::new(LanceCache::no_cache()),
        ));
        let registry = IndexPluginRegistry::with_default_plugins();
        let plugin = registry.get_plugin_by_name("BTree").unwrap();
        let details =
            prost_types::Any::from_msg(&lance_index::pbold::BTreeIndexDetails::default()).unwrap();
        let index = plugin
            .load_index(index_store, &details, None, &LanceCache::no_cache())
            .await
            .unwrap();

        let contains = |id: i32| {
            let index = index.clone();
            async move {
                let result = index
                    .search(
                        &SargableQuery::Equals(ScalarValue::Int32(Some(id))),
                        &NoOpMetricsCollector,
                    )
                    .await
                    .unwrap();
                match result {
                    SearchResult::Exact(s) | SearchResult::AtMost(s) | SearchResult::AtLeast(s) => {
                        !s.is_empty()
                    }
                }
            }
        };
        // Both PKs present (id=1 even though its first version was superseded);
        // an absent PK is not.
        assert!(contains(1).await);
        assert!(contains(2).await);
        assert!(!contains(99).await);
    }

    /// Regression: production dispatches a PK-only flush (a primary key, no
    /// secondary index) to `flush`, not `flush_with_indexes`. `flush` must still
    /// write the PK dedup sidecar, otherwise cross-generation dedup fails with
    /// `page_lookup.lance not found`.
    #[tokio::test]
    async fn plain_flush_writes_pk_sidecar() {
        use lance_core::cache::LanceCache;
        use lance_index::metrics::NoOpMetricsCollector;
        use lance_index::registry::IndexPluginRegistry;
        use lance_index::scalar::lance_format::LanceIndexStore;
        use lance_index::scalar::{SargableQuery, SearchResult};

        use super::super::super::index::IndexStore;
        use crate::dataset::mem_wal::util::pk_index_path;
        use datafusion::common::ScalarValue;

        let (store, base_path, _base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        // Primary-key index on `id`, no user indexes.
        let schema = create_pk_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![0]).unwrap();
        let mut registry = IndexStore::new();
        registry.enable_pk_index(&[("id".to_string(), 0)]);
        memtable.set_indexes(registry);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();
        let frag_id = memtable.insert(batch).await.unwrap();
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            _base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        // The plain-flush path — what the writer dispatches to with no indexes.
        let result = flusher.flush(&memtable, epoch, 1, durable).await.unwrap();

        let gen_path = base_path
            .clone()
            .join("_mem_wal")
            .join(shard_id.to_string())
            .join(result.sstable.path.as_str());
        let index_store = Arc::new(LanceIndexStore::new(
            store.clone(),
            pk_index_path(&gen_path),
            Arc::new(LanceCache::no_cache()),
        ));
        let registry = IndexPluginRegistry::with_default_plugins();
        let plugin = registry.get_plugin_by_name("BTree").unwrap();
        let details =
            prost_types::Any::from_msg(&lance_index::pbold::BTreeIndexDetails::default()).unwrap();
        let index = plugin
            .load_index(index_store, &details, None, &LanceCache::no_cache())
            .await
            .unwrap();

        let contains = |id: i32| {
            let index = index.clone();
            async move {
                let result = index
                    .search(
                        &SargableQuery::Equals(ScalarValue::Int32(Some(id))),
                        &NoOpMetricsCollector,
                    )
                    .await
                    .unwrap();
                match result {
                    SearchResult::Exact(s) | SearchResult::AtMost(s) | SearchResult::AtLeast(s) => {
                        !s.is_empty()
                    }
                }
            }
        };
        assert!(contains(1).await);
        assert!(contains(2).await);
        assert!(!contains(99).await);
    }

    /// Covers `finalize_generation` writing both a deletion vector *and*
    /// indexes into the same manifest — the deletion-only and index-only
    /// paths are exercised by sibling tests.
    #[tokio::test]
    async fn test_flush_with_indexes_and_dedup_deletion_vector() {
        use super::super::super::index::{BTreeIndexConfig, IndexStore};
        use crate::index::DatasetIndexExt;
        use futures::TryStreamExt;

        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        // BTree on the non-PK `name` column so the index sees the dedup set.
        let index_configs = vec![MemIndexConfig::BTree(BTreeIndexConfig {
            name: "name_btree".to_string(),
            field_id: 1,
            column: "name".to_string(),
        })];

        let schema = create_pk_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![0]).unwrap();
        let registry = IndexStore::from_configs(&index_configs, 100_000, 1_000).unwrap();
        memtable.set_indexes(registry);

        // Duplicate PKs in append order: id=1 a->a2, id=2 b, id=3 c->c2.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3, 1, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "a2", "c2"])),
            ],
        )
        .unwrap();
        let frag_id = memtable.insert(batch).await.unwrap();
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher
            .flush_with_indexes(&memtable, epoch, &index_configs, 1, durable)
            .await
            .unwrap();
        assert_eq!(result.rows_flushed, 5, "all physical rows are written");

        let gen_uri = format!(
            "{}/_mem_wal/{}/{}",
            base_uri.trim_end_matches('/'),
            shard_id,
            result.sstable.path
        );
        let dataset = Dataset::open(&gen_uri).await.unwrap();
        assert_eq!(
            dataset.version().version,
            1,
            "SSTable dataset must be a single-version dataset"
        );

        // Index half of the combined manifest.
        let indices = dataset.load_indices().await.unwrap();
        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].name, "name_btree");

        // Deletion-vector half: scan returns newest-per-PK.
        let batches: Vec<RecordBatch> = dataset
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut rows = std::collections::HashMap::new();
        for b in &batches {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let names = b
                .column_by_name("name")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                rows.insert(ids.value(i), names.value(i).to_string());
            }
        }
        assert_eq!(
            rows.len(),
            3,
            "deletion vector should leave newest-per-PK, got {:?}",
            rows
        );
        assert_eq!(rows.get(&1), Some(&"a2".to_string()));
        assert_eq!(rows.get(&2), Some(&"b".to_string()));
        assert_eq!(rows.get(&3), Some(&"c2".to_string()));

        // The BTree on `name` must not surface a stale value: a hit for the
        // pre-update "a" would mean the indexed path ignored the deletion
        // vector.
        let stale_hits = dataset
            .scan()
            .filter("name = 'a'")
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(
            stale_hits.num_rows(),
            0,
            "older name 'a' for id=1 must be filtered out by the deletion vector"
        );
        let fresh_hits = dataset
            .scan()
            .filter("name = 'a2'")
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(fresh_hits.num_rows(), 1);
    }

    #[tokio::test]
    async fn test_flusher_with_btree_index() {
        use super::super::super::index::{BTreeIndexConfig, IndexStore};
        use crate::index::DatasetIndexExt;

        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        // Create index config for the 'id' column (field_id = 0)
        let index_configs = vec![MemIndexConfig::BTree(BTreeIndexConfig {
            name: "id_btree".to_string(),
            field_id: 0,
            column: "id".to_string(),
        })];

        let schema = create_test_schema();
        let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();

        // Set up in-memory index registry so preprocessed data path is used
        let registry = IndexStore::from_configs(&index_configs, 100_000, 1_000).unwrap();
        memtable.set_indexes(registry);

        let frag_id = memtable
            .insert(create_test_batch(&schema, 10))
            .await
            .unwrap();

        // Simulate WAL flush
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher
            .flush_with_indexes(&memtable, epoch, &index_configs, 1, durable)
            .await
            .unwrap();

        assert_eq!(result.sstable.generation, 1);
        assert_eq!(result.rows_flushed, 10);

        // Verify the SSTable dataset is a single-version dataset with the BTree index
        let gen_uri = format!("{}/_mem_wal/{}/{}", base_uri, shard_id, result.sstable.path);
        let dataset = Dataset::open(&gen_uri).await.unwrap();
        assert_eq!(
            dataset.version().version,
            1,
            "SSTable dataset must be a single-version dataset"
        );
        let indices = dataset.load_indices().await.unwrap();

        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].name, "id_btree");

        // Verify query results are correct
        // The test data has ids 0-9, so querying for id = 5 should return 1 row
        let batch = dataset
            .scan()
            .filter("id = 5")
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        assert_eq!(id_col.value(0), 5);

        // Verify the query plan uses the BTree index
        let mut scan = dataset.scan();
        scan.filter("id = 5").unwrap();
        scan.prefilter(true);
        let plan = scan.create_plan().await.unwrap();
        crate::utils::test::assert_plan_node_equals(
            plan,
            "LanceRead: ...full_filter=id = Int32(5)...
  ScalarIndexQuery: query=[id = 5]@id_btree(BTree)",
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_flusher_with_hnsw_index() {
        use super::super::super::index::IndexStore;
        use crate::index::DatasetIndexExt;
        use arrow_array::{FixedSizeListArray, Float32Array};
        use lance_linalg::distance::DistanceType;

        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        let vector_dim = 8;
        let num_vectors = 300;

        let vector_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vector",
                DataType::FixedSizeList(
                    Arc::new(Field::new("item", DataType::Float32, false)),
                    vector_dim as i32,
                ),
                false,
            ),
        ]));

        // Generate random-ish vectors.
        let vectors: Vec<f32> = (0..num_vectors * vector_dim)
            .map(|i| ((i as f32 * 0.1).sin() + (i as f32 * 0.05).cos()) * 0.5)
            .collect();
        let vectors_array = Float32Array::from(vectors);

        // Create HNSW index config (field_id = 1 for vector column)
        let index_configs = vec![MemIndexConfig::hnsw(
            "vector_hnsw".to_string(),
            1,
            "vector".to_string(),
            DistanceType::L2,
        )];

        let mut memtable = MemTable::new(vector_schema.clone(), 1, vec![]).unwrap();
        let registry = IndexStore::from_configs(&index_configs, num_vectors, 100).unwrap();
        memtable.set_indexes(registry);

        // Create test batch with vectors
        let ids = Int32Array::from_iter_values(0..num_vectors as i32);
        // Use the field from the schema to ensure nullability matches
        let inner_field = Arc::new(Field::new("item", DataType::Float32, false));
        let vectors_fsl_data = FixedSizeListArray::try_new(
            inner_field,
            vector_dim as i32,
            Arc::new(vectors_array),
            None,
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            vector_schema.clone(),
            vec![Arc::new(ids), Arc::new(vectors_fsl_data)],
        )
        .unwrap();

        let frag_id = memtable.insert(batch).await.unwrap();

        // Simulate WAL flush
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher
            .flush_with_indexes(&memtable, epoch, &index_configs, 1, durable)
            .await
            .unwrap();

        assert_eq!(result.sstable.generation, 1);
        assert_eq!(result.rows_flushed, num_vectors);

        // Verify the SSTable dataset is a single-version dataset with the HNSW index
        let gen_uri = format!("{}/_mem_wal/{}/{}", base_uri, shard_id, result.sstable.path);
        let dataset = Dataset::open(&gen_uri).await.unwrap();
        assert_eq!(
            dataset.version().version,
            1,
            "SSTable dataset must be a single-version dataset"
        );
        let indices = dataset.load_indices().await.unwrap();

        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].name, "vector_hnsw");

        // End-to-end query: pick a row from the SSTable dataset, query for
        // it, and verify the index path returns it as the nearest neighbor.
        // This exercises the on-disk HNSW + SQ8 format including the IVF
        // partition routing and the storage_metadata ScalarQuantizationMetadata
        // deserialization.
        let scanned: Vec<RecordBatch> = {
            use futures::TryStreamExt;
            dataset
                .scan()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap()
        };
        let total_scanned: usize = scanned.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_scanned, num_vectors);

        // Query with the first vector in the dataset; it must come back as
        // the nearest neighbor with distance ~0.
        let first_vec_values: Vec<f32> = (0..vector_dim)
            .map(|i| ((i as f32 * 0.1).sin() + (i as f32 * 0.05).cos()) * 0.5)
            .collect();
        let query = Float32Array::from(first_vec_values);
        let mut scan = dataset.scan();
        scan.nearest("vector", &query, 5).unwrap();
        scan.fast_search();
        let batch = scan.try_into_batch().await.unwrap();
        assert!(batch.num_rows() > 0, "query returned no rows");
        let dist_col = batch
            .column_by_name("_distance")
            .expect("_distance column missing")
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(
            dist_col.value(0) < 1e-3,
            "expected near-zero distance for self-match, got {}",
            dist_col.value(0)
        );

        // Verify the query plan uses the HNSW vector index
        let mut scan = dataset.scan();
        scan.nearest("vector", &query, 5).unwrap();
        scan.fast_search();
        let plan = scan.create_plan().await.unwrap();
        let plan_str = format!(
            "{}",
            datafusion::physical_plan::displayable(plan.as_ref()).indent(true)
        );
        assert!(
            plan_str.contains("ANNSubIndex: name=vector_hnsw, k=5"),
            "query plan must use HNSW index, got: {plan_str}"
        );
        assert!(
            plan_str.contains("ANNIvfPartition:"),
            "query plan must use IVF partition, got: {plan_str}"
        );
    }

    #[tokio::test]
    async fn test_flusher_with_fts_index() {
        use super::super::super::index::{FtsIndexConfig, IndexStore};
        use crate::index::DatasetIndexExt;
        use arrow_array::StringArray;
        use arrow_schema::{DataType, Field, Schema as ArrowSchema};
        use std::sync::Arc;

        let (store, base_path, base_uri, _temp_dir) = create_local_store().await;
        let shard_id = Uuid::new_v4();
        let manifest_store = Arc::new(ShardManifestStore::new(
            store.clone(),
            &base_path,
            shard_id,
            2,
        ));

        // Claim shard
        let (epoch, _manifest) = manifest_store.claim_epoch(0).await.unwrap();

        // Create schema with text column
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("text", DataType::Utf8, true),
        ]));

        // Create FTS index config (field_id = 1 for text column)
        let index_configs = vec![MemIndexConfig::Fts(FtsIndexConfig::new(
            "text_fts".to_string(),
            1,
            "text".to_string(),
        ))];

        let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();

        // Set up in-memory index registry
        let registry = IndexStore::from_configs(&index_configs, 100_000, 1_000).unwrap();
        memtable.set_indexes(registry);

        // Create test batch with text data
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![
                    "hello world",
                    "quick brown fox",
                    "lazy dog jumps",
                ])),
            ],
        )
        .unwrap();

        let frag_id = memtable.insert(batch).await.unwrap();

        // Simulate WAL flush
        let durable = frag_id + 1;

        let flusher = MemTableFlusher::new(
            store.clone(),
            base_path.clone(),
            base_uri.clone(),
            shard_id,
            manifest_store.clone(),
        );
        let result = flusher
            .flush_with_indexes(&memtable, epoch, &index_configs, 1, durable)
            .await
            .unwrap();

        assert_eq!(result.sstable.generation, 1);
        assert_eq!(result.rows_flushed, 3);

        // Verify the SSTable dataset is a single-version dataset with the FTS index
        let gen_uri = format!("{}/_mem_wal/{}/{}", base_uri, shard_id, result.sstable.path);
        let dataset = Dataset::open(&gen_uri).await.unwrap();
        assert_eq!(
            dataset.version().version,
            1,
            "SSTable dataset must be a single-version dataset"
        );
        let indices = dataset.load_indices().await.unwrap();

        assert_eq!(indices.len(), 1);
        assert_eq!(indices[0].name, "text_fts");
        assert_eq!(indices[0].index_version, INVERTED_INDEX_VERSION_V2 as i32);

        // Verify FTS query returns correct results
        // Searching for "hello" should find the first document
        use lance_index::scalar::FullTextSearchQuery;
        let batch = dataset
            .scan()
            .full_text_search(FullTextSearchQuery::new("hello".to_owned()))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        assert_eq!(
            id_col.value(0),
            1,
            "Should find document with 'hello world'"
        );

        // Searching for "fox" should find the second document
        let batch = dataset
            .scan()
            .full_text_search(FullTextSearchQuery::new("fox".to_owned()))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        assert_eq!(
            id_col.value(0),
            2,
            "Should find document with 'quick brown fox'"
        );

        // Verify the query plan uses the FTS index
        let mut scan = dataset.scan();
        scan.full_text_search(FullTextSearchQuery::new("hello".to_owned()))
            .unwrap();
        let plan = scan.create_plan().await.unwrap();
        crate::utils::test::assert_plan_node_equals(
            plan,
            "ProjectionExec: expr=[id@2 as id, text@3 as text, _score@1 as _score]
  LanceRead: ..., source=stream(_rowid)
    MatchQuery: column=text, query=[hello]",
        )
        .await
        .unwrap();
    }
}
