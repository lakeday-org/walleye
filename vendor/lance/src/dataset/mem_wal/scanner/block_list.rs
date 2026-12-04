// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Per-source block-list construction for LSM vector search.
//!
//! A generation's membership is a [`GenMembership`]: in-memory generations
//! (active / frozen) are probed by value against their maintained primary-key
//! index (no per-query set), while SSTables are probed against their
//! standalone on-disk PK BTree (the sidecar written at flush, opened by path).
//! Probing is batched — [`GenMembership::contains_keys`] tests a whole batch of
//! keys per generation in one pass. Each source gets a `Vec<GenMembership>` of
//! the newer generations (`NEWER(G)`; base: all of them); the KNN drops a
//! candidate whose PK any of them contains (see
//! [`super::exec::PkBlockFilterExec`]).
//!
//! Cross-generation only: within-gen dups collapse via the global dedup's
//! `(generation, freshness)` tiebreaker.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use arrow_array::Array;
use datafusion::common::ScalarValue;
use futures::TryStreamExt;
use lance_core::utils::bloomfilter::sbbf::Sbbf;
use lance_core::{Error, Result};

use lance_index::metrics::NoOpMetricsCollector;
use lance_index::registry::IndexPluginRegistry;
use lance_index::scalar::btree::BTreeIndex;
use lance_index::scalar::lance_format::LanceIndexStore;
use lance_index::scalar::{
    IndexStore as ScalarIndexStore, SargableQuery, ScalarIndex, SearchResult,
};
use uuid::Uuid;

use super::data_source::{FreshTierWatermark, LsmDataSource, LsmGeneration};
use super::exec::{compute_pk_hash, validate_pk_types};
use super::sstable_cache::{DatasetCache, open_sstable};
use crate::dataset::Dataset;
use crate::dataset::mem_wal::PK_BLOOM_FILE;
use crate::dataset::mem_wal::index::encode_pk_tuple;
use crate::dataset::mem_wal::memtable::flush::{
    PK_FILTER_FILE, PkOverlap, decode_pk_bloom, empty_pk_bloom, encode_pk_bloom, generation_key,
    load_pk_overlap,
};
use crate::dataset::mem_wal::util::PK_INDEX_DIR;
use crate::dataset::mem_wal::write::{BatchStore, IndexStore};
use crate::session::Session;
use lance_io::object_store::ObjectStoreParams;

/// Default-plugin registry, used only to load the standalone PK BTree by its
/// `BTreeIndexDetails` type. Built once.
static PK_BTREE_REGISTRY: LazyLock<Arc<IndexPluginRegistry>> =
    LazyLock::new(IndexPluginRegistry::with_default_plugins);

/// One newer generation's PK membership, used to decide whether it shadows an
/// older source's row.
#[derive(Clone, Debug)]
pub enum GenMembership {
    /// Probe the in-memory memtable's primary-key index, bounded to its visible
    /// prefix (so a not-yet-visible write can't shadow an older visible copy).
    InMemory {
        index_store: Arc<IndexStore>,
        /// Inclusive visible row watermark; `None` when no rows are visible.
        max_visible_row: Option<u64>,
        /// A bloom of every visible key, when the table has a primary key.
        /// A key it rules out is not visible here, so the index lookup, which
        /// builds the key and walks the index, is skipped for it.
        bloom: Option<Arc<Sbbf>>,
    },
    /// Probe the SSTable's standalone on-disk PK BTree, after its exact key
    /// bloom when it has one.
    OnDisk {
        index: Arc<dyn ScalarIndex>,
        /// The generation's [`PK_BLOOM_FILE`], when it was written with one.
        /// A key it rules out is not in the generation, so the BTree probe,
        /// a page read per batch, is skipped for it.
        bloom: Option<Arc<Sbbf>>,
    },
}

impl GenMembership {
    /// Whether this generation visibly contains the primary `key` — the typed
    /// value for a single-column PK, the encoded `Binary` tuple for a composite
    /// one (built by [`on_disk_pk_key`]). The same key probes the in-memory
    /// BTree and the flushed on-disk BTree, which now share a key space.
    pub async fn contains(&self, key: &ScalarValue) -> Result<bool> {
        match self {
            Self::InMemory {
                index_store,
                max_visible_row,
                ..
            } => Ok(max_visible_row.is_some_and(|max| index_store.pk_contains_key(key, max))),
            Self::OnDisk { index, .. } => {
                let result = index
                    .search(&SargableQuery::Equals(key.clone()), &NoOpMetricsCollector)
                    .await
                    .map_err(|e| Error::io(e.to_string()))?;
                Ok(!search_is_empty(&result))
            }
        }
    }

    /// Batched [`Self::contains`]: for each key in `keys`, whether this
    /// generation visibly contains it, returned as a mask aligned to `keys`.
    ///
    /// One probe replaces N. The on-disk arm issues a single
    /// [`BTreeIndex::contains_keys`] (no per-key `SearchResult` allocation); the
    /// in-memory arm maps the sync, allocation-free PK lookup over the slice.
    /// Keys are in the index's key space (see [`on_disk_pk_key`]).
    pub async fn contains_keys(&self, keys: &[ScalarValue]) -> Result<Vec<bool>> {
        match self {
            Self::InMemory {
                index_store,
                max_visible_row,
                ..
            } => Ok(keys
                .iter()
                .map(|key| max_visible_row.is_some_and(|max| index_store.pk_contains_key(key, max)))
                .collect()),
            Self::OnDisk { index, .. } => {
                // The flushed PK sidecar is always a BTree (built via
                // `PK_BTREE_REGISTRY`); downcast to reach the batched probe.
                let btree = index.as_any().downcast_ref::<BTreeIndex>().ok_or_else(|| {
                    Error::io("flushed PK dedup index is not a BTree".to_string())
                })?;
                btree
                    .contains_keys(keys, &NoOpMetricsCollector)
                    .await
                    .map_err(|e| Error::io(e.to_string()))
            }
        }
    }

    /// Whether this generation may contain the key whose
    /// [`compute_pk_hash`](super::exec::compute_pk_hash) is `hash`. `false`
    /// is certain; `true` means probe. Only a generation with a bloom ever
    /// answers `false`.
    pub fn may_contain(&self, hash: u64) -> bool {
        match self {
            Self::OnDisk {
                bloom: Some(bloom), ..
            }
            | Self::InMemory {
                bloom: Some(bloom), ..
            } => bloom.check_hash(hash),
            _ => true,
        }
    }

    /// Whether this generation has no (visible) membership — used to skip adding
    /// an empty blocked set. An SSTable always has rows (flush rejects
    /// an empty memtable), so it is never empty.
    fn is_empty(&self) -> bool {
        match self {
            Self::InMemory {
                index_store,
                max_visible_row,
                ..
            } => max_visible_row.is_none() || index_store.pk_is_empty(),
            Self::OnDisk { .. } => false,
        }
    }
}

/// Whether a scalar search returned no rows (existence test for the block-list).
fn search_is_empty(result: &SearchResult) -> bool {
    match result {
        SearchResult::Exact(set) | SearchResult::AtMost(set) | SearchResult::AtLeast(set) => {
            set.is_empty()
        }
    }
}

/// The probe key for the on-disk PK BTree: a single-column PK indexes its typed
/// value directly; a composite PK indexes the order-preserving encoded tuple as
/// `Binary` (matching what flush wrote — see [`encode_pk_tuple`]).
pub fn on_disk_pk_key(values: &[ScalarValue]) -> Result<ScalarValue> {
    match values {
        [single] => Ok(single.clone()),
        _ => Ok(ScalarValue::Binary(Some(encode_pk_tuple(values)?))),
    }
}

/// Per-source blocked memberships, keyed by `(shard_id, generation)`. Each value
/// is the memberships of the generations newer than that source.
pub type SourceBlockLists = HashMap<(Option<Uuid>, LsmGeneration), Vec<GenMembership>>;

/// A shard's generations paired with their membership, before sorting, and
/// whether the generation is recorded as holding no key an older one holds.
/// Per shard: each generation, its membership (`None` when nothing will probe
/// it) and whether it is recorded as disjoint from every older generation.
type ShardGenSets = HashMap<Uuid, Vec<(LsmGeneration, Option<GenMembership>, bool)>>;

/// Whether the flushed generation at `path` is recorded as holding no key
/// that an older generation holds. Such a generation supersedes no older
/// row, so no older source needs to probe it.
async fn recorded_disjoint(
    path: &str,
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
) -> Result<bool> {
    let dataset = open_sstable(path, session, store_params, sstable_cache, None).await?;
    Ok(load_pk_overlap(&dataset)
        .await?
        .is_some_and(|overlap: PkOverlap| overlap.disjoint()))
}

/// Per-source `NEWER(G)`, keyed by `(shard_id, generation)`. Generations are
/// per-shard, so a source is superseded only by strictly-newer generations of
/// the **same** shard — it never appears in its own blocked list. The base table
/// is shardless (`None`, oldest) and superseded by every non-base generation.
/// Only superseded sources get an entry; the newest of each shard never does.
pub async fn compute_source_block_lists(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
) -> Result<SourceBlockLists> {
    compute_source_block_lists_at_with_pk_columns(
        sources,
        session,
        store_params,
        sstable_cache,
        None,
        &[],
    )
    .await
}

/// [`compute_source_block_lists`] with the table's primary-key columns.
///
/// Older callers that do not provide the columns retain the strict sidecar
/// behavior.  LSM readers pass the columns so a legacy SSTable with no PK
/// sidecar can rebuild only the membership needed for deduplication from its
/// immutable rows.
pub async fn compute_source_block_lists_with_pk_columns(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    pk_columns: &[String],
) -> Result<SourceBlockLists> {
    compute_source_block_lists_at_with_pk_columns(
        sources,
        session,
        store_params,
        sstable_cache,
        None,
        pk_columns,
    )
    .await
}

/// [`compute_source_block_lists`] with optional fresh-tier watermarks.  A
/// captured scan must use the same visibility boundary for the block-list as
/// for its source rows: otherwise a post-capture overwrite can be found in the
/// live index, block the captured row, and then disappear when the newer row is
/// outside the captured active prefix.
pub async fn compute_source_block_lists_at(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    watermarks: Option<&HashMap<Uuid, FreshTierWatermark>>,
) -> Result<SourceBlockLists> {
    compute_source_block_lists_at_with_pk_columns(
        sources,
        session,
        store_params,
        sstable_cache,
        watermarks,
        &[],
    )
    .await
}

/// [`compute_source_block_lists_at`] with the table's primary-key columns.
pub async fn compute_source_block_lists_at_with_pk_columns(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    watermarks: Option<&HashMap<Uuid, FreshTierWatermark>>,
    pk_columns: &[String],
) -> Result<SourceBlockLists> {
    // Membership per non-base source, grouped by shard (generations are
    // per-shard, so supersession is within-shard only).
    let mut by_shard: ShardGenSets = HashMap::new();
    let has_base = sources
        .iter()
        .any(|source| matches!(source, LsmDataSource::BaseTable { .. }));
    // Flushed PK-BTree opens are cold S3 reads; overlap them with
    // `try_join_all`. Order is irrelevant — gens are sorted per-shard below.
    let mut sstable_loads = Vec::new();
    for source in sources {
        match source {
            LsmDataSource::BaseTable { .. } => {}
            LsmDataSource::ActiveMemTable {
                batch_store,
                index_store,
                shard_id,
                generation,
                ..
            } => {
                let membership = match watermarks.and_then(|m| m.get(shard_id)) {
                    None => Some(in_memory_membership(batch_store, index_store, pk_columns)),
                    Some(watermark) => {
                        let generation = generation.as_u64();
                        if generation > watermark.active_generation {
                            // This arm was created after the snapshot.
                            None
                        } else if generation == watermark.active_generation {
                            Some(bounded_in_memory_membership(
                                batch_store,
                                index_store,
                                watermark.active_batch_count,
                                pk_columns,
                            ))
                        } else {
                            // Frozen generations below the active watermark are
                            // immutable for the captured view.
                            Some(in_memory_membership(batch_store, index_store, pk_columns))
                        }
                    }
                };
                if let Some(membership) = membership {
                    by_shard.entry(*shard_id).or_default().push((
                        *generation,
                        Some(membership),
                        false,
                    ));
                }
            }
            LsmDataSource::SsTable {
                path,
                shard_id,
                generation,
                ..
            } => {
                // A flushed generation at or above the captured active
                // generation was committed after that view's watermark.  Its
                // rows are either represented by the bounded in-memory arm or
                // must be omitted entirely; including it would reintroduce a
                // post-capture overwrite into the block-list.
                let post_capture = watermarks
                    .and_then(|m| m.get(shard_id))
                    .is_some_and(|watermark| generation.as_u64() >= watermark.active_generation);
                if !post_capture {
                    sstable_loads.push(async move {
                        let disjoint = !pk_columns.is_empty()
                            && recorded_disjoint(path, session, store_params, sstable_cache)
                                .await?;
                        // Only the base table probes a disjoint generation.
                        // Without one, nothing will, so its key index and
                        // bloom are not opened: on the full option tape, 108
                        // of 118 generations were disjoint and their blooms,
                        // 18 GB, were read for every query, `LIMIT 2`
                        // included.
                        let membership = if disjoint && !has_base {
                            None
                        } else {
                            Some(
                                open_pk_index(
                                    path,
                                    session,
                                    store_params,
                                    sstable_cache,
                                    pk_columns,
                                )
                                .await?,
                            )
                        };
                        Ok::<_, Error>((*shard_id, *generation, membership, disjoint))
                    });
                }
            }
        }
    }
    for (shard_id, generation, membership, disjoint) in
        futures::future::try_join_all(sstable_loads).await?
    {
        by_shard
            .entry(shard_id)
            .or_default()
            .push((generation, membership, disjoint));
    }

    let mut blocked: SourceBlockLists = HashMap::new();
    // Base (shardless, oldest) is superseded by every non-base generation.
    let mut base_blocked: Vec<GenMembership> = Vec::new();
    for (shard, mut gens) in by_shard {
        // Newest-first: a gen's blocked list is its own shard's newer gens.
        gens.sort_by_key(|(generation, _, _)| std::cmp::Reverse(*generation));
        let mut newer: Vec<GenMembership> = Vec::new();
        for (generation, membership, disjoint) in gens {
            if !newer.is_empty() {
                blocked.insert((Some(shard), generation), newer.clone());
            }
            let Some(membership) = membership else {
                continue;
            };
            if membership.is_empty() {
                continue;
            }
            // A generation holding no key an older generation holds
            // supersedes no older generation's row. Records are made only
            // while the base table is empty and say nothing of rows it may
            // have gained since, so the base still probes every generation.
            base_blocked.push(membership.clone());
            if !disjoint {
                newer.push(membership);
            }
        }
    }
    if has_base && !base_blocked.is_empty() {
        blocked.insert((None, LsmGeneration::BASE_TABLE), base_blocked);
    }
    Ok(blocked)
}

/// The fresh-tier block-list: one [`GenMembership`] per generation that shadows
/// the base table — active + frozen memtables (probed against their index) and
/// SSTables (probed against their on-disk PK BTree). A base/external
/// reader can test any PK against these (via [`GenMembership::contains`]) to
/// decide whether the fresh tier shadows it. The base source, if present, is
/// skipped (it is what gets shadowed).
///
/// When `watermarks` carries a watermark for a source's shard, membership is
/// bounded to it (see [`FreshTierWatermark`]): higher generations are excluded,
/// the active generation is bounded to its first `active_batch_count` batches,
/// and lower generations (frozen and flushed) are immutable and included whole.
/// A shard absent from `watermarks` (or `watermarks == None`) uses the live tier.
pub async fn fresh_tier_block_list(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    watermarks: Option<&HashMap<Uuid, FreshTierWatermark>>,
) -> Result<Vec<GenMembership>> {
    fresh_tier_block_list_with_pk_columns(
        sources,
        session,
        store_params,
        sstable_cache,
        watermarks,
        &[],
    )
    .await
}

/// [`fresh_tier_block_list`] with the table's primary-key columns.
pub async fn fresh_tier_block_list_with_pk_columns(
    sources: &[LsmDataSource],
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    watermarks: Option<&HashMap<Uuid, FreshTierWatermark>>,
    pk_columns: &[String],
) -> Result<Vec<GenMembership>> {
    // Membership per source, in source order (`None` = skipped). Flushed
    // PK-BTree opens are cold S3 reads, so collect them tagged with their slot
    // and overlap with `try_join_all` rather than opening one at a time.
    let mut slots: Vec<Option<GenMembership>> = Vec::with_capacity(sources.len());
    let mut sstable_loads = Vec::new();
    for source in sources {
        match source {
            LsmDataSource::BaseTable { .. } => slots.push(None),
            LsmDataSource::ActiveMemTable {
                batch_store,
                index_store,
                shard_id,
                generation,
                ..
            } => {
                let membership = match watermarks.and_then(|m| m.get(shard_id)) {
                    None => Some(in_memory_membership(batch_store, index_store, pk_columns)),
                    Some(watermark) => {
                        let g = generation.as_u64();
                        if g > watermark.active_generation {
                            // Rolled in after the snapshot; the arm never saw it.
                            None
                        } else if g == watermark.active_generation {
                            // Bound the active generation to the batches the arm saw.
                            Some(bounded_in_memory_membership(
                                batch_store,
                                index_store,
                                watermark.active_batch_count,
                                pk_columns,
                            ))
                        } else {
                            // Lower (frozen) generations are immutable — include all.
                            Some(in_memory_membership(batch_store, index_store, pk_columns))
                        }
                    }
                };
                slots.push(membership);
            }
            LsmDataSource::SsTable {
                path,
                shard_id,
                generation,
                ..
            } => {
                // A generation at or above the active one was flushed after the
                // snapshot; exclude it. Lower generations are immutable. The
                // `==` case is the active generation flushed between the two
                // reads: excluding the flushed copy loses nothing, since its
                // rows are already captured by the in-memory arm above (bounded
                // to `active_batch_count`).
                let flushed_after_snapshot = watermarks
                    .and_then(|m| m.get(shard_id))
                    .is_some_and(|watermark| generation.as_u64() >= watermark.active_generation);
                if flushed_after_snapshot {
                    slots.push(None);
                } else {
                    let slot = slots.len();
                    slots.push(None);
                    sstable_loads.push(async move {
                        let membership =
                            open_pk_index(path, session, store_params, sstable_cache, pk_columns)
                                .await?;
                        Ok::<_, Error>((slot, membership))
                    });
                }
            }
        }
    }
    for (slot, membership) in futures::future::try_join_all(sstable_loads).await? {
        slots[slot] = Some(membership);
    }
    Ok(slots
        .into_iter()
        .flatten()
        .filter(|membership| !membership.is_empty())
        .collect())
}

/// Cross-source membership of an in-memory (active / frozen) memtable: a
/// snapshot-bounded probe of its maintained primary-key index. A memtable
/// without a primary-key index can't be probed, so it blocks nothing — the
/// production vector-search path always enables the index.
fn in_memory_membership(
    batch_store: &Arc<BatchStore>,
    index_store: &Arc<IndexStore>,
    pk_columns: &[String],
) -> GenMembership {
    let visible = index_store.visible_count();
    let max_visible_row = batch_store.max_visible_row(visible);
    GenMembership::InMemory {
        index_store: index_store.clone(),
        max_visible_row,
        bloom: memtable_bloom(batch_store, visible, pk_columns),
    }
}

/// As-of variant of [`in_memory_membership`] for the active generation under a
/// watermark: bounds visibility to the first `batch_count` batches — those a
/// prior scan observed before the memtable grew. A later append lands at a
/// higher row position and is excluded by the probe, so it can't shadow a base
/// row whose replacement the scan never delivered. `batch_count == 0` leaves the
/// membership empty.
fn bounded_in_memory_membership(
    batch_store: &Arc<BatchStore>,
    index_store: &Arc<IndexStore>,
    batch_count: u64,
    pk_columns: &[String],
) -> GenMembership {
    // `batch_count` is already an exclusive count, and so is what
    // `max_visible_row` takes, so it passes straight through: no
    // count-to-inclusive-position conversion, and `0` yields `None` on its own.
    let max_visible_row = batch_store.max_visible_row(batch_count as usize);
    GenMembership::InMemory {
        index_store: index_store.clone(),
        max_visible_row,
        bloom: memtable_bloom(batch_store, batch_count as usize, pk_columns),
    }
}

/// Memtable blooms kept between queries. A memtable only grows, so a later
/// query extends the bloom an earlier one built instead of hashing every
/// key again. Entries hold the store weakly and the oldest are dropped past
/// [`MEMTABLE_BLOOMS`].
const MEMTABLE_BLOOMS: usize = 16;

struct MemtableBloom {
    store: std::sync::Weak<BatchStore>,
    /// Batches hashed into `bloom`, a prefix of the store.
    batches: usize,
    /// Keys `bloom` was sized for; past it the bloom is rebuilt larger.
    capacity: usize,
    bloom: Arc<Sbbf>,
}

static MEMTABLE_BLOOM_CACHE: LazyLock<std::sync::Mutex<std::collections::VecDeque<MemtableBloom>>> =
    LazyLock::new(Default::default);

/// A bloom of the keys in the first `visible` batches of `batch_store`.
/// `None` without a primary key, or when a batch's keys cannot be found.
/// It may hold keys past the prefix when a larger prefix was hashed first;
/// a bloom only ever admits too much, so that is safe.
fn memtable_bloom(
    batch_store: &Arc<BatchStore>,
    visible: usize,
    pk_columns: &[String],
) -> Option<Arc<Sbbf>> {
    if pk_columns.is_empty() || visible == 0 {
        return None;
    }
    let weak = Arc::downgrade(batch_store);
    let mut cache = MEMTABLE_BLOOM_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    cache.retain(|entry| entry.store.strong_count() > 0);
    let position = cache
        .iter()
        .position(|entry| std::sync::Weak::ptr_eq(&entry.store, &weak));
    let batches = batch_store.visible_batches(visible);
    let rows: usize = batches.iter().map(|b| b.num_rows).sum();
    if let Some(at) = position {
        let entry = &cache[at];
        if entry.batches >= batches.len() {
            return Some(entry.bloom.clone());
        }
    }
    let (start, mut bloom, capacity) = match position.map(|at| &cache[at]) {
        Some(entry) if rows <= entry.capacity => {
            (entry.batches, entry.bloom.as_ref().clone(), entry.capacity)
        }
        _ => {
            let capacity = (rows * 2).max(1 << 20);
            (0, empty_pk_bloom(capacity).ok()?, capacity)
        }
    };
    for stored in &batches[start..] {
        let pk_indices = super::exec::resolve_pk_indices(&stored.data, pk_columns).ok()?;
        for row in 0..stored.data.num_rows() {
            bloom.insert_hash(compute_pk_hash(&stored.data, &pk_indices, row));
        }
    }
    let bloom = Arc::new(bloom);
    if let Some(at) = position {
        cache.remove(at);
    }
    cache.push_back(MemtableBloom {
        store: weak,
        batches: batches.len(),
        capacity,
        bloom: bloom.clone(),
    });
    while cache.len() > MEMTABLE_BLOOMS {
        cache.pop_front();
    }
    Some(bloom)
}

/// Open the standalone PK BTree at `{SSTable gen}/_pk_index` for one
/// SSTable. Reuses the SSTable dataset's (session-configured) object store
/// and **its index cache**, then loads the sidecar directly by path through the
/// BTree plugin — it is not a manifest index. The opened index and its pages
/// are cached in the session's index cache (keyed by the immutable SSTable
/// path), so repeated probes reuse them with no separate cache path and no
/// upfront scan; concurrent first-opens may each load before the cache fills.
///
/// Older persisted generations can legitimately have no PK sidecar. When the
/// caller supplies the table PK columns and the sidecar prefix is empty, build
/// an in-memory membership index from those immutable columns. A non-empty but
/// unreadable prefix is treated as corruption and returned to the caller; it
/// must never be silently replaced with a scan.
///
/// A stable cache UUID for a non-manifest index identified only by its path.
///
/// `DSIndexCache::for_index` keys by `&Uuid`, but the flushed PK sidecar has no
/// manifest UUID — its identity is its immutable path. Derive a deterministic
/// UUID from the path so the cache namespace is per-path and stable across
/// probes (the `uuid` crate lacks the `v5` "name-based" feature here, so hash to
/// a `u128` instead).
fn path_cache_uuid(path: &str) -> Uuid {
    use std::hash::{Hash, Hasher};
    let mut lo = std::collections::hash_map::DefaultHasher::new();
    path.hash(&mut lo);
    let mut hi = std::collections::hash_map::DefaultHasher::new();
    // Seed the high half differently so it never equals the low half.
    "lance/flushed-pk-index".hash(&mut hi);
    path.hash(&mut hi);
    Uuid::from_u128(((hi.finish() as u128) << 64) | lo.finish() as u128)
}

pub(crate) async fn open_pk_index(
    path: &str,
    session: Option<&Arc<Session>>,
    store_params: Option<&ObjectStoreParams>,
    sstable_cache: Option<&Arc<dyn DatasetCache>>,
    pk_columns: &[String],
) -> Result<GenMembership> {
    let dataset = open_sstable(path, session, store_params, sstable_cache, None).await?;
    // Namespace the session index cache by the (immutable) SSTable path so this
    // sidecar's pages live alongside every other index instead of a bespoke
    // cache. `fri_uuid` is None — SSTables carry no fragment-reuse.
    let index_cache = dataset.index_cache.for_index(&path_cache_uuid(path), None);
    let index_dir = dataset.base.clone().join(PK_INDEX_DIR);
    let store: Arc<dyn ScalarIndexStore> = Arc::new(LanceIndexStore::new(
        dataset.object_store.clone(),
        index_dir.clone(),
        Arc::new(index_cache.clone()),
    ));

    let bloom = load_pk_bloom(&dataset, pk_columns).await?;
    let plugin = PK_BTREE_REGISTRY.get_plugin_by_name("BTree")?;
    // Cache the opened index in the session cache (mirrors `open_scalar_index`).
    if let Some(index) = plugin
        .get_from_cache(store.clone(), None, &index_cache)
        .await?
    {
        return Ok(GenMembership::OnDisk { index, bloom });
    }
    let details = prost_types::Any::from_msg(&lance_index::pbold::BTreeIndexDetails::default())
        .map_err(|e| Error::io(e.to_string()))?;
    match plugin.load_index(store, &details, None, &index_cache).await {
        Ok(index) => {
            plugin.put_in_cache(&index_cache, index.clone()).await?;
            Ok(GenMembership::OnDisk { index, bloom })
        }
        Err(error)
            if error.is_not_found()
                && !pk_columns.is_empty()
                && !sidecar_has_files(&dataset, &index_dir).await? =>
        {
            // A generation written before key indexes still has its bloom,
            // or the strong filter the overlap verifier wrote for it.
            Ok(match rebuild_pk_membership(&dataset, pk_columns).await? {
                GenMembership::InMemory {
                    index_store,
                    max_visible_row,
                    ..
                } => GenMembership::InMemory {
                    index_store,
                    max_visible_row,
                    bloom,
                },
                membership => membership,
            })
        }
        Err(error) => Err(error),
    }
}

/// Return whether the PK sidecar prefix contains any object. Listing is used
/// rather than a single HEAD because the BTree format has several valid file
/// layouts (and object stores do not expose directories consistently).
async fn sidecar_has_files(
    dataset: &Dataset,
    index_dir: &object_store::path::Path,
) -> Result<bool> {
    let mut files = dataset.object_store.inner.list(Some(index_dir));
    match files.try_next().await {
        Ok(Some(_)) => Ok(true),
        Ok(None) => Ok(false),
        Err(object_store::Error::NotFound { .. }) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Exact key blooms held in memory, so a query plans its block lists without
/// rereading them. Generations are immutable, so a bloom never goes stale;
/// the oldest are dropped once the total passes [`PK_BLOOM_CACHE_BYTES`].
const PK_BLOOM_CACHE_BYTES: usize = 16 << 30;

type BloomCell = Arc<tokio::sync::OnceCell<Option<Arc<Sbbf>>>>;

#[derive(Default)]
struct BloomCache {
    cells: HashMap<String, BloomCell>,
    order: std::collections::VecDeque<(String, usize)>,
    bytes: usize,
}

static PK_BLOOMS: LazyLock<std::sync::Mutex<BloomCache>> = LazyLock::new(Default::default);

/// The generation's exact key bloom. One that is missing, predates the
/// canary header, or was hashed differently is rebuilt from the
/// generation's key columns and written back, so every generation ends up
/// answering from a bloom. `None` only when the table has no primary key or
/// the rebuild fails, in which case every key is probed.
async fn load_pk_bloom(dataset: &Dataset, pk_columns: &[String]) -> Result<Option<Arc<Sbbf>>> {
    let key = generation_key(dataset.uri());
    let cell = {
        let mut cache = PK_BLOOMS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.cells.entry(key.clone()).or_default().clone()
    };
    let mut loaded = false;
    let bloom = cell
        .get_or_try_init(|| async {
            loaded = true;
            read_or_rebuild_pk_bloom(dataset, pk_columns).await
        })
        .await?
        .clone();
    if loaded {
        let size = bloom.as_ref().map_or(0, |b| b.size_bytes());
        let mut cache = PK_BLOOMS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.order.push_back((key, size));
        cache.bytes += size;
        while cache.bytes > PK_BLOOM_CACHE_BYTES {
            let Some((old, size)) = cache.order.pop_front() else {
                break;
            };
            cache.cells.remove(&old);
            cache.bytes -= size;
        }
    }
    Ok(bloom)
}

/// Replace the cached bloom of the generation at `uri`, as when a strong one
/// is written for a generation whose own was weak.
pub(crate) fn install_pk_bloom(uri: &str, bloom: Arc<Sbbf>) {
    let key = generation_key(uri);
    let size = bloom.size_bytes();
    let cell: BloomCell = Arc::new(tokio::sync::OnceCell::new_with(Some(Some(bloom))));
    let mut cache = PK_BLOOMS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    cache.cells.insert(key.clone(), cell);
    cache.order.push_back((key, size));
    cache.bytes += size;
}

async fn read_or_rebuild_pk_bloom(
    dataset: &Dataset,
    pk_columns: &[String],
) -> Result<Option<Arc<Sbbf>>> {
    use object_store::ObjectStoreExt;
    // A generation whose own bloom was too weak may have been given a strong
    // one since, which its overlap record names.
    if let Some(overlap) = load_pk_overlap(dataset).await?
        && overlap.filter
    {
        let path = dataset.base.clone().join(PK_FILTER_FILE);
        let bytes = dataset
            .object_store
            .inner
            .get(&path)
            .await
            .map_err(|e| Error::io(format!("read {path}: {e}")))?
            .bytes()
            .await
            .map_err(|e| Error::io(format!("read {path}: {e}")))?;
        if let Some(bloom) = decode_pk_bloom(&bytes) {
            return Ok(Some(Arc::new(bloom)));
        }
    }
    let path = dataset.base.clone().join(PK_BLOOM_FILE);
    match dataset.object_store.inner.get(&path).await {
        Ok(result) => {
            let bytes = result
                .bytes()
                .await
                .map_err(|e| Error::io(format!("read {path}: {e}")))?;
            if let Some(bloom) = decode_pk_bloom(&bytes) {
                return Ok(Some(Arc::new(bloom)));
            }
        }
        Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(Error::io(format!("read {path}: {e}"))),
    }
    if pk_columns.is_empty() {
        return Ok(None);
    }
    let bloom = match rebuild_pk_bloom(dataset, pk_columns).await {
        Ok(bloom) => bloom,
        Err(error) => {
            log::warn!("rebuilding {path}: {error}; probing every key instead");
            return Ok(None);
        }
    };
    // Best effort: another reader may write the same bytes, and a failed
    // write only means the next process rebuilds it again.
    if let Err(error) = dataset
        .object_store
        .inner
        .put(&path, bytes::Bytes::from(encode_pk_bloom(&bloom)).into())
        .await
    {
        log::warn!("writing rebuilt {path}: {error}");
    }
    Ok(Some(Arc::new(bloom)))
}

/// Hash every key the generation holds, deleted rows included: a bloom may
/// admit keys that are absent, never rule out one that is present.
async fn rebuild_pk_bloom(dataset: &Dataset, pk_columns: &[String]) -> Result<Sbbf> {
    let rows = dataset.count_rows(None).await?;
    let mut bloom = empty_pk_bloom(rows)?;
    let mut scanner = dataset.scan();
    scanner.project(pk_columns)?;
    let pk_indices: Vec<usize> = (0..pk_columns.len()).collect();
    let mut stream = scanner.try_into_stream().await?;
    while let Some(batch) = stream.try_next().await? {
        for row in 0..batch.num_rows() {
            bloom.insert_hash(compute_pk_hash(&batch, &pk_indices, row));
        }
    }
    Ok(bloom)
}

/// Reconstruct the PK membership needed by cross-generation deduplication for
/// an SSTable that predates standalone PK sidecars. The SSTable is immutable,
/// so scanning only the PK columns is enough; row positions remain the source's
/// positions and no user columns are retained in this fallback.
async fn rebuild_pk_membership(dataset: &Dataset, pk_columns: &[String]) -> Result<GenMembership> {
    // Scanner projections synthesize missing fragment columns as nulls. That
    // is valid for ordinary schema evolution, but it cannot represent an LSM
    // primary key: indexing those nulls would make every real key probe miss
    // and could let an older generation resurface. Fail closed before reading
    // rows rather than manufacturing membership for an unsupported source.
    let source_schema: arrow_schema::Schema = dataset.schema().into();
    validate_pk_types(&source_schema, pk_columns)?;

    let mut scanner = dataset.scan();
    scanner.project(pk_columns)?;

    let pk = pk_columns
        .iter()
        .enumerate()
        .map(|(field_id, column)| (column.clone(), field_id as i32))
        .collect::<Vec<_>>();
    let mut index_store = IndexStore::new();
    index_store.enable_pk_index(&pk);
    let mut stream = scanner.try_into_stream().await?;
    let mut row_offset = 0u64;
    while let Some(batch) = stream.try_next().await? {
        if pk_columns
            .iter()
            .enumerate()
            .any(|(field_id, _)| batch.column(field_id).null_count() != 0)
        {
            return Err(Error::corrupt_file(
                dataset.base.clone(),
                "legacy SSTable primary-key membership contains null values",
            ));
        }
        index_store.insert(&batch, row_offset)?;
        row_offset = row_offset
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| Error::internal("SSTable row count overflow rebuilding PK index"))?;
    }

    Ok(GenMembership::InMemory {
        index_store: Arc::new(index_store),
        max_visible_row: row_offset.checked_sub(1),
        bloom: None,
    })
}

/// Write an SSTable's standalone PK sidecar at `{uri}/_pk_index` from
/// `batches`, mirroring what flush does in production. `pk_columns` are the
/// primary-key column names (field ids are synthesized by position — `insert`
/// resolves columns by name). A no-op when no batch carries the PK columns.
///
/// Used by Rust scanner tests and by the Python test-support binding to stage
/// faithful SSTables (an SSTable dataset alone, with no sidecar, is
/// not a state production ever produces).
pub async fn write_pk_sidecar(
    uri: &str,
    batches: &[arrow_array::RecordBatch],
    pk_columns: &[&str],
) -> Result<()> {
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use lance_core::cache::LanceCache;
    use lance_index::scalar::btree::train_btree_index;
    use lance_io::object_store::ObjectStore;

    use crate::dataset::mem_wal::util::pk_index_path;

    let pk: Vec<(String, i32)> = pk_columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.to_string(), i as i32))
        .collect();
    let mut index = IndexStore::new();
    index.enable_pk_index(&pk);
    let mut offset = 0u64;
    for batch in batches {
        index.insert(batch, offset)?;
        offset += batch.num_rows() as u64;
    }

    let training = index.pk_training_batches(8192)?;
    if training.is_empty() {
        return Ok(());
    }
    let schema = training[0].schema();
    let (object_store, base_path) = ObjectStore::from_uri(uri).await?;
    let store = LanceIndexStore::new(
        object_store,
        pk_index_path(&base_path),
        Arc::new(LanceCache::no_cache()),
    );
    let stream = Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter(training.into_iter().map(Ok)),
    ));
    // `train_btree_index` now returns the written index files; the sidecar
    // writer only needs success/failure.
    train_btree_index(stream, &store, 8192, None, None).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataset::mem_wal::scanner::data_source::{LsmDataSource, LsmGeneration};
    use crate::dataset::mem_wal::write::IndexStore;
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    use uuid::Uuid;

    fn id_batch(ids: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids.to_vec()))]).unwrap()
    }

    /// An active/frozen memtable source whose PK index holds one row per id in
    /// `ids` (positions 0..n), all committed and visible.
    fn active_source(shard: Uuid, generation: u64, ids: &[i32]) -> LsmDataSource {
        let store = BatchStore::with_capacity(16);
        let mut index = IndexStore::new();
        index.enable_pk_index(&[("id".to_string(), 0)]);
        for &id in ids {
            let b = id_batch(&[id]);
            let (bp, off, _) = store.append(b.clone()).unwrap();
            index.insert_with_batch_position(&b, off, Some(bp)).unwrap();
        }
        LsmDataSource::ActiveMemTable {
            batch_store: Arc::new(store),
            index_store: Arc::new(index),
            schema: id_batch(&[1]).schema(),
            shard_id: shard,
            generation: LsmGeneration::memtable(generation),
        }
    }

    /// Whether `id`'s PK is blocked by any of a source's newer-gen memberships.
    async fn blocks(memberships: &[GenMembership], id: i32) -> bool {
        let key = on_disk_pk_key(&[ScalarValue::Int32(Some(id))]).unwrap();
        for m in memberships {
            if m.contains(&key).await.unwrap() {
                return true;
            }
        }
        false
    }

    #[test]
    fn on_disk_key_is_typed_for_single_and_binary_for_composite() {
        // Single-column → the typed value; composite → encoded Binary.
        let single = [ScalarValue::Int32(Some(7))];
        assert_eq!(
            on_disk_pk_key(&single).unwrap(),
            ScalarValue::Int32(Some(7))
        );
        let composite = [ScalarValue::Int32(Some(1)), ScalarValue::from("a")];
        assert!(matches!(
            on_disk_pk_key(&composite).unwrap(),
            ScalarValue::Binary(Some(_))
        ));
    }

    #[tokio::test]
    async fn fresh_tier_block_list_one_membership_per_in_memory_gen() {
        let shard = Uuid::new_v4();
        // Active gen 2: pk=1,2. Frozen gen 1: pk=3.
        let sources = vec![
            active_source(shard, 2, &[1, 2]),
            active_source(shard, 1, &[3]),
        ];

        let memberships = fresh_tier_block_list(&sources, None, None, None, None)
            .await
            .unwrap();

        // One membership per generation; together they cover pk=1,2,3 (not 4).
        assert_eq!(memberships.len(), 2);
        for id in [1, 2, 3] {
            assert!(blocks(&memberships, id).await);
        }
        assert!(!blocks(&memberships, 4).await);
    }

    #[tokio::test]
    async fn block_lists_suppress_stale_across_in_memory_gens() {
        let shard = Uuid::new_v4();
        // Frozen gen 1: stale pk=1. Active gen 2: pk=1 re-written, pk=2 new.
        let sources = vec![
            active_source(shard, 1, &[1]),
            active_source(shard, 2, &[1, 2]),
        ];

        let blocked = Box::pin(compute_source_block_lists(&sources, None, None, None))
            .await
            .unwrap();

        let g1 = LsmGeneration::memtable(1);
        let g2 = LsmGeneration::memtable(2);
        // The newer active write supersedes the frozen copy: gen 1 is blocked on
        // pk=1, so its KNN drops pk=1.
        assert!(blocks(&blocked[&(Some(shard), g1)], 1).await);
        // The active (newest) generation is superseded by nothing — no entry.
        assert!(!blocked.contains_key(&(Some(shard), g2)));
    }

    #[tokio::test]
    async fn block_lists_suppress_stale_base_row() {
        use crate::dataset::{Dataset, WriteParams};
        use arrow_array::RecordBatchIterator;

        // Base (gen 0): pk=1 (stale), pk=3 (live).
        let base_batch = id_batch(&[1, 3]);
        let schema = base_batch.schema();
        let tmp = tempfile::tempdir().unwrap();
        let uri = format!("{}/base", tmp.path().to_str().unwrap());
        let reader = RecordBatchIterator::new(vec![Ok(base_batch)], schema.clone());
        let base = Arc::new(
            Dataset::write(reader, &uri, Some(WriteParams::default()))
                .await
                .unwrap(),
        );

        // Active gen 1: pk=1 re-written, pk=2 new.
        let sources = vec![
            LsmDataSource::BaseTable { dataset: base },
            active_source(Uuid::new_v4(), 1, &[1, 2]),
        ];

        let blocked = Box::pin(compute_source_block_lists(&sources, None, None, None))
            .await
            .unwrap();

        // Base is blocked by every newer gen: pk=1 (re-written in gen 1) is
        // blocked, pk=3 (base-only) is not.
        let base_blocked = blocked
            .get(&(None, LsmGeneration::BASE_TABLE))
            .expect("base has a blocked set");
        assert!(blocks(base_blocked, 1).await);
        assert!(!blocks(base_blocked, 3).await);
    }

    #[tokio::test]
    async fn block_lists_are_keyed_per_shard() {
        // Regression: generations are per-shard, so a source must only be blocked
        // by newer generations of its OWN shard.
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        // Two shards, each: frozen gen 1 (stale) + active gen 2 (re-write).
        // Shard A keys pk=1; shard B keys pk=2 (disjoint partitions).
        let sources = vec![
            active_source(a, 1, &[1]),
            active_source(a, 2, &[1]),
            active_source(b, 1, &[2]),
            active_source(b, 2, &[2]),
        ];

        let blocked = Box::pin(compute_source_block_lists(&sources, None, None, None))
            .await
            .unwrap();

        let g1 = LsmGeneration::memtable(1);
        let g2 = LsmGeneration::memtable(2);
        // Each shard's gen 1 is blocked by its OWN gen 2 only.
        assert!(blocks(&blocked[&(Some(a), g1)], 1).await);
        assert!(!blocks(&blocked[&(Some(a), g1)], 2).await);
        assert!(blocks(&blocked[&(Some(b), g1)], 2).await);
        assert!(!blocks(&blocked[&(Some(b), g1)], 1).await);
        // The newest generation of each shard is superseded by nothing.
        assert!(!blocked.contains_key(&(Some(a), g2)));
        assert!(!blocked.contains_key(&(Some(b), g2)));
    }

    #[tokio::test]
    async fn index_membership_is_snapshot_bounded() {
        // The index-sourced membership only counts a PK whose version is visible
        // at the source's watermark, so a newer generation's not-yet-visible
        // write can't shadow an older generation's visible copy.
        let shard = Uuid::new_v4();
        let schema = id_batch(&[1]).schema();

        // Older frozen gen 1: pk=1.
        let g1 = active_source(shard, 1, &[1]);

        // Newer active gen 2: pk=99 visible at position 0, then pk=1 written at
        // position 1 but with the watermark left at batch 0 (so pk=1 is in the
        // index yet not visible) — the concurrent-write race.
        let g2_store = BatchStore::with_capacity(8);
        let mut g2_index = IndexStore::new();
        g2_index.enable_pk_index(&[("id".to_string(), 0)]);
        let b0 = id_batch(&[99]);
        let (bp0, off0, _) = g2_store.append(b0.clone()).unwrap();
        g2_index
            .insert_with_batch_position(&b0, off0, Some(bp0)) // advances watermark to 0
            .unwrap();
        let b1 = id_batch(&[1]);
        let (_, off1, _) = g2_store.append(b1.clone()).unwrap();
        g2_index
            .insert_with_batch_position(&b1, off1, None) // index updated, watermark unchanged
            .unwrap();
        let g2 = LsmDataSource::ActiveMemTable {
            batch_store: Arc::new(g2_store),
            index_store: Arc::new(g2_index),
            schema,
            shard_id: shard,
            generation: LsmGeneration::memtable(2),
        };

        let blocked = Box::pin(compute_source_block_lists(&[g1, g2], None, None, None))
            .await
            .unwrap();

        let g1_block = &blocked[&(Some(shard), LsmGeneration::memtable(1))];
        // pk=99 is visible in gen 2 → it blocks gen 1's pk=99.
        assert!(blocks(g1_block, 99).await);
        // pk=1's only gen-2 copy is not yet visible → it must NOT shadow gen 1.
        assert!(
            !blocks(g1_block, 1).await,
            "a not-yet-visible newer write must not shadow an older visible copy"
        );
    }

    /// A fresh-tier watermark bounds the active generation to the first
    /// `active_batch_count` batches — those the arm observed before the memtable
    /// grew. A later append is invisible, so a base row is never dropped without
    /// the arm having delivered its replacement.
    #[tokio::test]
    async fn fresh_tier_watermark_bounds_active_memtable_by_batch_count() {
        use crate::dataset::mem_wal::scanner::data_source::FreshTierWatermark;
        use std::collections::HashMap;

        let shard = Uuid::new_v4();
        // Three single-row batches: pk=1 at batch 0, pk=2 at batch 1, pk=3 at
        // batch 2 (appended after the arm).
        let sources = vec![active_source(shard, 1, &[1, 2, 3])];

        // Watermark at 2 batches of gen 1: pk=1,2 are members; pk=3 (batch 2) is not.
        let watermarks: HashMap<Uuid, FreshTierWatermark> = [(
            shard,
            FreshTierWatermark {
                active_generation: 1,
                active_batch_count: 2,
            },
        )]
        .into_iter()
        .collect();
        let sets = fresh_tier_block_list(&sources, None, None, None, Some(&watermarks))
            .await
            .unwrap();
        assert!(blocks(&sets, 1).await);
        assert!(blocks(&sets, 2).await);
        assert!(!blocks(&sets, 3).await);

        // No watermark → live tier: all three are members.
        let sets = fresh_tier_block_list(&sources, None, None, None, None)
            .await
            .unwrap();
        for id in [1, 2, 3] {
            assert!(blocks(&sets, id).await);
        }
    }

    /// A generation above the active one rolled in after the snapshot and is
    /// excluded whole; a lower one is immutable (frozen) and included whole
    /// regardless of the active batch count.
    #[tokio::test]
    async fn fresh_tier_watermark_excludes_newer_gen_includes_lower_gen() {
        use crate::dataset::mem_wal::scanner::data_source::FreshTierWatermark;
        use std::collections::HashMap;

        let shard = Uuid::new_v4();
        // gen 3 newer (after snapshot), gen 2 == active (bounded to 1 batch),
        // gen 1 lower/immutable (whole). Each id is its own batch.
        let sources = vec![
            active_source(shard, 3, &[100]),
            active_source(shard, 2, &[20, 21]),
            active_source(shard, 1, &[1, 2]),
        ];

        let watermarks: HashMap<Uuid, FreshTierWatermark> = [(
            shard,
            FreshTierWatermark {
                active_generation: 2,
                active_batch_count: 1,
            },
        )]
        .into_iter()
        .collect();
        let sets = fresh_tier_block_list(&sources, None, None, None, Some(&watermarks))
            .await
            .unwrap();
        assert!(blocks(&sets, 1).await); // gen 1, whole
        assert!(blocks(&sets, 2).await); // gen 1, whole
        assert!(blocks(&sets, 20).await); // gen 2, batch 0
        assert!(!blocks(&sets, 21).await); // gen 2, batch 1 — past the watermark
        assert!(!blocks(&sets, 100).await); // gen 3 — after the snapshot
    }

    /// An SSTable at or above the active generation was produced by a
    /// flush after the snapshot and is excluded; one strictly below it is
    /// immutable and included.
    #[tokio::test]
    async fn fresh_tier_watermark_excludes_sstables_at_or_above_active() {
        use crate::dataset::mem_wal::scanner::data_source::FreshTierWatermark;
        use crate::dataset::{Dataset, WriteParams};
        use arrow_array::RecordBatchIterator;
        use std::collections::HashMap;

        // An SSTable 2 holding pk=5, staged as an SSTable dataset with
        // its standalone PK sidecar (what the on-disk membership probes).
        let sstable_batch = id_batch(&[5]);
        let schema = sstable_batch.schema();
        let tmp = tempfile::tempdir().unwrap();
        let path = format!("{}/gen2", tmp.path().to_str().unwrap());
        let reader = RecordBatchIterator::new(vec![Ok(sstable_batch.clone())], schema.clone());
        Dataset::write(reader, &path, Some(WriteParams::default()))
            .await
            .unwrap();
        write_pk_sidecar(&path, &[sstable_batch], &["id"])
            .await
            .unwrap();

        let shard = Uuid::new_v4();
        let sources = vec![LsmDataSource::SsTable {
            path,
            shard_id: shard,
            generation: LsmGeneration::memtable(2),
        }];

        // active_generation 2 (gen 2 flushed at/after the snapshot): excluded.
        let at: HashMap<Uuid, FreshTierWatermark> = [(
            shard,
            FreshTierWatermark {
                active_generation: 2,
                active_batch_count: u64::MAX,
            },
        )]
        .into_iter()
        .collect();
        let sets = fresh_tier_block_list(&sources, None, None, None, Some(&at))
            .await
            .unwrap();
        assert!(!blocks(&sets, 5).await);

        // active_generation 3 (gen 2 strictly below, immutable): included.
        let above: HashMap<Uuid, FreshTierWatermark> = [(
            shard,
            FreshTierWatermark {
                active_generation: 3,
                active_batch_count: u64::MAX,
            },
        )]
        .into_iter()
        .collect();
        let sets = fresh_tier_block_list(&sources, None, None, None, Some(&above))
            .await
            .unwrap();
        assert!(blocks(&sets, 5).await);
    }
}
