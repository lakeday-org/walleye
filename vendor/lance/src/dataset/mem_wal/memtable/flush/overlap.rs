// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! What a generation shares with the generations older than it.
//!
//! A scan drops a row when a newer generation holds its key, and decides
//! that by probing every newer generation's bloom for every row. Once the
//! data is cached that probing is the whole cost of a large scan: over
//! hundreds of generations a full count probed hundreds of billions of
//! times. Most generations share no key with anything older, because a bulk
//! load writes each key once, and a generation that shares no key with
//! anything older cannot supersede a row, so a scan need not probe it.
//!
//! [`PkOverlap`] records, for one generation, how many of its keys an older
//! generation also holds. It is written once into the generation's directory:
//! by a merge before it commits, worked out from its inputs' records; and for
//! a flushed generation by [`MemTableFlusher::verify_overlaps`] after it
//! commits, by probing the older generations' blooms. Generations written
//! before records existed have blooms too weak to probe cheaply. They are
//! verified together, in one pass over every key index in key order, which
//! also writes each of them a strong bloom.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_row::{RowConverter, Rows, SortField};
use futures::{StreamExt, TryStreamExt};
use lance_core::utils::bloomfilter::sbbf::Sbbf;
use lance_core::{Error, Result};
use lance_index::scalar::btree::BTreeIndex;
use object_store::ObjectStoreExt;
use tokio::sync::mpsc;

use super::{
    GENERATION_OPENS_IN_FLIGHT, MemTableFlusher, empty_pk_bloom, encode_pk_bloom,
    pk_bloom_is_strong,
};
use crate::dataset::Dataset;
use crate::dataset::mem_wal::TOMBSTONE;
use crate::dataset::mem_wal::scanner::block_list::{
    GenMembership, install_pk_bloom, on_disk_pk_key, open_pk_index,
};
use crate::dataset::mem_wal::scanner::exec::compute_pk_hash;
use crate::dataset::mem_wal::util::derived_store_params;
use lance_index::mem_wal::SsTable;

/// A generation's [`PkOverlap`].
pub const PK_OVERLAP_FILE: &str = "pk_overlap.bin";

/// A strong bloom written for a generation whose [`super::PK_BLOOM_FILE`]
/// was written too weak. Same encoding; read in its place when the
/// generation's [`PkOverlap::filter`] says it exists.
pub const PK_FILTER_FILE: &str = "pk_filter.bin";

const OVERLAP_MAGIC: &[u8; 8] = b"WLYPKOV1";

/// How many of a generation's keys an older generation also holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PkOverlap {
    /// Live rows in the generation, one per key.
    pub rows: u64,
    /// Of `rows`, keys some older generation also holds.
    pub older: u64,
    /// Of `rows`, delete markers.
    pub tombstones: u64,
    /// Whether [`PK_FILTER_FILE`] replaces the generation's own bloom.
    pub filter: bool,
}

impl PkOverlap {
    /// Whether no key here is in any older generation, so no older row is
    /// superseded by this generation.
    pub fn disjoint(&self) -> bool {
        self.older == 0
    }

    fn encode(&self) -> Vec<u8> {
        let mut out = OVERLAP_MAGIC.to_vec();
        for value in [self.rows, self.older, self.tombstones] {
            out.extend_from_slice(&value.to_le_bytes());
        }
        out.push(u8::from(self.filter));
        out
    }

    /// `None` for anything but a record this code wrote, so an unknown or
    /// damaged file reads as no record and the generation is probed.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let rest = bytes.strip_prefix(OVERLAP_MAGIC.as_slice())?;
        if rest.len() != 25 {
            return None;
        }
        let word = |i: usize| u64::from_le_bytes(rest[i * 8..i * 8 + 8].try_into().unwrap());
        let filter = match rest[24] {
            0 => false,
            1 => true,
            _ => return None,
        };
        let overlap = Self {
            rows: word(0),
            older: word(1),
            tombstones: word(2),
            filter,
        };
        (overlap.older <= overlap.rows && overlap.tombstones <= overlap.rows).then_some(overlap)
    }
}

/// The cache key of a generation: its path under `_mem_wal/`, which names the
/// shard and the generation's own randomly prefixed directory, so it does not
/// depend on how the table's URI was spelled.
pub(crate) fn generation_key(uri: &str) -> String {
    let uri = uri.trim_end_matches('/');
    match uri.rfind("_mem_wal/") {
        Some(at) => uri[at..].to_string(),
        None => uri.to_string(),
    }
}

enum Cached {
    Known(PkOverlap),
    /// Looked for and absent at this instant.
    Missing(Instant),
}

/// Records read so far. A record never changes once written, so a found one
/// is kept; an absent one is looked for again after [`MISSING_RECHECK`],
/// because the verifier on another node may write it meanwhile.
static OVERLAPS: LazyLock<std::sync::Mutex<HashMap<String, Cached>>> =
    LazyLock::new(Default::default);

const MISSING_RECHECK: Duration = Duration::from_secs(60);

/// The generation's record, if it has one.
pub(crate) async fn load_pk_overlap(dataset: &Dataset) -> Result<Option<PkOverlap>> {
    let key = generation_key(dataset.uri());
    {
        let cache = OVERLAPS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match cache.get(&key) {
            Some(Cached::Known(overlap)) => return Ok(Some(*overlap)),
            Some(Cached::Missing(at)) if at.elapsed() < MISSING_RECHECK => return Ok(None),
            _ => {}
        }
    }
    let path = dataset.base.clone().join(PK_OVERLAP_FILE);
    let found = match dataset.object_store.inner.get(&path).await {
        Ok(result) => PkOverlap::decode(
            &result
                .bytes()
                .await
                .map_err(|e| Error::io(format!("read {path}: {e}")))?,
        ),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(e) => return Err(Error::io(format!("read {path}: {e}"))),
    };
    OVERLAPS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(
            key,
            match found {
                Some(overlap) => Cached::Known(overlap),
                None => Cached::Missing(Instant::now()),
            },
        );
    Ok(found)
}

/// The generation's record when it has already been read, without reading.
fn cached_pk_overlap(uri: &str) -> Option<PkOverlap> {
    match OVERLAPS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(&generation_key(uri))
    {
        Some(Cached::Known(overlap)) => Some(*overlap),
        _ => None,
    }
}

/// Record that the generation at `uri` now has `overlap`.
fn install_pk_overlap(uri: &str, overlap: PkOverlap) {
    OVERLAPS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(generation_key(uri), Cached::Known(overlap));
}

/// What one [`MemTableFlusher::verify_overlaps`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OverlapVerification {
    /// Generations verified by probing the older generations' blooms.
    pub probed: usize,
    /// Generations verified by the ordered pass over every key index.
    pub ordered: usize,
    /// Strong blooms written for generations whose own were weak.
    pub filters: usize,
    /// Generations left without a record.
    pub unverified: usize,
    /// Generations the ordered pass left unrecorded because their key index
    /// and their rows disagree about how many keys they hold.
    pub mismatched: usize,
    /// Why the ordered pass recorded nothing without reading any key, if it
    /// stopped early.
    pub stopped: Option<&'static str>,
}

/// One flushed generation as the verifier sees it.
struct Generation {
    uri: String,
    dataset: Arc<Dataset>,
    overlap: Option<PkOverlap>,
    membership: GenMembership,
    rows: u64,
}

impl Generation {
    fn strong(&self) -> bool {
        match &self.membership {
            GenMembership::OnDisk {
                bloom: Some(bloom), ..
            }
            | GenMembership::InMemory {
                bloom: Some(bloom), ..
            } => pk_bloom_is_strong(bloom, self.rows),
            _ => false,
        }
    }
}

/// Bloom checks, rows times older generations, past which
/// [`MemTableFlusher::verify_overlaps`] leaves a generation to the ordered
/// pass: about a minute of probing.
pub const PROBE_CHECK_BUDGET: u64 = 4_000_000_000;

/// Batches the probe holds at once, each probed on a blocking thread.
const PROBE_BATCHES_IN_FLIGHT: usize = 8;

/// Key index lookups one probed batch confirms at once.
const PROBE_LOOKUPS_IN_FLIGHT: usize = 32;

/// Pages each key index reads ahead of the ordered pass. The pass holds one
/// stream per generation, so this is kept small.
const ORDERED_READ_AHEAD: usize = 4;

impl MemTableFlusher {
    fn generation_uri(&self, sstable: &SsTable) -> String {
        format!(
            "{}/_mem_wal/{}/{}",
            self.base_uri.trim_end_matches('/'),
            self.shard_id,
            sstable.path
        )
    }

    /// Write a record for each flushed generation that has none.
    ///
    /// A generation whose older generations all have strong blooms is probed
    /// key by key against them: a key a bloom rules out is in no older
    /// generation, and the few a bloom admits are looked up in its key index.
    /// When some older generation's bloom is weak, every generation is read
    /// once in key order instead, which yields every record at once and a
    /// strong bloom for each weak generation.
    ///
    /// Nothing is recorded while the base table holds rows, because a record
    /// covers only generations. A generation flushed during the call is left
    /// for the next one.
    pub async fn verify_overlaps(&self, pk_columns: &[String]) -> Result<OverlapVerification> {
        let mut report = self.probe_overlaps(pk_columns, PROBE_CHECK_BUDGET).await?;
        if report.unverified > 0 {
            let ordered = self.order_overlaps(pk_columns).await?;
            report.ordered = ordered.ordered;
            report.filters = ordered.filters;
            report.unverified = ordered.unverified;
        }
        Ok(report)
    }

    /// Record the generations whose keys are cheap to probe against every
    /// older generation's bloom: those whose older generations all have strong
    /// blooms, and whose rows times older generations is at most
    /// `max_checks`. The rest are counted as unverified, for
    /// [`Self::order_overlaps`].
    pub async fn probe_overlaps(
        &self,
        pk_columns: &[String],
        max_checks: u64,
    ) -> Result<OverlapVerification> {
        let mut report = OverlapVerification::default();
        let Some((generations, unknown)) = self.unrecorded_generations(pk_columns).await? else {
            return Ok(report);
        };
        if self.open_base().await?.count_rows(None).await? > 0 {
            report.unverified = unknown.len();
            return Ok(report);
        }
        // How many generations from the oldest have strong blooms.
        let strong = generations
            .iter()
            .position(|g| !g.strong())
            .unwrap_or(generations.len());
        for &at in &unknown {
            let checks = generations[at].rows.saturating_mul(at as u64);
            // A generation with a weak bloom of its own is left to the ordered
            // pass, which writes it a strong filter: newer generations can
            // only be probed against strong blooms.
            if at > strong || !generations[at].strong() || checks > max_checks {
                report.unverified += 1;
                continue;
            }
            let older: Vec<GenMembership> = generations[..at]
                .iter()
                .rev()
                .map(|g| g.membership.clone())
                .collect();
            let overlap = probe_overlap(&generations[at], &older, pk_columns).await?;
            self.write_pk_overlap(&generations[at].uri, overlap).await?;
            report.probed += 1;
        }
        Ok(report)
    }

    /// Record every generation without a record in one ordered pass over every
    /// key index, writing a strong filter for each whose bloom is weak. It
    /// reads every key the shard holds, so it suits a backlog that probing
    /// would take longer over.
    pub async fn order_overlaps(&self, pk_columns: &[String]) -> Result<OverlapVerification> {
        let mut report = OverlapVerification::default();
        let started = std::time::Instant::now();
        let Some((generations, unknown)) = self.unrecorded_generations(pk_columns).await? else {
            return Ok(report);
        };
        log::info!(
            "ordered overlap pass: opened {} generations, {} without a record, in {:?}",
            generations.len(),
            unknown.len(),
            started.elapsed()
        );
        if self.open_base().await?.count_rows(None).await? > 0 {
            report.unverified = unknown.len();
            report.stopped = Some("base table has rows");
            return Ok(report);
        }
        let ordered = self.ordered_overlaps(&generations, pk_columns).await?;
        report.ordered = ordered.records;
        report.filters = ordered.filters;
        report.mismatched = ordered.mismatched;
        report.stopped = ordered.stopped;
        report.unverified = unknown.len() - ordered.records;
        Ok(report)
    }

    /// Every generation, oldest first, and the positions of those without a
    /// record. `None` when there is nothing to record.
    async fn unrecorded_generations(
        &self,
        pk_columns: &[String],
    ) -> Result<Option<(Vec<Generation>, Vec<usize>)>> {
        if pk_columns.is_empty() {
            return Ok(None);
        }
        let Some(manifest) = self.manifest_store.read_latest().await? else {
            return Ok(None);
        };
        let mut sstables = manifest.sstables.clone();
        sstables.sort_by_key(|s| s.generation);
        // Records never change, so once every generation's is known a pass
        // costs the manifest read above and nothing else.
        if sstables
            .iter()
            .all(|sstable| cached_pk_overlap(&self.generation_uri(sstable)).is_some())
        {
            return Ok(None);
        }
        let generations: Vec<Generation> = futures::stream::iter(sstables)
            .map(|sstable| async move { self.open_for_overlap(&sstable, pk_columns).await })
            .buffered(GENERATION_OPENS_IN_FLIGHT)
            .try_collect()
            .await?;
        let unknown: Vec<usize> = (0..generations.len())
            .filter(|&i| generations[i].overlap.is_none())
            .collect();
        Ok((!unknown.is_empty()).then_some((generations, unknown)))
    }

    async fn open_for_overlap(
        &self,
        sstable: &SsTable,
        pk_columns: &[String],
    ) -> Result<Generation> {
        let uri = self.generation_uri(sstable);
        let params = self.store_params.as_ref().map(derived_store_params);
        let dataset = Arc::new(self.open_generation(&uri).await?);
        let overlap = load_pk_overlap(&dataset).await?;
        let membership = open_pk_index(
            &uri,
            self.session.as_ref(),
            params.as_ref(),
            None,
            pk_columns,
        )
        .await?;
        let rows = match overlap {
            Some(overlap) => overlap.rows,
            None => dataset.count_rows(None).await? as u64,
        };
        Ok(Generation {
            uri,
            dataset,
            overlap,
            membership,
            rows,
        })
    }

    async fn write_pk_overlap(&self, uri: &str, overlap: PkOverlap) -> Result<()> {
        let dataset = self.open_generation(uri).await?;
        let path = dataset.base.clone().join(PK_OVERLAP_FILE);
        self.object_store
            .inner
            .put(&path, bytes::Bytes::from(overlap.encode()).into())
            .await
            .map_err(|e| Error::io(format!("write {path}: {e}")))?;
        install_pk_overlap(uri, overlap);
        Ok(())
    }

    /// The record of a merge's output, from its inputs' records: rows the
    /// merge dropped were keys held by more than one input, each of which an
    /// input's record counted once as held by an older generation, so the
    /// output holds `sum(older) - (sum(rows) - rows)` keys an older
    /// generation also holds. `None` when an input has no record, or holds
    /// delete markers, which a merge can drop together with the rows they
    /// deleted.
    pub(super) async fn merged_overlap(
        &self,
        inputs: &[SsTable],
        rows: u64,
    ) -> Result<Option<PkOverlap>> {
        let mut input_rows = 0u64;
        let mut older = 0u64;
        for sstable in inputs {
            let dataset = self.open_generation(&self.generation_uri(sstable)).await?;
            match load_pk_overlap(&dataset).await? {
                Some(overlap) if overlap.tombstones == 0 => {
                    input_rows += overlap.rows;
                    older += overlap.older;
                }
                _ => return Ok(None),
            }
        }
        let dropped = input_rows.checked_sub(rows);
        Ok(dropped
            .and_then(|dropped| older.checked_sub(dropped))
            .filter(|&older| older <= rows)
            .map(|older| PkOverlap {
                rows,
                older,
                tombstones: 0,
                filter: false,
            }))
    }

    /// Record a merge's output before it commits.
    pub(super) async fn write_merged_overlap(
        &self,
        gen_path: &object_store::path::Path,
        uri: &str,
        overlap: PkOverlap,
    ) -> Result<()> {
        let path = gen_path.clone().join(PK_OVERLAP_FILE);
        self.object_store
            .inner
            .put(&path, bytes::Bytes::from(overlap.encode()).into())
            .await
            .map_err(|e| Error::io(format!("write {path}: {e}")))?;
        install_pk_overlap(uri, overlap);
        Ok(())
    }

    /// Read every generation's key index in key order at once and record the
    /// ones without a record. Returns how many records and strong blooms were
    /// written.
    async fn ordered_overlaps(
        &self,
        generations: &[Generation],
        pk_columns: &[String],
    ) -> Result<OrderedOutcome> {
        let mut streams: Vec<Option<KeyStream>> = Vec::with_capacity(generations.len());
        let mut key_type = None;
        for generation in generations {
            let btree = match &generation.membership {
                GenMembership::OnDisk { index, .. } => index.as_any().downcast_ref::<BTreeIndex>(),
                GenMembership::InMemory { .. } => None,
            };
            let Some(btree) = btree else {
                // Sorted from its rows below, once the key type is known.
                streams.push(None);
                continue;
            };
            let stream = btree.sorted_data_stream(ORDERED_READ_AHEAD).await?;
            let data_type = stream.schema().field(0).data_type().clone();
            if key_type.get_or_insert_with(|| data_type.clone()) != &data_type {
                return Err(Error::internal(
                    "generations of one shard index keys of different types",
                ));
            }
            streams.push(Some(
                stream
                    .map(|batch| batch.map_err(|e| Error::io(e.to_string())))
                    .boxed(),
            ));
        }
        // A generation written before key indexes existed has only its rows.
        // They are few enough to sort here, in the order the merge compares.
        if streams.iter().any(Option::is_none) && pk_columns.len() != 1 {
            return Ok(OrderedOutcome {
                stopped: Some("a generation without a key index has a composite key"),
                ..Default::default()
            });
        }
        let key_type = match key_type {
            Some(key_type) => key_type,
            None => generations[0]
                .dataset
                .schema()
                .field(&pk_columns[0])
                .ok_or_else(|| Error::internal("primary key column is missing"))?
                .data_type(),
        };
        let streams: Vec<KeyStream> =
            futures::future::try_join_all(streams.into_iter().zip(generations).map(
                |(stream, generation)| {
                    let key_type = key_type.clone();
                    async move {
                        match stream {
                            Some(stream) => Ok(stream),
                            None => {
                                sorted_keys_from_rows(
                                    &generation.dataset,
                                    &pk_columns[0],
                                    &key_type,
                                )
                                .await
                            }
                        }
                    }
                },
            ))
            .await?;
        // A strong bloom can be built from the index only when the index holds
        // the key as the scan hashes it: one column, of the column's own type.
        let hashable = pk_columns.len() == 1
            && generations[0]
                .dataset
                .schema()
                .field(&pk_columns[0])
                .is_some_and(|field| field.data_type() == key_type);
        let weak: Vec<bool> = generations
            .iter()
            .map(|g| hashable && !g.strong() && g.overlap.is_none())
            .collect();

        let mut receivers = Vec::with_capacity(streams.len());
        for mut stream in streams {
            let (tx, rx) = mpsc::channel::<Result<RecordBatch>>(ORDERED_READ_AHEAD);
            tokio::spawn(async move {
                while let Some(batch) = stream.next().await {
                    let failed = batch.is_err();
                    if tx.send(batch).await.is_err() || failed {
                        break;
                    }
                }
            });
            receivers.push(rx);
        }
        let blooms: Vec<Option<Sbbf>> = generations
            .iter()
            .zip(&weak)
            .map(|(g, &weak)| weak.then(|| empty_pk_bloom(g.rows as usize)).transpose())
            .collect::<Result<_>>()?;
        log::info!(
            "ordered overlap pass: merging {} key streams",
            receivers.len()
        );
        let counted =
            tokio::task::spawn_blocking(move || merge_counts(receivers, key_type, blooms))
                .await
                .map_err(|e| Error::io(format!("ordered overlap pass: {e}")))??;

        let mut outcome = OrderedOutcome::default();
        for ((generation, count), bloom) in
            generations.iter().zip(counted.counts).zip(counted.blooms)
        {
            // Records are written once; a probe running beside this pass may
            // have recorded the generation meanwhile.
            if generation.overlap.is_some() || cached_pk_overlap(&generation.uri).is_some() {
                continue;
            }
            if count.keys != generation.rows {
                // The index and the rows disagree about how many keys there
                // are; a record would be a guess.
                log::warn!(
                    "{}: key index holds {} keys for {} rows; leaving it unrecorded",
                    generation.uri,
                    count.keys,
                    generation.rows
                );
                outcome.mismatched += 1;
                continue;
            }
            let filter = match bloom {
                Some(bloom) => {
                    let path = generation.dataset.base.clone().join(PK_FILTER_FILE);
                    self.object_store
                        .inner
                        .put(&path, bytes::Bytes::from(encode_pk_bloom(&bloom)).into())
                        .await
                        .map_err(|e| Error::io(format!("write {path}: {e}")))?;
                    install_pk_bloom(generation.dataset.uri(), Arc::new(bloom));
                    outcome.filters += 1;
                    true
                }
                None => false,
            };
            let tombstones = tombstone_rows(&generation.dataset).await?;
            self.write_pk_overlap(
                &generation.uri,
                PkOverlap {
                    rows: generation.rows,
                    older: count.older,
                    tombstones,
                    filter,
                },
            )
            .await?;
            outcome.records += 1;
        }
        Ok(outcome)
    }
}

/// What [`MemTableFlusher::ordered_overlaps`] did.
#[derive(Default)]
struct OrderedOutcome {
    records: usize,
    filters: usize,
    mismatched: usize,
    stopped: Option<&'static str>,
}

/// Batches of keys in ascending order, the key in column 0.
type KeyStream = futures::stream::BoxStream<'static, Result<RecordBatch>>;

/// Rows sorted per batch at most this many at a time when emitted.
const SORTED_BATCH_ROWS: usize = 65_536;

/// A generation's live keys in the order [`merge_counts`] compares them, read
/// from its rows, for a generation that has no key index to read them from.
async fn sorted_keys_from_rows(
    dataset: &Dataset,
    pk_column: &str,
    key_type: &arrow_schema::DataType,
) -> Result<KeyStream> {
    let mut scanner = dataset.scan();
    scanner.project(&[pk_column])?;
    let batches: Vec<RecordBatch> = scanner.try_into_stream().await?.try_collect().await?;
    let key_type = key_type.clone();
    let sorted = tokio::task::spawn_blocking(move || -> Result<Vec<RecordBatch>> {
        let columns = batches
            .iter()
            .map(|b| arrow_cast::cast(b.column(0), &key_type))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let refs: Vec<&dyn Array> = columns.iter().map(|c| c.as_ref()).collect();
        if refs.is_empty() {
            return Ok(Vec::new());
        }
        let keys = arrow_select::concat::concat(&refs)?;
        let converter = RowConverter::new(vec![SortField::new(key_type.clone())])?;
        let rows = converter.convert_columns(&[keys.clone()])?;
        let mut order: Vec<u32> = (0..rows.num_rows() as u32).collect();
        order.sort_unstable_by(|&a, &b| rows.row(a as usize).cmp(&rows.row(b as usize)));
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "values",
            key_type.clone(),
            true,
        )]));
        order
            .chunks(SORTED_BATCH_ROWS)
            .map(|chunk| {
                let taken = arrow_select::take::take(
                    keys.as_ref(),
                    &arrow_array::UInt32Array::from(chunk.to_vec()),
                    None,
                )?;
                Ok(RecordBatch::try_new(schema.clone(), vec![taken])?)
            })
            .collect()
    })
    .await
    .map_err(|e| Error::io(format!("sort keys: {e}")))??;
    Ok(futures::stream::iter(sorted.into_iter().map(Ok)).boxed())
}

/// Delete markers among a generation's live rows.
async fn tombstone_rows(dataset: &Dataset) -> Result<u64> {
    if dataset.schema().field(TOMBSTONE).is_none() {
        return Ok(0);
    }
    Ok(dataset
        .count_rows(Some(format!("{TOMBSTONE} = true")))
        .await? as u64)
}

/// Probe each live key of `generation` against `older`, newest first.
async fn probe_overlap(
    generation: &Generation,
    older: &[GenMembership],
    pk_columns: &[String],
) -> Result<PkOverlap> {
    let mut columns = pk_columns.to_vec();
    let has_tombstone = generation.dataset.schema().field(TOMBSTONE).is_some();
    if has_tombstone {
        columns.push(TOMBSTONE.to_string());
    }
    let mut scanner = generation.dataset.scan();
    scanner.project(&columns)?;
    let pk_indices: Vec<usize> = (0..pk_columns.len()).collect();
    let older = Arc::new(older.to_vec());
    let mut batches = scanner
        .try_into_stream()
        .await?
        .map(|batch| {
            let older = older.clone();
            let pk_indices = pk_indices.clone();
            async move {
                let batch = batch?;
                // The bloom checks are rows times generations of CPU work.
                let candidates = tokio::task::spawn_blocking({
                    let batch = batch.clone();
                    let older = older.clone();
                    move || {
                        let hashes: Vec<u64> = (0..batch.num_rows())
                            .map(|row| compute_pk_hash(&batch, &pk_indices, row))
                            .collect();
                        older
                            .iter()
                            .map(|membership| {
                                (0..batch.num_rows())
                                    .filter(|&row| membership.may_contain(hashes[row]))
                                    .collect::<Vec<usize>>()
                            })
                            .collect::<Vec<_>>()
                    }
                })
                .await
                .map_err(|e| Error::io(format!("overlap probe: {e}")))?;
                // A bloom's false positives are confirmed in that generation's
                // key index, a read of the store per generation with any.
                // Confirmed together, they cost one round trip, not one per
                // generation in turn.
                let mut lookups = Vec::new();
                for (membership, rows) in older.iter().zip(candidates) {
                    if rows.is_empty() {
                        continue;
                    }
                    let keys = rows
                        .iter()
                        .map(|&row| {
                            let values = (0..pk_columns_len(&batch, has_tombstone))
                                .map(|col| {
                                    datafusion::common::ScalarValue::try_from_array(
                                        batch.column(col),
                                        row,
                                    )
                                    .map_err(|e| Error::io(e.to_string()))
                                })
                                .collect::<Result<Vec<_>>>()?;
                            on_disk_pk_key(&values)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    lookups.push(async move {
                        let present = membership.contains_keys(&keys).await?;
                        Ok::<_, Error>(
                            rows.into_iter()
                                .zip(present)
                                .filter_map(|(row, present)| present.then_some(row))
                                .collect::<Vec<usize>>(),
                        )
                    });
                }
                let mut found = vec![false; batch.num_rows()];
                let mut confirmed =
                    futures::stream::iter(lookups).buffer_unordered(PROBE_LOOKUPS_IN_FLIGHT);
                while let Some(rows) = confirmed.try_next().await? {
                    for row in rows {
                        found[row] = true;
                    }
                }
                let tombstones = if has_tombstone {
                    let column = batch.column(batch.num_columns() - 1);
                    column
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .map_or(0, |flags| flags.true_count())
                } else {
                    0
                };
                Ok::<_, Error>((
                    batch.num_rows() as u64,
                    found.iter().filter(|&&f| f).count() as u64,
                    tombstones as u64,
                ))
            }
        })
        .buffered(PROBE_BATCHES_IN_FLIGHT);
    let mut overlap = PkOverlap {
        rows: 0,
        older: 0,
        tombstones: 0,
        filter: false,
    };
    while let Some((rows, older, tombstones)) = batches.try_next().await? {
        overlap.rows += rows;
        overlap.older += older;
        overlap.tombstones += tombstones;
    }
    Ok(overlap)
}

/// The key columns of a probe batch: all but a trailing delete marker.
fn pk_columns_len(batch: &RecordBatch, has_tombstone: bool) -> usize {
    batch.num_columns() - usize::from(has_tombstone)
}

#[derive(Clone, Copy, Default)]
struct Count {
    /// Distinct keys in the generation.
    keys: u64,
    /// Of them, keys an older generation holds.
    older: u64,
}

struct Counted {
    counts: Vec<Count>,
    blooms: Vec<Option<Sbbf>>,
}

/// One generation's key index, read in key order.
struct Cursor {
    receiver: mpsc::Receiver<Result<RecordBatch>>,
    /// The current batch's keys as one column, for hashing.
    keys: Option<RecordBatch>,
    rows: Option<Rows>,
    position: usize,
}

impl Cursor {
    /// Move to the next key; `false` once the index is exhausted. A new
    /// cursor has no batch, so its first call moves to the first key.
    fn advance(&mut self, converter: &RowConverter) -> Result<bool> {
        if let Some(rows) = &self.rows
            && self.position + 1 < rows.num_rows()
        {
            self.position += 1;
            return Ok(true);
        }
        loop {
            let Some(batch) = self.receiver.blocking_recv() else {
                self.rows = None;
                self.keys = None;
                return Ok(false);
            };
            let batch = batch?;
            if batch.num_rows() == 0 {
                continue;
            }
            let values = batch.column(0).clone();
            self.rows = Some(
                converter
                    .convert_columns(&[values.clone()])
                    .map_err(|e| Error::io(e.to_string()))?,
            );
            self.keys = Some(
                RecordBatch::try_from_iter([("key", values)])
                    .map_err(|e| Error::io(e.to_string()))?,
            );
            self.position = 0;
            return Ok(true);
        }
    }

    fn row(&self) -> arrow_row::Row<'_> {
        self.rows
            .as_ref()
            .expect("a cursor in the heap has a row")
            .row(self.position)
    }
}

/// Merge the generations' key streams, oldest generation first in
/// `receivers`, counting each generation's distinct keys and those an older
/// generation also holds, and hashing keys into the blooms given.
fn merge_counts(
    receivers: Vec<mpsc::Receiver<Result<RecordBatch>>>,
    key_type: arrow_schema::DataType,
    mut blooms: Vec<Option<Sbbf>>,
) -> Result<Counted> {
    let converter =
        RowConverter::new(vec![SortField::new(key_type)]).map_err(|e| Error::io(e.to_string()))?;
    let mut cursors: Vec<Cursor> = receivers
        .into_iter()
        .map(|receiver| Cursor {
            receiver,
            keys: None,
            rows: None,
            position: 0,
        })
        .collect();
    let mut heap: Vec<usize> = Vec::with_capacity(cursors.len());
    for (at, cursor) in cursors.iter_mut().enumerate() {
        if cursor.advance(&converter)? {
            heap.push(at);
        }
    }
    // Ties go to the older generation, so a run of equal keys is popped
    // oldest first.
    let less = |cursors: &[Cursor], a: usize, b: usize| {
        cursors[a].row().cmp(&cursors[b].row()).then(a.cmp(&b)) == std::cmp::Ordering::Less
    };
    let sift_down = |heap: &mut Vec<usize>, cursors: &[Cursor], mut at: usize| {
        loop {
            let left = 2 * at + 1;
            if left >= heap.len() {
                break;
            }
            let right = left + 1;
            let child = if right < heap.len() && less(cursors, heap[right], heap[left]) {
                right
            } else {
                left
            };
            if less(cursors, heap[child], heap[at]) {
                heap.swap(child, at);
                at = child;
            } else {
                break;
            }
        }
    };
    for at in (0..heap.len() / 2).rev() {
        sift_down(&mut heap, &cursors, at);
    }
    log::info!(
        "ordered overlap pass: every stream's first batch read, {} streams with keys",
        heap.len()
    );
    let started = std::time::Instant::now();
    let mut merged = 0u64;

    let mut counts = vec![Count::default(); cursors.len()];
    // The run of equal keys being counted: the generations it has met so far.
    let mut run: Vec<u8> = Vec::new();
    let mut run_generations: Vec<usize> = Vec::new();
    while let Some(&top) = heap.first() {
        let key = cursors[top].row();
        if run_generations.is_empty() || key.as_ref() != run.as_slice() {
            run.clear();
            run.extend_from_slice(key.as_ref());
            run_generations.clear();
        }
        // An index holds each key once; a repeat within one generation is not
        // another holder.
        if run_generations.last() != Some(&top) {
            counts[top].keys += 1;
            if !run_generations.is_empty() {
                counts[top].older += 1;
            }
            run_generations.push(top);
            if let (Some(bloom), Some(keys)) = (&mut blooms[top], &cursors[top].keys) {
                bloom.insert_hash(compute_pk_hash(keys, &[0], cursors[top].position));
            }
        }
        merged += 1;
        if merged % 250_000_000 == 0 {
            log::info!(
                "ordered overlap pass: {merged} keys merged in {:?}",
                started.elapsed()
            );
        }
        if cursors[top].advance(&converter)? {
            sift_down(&mut heap, &cursors, 0);
        } else {
            let last = heap.pop().expect("non-empty");
            if !heap.is_empty() {
                heap[0] = last;
                sift_down(&mut heap, &cursors, 0);
            }
        }
    }
    Ok(Counted { counts, blooms })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_round_trips_and_anything_else_reads_as_none() {
        let overlap = PkOverlap {
            rows: 10,
            older: 3,
            tombstones: 1,
            filter: true,
        };
        assert_eq!(PkOverlap::decode(&overlap.encode()), Some(overlap));
        assert_eq!(PkOverlap::decode(b"garbage"), None);
        let mut bytes = overlap.encode();
        bytes[8..16].copy_from_slice(&2u64.to_le_bytes());
        assert_eq!(PkOverlap::decode(&bytes), None, "more older keys than rows");
    }

    #[test]
    fn a_generation_is_keyed_by_its_path_under_the_shard() {
        assert_eq!(
            generation_key("s3://bucket/t.lance/_mem_wal/shard/0a1b2c3d_gen_7/"),
            "_mem_wal/shard/0a1b2c3d_gen_7"
        );
        assert_eq!(
            generation_key("file:///tmp/t.lance//_mem_wal/shard/0a1b2c3d_gen_7"),
            "_mem_wal/shard/0a1b2c3d_gen_7"
        );
    }
}
