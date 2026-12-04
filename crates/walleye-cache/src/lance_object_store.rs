//! Versioned ordinary object reads through the same backend as Lance metadata
//! and indexes. Query scopes pin object versions; every fill is conditional on
//! that exact version, while writes and listings remain origin operations.

use std::{borrow::Cow, collections::HashMap, fmt, sync::Arc};

use bytes::Bytes;
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use lance_core::cache::{
    CacheBackend, CacheCodec, CacheCodecImpl, CacheEntryReader, CacheEntryWriter, CacheKey,
    CacheKeySchema, Context, DeepSizeOf, KeyBuilder, LanceCache,
};
use object_store::{
    Attributes, CopyOptions, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
    path::Path,
};
use tokio::sync::OnceCell;

use crate::LanceCacheError;

/// Largest origin GET one cache fill issues. Misses inside one span share it,
/// so a cold scan pays one round trip per span rather than per block.
const FILL_SPAN_BYTES: u64 = 8 * 1024 * 1024;
/// Spans one read fills at once, ahead of the consumer.
const FILL_SPANS_IN_FLIGHT: usize = 4;

#[derive(Clone, Debug)]
struct Version {
    meta: ObjectMeta,
    attributes: Attributes,
}

type Versions = std::sync::Mutex<HashMap<(Path, Option<String>), Arc<OnceCell<Version>>>>;

#[derive(Clone, Debug)]
struct BlockKey {
    identity: Arc<str>,
    path: Path,
    e_tag: Option<String>,
    version: Option<String>,
    size: u64,
    geometry: u64,
    start: u64,
    /// A file the Lance naming contract says is written once. Its blocks are
    /// keyed by path alone, without the origin's validator, so a writer can
    /// store them before the origin has assigned one.
    immutable: bool,
}

#[derive(Debug)]
struct Block(Bytes);

impl DeepSizeOf for Block {
    /// Charge the byte payload held by this value.
    fn deep_size_of_children(&self, _context: &mut Context) -> usize {
        self.0.len()
    }
}

impl CacheCodecImpl for Block {
    const TYPE_ID: &'static str = "lakeday.lance.object-block";
    const CURRENT_VERSION: u32 = 1;

    /// Write one bounded raw byte block into Lance's codec envelope.
    fn serialize(&self, writer: &mut CacheEntryWriter<'_>) -> lance_core::Result<()> {
        writer.write_raw(&self.0)
    }

    /// Recover the immutable byte block without copying its payload.
    fn deserialize(reader: &mut CacheEntryReader<'_>) -> lance_core::Result<Self> {
        Ok(Self(reader.read_raw()?))
    }
}

impl CacheKey for BlockKey {
    type ValueType = Block;

    /// Supply the diagnostic logical key required by Lance's cache interface.
    fn key(&self) -> Cow<'_, str> {
        format!("{}:{}", self.path, self.start).into()
    }

    /// Separate raw blocks from every decoded Lance value type.
    fn type_name() -> &'static str {
        "lakeday.lance.object-block"
    }

    /// Declare the exact field layout streamed into the opaque key.
    fn schema() -> CacheKeySchema {
        CacheKeySchema::new("lakeday.lance.object-block", 1)
    }

    /// Include binding, version, length, geometry and range without textual aliases.
    fn write_key(&self, builder: &mut KeyBuilder) {
        builder.write_str(&self.identity);
        builder.write_str(self.path.as_ref());
        // An immutable file has one content per path. Its key leaves out the
        // validator and writes an impossible size, so it never matches a
        // validated key and a written block matches a read one.
        let (e_tag, size) = if self.immutable {
            (&None, u64::MAX)
        } else {
            (&self.e_tag, self.size)
        };
        for value in [e_tag, &self.version] {
            match value {
                Some(value) => {
                    builder.write_some();
                    builder.write_str(value);
                }
                None => builder.write_none(),
            }
        }
        builder.write_u64(size);
        builder.write_u64(self.geometry);
        builder.write_u64(self.start);
    }

    /// Allow ordinary byte blocks to survive process restart.
    fn codec() -> Option<CacheCodec> {
        Some(CacheCodec::from_impl::<Block>())
    }
}

/// An object-store view backed by the process-wide Lance/Foyer cache.
#[derive(Debug)]
pub struct LanceCachedObjectStore {
    origin: Arc<dyn ObjectStore>,
    cache: LanceCache,
    identity: Arc<str>,
    geometry: u64,
    immutable_lance_files: bool,
    /// Whether a miss is stored. A reader whose data is about to be replaced,
    /// like a merge reading the generations it rewrites, uses what is cached
    /// but would only evict what queries need by filling it.
    fill: bool,
    /// Versions pinned by one query, like its catalog snapshot and query plan.
    /// This state is never shared between query invocations or persisted.
    versions: Option<Versions>,
}

impl LanceCachedObjectStore {
    /// Attach byte reads to an existing cache authority; never open another device.
    pub fn new(
        origin: Arc<dyn ObjectStore>,
        backend: Arc<dyn CacheBackend>,
        identity: &str,
        data_block_bytes: usize,
    ) -> std::result::Result<Self, LanceCacheError> {
        if !(4096..=8 * 1024 * 1024).contains(&data_block_bytes)
            || !data_block_bytes.is_power_of_two()
        {
            return Err(LanceCacheError::BlockSizeInvalid(data_block_bytes));
        }
        Ok(Self {
            origin,
            cache: LanceCache::with_backend(backend),
            identity: Arc::from(identity),
            geometry: data_block_bytes as u64,
            versions: None,
            immutable_lance_files: false,
            fill: true,
        })
    }

    /// Serve hits from the cache but leave misses out of it.
    pub fn without_fill(mut self) -> Self {
        self.fill = false;
        self
    }

    /// Trust the host-owned Lance data/index naming contract across queries and restarts.
    /// Callers must use this only for managed Lance storage whose files are never overwritten.
    /// Mutable manifests, pointers, WAL objects and unrecognized paths always revalidate.
    pub fn with_immutable_lance_files(mut self) -> Self {
        self.immutable_lance_files = true;
        self.versions = None;
        self
    }

    /// Pin each object's validated version for one read-only Query invocation.
    /// The host must create a new view for the next query. Long-lived writers
    /// use the normal view, which validates current metadata on every read.
    pub fn for_query_snapshot(mut self) -> Self {
        self.versions = Some(std::sync::Mutex::new(HashMap::new()));
        self
    }

    /// Whether `path` is a file this store trusts never to be overwritten.
    fn immutable(&self, path: &Path) -> bool {
        self.immutable_lance_files && immutable_lance_path(path)
    }

    /// The block key a write of `path` stores its bytes under, when it is
    /// stored at all: only an immutable file's content is fixed by its path.
    fn written(&self, path: &Path) -> Option<BlockKey> {
        self.immutable(path).then(|| BlockKey {
            identity: Arc::clone(&self.identity),
            path: path.clone(),
            e_tag: None,
            version: None,
            size: 0,
            geometry: self.geometry,
            start: 0,
            immutable: true,
        })
    }

    /// Resolve one version before touching cached bytes, coalescing query HEADs.
    async fn version(&self, path: &Path, options: &GetOptions) -> Result<Version> {
        let load = || async {
            let result = self
                .origin
                .get_opts(
                    path,
                    GetOptions {
                        head: true,
                        version: options.version.clone(),
                        extensions: options.extensions.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            Ok::<_, object_store::Error>(Version {
                meta: result.meta,
                attributes: result.attributes,
            })
        };
        let version = if self.immutable(path) {
            let key = VersionKey {
                identity: Arc::clone(&self.identity),
                path: path.clone(),
                version: options.version.clone(),
            };
            // The cache keeps only a message for a failed load, but callers
            // tell a missing file from a failed read by the error's kind: a
            // generation written before its key index existed is rebuilt
            // when the index reads as not found. Keep the origin's own error.
            let failed = std::sync::Mutex::new(None);
            let found = self
                .cache
                .get_or_insert_with_key(key, || async {
                    load().await.map_err(|error| {
                        let message = lance_core::Error::io(error.to_string());
                        *failed
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error);
                        message
                    })
                })
                .await;
            match found {
                Ok(version) => (*version).clone(),
                Err(error) => {
                    return Err(failed
                        .into_inner()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .unwrap_or_else(|| object_store::Error::Generic {
                            store: "LanceCachedObjectStore",
                            source: Box::new(error),
                        }));
                }
            }
        } else if let Some(versions) = &self.versions {
            let cell = {
                let mut versions = versions
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                Arc::clone(
                    versions
                        .entry((path.clone(), options.version.clone()))
                        .or_default(),
                )
            };
            cell.get_or_try_init(load).await?.clone()
        } else {
            load().await?
        };
        options.check_preconditions(&version.meta)?;
        Ok(version)
    }

    /// Fill one exact block conditionally, so a HEAD/GET race cannot poison it.
    async fn block(
        cache: LanceCache,
        origin: Arc<dyn ObjectStore>,
        key: BlockKey,
    ) -> Result<Bytes> {
        let end = key.size.min(key.start.saturating_add(key.geometry));
        let expected = key.clone();
        let value = cache
            .get_or_insert_with_key(key, move || async move {
                let response = origin
                    .get_opts(
                        &expected.path,
                        GetOptions {
                            range: Some((expected.start..end).into()),
                            if_match: expected.e_tag.clone(),
                            version: expected.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|error| lance_core::Error::io(error.to_string()))?;
                if response.meta.size != expected.size
                    || response.meta.e_tag != expected.e_tag
                    || response.range != (expected.start..end)
                {
                    return Err(lance_core::Error::io(
                        "origin changed while filling a Lance cache block",
                    ));
                }
                let bytes = response
                    .bytes()
                    .await
                    .map_err(|error| lance_core::Error::io(error.to_string()))?;
                if bytes.len() as u64 != end - expected.start {
                    return Err(lance_core::Error::io(
                        "origin returned an incomplete Lance cache block",
                    ));
                }
                Ok(Block(bytes))
            })
            .await
            .map_err(|error| object_store::Error::Generic {
                store: "LanceCachedObjectStore",
                source: Box::new(error),
            })?;
        Ok(value.0.clone())
    }

    /// Read a run of consecutive blocks, filling every miss in it with one
    /// ranged GET instead of one round trip per block. A lone miss keeps the
    /// single-flight fill, so concurrent point reads still share one request.
    async fn span(
        cache: LanceCache,
        origin: Arc<dyn ObjectStore>,
        template: BlockKey,
        blocks: std::ops::Range<u64>,
        fill: bool,
    ) -> Result<Vec<(u64, Bytes)>> {
        let geometry = template.geometry;
        let key = |number: u64| {
            let mut key = template.clone();
            key.start = number * geometry;
            key
        };
        let mut parts: Vec<Option<Bytes>> =
            futures::future::join_all(blocks.clone().map(|number| {
                let key = key(number);
                let cache = cache.clone();
                async move { cache.get_with_key(&key).await.map(|block| block.0.clone()) }
            }))
            .await;
        let missing: Vec<usize> = (0..parts.len()).filter(|&i| parts[i].is_none()).collect();
        match missing.as_slice() {
            [] => {}
            [only] if fill => {
                let number = blocks.start + *only as u64;
                parts[*only] = Some(Self::block(cache, origin, key(number)).await?);
            }
            [head, ..] => {
                let tail = missing.last().expect("a non-empty run");
                let from = (blocks.start + *head as u64) * geometry;
                let to = template
                    .size
                    .min((blocks.start + *tail as u64 + 1) * geometry);
                let fail = |message: &'static str| object_store::Error::Generic {
                    store: "LanceCachedObjectStore",
                    source: message.into(),
                };
                let response = origin
                    .get_opts(
                        &template.path,
                        GetOptions {
                            range: Some((from..to).into()),
                            if_match: template.e_tag.clone(),
                            version: template.version.clone(),
                            ..Default::default()
                        },
                    )
                    .await?;
                if response.meta.size != template.size
                    || response.meta.e_tag != template.e_tag
                    || response.range != (from..to)
                {
                    return Err(fail("origin changed while filling Lance cache blocks"));
                }
                let bytes = response.bytes().await?;
                if bytes.len() as u64 != to - from {
                    return Err(fail("origin returned incomplete Lance cache blocks"));
                }
                for (index, part) in parts.iter_mut().enumerate().take(*tail + 1).skip(*head) {
                    if part.is_some() {
                        continue;
                    }
                    let key = key(blocks.start + index as u64);
                    let begin = (key.start - from) as usize;
                    let end = bytes.len().min(begin + geometry as usize);
                    let block = bytes.slice(begin..end);
                    if fill {
                        cache
                            .insert_with_key(&key, Arc::new(Block(block.clone())))
                            .await;
                    }
                    *part = Some(block);
                }
            }
        }
        Ok(blocks
            .zip(parts)
            .map(|(number, part)| (number * geometry, part.expect("every block filled")))
            .collect())
    }
}

impl fmt::Display for LanceCachedObjectStore {
    /// Avoid exposing the storage binding or object paths in display output.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Lance cached object store")
    }
}

/// Cuts a written byte stream into cache blocks at their offsets in the file.
/// Whole blocks are copied out of the caller's buffers, so a cached block
/// never keeps a whole upload part alive.
struct Blocks {
    geometry: usize,
    /// Offset of the first byte of `partial`.
    offset: u64,
    partial: Vec<u8>,
    done: Vec<(u64, Bytes)>,
}

impl Blocks {
    fn new(geometry: u64) -> Self {
        Self {
            geometry: geometry as usize,
            offset: 0,
            partial: Vec::new(),
            done: Vec::new(),
        }
    }

    /// Append the next bytes of the file.
    fn push(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let take = (self.geometry - self.partial.len()).min(bytes.len());
            self.partial.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.partial.len() == self.geometry {
                self.seal();
            }
        }
    }

    /// The file has ended: its last, short block is complete too.
    fn finish(&mut self) {
        if !self.partial.is_empty() {
            self.seal();
        }
    }

    fn seal(&mut self) {
        let block = std::mem::replace(&mut self.partial, Vec::with_capacity(self.geometry));
        let length = block.len() as u64;
        self.done.push((self.offset, Bytes::from(block)));
        self.offset += length;
    }

    /// The blocks completed since the last call.
    fn take(&mut self) -> Vec<(u64, Bytes)> {
        std::mem::take(&mut self.done)
    }
}

/// Store written blocks of an immutable file under the keys a read uses.
async fn insert_blocks(cache: &LanceCache, template: &BlockKey, blocks: Vec<(u64, Bytes)>) {
    for (start, bytes) in blocks {
        let mut key = template.clone();
        key.start = start;
        cache.insert_with_key(&key, Arc::new(Block(bytes))).await;
    }
}

/// A multipart upload of an immutable file that stores each part's blocks
/// once the origin has accepted the part, and the last block once the upload
/// completes. A part that fails stores nothing. An upload that never
/// completes leaves blocks no read reaches, because a read first asks the
/// origin for the file's size and a file that was never completed has none.
struct WriteThrough {
    upload: Box<dyn MultipartUpload>,
    cache: LanceCache,
    template: BlockKey,
    blocks: Blocks,
}

impl fmt::Debug for WriteThrough {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WriteThrough")
    }
}

#[async_trait::async_trait]
impl MultipartUpload for WriteThrough {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        // Parts are numbered in call order, so offsets are fixed here even
        // though the uploads below may finish in any order.
        for chunk in data.iter() {
            self.blocks.push(chunk);
        }
        let blocks = self.blocks.take();
        let part = self.upload.put_part(data);
        let cache = self.cache.clone();
        let template = self.template.clone();
        Box::pin(async move {
            part.await?;
            insert_blocks(&cache, &template, blocks).await;
            Ok(())
        })
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.upload.complete().await?;
        self.blocks.finish();
        insert_blocks(&self.cache, &self.template, self.blocks.take()).await;
        Ok(result)
    }

    async fn abort(&mut self) -> Result<()> {
        self.upload.abort().await
    }
}

#[async_trait::async_trait]
impl ObjectStore for LanceCachedObjectStore {
    /// Mutations retain the origin's conditional and durability semantics.
    /// An immutable file is also stored in the cache once the origin has it.
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let Some(template) = self.written(path) else {
            return self.origin.put_opts(path, payload, options).await;
        };
        let result = self.origin.put_opts(path, payload.clone(), options).await?;
        let mut blocks = Blocks::new(template.geometry);
        for chunk in payload.iter() {
            blocks.push(chunk);
        }
        blocks.finish();
        insert_blocks(&self.cache, &template, blocks.take()).await;
        Ok(result)
    }

    /// Multipart completion stays with the authoritative origin. An immutable
    /// file's parts are also stored in the cache as each one is uploaded, so
    /// a file never needs to be held whole to be cached.
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.origin.put_multipart_opts(path, options).await?;
        Ok(match self.written(path) {
            Some(template) => Box::new(WriteThrough {
                upload,
                cache: self.cache.clone(),
                blocks: Blocks::new(template.geometry),
                template,
            }),
            None => upload,
        })
    }

    /// Stream bounded cache blocks for the validated requested object version.
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if wal_entry_path(path) {
            // Replay reads each WAL entry once, whole: one plain GET beats a
            // validated, block-split fill that would only evict hot data.
            return self.origin.get_opts(path, options).await;
        }
        let version = self.version(path, &options).await?;
        let pinned_version = options
            .version
            .clone()
            .or_else(|| version.meta.version.clone());
        if !options.head && version.meta.e_tag.is_none() && pinned_version.is_none() {
            // An origin without a stable validator cannot safely populate this cache.
            return self.origin.get_opts(path, options).await;
        }
        let range = match &options.range {
            Some(range) if !options.head => {
                range
                    .as_range(version.meta.size)
                    .map_err(|error| object_store::Error::Generic {
                        store: "LanceCachedObjectStore",
                        source: Box::new(error),
                    })?
            }
            _ => 0..version.meta.size,
        };
        let payload = if options.head || range.is_empty() {
            stream::empty().boxed()
        } else {
            let geometry = self.geometry;
            let first = range.start / geometry;
            let last = range.end.div_ceil(geometry);
            let requested = range.clone();
            let immutable = self.immutable(path);
            let template = BlockKey {
                identity: Arc::clone(&self.identity),
                path: path.clone(),
                e_tag: version.meta.e_tag.clone(),
                // A written block knows only the version the caller asked
                // for, never the one the origin assigned.
                version: if immutable {
                    options.version.clone()
                } else {
                    pinned_version
                },
                size: version.meta.size,
                geometry,
                start: 0,
                immutable,
            };
            let cache = self.cache.clone();
            let origin = Arc::clone(&self.origin);
            let fill = self.fill;
            let span = (FILL_SPAN_BYTES / geometry).max(1);
            stream::iter((first..last).step_by(span as usize))
                .map(move |from| {
                    let blocks = from..(from + span).min(last);
                    Self::span(
                        cache.clone(),
                        Arc::clone(&origin),
                        template.clone(),
                        blocks,
                        fill,
                    )
                })
                .buffered(FILL_SPANS_IN_FLIGHT)
                .map(move |filled| match filled {
                    Ok(blocks) => {
                        let requested = requested.clone();
                        stream::iter(blocks.into_iter().map(move |(start, bytes)| {
                            let begin = requested.start.saturating_sub(start) as usize;
                            let end = bytes.len().min((requested.end - start) as usize);
                            Ok(bytes.slice(begin..end))
                        }))
                        .left_stream()
                    }
                    Err(error) => stream::once(async move { Err(error) }).right_stream(),
                })
                .flatten()
                .boxed()
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta: version.meta,
            range,
            attributes: version.attributes,
        })
    }

    /// Deletes do not mutate immutable version keys; the next normal read revalidates.
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.origin.delete_stream(paths)
    }

    /// Listings always reflect authoritative origin state.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.origin.list(prefix)
    }

    /// Preserve the origin's directory listing semantics.
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.origin.list_with_delimiter(prefix).await
    }

    /// Copies preserve the origin's conditional write semantics.
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.origin.copy_opts(from, to, options).await
    }
}

/// A MemWAL entry: `.../_mem_wal/{shard}/wal/{position}.arrow`, written once.
fn wal_entry_path(path: &Path) -> bool {
    let parts: Vec<_> = path.as_ref().split('/').collect();
    matches!(
        parts.as_slice(),
        [.., "_mem_wal", _, "wal", name] if name.ends_with(".arrow")
    )
}

/// Only UUID-scoped index directories, Lance's UUID-derived data filenames
/// and the key index and blooms of a MemWAL generation are immutable.
fn immutable_lance_path(path: &Path) -> bool {
    let parts: Vec<_> = path.as_ref().split('/').collect();
    generation_file(&parts)
        || parts.windows(2).enumerate().any(|(index, pair)| {
            if pair[0] == "data" && index + 2 == parts.len() {
                pair[1].strip_suffix(".lance").is_some_and(|name| {
                    uuid_name(name)
                        || (name.len() == 50
                            && name.bytes().take(24).all(|b| b == b'0' || b == b'1')
                            && name.bytes().skip(24).all(|b| b.is_ascii_hexdigit()))
                })
            } else {
                pair[0] == "_indices" && index + 2 < parts.len() && uuid_name(pair[1])
            }
        })
}

/// A file a MemWAL flush or merge writes once into its generation directory,
/// `_mem_wal/{shard}/{8 hex}_gen_{n}/`, before the generation is committed.
/// A retried flush or merge writes a directory with a new random prefix, so
/// a path is never written with two contents.
fn generation_file(parts: &[&str]) -> bool {
    let Some(at) = parts.iter().rposition(|part| *part == "_mem_wal") else {
        return false;
    };
    let [_shard, generation, rest @ ..] = &parts[at + 1..] else {
        return false;
    };
    let generation_dir = generation
        .split_once("_gen_")
        .is_some_and(|(hash, number)| {
            hash.len() == 8
                && hash.bytes().all(|b| b.is_ascii_hexdigit())
                && !number.is_empty()
                && number.bytes().all(|b| b.is_ascii_digit())
        });
    generation_dir
        && matches!(
            rest,
            ["pk_bloom.bin" | "bloom_filter.bin" | "pk_filter.bin" | "pk_overlap.bin"]
                | ["_pk_index", _]
        )
}

/// Accept the UUID spelling used by older data files and index directories.
fn uuid_name(name: &str) -> bool {
    (name.len() == 32 && name.bytes().all(|b| b.is_ascii_hexdigit()))
        || (name.len() == 36
            && name.bytes().enumerate().all(|(i, b)| {
                if matches!(i, 8 | 13 | 18 | 23) {
                    b == b'-'
                } else {
                    b.is_ascii_hexdigit()
                }
            }))
}

#[derive(Clone, Debug)]
struct VersionKey {
    identity: Arc<str>,
    path: Path,
    version: Option<String>,
}
impl CacheKey for VersionKey {
    type ValueType = Version;
    /// Identify immutable metadata separately from cached data blocks.
    fn key(&self) -> Cow<'_, str> {
        self.path.as_ref().into()
    }
    /// Keep metadata records separate from other Lance cache types.
    fn type_name() -> &'static str {
        "lakeday.lance.immutable-metadata"
    }
    /// Define the persistent metadata key shape.
    fn schema() -> CacheKeySchema {
        CacheKeySchema::new(Self::type_name(), 1)
    }
    /// Scope immutable file identities to their origin binding and explicit version request.
    fn write_key(&self, builder: &mut KeyBuilder) {
        builder.write_str(&self.identity);
        builder.write_str(self.path.as_ref());
        match &self.version {
            Some(version) => {
                builder.write_some();
                builder.write_str(version);
            }
            None => builder.write_none(),
        }
    }
    /// Preserve validated immutable metadata in the same Foyer disk allocation as data.
    fn codec() -> Option<CacheCodec> {
        Some(CacheCodec::from_impl::<Version>())
    }
}

impl DeepSizeOf for Version {
    /// Charge metadata strings as well as the outer value.
    fn deep_size_of_children(&self, _: &mut Context) -> usize {
        self.meta.location.as_ref().len()
            + self.meta.e_tag.as_ref().map_or(0, String::len)
            + self.meta.version.as_ref().map_or(0, String::len)
            + self
                .attributes
                .iter()
                .map(|(key, value)| format!("{key:?}").len() + value.as_ref().len())
                .sum::<usize>()
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
struct VersionWire {
    path: String,
    modified: String,
    size: u64,
    e_tag: Option<String>,
    version: Option<String>,
    attributes: Vec<(String, String)>,
}
impl CacheCodecImpl for Version {
    const TYPE_ID: &'static str = "lakeday.lance.immutable-metadata";
    const CURRENT_VERSION: u32 = 1;
    /// Store complete origin metadata so cached HEAD responses preserve attributes and conditions.
    fn serialize(&self, writer: &mut CacheEntryWriter<'_>) -> lance_core::Result<()> {
        use object_store::Attribute;
        let attributes = self
            .attributes
            .iter()
            .map(|(key, value)| {
                let key = match key {
                    Attribute::ContentDisposition => "disposition".into(),
                    Attribute::ContentEncoding => "encoding".into(),
                    Attribute::ContentLanguage => "language".into(),
                    Attribute::ContentType => "type".into(),
                    Attribute::CacheControl => "cache".into(),
                    Attribute::StorageClass => "storage".into(),
                    Attribute::Metadata(key) => format!("metadata:{key}"),
                    _ => {
                        return Err(lance_core::Error::io(
                            "unsupported immutable object attribute",
                        ));
                    }
                };
                Ok((key, value.as_ref().to_owned()))
            })
            .collect::<lance_core::Result<Vec<_>>>()?;
        let wire = VersionWire {
            path: self.meta.location.to_string(),
            modified: self.meta.last_modified.to_rfc3339(),
            size: self.meta.size,
            e_tag: self.meta.e_tag.clone(),
            version: self.meta.version.clone(),
            attributes,
        };
        writer.write_raw(
            &serde_json::to_vec(&wire).map_err(|error| lance_core::Error::io(error.to_string()))?,
        )
    }
    /// Decode the original headers; corrupt entries become ordinary cache misses.
    fn deserialize(reader: &mut CacheEntryReader<'_>) -> lance_core::Result<Self> {
        use object_store::Attribute;
        let wire: VersionWire = serde_json::from_slice(&reader.read_raw()?)
            .map_err(|error| lance_core::Error::io(error.to_string()))?;
        let mut attributes = Attributes::new();
        for (key, value) in wire.attributes {
            let attribute = match key.as_str() {
                "disposition" => Attribute::ContentDisposition,
                "encoding" => Attribute::ContentEncoding,
                "language" => Attribute::ContentLanguage,
                "type" => Attribute::ContentType,
                "cache" => Attribute::CacheControl,
                "storage" => Attribute::StorageClass,
                _ => Attribute::Metadata(
                    key.strip_prefix("metadata:")
                        .ok_or_else(|| lance_core::Error::io("invalid immutable object attribute"))?
                        .to_owned()
                        .into(),
                ),
            };
            attributes.insert(attribute, value.into());
        }
        Ok(Self {
            meta: ObjectMeta {
                location: Path::parse(wire.path)
                    .map_err(|error| lance_core::Error::io(error.to_string()))?,
                last_modified: chrono::DateTime::parse_from_rfc3339(&wire.modified)
                    .map_err(|error| lance_core::Error::io(error.to_string()))?
                    .with_timezone(&chrono::Utc),
                size: wire.size,
                e_tag: wire.e_tag,
                version: wire.version,
            },
            attributes,
        })
    }
}
