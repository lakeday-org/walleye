//! Assemble deployment-local Lance sessions, Foyer, and shared query resources without a runtime dependency.
use crate::LanceStorageOptions;
use lance::session::{CacheSpec, Session};
use lance_core::cache::CacheBackend;
use lance_io::object_store::{ObjectStoreParams, ObjectStoreRegistry, WrappingObjectStore};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Duration};
use walleye_cache::{
    DistributedCache, LanceCachedObjectStore, LanceFoyerCacheBackend, PeerConfig, PeerStats,
    QueryResources,
};

/// An explicit node allocation. Host and ingestion memory must be budgeted outside it.
pub struct CachedStorage {
    pub storage: LanceStorageOptions,
    pub backend: Arc<LanceFoyerCacheBackend>,
    pub resources: Arc<QueryResources>,
    pub peers: Option<Arc<PeerStats>>,
}
impl CachedStorage {
    /// Bind every dataset, metadata, index, and ordinary data read to the same node allocation.
    pub async fn open(
        dir: impl AsRef<Path>,
        identity: &str,
        memory: usize,
        disk: usize,
        params: ObjectStoreParams,
        peer: Option<PeerConfig>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let mut binding = Sha256::new();
        binding.update((identity.len() as u64).to_le_bytes());
        binding.update(identity.as_bytes());
        if let Some(accessor) = &params.storage_options_accessor {
            let options = accessor.get_storage_options().await?;
            let ordered: std::collections::BTreeMap<_, _> = options.0.into_iter().collect();
            for (key, value) in ordered {
                for part in [key, value] {
                    binding.update((part.len() as u64).to_le_bytes());
                    binding.update(part.as_bytes());
                }
            }
        }
        let identity = format!("{:x}", binding.finalize());
        let backend = Arc::new(LanceFoyerCacheBackend::new(&dir, memory, disk, &identity).await?);
        Self::from_backend(backend, &identity, params, peer).await
    }
    /// Share the node's sole cache allocation with SQL, including peer-resident entries.
    pub async fn from_backend(
        backend: Arc<LanceFoyerCacheBackend>,
        identity: &str,
        mut params: ObjectStoreParams,
        peer: Option<PeerConfig>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let dir = backend.directory();
        let memory = backend.memory_capacity();
        let disk = backend.persistent_capacity();
        let identity = identity.to_string();
        let resources = QueryResources::new(backend.clone(), dir.join("spill"), memory, disk)?;
        let (cache, peers): (Arc<dyn CacheBackend>, _) = match peer {
            Some(config) => {
                let distributed = Arc::new(DistributedCache::new(backend.clone(), config)?);
                let stats = distributed.stats();
                (distributed, Some(stats))
            }
            None => (backend.clone(), None),
        };
        // Merges read the generations they are about to replace. Through the
        // same wrapper they would fill the cache with data deleted minutes
        // later, evicting what queries read, and take every origin permit.
        // They read through a wrapper of their own: hits are served, misses
        // are left out, and their origin reads have a separate allowance.
        let mut merge_params = params.clone();
        merge_params.object_store_wrapper = Some(Arc::new(CacheWrapper {
            backend: cache.clone(),
            identity: identity.clone(),
            permits: Arc::new(tokio::sync::Semaphore::new(MERGE_ORIGIN_READS)),
            fill: false,
        }));
        params.object_store_wrapper = Some(Arc::new(CacheWrapper {
            backend: cache.clone(),
            identity,
            permits: Arc::new(tokio::sync::Semaphore::new(ORIGIN_READS)),
            fill: true,
        }));
        let session = Arc::new(Session::with_cache_backends(
            CacheSpec::Backend(cache.clone()),
            CacheSpec::Backend(cache),
            Arc::new(ObjectStoreRegistry::default()),
        ));
        let storage = LanceStorageOptions::new(Some(params), session)
            .with_merge_params(merge_params)
            .with_query_runtime(resources.runtime()?, 2, Duration::from_secs(60));
        Ok(Self {
            storage,
            backend,
            resources,
            peers,
        })
    }
}
/// Origin reads in flight at once across the node. Lance reads a column page
/// at a time, often tens of kilobytes, so each read is mostly the object
/// store's latency: at 16, a merge or cold scan on R2 read about 10 MB/s.
/// Enough reads in flight hide that latency; the bound is what keeps a burst
/// from opening thousands of connections.
const ORIGIN_READS: usize = 128;
/// Origin reads in flight for merges, apart from [`ORIGIN_READS`], so a merge
/// never queues a query behind its own reads.
const MERGE_ORIGIN_READS: usize = 64;

#[derive(Debug)]
struct CacheWrapper {
    backend: Arc<dyn CacheBackend>,
    identity: String,
    permits: Arc<tokio::sync::Semaphore>,
    /// Whether misses are stored in the cache.
    fill: bool,
}
impl WrappingObjectStore for CacheWrapper {
    fn wrap(
        &self,
        prefix: &str,
        origin: Arc<dyn object_store::ObjectStore>,
    ) -> Arc<dyn object_store::ObjectStore> {
        let store = LanceCachedObjectStore::new(
            Arc::new(walleye_cache::LanceReadLimiter::new(
                origin,
                self.permits.clone(),
            )),
            self.backend.clone(),
            &format!("{}:{prefix}", self.identity),
            64 * 1024,
        )
        .expect("fixed valid block size")
        .with_immutable_lance_files();
        Arc::new(if self.fill {
            store
        } else {
            store.without_fill()
        })
    }
}
