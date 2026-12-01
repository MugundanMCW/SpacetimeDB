use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Mutex,
    },
};

use proptest::{collection::vec, prelude::*};
use spacetimedb_table::tiered::{EvictionPolicy, SnapshotObject, TieredStorageConfig};

use super::*;
use crate::{BoxedPendingSnapshot, PendingSnapshot, ReconstructedSnapshot, Snapshot, SnapshotError, SnapshotRepo};
use spacetimedb_durability::TxOffset;
use spacetimedb_lib::Identity;
use spacetimedb_table::{
    page_pool::PagePool,
    table::Table,
    tiered::{SnapshotObjectStorage, TieredDatabaseStorage},
};
use std::sync::Arc;

#[derive(Default)]
struct TestStorage {
    objects: Mutex<HashMap<ObjectKey, Vec<u8>>>,
    manifests: Mutex<BTreeMap<TxOffset, Vec<u8>>>,
    fail_writes: AtomicBool,
    fail_publish: AtomicBool,
    fail_sync: AtomicBool,
    copies: AtomicUsize,
}

impl SnapshotObjectStorage for TestStorage {
    fn write(&self, object: SnapshotObject<'_>) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected object write failure"));
        }
        let mut objects = self.objects.lock().unwrap();
        if let std::collections::hash_map::Entry::Vacant(entry) = objects.entry(object.key()) {
            let (_, bytes) = object.into_object().map_err(io::Error::other)?.into_kv();
            entry.insert(bytes.to_vec());
            self.copies.fetch_add(1, Ordering::Relaxed);
        }

        Ok(())
    }
}

impl SnapshotObjectReader for TestStorage {
    fn read_object(&self, key: ObjectKey) -> io::Result<(Vec<u8>, u64)> {
        let bytes = self
            .objects
            .lock()
            .unwrap()
            .get(&key)
            .cloned()
            .ok_or(io::ErrorKind::NotFound)?;
        let size = bytes.len() as u64;

        Ok((bytes, size))
    }
}

impl TestStorage {
    fn sync_objects(&self, snapshot: &Snapshot) -> Result<(), SnapshotError> {
        if self.fail_sync.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected object sync failure").into());
        }
        for key in snapshot.object_keys() {
            self.read_object(key)?;
        }

        Ok(())
    }

    fn publish(&self, snapshot: &Snapshot) -> Result<(), SnapshotError> {
        if self.fail_publish.load(Ordering::Relaxed) {
            return Err(io::Error::other("injected manifest publication failure").into());
        }
        let mut bytes = Vec::new();
        snapshot.write_to(&mut bytes)?;
        self.manifests.lock().unwrap().insert(snapshot.tx_offset(), bytes);

        Ok(())
    }

    fn manifest(&self, offset: TxOffset) -> Result<Snapshot, SnapshotError> {
        let manifests = self.manifests.lock().unwrap();
        let bytes = manifests
            .get(&offset)
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        Snapshot::read_from(bytes.as_slice()).map(|(_, manifest)| manifest)
    }

    fn offsets(&self) -> Result<Vec<TxOffset>, SnapshotError> {
        let offsets = self.manifests.lock().unwrap().keys().copied().rev().collect();

        Ok(offsets)
    }

    fn invalidate(&self, offset: TxOffset) -> Result<(), SnapshotError> {
        self.manifests.lock().unwrap().remove(&offset);

        Ok(())
    }
}

fn capture(
    repo: &impl SnapshotRepo<Pending = BoxedPendingSnapshot>,
    database: &TieredDatabaseStorage,
    offset: TxOffset,
) -> BoxedPendingSnapshot {
    repo.create_snapshot(offset, database, &mut std::iter::empty()).unwrap()
}

proptest! {
    #[test]
    fn round_trip_preserves_blob_bytes_and_refcounts(inputs in vec(vec(any::<u8>(), 1..256), 0..24)) {
        let storage = Arc::new(TestStorage::default());
        let repo = storage.clone();
        let database = TieredDatabaseStorage::empty(TieredStorageConfig::new_for_test());
        let blobs = database.blobs();
        let mut expected = HashMap::new();
        for bytes in inputs.iter().chain(inputs.iter()) {
            let blob = blobs.insert(EvictionPolicy::Disk, bytes).unwrap();
            let entry = expected.entry(blob.hash()).or_insert((bytes.clone(), 0_usize));
            entry.1 += 1;
        }

        // Neither capture nor a dropped pending snapshot publishes a manifest.
        drop(capture(&repo, &database, 0));
        prop_assert_eq!(repo.latest_snapshot().unwrap(), None);
        let pending = capture(&repo.clone(), &database, 1);
        prop_assert_eq!(repo.latest_snapshot().unwrap(), None);
        prop_assert_eq!(pending.sync_all().unwrap(), 1);

        // The serialized manifest suffices after all live source ownership is gone.
        drop(database);
        let restored = repo.read_snapshot(1, &PagePool::new_for_test()).unwrap();
        prop_assert_eq!(restored.database_identity, Identity::ONE);
        prop_assert_eq!(restored.replica_id, 42);
        prop_assert_eq!(restored.blob_store.iter().count(), expected.len());
        for (hash, entry) in &restored.blob_store {
            let (bytes, uses) = &expected[hash];
            prop_assert_eq!(entry.blob.as_ref(), bytes.as_slice());
            prop_assert_eq!(entry.uses.get(), *uses);
        }
        prop_assert_eq!(storage.copies.load(Ordering::Relaxed), expected.len());
    }

    #[test]
    fn failed_capture_or_publication_never_lists_a_snapshot(bytes in vec(any::<u8>(), 1..256)) {
        let storage = Arc::new(TestStorage::default());
        let repo = storage.clone();
        let database = TieredDatabaseStorage::empty(TieredStorageConfig::new_for_test());
        let blobs = database.blobs();
        drop(blobs.insert(EvictionPolicy::Disk, &bytes).unwrap());

        storage.fail_writes.store(true, Ordering::Relaxed);
        prop_assert!(repo.create_snapshot(1, &database, &mut std::iter::empty()).is_err());
        prop_assert_eq!(repo.latest_snapshot().unwrap(), None);

        storage.fail_writes.store(false, Ordering::Relaxed);
        storage.fail_sync.store(true, Ordering::Relaxed);
        prop_assert!(capture(&repo, &database, 1).sync_all().is_err());
        prop_assert_eq!(repo.latest_snapshot().unwrap(), None);

        storage.fail_sync.store(false, Ordering::Relaxed);
        storage.fail_publish.store(true, Ordering::Relaxed);
        prop_assert!(capture(&repo, &database, 1).sync_all().is_err());
        prop_assert_eq!(repo.latest_snapshot().unwrap(), None);

        // Retrying publication reuses all objects already accepted by the backend.
        storage.fail_publish.store(false, Ordering::Relaxed);
        capture(&repo, &database, 1).sync_all().unwrap();
        prop_assert_eq!(repo.latest_snapshot().unwrap(), Some(1));
        prop_assert_eq!(storage.copies.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn invalidation_preserves_objects_shared_by_surviving_manifests(offsets in vec(0_u64..100, 1..16), bound in 0_u64..100) {
        let storage = Arc::new(TestStorage::default());
        let repo = storage.clone();
        let database = TieredDatabaseStorage::empty(TieredStorageConfig::new_for_test());
        let blobs = database.blobs();
        drop(blobs.insert(EvictionPolicy::Disk, b"shared").unwrap());
        let mut offsets = offsets;
        offsets.sort_unstable();
        offsets.dedup();
        for &offset in &offsets {
            capture(&repo, &database, offset).sync_all().unwrap();
        }
        prop_assert_eq!(repo.latest_snapshot_older_than(bound).unwrap(), offsets.iter().copied().filter(|offset| *offset <= bound).max());
        repo.invalidate_newer_snapshots(bound).unwrap();
        for offset in offsets.into_iter().filter(|offset| *offset <= bound) {
            prop_assert!(repo.read_snapshot(offset, &PagePool::new_for_test()).is_ok());
        }
        prop_assert_eq!(storage.objects.lock().unwrap().len(), 1);
    }
}

#[test]
fn shared_objects_restore_after_source_storage_is_dropped() -> anyhow::Result<()> {
    use spacetimedb_sats::{product, AlgebraicType};
    use spacetimedb_schema::schema::TableSchema;
    use spacetimedb_table::indexes::SquashedOffset;

    let destination = Arc::new(TestStorage::default());
    let repository = destination.clone();
    let database = TieredDatabaseStorage::empty(TieredStorageConfig::new_for_test());
    let schema = TableSchema::from_product_type([AlgebraicType::String].into());
    let mut table = Table::new(
        schema.into(),
        SquashedOffset::COMMITTED_STATE,
        database.pages().clone(),
        EvictionPolicy::Memory,
    );
    let value = "snapshot".repeat(1024);
    table.insert(database.blobs(), &product![value.clone()])?;
    table.trim()?;

    // Capture twice into the same namespace. The second snapshot needs no new copies.
    for offset in [1, 2] {
        let pending = repository.create_snapshot(offset, &database, &mut std::iter::once(&mut table))?;
        pending.sync_all()?;
    }
    assert_eq!(destination.copies.load(Ordering::Relaxed), 2);
    drop(table);
    drop(database);

    // Invalidation only removes the old manifest. Both typed objects remain readable.
    repository.invalidate_snapshot(1)?;
    let snapshot = repository.read_snapshot(2, &PagePool::new_for_test())?;
    assert_eq!(snapshot.read_metrics.page.files, 1);
    assert_eq!(snapshot.read_metrics.blob.files, 1);

    Ok(())
}

struct Pending {
    repository: Arc<TestStorage>,
    manifest: Snapshot,
}

impl PendingSnapshot for Pending {
    fn sync_all(self: Box<Self>) -> Result<TxOffset, SnapshotError> {
        self.repository.sync_objects(&self.manifest)?;
        self.repository.publish(&self.manifest)?;

        Ok(self.manifest.tx_offset())
    }
}

// Exercise a second implementation of the existing repository interface.
impl SnapshotRepo for Arc<TestStorage> {
    type Pending = BoxedPendingSnapshot;

    fn database_identity(&self) -> Identity {
        Identity::ONE
    }

    fn create_snapshot(
        &self,
        offset: TxOffset,
        storage: &TieredDatabaseStorage,
        tables: &mut dyn Iterator<Item = &mut Table>,
    ) -> Result<Self::Pending, SnapshotError> {
        for old in self.offsets()?.into_iter().filter(|old| *old >= offset) {
            self.invalidate(old)?;
        }
        let captured = storage.create_snapshot(&**self, tables)?;
        let manifest = Snapshot::from_capture(Identity::ONE, 42, offset, captured)?;

        Ok(Box::new(Pending {
            repository: self.clone(),
            manifest,
        }))
    }

    fn read_snapshot(&self, offset: TxOffset, pool: &PagePool) -> Result<ReconstructedSnapshot, SnapshotError> {
        self.manifest(offset)?.reconstruct(&**self, pool)
    }

    fn latest_snapshot_older_than(&self, bound: TxOffset) -> Result<Option<TxOffset>, SnapshotError> {
        let offset = self.offsets()?.into_iter().filter(|offset| *offset <= bound).max();

        Ok(offset)
    }

    fn invalidate_newer_snapshots(&self, bound: TxOffset) -> Result<(), SnapshotError> {
        for offset in self.offsets()?.into_iter().filter(|offset| *offset > bound) {
            self.invalidate(offset)?;
        }

        Ok(())
    }

    fn invalidate_snapshot(&self, offset: TxOffset) -> Result<(), SnapshotError> {
        self.invalidate(offset)
    }
}
