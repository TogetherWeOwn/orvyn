use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

use futures_util::stream;
use md5::{Digest, Md5};
use nzb_storage::{
    ByteStream, CleanupJournal, MultipartStore, Part, RangeStore, Result, StagingStore,
    StorageError, MAX_RANGE_BYTES,
};

/// Metered in-memory object store that bounds reads and writes proportionally
/// to the fuzz input size and checks staging cleanup invariants.
pub struct FuzzStore {
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    uploads: RefCell<BTreeMap<String, BTreeMap<u16, Vec<u8>>>>,
    records: RefCell<BTreeMap<String, Option<String>>>,
    read_calls: Cell<usize>,
    read_bytes: Cell<u64>,
    write_bytes: Cell<u64>,
    max_read_calls: usize,
    max_read_bytes: u64,
    max_write_bytes: u64,
    budget_violation: Cell<Option<&'static str>>,
}

impl FuzzStore {
    pub fn new(max_read_calls: usize, max_read_bytes: u64, max_write_bytes: u64) -> Self {
        Self {
            objects: RefCell::new(BTreeMap::new()),
            uploads: RefCell::new(BTreeMap::new()),
            records: RefCell::new(BTreeMap::new()),
            read_calls: Cell::new(0),
            read_bytes: Cell::new(0),
            write_bytes: Cell::new(0),
            max_read_calls,
            max_read_bytes,
            max_write_bytes,
            budget_violation: Cell::new(None),
        }
    }

    pub fn insert_raw(&self, key: impl Into<String>, bytes: Vec<u8>) {
        self.objects.borrow_mut().insert(key.into(), bytes);
    }

    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.borrow().get(key).cloned()
    }

    pub fn published(&self) -> BTreeMap<String, Vec<u8>> {
        self.objects
            .borrow()
            .iter()
            .filter(|(key, _)| !key.starts_with("_staging/"))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }

    pub fn staging_keys(&self) -> Vec<String> {
        self.objects
            .borrow()
            .keys()
            .filter(|key| key.starts_with("_staging/"))
            .cloned()
            .collect()
    }

    pub fn pending_uploads(&self) -> usize {
        self.uploads.borrow().len()
    }

    pub fn pending_records(&self) -> usize {
        self.records.borrow().len()
    }

    pub fn read_calls(&self) -> usize {
        self.read_calls.get()
    }

    pub fn read_bytes(&self) -> u64 {
        self.read_bytes.get()
    }

    pub fn write_bytes(&self) -> u64 {
        self.write_bytes.get()
    }

    pub fn budget_violation(&self) -> Option<&'static str> {
        self.budget_violation.get()
    }

    pub fn assert_within_budget(&self, target: &str, input_bytes: usize) {
        if let Some(reason) = self.budget_violation.get() {
            panic!(
                "{target}: work budget violated ({reason}) on {input_bytes}-byte input: \
                 read_calls={}/{}, read_bytes={}/{}, write_bytes={}/{}",
                self.read_calls.get(),
                self.max_read_calls,
                self.read_bytes.get(),
                self.max_read_bytes,
                self.write_bytes.get(),
                self.max_write_bytes,
            );
        }
    }

    fn note_write(&self, len: usize) -> Result<()> {
        let next = self.write_bytes.get().saturating_add(len as u64);
        self.write_bytes.set(next);
        if next > self.max_write_bytes {
            self.budget_violation.set(Some("write bytes exceeded"));
            return Err(StorageError::Cancelled);
        }
        Ok(())
    }
}

fn etag(data: &[u8]) -> String {
    let digest: [u8; 16] = Md5::digest(data).into();
    format!("{:032x}", u128::from_be_bytes(digest))
}

impl MultipartStore for FuzzStore {
    async fn begin(&self, key: &str) -> Result<String> {
        self.uploads
            .borrow_mut()
            .insert(key.to_owned(), BTreeMap::new());
        Ok(key.to_owned())
    }

    async fn upload_part(&self, key: &str, _: &str, number: u16, bytes: &[u8]) -> Result<String> {
        self.note_write(bytes.len())?;
        let mut uploads = self.uploads.borrow_mut();
        let entry = uploads.get_mut(key).ok_or(StorageError::MissingObject)?;
        entry.insert(number, bytes.to_vec());
        Ok(format!("etag-{number}"))
    }

    async fn complete(&self, key: &str, _: &str, parts: &[Part]) -> Result<String> {
        let mut uploaded = self
            .uploads
            .borrow_mut()
            .remove(key)
            .ok_or(StorageError::MissingObject)?;
        assert_eq!(parts.len(), uploaded.len(), "every uploaded part is listed");
        let mut object = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            assert_eq!(usize::from(part.number), index + 1);
            assert_eq!(part.etag, format!("etag-{}", part.number));
            let bytes = uploaded
                .remove(&part.number)
                .ok_or(StorageError::MissingObject)?;
            object.extend_from_slice(&bytes);
        }
        let etag = etag(&object);
        self.objects.borrow_mut().insert(key.to_owned(), object);
        Ok(etag)
    }

    async fn abort(&self, key: &str, _: &str) -> Result<()> {
        self.uploads.borrow_mut().remove(key);
        Ok(())
    }

    async fn put_empty(&self, key: &str) -> Result<()> {
        self.objects.borrow_mut().insert(key.to_owned(), Vec::new());
        Ok(())
    }
}

impl StagingStore for FuzzStore {
    async fn read(&self, key: &str) -> Result<(String, ByteStream<'_>)> {
        let data = self.get(key).ok_or(StorageError::MissingObject)?;
        Ok((etag(&data), Box::pin(stream::iter([Ok(data)]))))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.objects.borrow_mut().remove(key);
        Ok(())
    }
}

impl RangeStore for FuzzStore {
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>> {
        assert!(
            length <= MAX_RANGE_BYTES,
            "range request {length} exceeded MAX_RANGE_BYTES ({MAX_RANGE_BYTES})"
        );
        let calls = self.read_calls.get().saturating_add(1);
        self.read_calls.set(calls);
        if calls > self.max_read_calls {
            self.budget_violation.set(Some("read calls exceeded"));
            return Err(StorageError::Cancelled);
        }
        let next_bytes = self.read_bytes.get().saturating_add(length as u64);
        self.read_bytes.set(next_bytes);
        if next_bytes > self.max_read_bytes {
            self.budget_violation.set(Some("read bytes exceeded"));
            return Err(StorageError::Cancelled);
        }
        let objects = self.objects.borrow();
        let data = objects.get(key).ok_or(StorageError::MissingObject)?;
        let start = usize::try_from(offset).map_err(|_| StorageError::SizeMismatch {
            expected: length as u64,
            actual: 0,
        })?;
        let end = start
            .checked_add(length)
            .ok_or(StorageError::SizeMismatch {
                expected: length as u64,
                actual: data.len().saturating_sub(start) as u64,
            })?;
        data.get(start..end)
            .map(<[u8]>::to_vec)
            .ok_or(StorageError::SizeMismatch {
                expected: length as u64,
                actual: data.len().saturating_sub(start) as u64,
            })
    }
}

impl CleanupJournal for FuzzStore {
    async fn pending(&self, prefix: &str) -> Result<BTreeMap<String, Option<String>>> {
        Ok(self
            .records
            .borrow()
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, val)| (key.clone(), val.clone()))
            .collect())
    }

    async fn track(&self, key: &str, upload: Option<&str>) -> Result<()> {
        self.records
            .borrow_mut()
            .insert(key.to_owned(), upload.map(str::to_owned));
        Ok(())
    }

    async fn forget(&self, key: &str) -> Result<()> {
        self.records.borrow_mut().remove(key);
        Ok(())
    }
}
