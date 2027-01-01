#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

use std::{
    cell::RefCell,
    collections::BTreeMap,
    hash::{DefaultHasher, Hash, Hasher},
};

use futures_util::stream;
use nzb_storage::{
    check_etag, ByteStream, CleanupJournal, MultipartStore, Part, RangeStore, Result, StagingStore,
    StorageError, MAX_RANGE_BYTES,
};

#[derive(Default)]
pub struct Memory {
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    uploads: RefCell<BTreeMap<String, BTreeMap<u16, Vec<u8>>>>,
    records: RefCell<BTreeMap<String, Option<String>>>,
}

fn etag(object: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    object.hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

impl Memory {
    #[allow(dead_code, reason = "only the archive tests replace an object")]
    pub fn put(&self, key: &str, object: Vec<u8>) {
        self.objects.borrow_mut().insert(key.to_owned(), object);
    }

    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.borrow().get(key).cloned()
    }

    #[allow(dead_code, reason = "only the PAR2 tests check cleanup")]
    pub fn pending(&self) -> (usize, usize) {
        (self.uploads.borrow().len(), self.records.borrow().len())
    }
}

impl MultipartStore for Memory {
    async fn begin(&self, key: &str) -> Result<String> {
        self.uploads
            .borrow_mut()
            .insert(key.to_owned(), BTreeMap::new());
        Ok(key.to_owned())
    }

    async fn upload_part(&self, key: &str, _: &str, number: u16, bytes: &[u8]) -> Result<String> {
        self.uploads
            .borrow_mut()
            .get_mut(key)
            .unwrap()
            .insert(number, bytes.to_vec());
        Ok(format!("etag-{number}"))
    }

    /// Assemble the listed parts as R2 does: numbered, with equal sizes of
    /// at least 5 MiB except the last.
    async fn complete(&self, key: &str, _: &str, parts: &[Part]) -> Result<String> {
        let mut uploaded = self.uploads.borrow_mut().remove(key).unwrap();
        assert_eq!(parts.len(), uploaded.len(), "every uploaded part is listed");
        let size = uploaded.values().next().map_or(0, Vec::len);
        let mut object = Vec::new();
        for (index, part) in parts.iter().enumerate() {
            assert_eq!(usize::from(part.number), index + 1);
            assert_eq!(part.etag, format!("etag-{}", part.number));
            let bytes = uploaded.remove(&part.number).unwrap();
            if index + 1 < parts.len() {
                assert!(size >= 5 * 1024 * 1024 && bytes.len() == size);
            }
            object.extend(bytes);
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

impl StagingStore for Memory {
    async fn read(&self, key: &str) -> Result<(String, ByteStream<'_>)> {
        let data = self.get(key).ok_or(StorageError::MissingObject)?;
        Ok((etag(&data), Box::pin(stream::iter([Ok(data)]))))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.objects.borrow_mut().remove(key);
        Ok(())
    }
}

impl RangeStore for Memory {
    async fn read_range(&self, key: &str, offset: u64, length: usize) -> Result<Vec<u8>> {
        assert!(length <= MAX_RANGE_BYTES);
        let objects = self.objects.borrow();
        let data = objects.get(key).ok_or(StorageError::MissingObject)?;
        data.get(offset as usize..offset as usize + length)
            .map(<[u8]>::to_vec)
            .ok_or(StorageError::SizeMismatch {
                expected: length as u64,
                actual: data.len().saturating_sub(offset as usize) as u64,
            })
    }

    async fn read_staged(
        &self,
        key: &str,
        staged: Option<&str>,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>> {
        check_etag(staged, &etag(&self.get(key).unwrap_or_default()))?;
        self.read_range(key, offset, length).await
    }
}

impl CleanupJournal for Memory {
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
