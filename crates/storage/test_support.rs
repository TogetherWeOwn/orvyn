//! In-memory fixtures for the cross-crate staged processing tests.

use std::{cell::RefCell, collections::BTreeMap};

use futures_util::stream;
use nzb_storage::{
    ByteStream, CleanupJournal, MultipartStore, Part, RangeStore, Result, StagingStore,
    StorageError, MAX_RANGE_BYTES,
};

#[derive(Default)]
pub struct Memory {
    objects: RefCell<BTreeMap<String, Vec<u8>>>,
    uploads: RefCell<BTreeMap<String, Vec<u8>>>,
    records: RefCell<BTreeMap<String, Option<String>>>,
}

impl Memory {
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.objects.borrow().get(key).cloned()
    }
}

impl MultipartStore for Memory {
    async fn begin(&self, key: &str) -> Result<String> {
        self.uploads.borrow_mut().insert(key.to_owned(), Vec::new());
        Ok(key.to_owned())
    }

    async fn upload_part(&self, key: &str, _: &str, number: u16, bytes: &[u8]) -> Result<String> {
        self.uploads
            .borrow_mut()
            .get_mut(key)
            .unwrap()
            .extend_from_slice(bytes);
        Ok(number.to_string())
    }

    async fn complete(&self, key: &str, _: &str, _: &[Part]) -> Result<()> {
        self.objects.borrow_mut().insert(
            key.to_owned(),
            self.uploads.borrow_mut().remove(key).unwrap(),
        );
        Ok(())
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
    async fn read(&self, key: &str) -> Result<ByteStream<'_>> {
        let data = self.get(key).ok_or(StorageError::MissingObject)?;
        Ok(Box::pin(stream::iter([Ok(data)])))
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
        Ok(data[offset as usize..offset as usize + length].to_vec())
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
