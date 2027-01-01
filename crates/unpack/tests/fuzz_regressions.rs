#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

#[cfg(not(target_arch = "wasm32"))]
use std::cell::Cell;
use std::{cell::RefCell, collections::BTreeMap, io, io::Cursor};

use futures_util::stream;
use nzb_storage::{run_job, CancellationToken};
#[cfg(not(target_arch = "wasm32"))]
use nzb_storage::{ByteStream, CleanupJournal, MultipartStore, Part, RangeStore, StagingStore};
use nzb_unpack::{verify_archive, Error, WindowPool};
use unrar_rs::{probe_volume, RarArchive, RarError};

#[path = "../../storage/test_support.rs"]
mod support;

fn encode_vint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out
}

/// Build a minimal valid RAR5 archive containing a MainArchive header with `volume_number`.
fn rar5_with_volume_number(volume_number: u64) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&encode_vint(1)); // header type = MainArchive (1)
    body.extend_from_slice(&encode_vint(0)); // header flags = 0
    body.extend_from_slice(&encode_vint(0x0001 | 0x0002)); // VOLUME | VOLUME_NUMBER
    body.extend_from_slice(&encode_vint(volume_number));

    let size_vint = encode_vint(body.len() as u64);
    let mut crc_input = Vec::with_capacity(size_vint.len() + body.len());
    crc_input.extend_from_slice(&size_vint);
    crc_input.extend_from_slice(&body);
    let crc = crc32fast::hash(&crc_input);

    let mut archive = Vec::new();
    archive.extend_from_slice(b"Rar!\x1a\x07\x01\x00");
    archive.extend_from_slice(&crc.to_le_bytes());
    archive.extend_from_slice(&crc_input);

    // End of archive header (type 5, flags 0, end_flags 0x0001 = next volume).
    let end_body = [5u8, 0, 1];
    let end_size = encode_vint(end_body.len() as u64);
    let mut end_crc_input = Vec::new();
    end_crc_input.extend_from_slice(&end_size);
    end_crc_input.extend_from_slice(&end_body);
    let end_crc = crc32fast::hash(&end_crc_input);
    archive.extend_from_slice(&end_crc.to_le_bytes());
    archive.extend_from_slice(&end_crc_input);
    archive
}

/// Build a 2-volume split ZIP64 whose central directory entry declares ZIP64 disk = `u32::MAX`.
fn split_zip64_disk_u32_max() -> [Vec<u8>; 2] {
    let name = b"a.txt";
    let payload = b"hello";
    let crc = crc32fast::hash(payload);

    let mut vol0 = Vec::new();
    vol0.extend_from_slice(b"PK\x03\x04");
    vol0.extend_from_slice(&45u16.to_le_bytes());
    vol0.extend_from_slice(&0u16.to_le_bytes());
    vol0.extend_from_slice(&0u16.to_le_bytes());
    vol0.extend_from_slice(&0u32.to_le_bytes());
    vol0.extend_from_slice(&crc.to_le_bytes());
    vol0.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    vol0.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    vol0.extend_from_slice(&(name.len() as u16).to_le_bytes());
    vol0.extend_from_slice(&0u16.to_le_bytes());
    vol0.extend_from_slice(name);
    vol0.extend_from_slice(payload);

    let mut extra = Vec::new();
    extra.extend_from_slice(&1u16.to_le_bytes());
    extra.extend_from_slice(&28u16.to_le_bytes());
    extra.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    extra.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    extra.extend_from_slice(&0u64.to_le_bytes());
    extra.extend_from_slice(&u32::MAX.to_le_bytes()); // disk = u32::MAX -> overflows `disk + 1` on wasm32

    let mut vol1 = Vec::new();
    vol1.extend_from_slice(b"PK\x01\x02");
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());
    vol1.extend_from_slice(&0u32.to_le_bytes());
    vol1.extend_from_slice(&crc.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&(name.len() as u16).to_le_bytes());
    vol1.extend_from_slice(&(extra.len() as u16).to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());
    vol1.extend_from_slice(&0u32.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(name);
    vol1.extend_from_slice(&extra);

    let cd_size = vol1.len() as u64;
    let z64_offset = vol1.len() as u64;
    vol1.extend_from_slice(b"PK\x06\x06");
    vol1.extend_from_slice(&44u64.to_le_bytes());
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&45u16.to_le_bytes());
    vol1.extend_from_slice(&1u32.to_le_bytes());
    vol1.extend_from_slice(&1u32.to_le_bytes());
    vol1.extend_from_slice(&1u64.to_le_bytes());
    vol1.extend_from_slice(&1u64.to_le_bytes());
    vol1.extend_from_slice(&cd_size.to_le_bytes());
    vol1.extend_from_slice(&0u64.to_le_bytes());

    vol1.extend_from_slice(b"PK\x06\x07");
    vol1.extend_from_slice(&1u32.to_le_bytes());
    vol1.extend_from_slice(&z64_offset.to_le_bytes());
    vol1.extend_from_slice(&2u32.to_le_bytes());

    vol1.extend_from_slice(b"PK\x05\x06");
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u16::MAX.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&u32::MAX.to_le_bytes());
    vol1.extend_from_slice(&0u16.to_le_bytes());

    [vol0, vol1]
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn rar5_probe_rejects_volume_number_above_cap_without_truncating() {
    let bytes = rar5_with_volume_number(1u64 << 32);
    let err = probe_volume(&mut Cursor::new(&bytes)).expect_err("volume_number 2^32 must fail");
    assert!(
        matches!(err, RarError::ResourceLimit { .. }),
        "expected ResourceLimit, got {err:?}"
    );
}

#[cfg_attr(target_arch = "wasm32", wasm_bindgen_test::wasm_bindgen_test)]
#[cfg_attr(not(target_arch = "wasm32"), test)]
fn rar5_volume_facts_rejects_volume_number_above_cap_without_truncating() {
    let bytes = rar5_with_volume_number(1u64 << 32);
    let err = RarArchive::parse_volume_facts(Cursor::new(bytes), None)
        .expect_err("volume_number 2^32 must fail");
    assert!(
        matches!(err, RarError::ResourceLimit { .. }),
        "expected ResourceLimit, got {err:?}"
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn split_zip64_disk_u32_max_is_refused() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let [v0, v1] = split_zip64_disk_u32_max();
    futures_executor::block_on(run_job(&storage, &storage, "z64", &cancel, async |job| {
        let a0 = job.stage("v0.z01", stream::iter([Ok(v0)])).await?;
        let a1 = job.stage("v1.zip", stream::iter([Ok(v1)])).await?;
        let res = verify_archive(&storage, &[&a0, &a1], |_| None, &cancel, None::<&()>).await;
        assert!(matches!(res, Err(Error::Invalid(_))), "got {res:?}");
        Ok(())
    }))
    .unwrap();
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
#[ignore = "tracked in #391; split_zip.rs is modified by open PR #335"]
async fn split_zip64_disk_u32_max_is_refused_on_wasm32() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let [v0, v1] = split_zip64_disk_u32_max();
    run_job(&storage, &storage, "z64", &cancel, async |job| {
        let a0 = job.stage("v0.z01", stream::iter([Ok(v0)])).await?;
        let a1 = job.stage("v1.zip", stream::iter([Ok(v1)])).await?;
        let res = verify_archive(&storage, &[&a0, &a1], |_| None, &cancel, None::<&()>).await;
        assert!(matches!(res, Err(Error::Invalid(_))), "got {res:?}");
        Ok(())
    })
    .await
    .unwrap();
}

struct SmallPool(RefCell<BTreeMap<(u32, usize), Vec<u8>>>);

impl WindowPool for SmallPool {
    fn heap_limit(&self) -> usize {
        256 * 1024
    }

    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
        self.0
            .borrow()
            .get(&(window, page))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing page"))
    }

    async fn write(&self, window: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
        let mut pages = self.0.borrow_mut();
        if !pages.contains_key(&(window, page)) && pages.len() >= 16 {
            return Err(io::Error::other("page budget exceeded"));
        }
        pages.insert((window, page), bytes.to_vec());
        Ok(())
    }

    async fn release(&self, window: u32) {
        self.0.borrow_mut().retain(|&(id, _), _| id != window);
    }
}

/// 241-byte fuzzer-discovered RAR5 archive whose LZ block declares 3,374 bytes
/// with only 69 bytes of packed data. Previously spun forever in `LzDecoder`.
const TRUNCATED_RAR5_BLOCK: &[u8] = &[
    0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x01, 0x00, 0x04, 0xa1, 0x85, 0x11, 0x0d, 0x01, 0x05, 0x53,
    0x45, 0x7e, 0x5e, 0x01, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00, 0x37, 0x30, 0xa1, 0x41, 0x31, 0x02,
    0x03, 0x0b, 0xc5, 0x80, 0x80, 0x80, 0x80, 0x00, 0x04, 0x9b, 0x80, 0x81, 0xa0, 0x80, 0x00, 0xb4,
    0x83, 0x02, 0x85, 0xeb, 0x37, 0xb7, 0x80, 0x53, 0x01, 0x0b, 0x70, 0x61, 0x79, 0x6c, 0x6f, 0x61,
    0x64, 0x2e, 0x62, 0x69, 0x6e, 0x0a, 0x03, 0x13, 0x35, 0x64, 0x0b, 0x6b, 0x18, 0xf9, 0x92, 0x05,
    0x8d, 0xf4, 0x2e, 0x0d, 0x33, 0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x01, 0x00, 0x15, 0x00, 0x00,
    0x00, 0x45, 0x54, 0xf1, 0x43, 0x4f, 0x24, 0x44, 0x35, 0x9e, 0x96, 0x8d, 0xa5, 0x9a, 0x96, 0x83,
    0xbd, 0xff, 0x6b, 0x54, 0x03, 0x2b, 0xc6, 0xa0, 0x80, 0x4c, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x50, 0x4b, 0x05, 0x06, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x4e,
    0x4e, 0x4e, 0x4e, 0x4e, 0x4e, 0x67, 0x00, 0x00, 0x2e, 0x70, 0x61, 0x79, 0x6c, 0x6f, 0x61, 0x64,
    0x2e, 0x74,
];

async fn check_truncated_rar5_block_terminates() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let pool = SmallPool(RefCell::new(BTreeMap::new()));
    run_job(&storage, &storage, "rar5-trunc", &cancel, async |job| {
        let art = job
            .stage(
                "trunc.rar",
                stream::iter([Ok(TRUNCATED_RAR5_BLOCK.to_vec())]),
            )
            .await?;
        let res = verify_archive(&storage, &[&art], |_| None, &cancel, Some(&pool)).await;
        assert!(res.is_err(), "truncated RAR5 block must fail cleanly");
        Ok(())
    })
    .await
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn truncated_rar5_block_is_refused_without_hanging() {
    futures_executor::block_on(check_truncated_rar5_block_terminates());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn truncated_rar5_block_is_refused_without_hanging() {
    check_truncated_rar5_block_terminates().await;
}

#[cfg(not(target_arch = "wasm32"))]
struct CountingStore {
    inner: support::Memory,
    read_calls: Cell<usize>,
    read_bytes: Cell<u64>,
}

#[cfg(not(target_arch = "wasm32"))]
impl CountingStore {
    fn new() -> Self {
        Self {
            inner: support::Memory::default(),
            read_calls: Cell::new(0),
            read_bytes: Cell::new(0),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl MultipartStore for CountingStore {
    #[allow(
        clippy::disallowed_methods,
        reason = "delegating MultipartStore trait impl in test wrapper"
    )]
    async fn begin(&self, key: &str) -> nzb_storage::Result<String> {
        self.inner.begin(key).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload: &str,
        number: u16,
        bytes: &[u8],
    ) -> nzb_storage::Result<String> {
        self.inner.upload_part(key, upload, number, bytes).await
    }

    async fn complete(
        &self,
        key: &str,
        upload: &str,
        parts: &[Part],
    ) -> nzb_storage::Result<String> {
        self.inner.complete(key, upload, parts).await
    }

    async fn abort(&self, key: &str, upload: &str) -> nzb_storage::Result<()> {
        self.inner.abort(key, upload).await
    }

    async fn put_empty(&self, key: &str) -> nzb_storage::Result<()> {
        self.inner.put_empty(key).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl StagingStore for CountingStore {
    async fn read(&self, key: &str) -> nzb_storage::Result<(String, ByteStream<'_>)> {
        self.inner.read(key).await
    }

    async fn delete(&self, key: &str) -> nzb_storage::Result<()> {
        self.inner.delete(key).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl CleanupJournal for CountingStore {
    async fn pending(&self, prefix: &str) -> nzb_storage::Result<BTreeMap<String, Option<String>>> {
        CleanupJournal::pending(&self.inner, prefix).await
    }

    async fn track(&self, key: &str, upload: Option<&str>) -> nzb_storage::Result<()> {
        self.inner.track(key, upload).await
    }

    async fn forget(&self, key: &str) -> nzb_storage::Result<()> {
        self.inner.forget(key).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl RangeStore for CountingStore {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        self.read_calls.set(self.read_calls.get() + 1);
        self.read_bytes
            .set(self.read_bytes.get().saturating_add(length as u64));
        self.inner.read_range(key, offset, length).await
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore = "tracked in #393; codecs.rs and input.rs are modified by open PR #335"]
fn multivolume_zip_fake_eocds_do_not_amplify_range_reads() {
    let store = CountingStore::new();
    let cancel = CancellationToken::new();
    // 16 tiny volumes (~1.4 KiB total) containing repeated fake EOCD signatures whose
    // central directory offsets point at invalid bytes, plus a trailing single-disk EOCD.
    let mut fake_eocd = b"PK\x05\x06".to_vec();
    fake_eocd.extend_from_slice(&0u16.to_le_bytes());
    fake_eocd.extend_from_slice(&0u16.to_le_bytes());
    fake_eocd.extend_from_slice(&1u16.to_le_bytes());
    fake_eocd.extend_from_slice(&1u16.to_le_bytes());
    fake_eocd.extend_from_slice(&46u32.to_le_bytes());
    fake_eocd.extend_from_slice(&4u32.to_le_bytes());
    fake_eocd.extend_from_slice(&0u16.to_le_bytes());

    let mut volumes: Vec<Vec<u8>> = Vec::new();
    let mut first = b"PK\x03\x04\x14\x00\x00\x00\x00\x00".to_vec();
    for _ in 0..3 {
        first.extend_from_slice(&fake_eocd);
    }
    volumes.push(first);
    for _ in 1..15 {
        let mut vol = Vec::new();
        for _ in 0..4 {
            vol.extend_from_slice(&fake_eocd);
        }
        volumes.push(vol);
    }
    let mut last = Vec::new();
    for _ in 0..4 {
        last.extend_from_slice(&fake_eocd);
    }
    volumes.push(last);

    let total_bytes: u64 = volumes.iter().map(|v| v.len() as u64).sum();
    futures_executor::block_on(run_job(&store, &store, "zip-amp", &cancel, async |job| {
        let mut staged = Vec::with_capacity(volumes.len());
        for (i, vol) in volumes.into_iter().enumerate() {
            staged.push(
                job.stage(&format!("vol-{i}.zip"), stream::iter([Ok(vol)]))
                    .await?,
            );
        }
        let refs: Vec<_> = staged.iter().collect();
        let res = verify_archive(&store, &refs, |_| None, &cancel, None::<&()>).await;
        assert!(res.is_err());
        Ok(())
    }))
    .unwrap();

    let calls = store.read_calls.get();
    let bytes = store.read_bytes.get();
    assert!(
        calls <= 64,
        "16-volume ({total_bytes}-byte) hostile ZIP triggered {calls} range reads ({bytes} bytes)"
    );
}
