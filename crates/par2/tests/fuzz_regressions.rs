#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

#[cfg(not(target_arch = "wasm32"))]
use std::time::{Duration, Instant};

use futures_util::stream;
use md5::{Digest as _, Md5};
use nzb_par2::{Error, RecoverySet};
#[cfg(not(target_arch = "wasm32"))]
use nzb_par2::{File, SliceChecksum};
use nzb_storage::{run_job, CancellationToken, RangeStore};

#[path = "../../storage/test_support.rs"]
mod support;

fn par2_packet(set_id: [u8; 16], kind: &[u8; 16], body: &[u8]) -> Vec<u8> {
    let padded = body.len().next_multiple_of(4);
    let total = 64u64 + padded as u64;
    let mut pkt = Vec::with_capacity(64 + padded);
    pkt.extend_from_slice(b"PAR2\0PKT");
    pkt.extend_from_slice(&total.to_le_bytes());
    pkt.extend_from_slice(&[0u8; 16]);
    pkt.extend_from_slice(&set_id);
    pkt.extend_from_slice(kind);
    pkt.extend_from_slice(body);
    pkt.resize(64 + padded, 0);
    let digest = Md5::digest(&pkt[32..]);
    pkt[16..32].copy_from_slice(&digest);
    pkt
}

/// Build a valid 1-file, 1-block PAR2 index declaring an arbitrary multiple-of-4 `block_size`.
fn single_block_par2(name: &[u8], data: &[u8], block_size: u64) -> Vec<u8> {
    let first_16k_md5 = Md5::digest(&data[..data.len().min(16 * 1024)]).into();
    let length = data.len() as u64;
    let md5 = Md5::digest(data).into();
    one_file_par2(name, length, md5, first_16k_md5, block_size, 1, [0; 16])
}

/// Build a valid PAR2 index of 1 file that no recovery block protects, so its `length` can be
/// more than its one block checksum covers.
fn unprotected_file_par2(name: &[u8], length: u64, block_size: u64, block: &[u8]) -> Vec<u8> {
    let block_md5 = Md5::digest(block).into();
    one_file_par2(name, length, [0; 16], [0; 16], block_size, 0, block_md5)
}

fn one_file_par2(
    name: &[u8],
    length: u64,
    full_md5: [u8; 16],
    first_16k_md5: [u8; 16],
    block_size: u64,
    recoverable: u32,
    block_md5: [u8; 16],
) -> Vec<u8> {
    let mut id_hasher = Md5::new();
    id_hasher.update(first_16k_md5);
    id_hasher.update(length.to_le_bytes());
    id_hasher.update(name);
    let file_id: [u8; 16] = id_hasher.finalize().into();

    let mut main_body = Vec::new();
    main_body.extend_from_slice(&block_size.to_le_bytes());
    main_body.extend_from_slice(&recoverable.to_le_bytes());
    main_body.extend_from_slice(&file_id);
    let set_id: [u8; 16] = Md5::digest(&main_body).into();

    let mut desc_body = Vec::new();
    desc_body.extend_from_slice(&file_id);
    desc_body.extend_from_slice(&full_md5);
    desc_body.extend_from_slice(&first_16k_md5);
    desc_body.extend_from_slice(&length.to_le_bytes());
    desc_body.extend_from_slice(name);

    let mut ifsc_body = Vec::new();
    ifsc_body.extend_from_slice(&file_id);
    ifsc_body.extend_from_slice(&block_md5);
    ifsc_body.extend_from_slice(&[0u8; 4]);

    let mut out = Vec::new();
    out.extend_from_slice(&par2_packet(set_id, b"PAR 2.0\0Main\0\0\0\0", &main_body));
    out.extend_from_slice(&par2_packet(set_id, b"PAR 2.0\0FileDesc", &desc_body));
    out.extend_from_slice(&par2_packet(set_id, b"PAR 2.0\0IFSC\0\0\0\0", &ifsc_body));
    out
}

async fn check_verify_rejects_oversized_block_size() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    // 1 TiB block size: valid multiple of 4, triggers infinite zero-padding loop if unchecked.
    let par2_bytes = single_block_par2(b"one.bin", b"12345", 1u64 << 40);
    run_job(&storage, &storage, "huge-bs", &cancel, async |job| {
        let vol = job
            .stage("huge.par2", stream::iter([Ok(par2_bytes)]))
            .await?;
        let candidate = job
            .stage("one.bin", stream::iter([Ok(b"12345".to_vec())]))
            .await?;
        let vols = [&vol];
        match RecoverySet::read(&storage, &vols, &cancel).await {
            Err(Error::Limit(_)) => {}
            Ok(set) => {
                #[cfg(not(target_arch = "wasm32"))]
                let start = Instant::now();
                let res = set
                    .verify(
                        &storage,
                        |name| (name == b"one.bin").then_some(&candidate),
                        &cancel,
                    )
                    .await;
                #[cfg(not(target_arch = "wasm32"))]
                assert!(
                    start.elapsed() < Duration::from_secs(1),
                    "verify hung on oversized block_size"
                );
                assert!(
                    matches!(res, Err(Error::Limit("block size"))),
                    "expected Error::Limit(\"block size\"), got {res:?}"
                );
            }
            Err(other) => panic!("unexpected error reading PAR2: {other}"),
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn verify_rejects_oversized_block_size_without_hanging() {
    futures_executor::block_on(check_verify_rejects_oversized_block_size());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn verify_rejects_oversized_block_size_without_hanging() {
    check_verify_rejects_oversized_block_size().await;
}

async fn check_read_bounds_block_size() {
    const LIMIT: u64 = 512 * 1024 * 1024;
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    for (job_id, block_size, accepted) in [
        ("limit", LIMIT, true),
        ("above", LIMIT + 4, false),
        ("huge", 1 << 40, false),
        ("largest", u64::MAX - 3, false),
    ] {
        let par2_bytes = single_block_par2(b"one.bin", b"12345", block_size);
        let set_id = nzb_par2::probe_set_id(&par2_bytes).unwrap();
        run_job(&storage, &storage, job_id, &cancel, async |job| {
            let vol = job
                .stage("bounds.par2", stream::iter([Ok(par2_bytes)]))
                .await?;
            let vols = [&vol];
            for res in [
                RecoverySet::read(&storage, &vols, &cancel).await,
                RecoverySet::read_set(&storage, set_id, &vols, &cancel).await,
            ] {
                match res {
                    Ok(set) => assert!(accepted && set.block_size() == block_size, "{block_size}"),
                    Err(Error::Limit(_)) => assert!(!accepted, "{block_size}"),
                    Err(other) => panic!("unexpected error for {block_size}: {other}"),
                }
            }
            Ok(())
        })
        .await
        .unwrap();
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn recovery_set_read_rejects_oversized_block_size_at_parse_boundary() {
    futures_executor::block_on(check_read_bounds_block_size());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn recovery_set_read_rejects_oversized_block_size_at_parse_boundary() {
    check_read_bounds_block_size().await;
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn file_checksum_does_not_overflow_or_hang_on_oversized_block_size() {
    let file = File {
        id: [0; 16],
        name: b"one.bin".to_vec(),
        length: 5,
        md5: [0; 16],
        first_16k_md5: [0; 16],
        slices: vec![SliceChecksum {
            md5: [0; 16],
            // zlib's `crc32_combine` of "12345" and the zeros that pad it to 1 TiB.
            crc32: 0x4b14_345c,
        }],
    };
    let checksum = file.checksum(1 << 40).unwrap();
    let start = Instant::now();
    assert!(checksum.matches(5, crc32fast::hash(b"12345")));
    assert!(!checksum.matches(5, crc32fast::hash(b"12346")));
    assert!(
        start.elapsed() < Duration::from_secs(1),
        "FileChecksum::matches hung on oversized block_size"
    );
}

/// A download of zeros, except for one block of `DATA` at `data_at`.
struct Sparse {
    data_at: u64,
}

const DATA: [u8; 4] = *b"data";

impl RangeStore for Sparse {
    async fn read_range(
        &self,
        _: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        assert_eq!(length, DATA.len());
        Ok(if offset == self.data_at {
            DATA.to_vec()
        } else {
            vec![0; length]
        })
    }
}

/// The set has a checksum for block 0 only. The download is long enough for block 2^32, which is
/// block 0 to a lookup that keeps 32 bits.
async fn check_identify_keeps_block_numbers_whole() {
    const BLOCK: u64 = DATA.len() as u64;
    const WRAPPED: u64 = 1 << 32;
    // The first of the 64 blocks that `identify` reads is block 2^32.
    const BLOCKS: u64 = WRAPPED + WRAPPED.div_ceil(63);
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let par2_bytes = unprotected_file_par2(b"one.bin", BLOCKS * BLOCK, BLOCK, &DATA);
    run_job(&storage, &storage, "wrapped", &cancel, async |job| {
        let vol = job
            .stage("one.par2", stream::iter([Ok(par2_bytes)]))
            .await?;
        let _ = job.stage("one.bin", stream::iter([Ok(vec![0])])).await?;
        let download = job.artifact("one.bin", BLOCKS * BLOCK)?;
        let vols = [&vol];
        let set = RecoverySet::read(&storage, &vols, &cancel).await.unwrap();
        for (data_at, owner) in [(0, Some(0)), (WRAPPED * BLOCK, None)] {
            let store = Sparse { data_at };
            let found = set
                .identify(&store, &download, &[0], &mut 1024, &cancel)
                .await
                .unwrap();
            assert_eq!(found, owner, "data at {data_at}");
        }
        Ok(())
    })
    .await
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn identify_does_not_wrap_block_numbers_to_32_bits() {
    futures_executor::block_on(check_identify_keeps_block_numbers_whole());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn identify_does_not_wrap_block_numbers_to_32_bits() {
    check_identify_keeps_block_numbers_whole().await;
}
