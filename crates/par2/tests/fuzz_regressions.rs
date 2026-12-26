#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

#[cfg(not(target_arch = "wasm32"))]
use std::time::{Duration, Instant};

use futures_util::stream;
use md5::{Digest as _, Md5};
use nzb_par2::{Error, RecoverySet};
use nzb_storage::{run_job, CancellationToken};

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
    let full_md5: [u8; 16] = Md5::digest(data).into();
    let first_16k_md5: [u8; 16] = Md5::digest(&data[..data.len().min(16 * 1024)]).into();
    let mut id_hasher = Md5::new();
    id_hasher.update(first_16k_md5);
    id_hasher.update((data.len() as u64).to_le_bytes());
    id_hasher.update(name);
    let file_id: [u8; 16] = id_hasher.finalize().into();

    let mut main_body = Vec::new();
    main_body.extend_from_slice(&block_size.to_le_bytes());
    main_body.extend_from_slice(&1u32.to_le_bytes());
    main_body.extend_from_slice(&file_id);
    let set_id: [u8; 16] = Md5::digest(&main_body).into();

    let mut desc_body = Vec::new();
    desc_body.extend_from_slice(&file_id);
    desc_body.extend_from_slice(&full_md5);
    desc_body.extend_from_slice(&first_16k_md5);
    desc_body.extend_from_slice(&(data.len() as u64).to_le_bytes());
    desc_body.extend_from_slice(name);

    let mut ifsc_body = Vec::new();
    ifsc_body.extend_from_slice(&file_id);
    ifsc_body.extend_from_slice(&[0u8; 20]);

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

#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore = "tracked in #390; packets.rs is modified by open PRs #329/#335/#376"]
fn recovery_set_read_rejects_oversized_block_size_at_parse_boundary() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let par2_bytes = single_block_par2(b"one.bin", b"12345", 1u64 << 40);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "huge-bs-parse",
        &cancel,
        async |job| {
            let vol = job
                .stage("huge.par2", stream::iter([Ok(par2_bytes)]))
                .await?;
            let vols = [&vol];
            let res = RecoverySet::read(&storage, &vols, &cancel).await;
            assert!(
                matches!(res, Err(Error::Limit(_))),
                "expected RecoverySet::read to reject oversized block_size, got {res:?}"
            );
            Ok(())
        },
    ))
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore = "tracked in #390; packets.rs and identify.rs are modified by open PRs #329/#335/#376"]
fn file_checksum_does_not_overflow_or_hang_on_oversized_block_size() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let par2_bytes = single_block_par2(b"one.bin", b"12345", 1u64 << 40);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "huge-bs-ident",
        &cancel,
        async |job| {
            let vol = job
                .stage("huge.par2", stream::iter([Ok(par2_bytes)]))
                .await?;
            let vols = [&vol];
            if let Ok(set) = RecoverySet::read(&storage, &vols, &cancel).await {
                let start = Instant::now();
                if let Some(checksum) = set.files()[0].checksum(set.block_size()) {
                    let _ = checksum.matches(5, 0);
                }
                assert!(
                    start.elapsed() < Duration::from_secs(1),
                    "FileChecksum::matches hung on oversized block_size"
                );
            }
            Ok(())
        },
    ))
    .unwrap();
}
