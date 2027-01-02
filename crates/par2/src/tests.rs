#![allow(clippy::disallowed_methods, reason = "tests drive stores directly")]
#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

use std::{cell::Cell, collections::BTreeSet};

use futures_util::stream;
use nzb_storage::{run_job, CancellationToken, StagingStore};

use super::*;

#[path = "../../storage/test_support.rs"]
mod support;

const INDEX: &[u8] = include_bytes!("../fixtures/set.par2");
const PARITY: &[u8] = include_bytes!("../fixtures/set.vol1+3.par2");

#[test]
fn independent_par2_fixture_recovers_missing_file_and_damaged_block() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(&storage, &storage, "test", &cancel, async |job| {
        let index = job
            .stage("index", stream::iter([Ok(INDEX.to_vec())]))
            .await?;
        let recovery = job
            .stage("recovery", stream::iter([Ok(PARITY.to_vec())]))
            .await?;
        let source = job
            .stage("source", stream::iter([Ok(b"12345678XXXXXXXxZ".to_vec())]))
            .await?;
        let volumes = [&index, &recovery];
        let index_ranges = CountingRanges {
            storage: &storage,
            reads: Cell::new(0),
        };
        let set = RecoverySet::read(&index_ranges, &volumes, &cancel)
            .await
            .unwrap();
        assert_eq!(index_ranges.reads.get(), 2);
        assert_eq!(set.block_size(), 8);
        assert_eq!(set.recovery_slices(), 3);
        assert_eq!(
            set.recovery
                .values()
                .map(|slice| (slice.volume, slice.offset))
                .collect::<Vec<_>>(),
            [(1, 68), (1, 512), (1, 956)]
        );
        let recovery_only = [&recovery];
        index_ranges.reads.set(0);
        let reordered = RecoverySet::read(&index_ranges, &recovery_only, &cancel)
            .await
            .unwrap();
        assert_eq!(index_ranges.reads.get(), 1);
        assert_eq!(set.files(), reordered.files());
        assert_eq!(
            reordered
                .recovery
                .values()
                .map(|slice| (slice.volume, slice.offset))
                .collect::<Vec<_>>(),
            [(0, 68), (0, 512), (0, 956)]
        );
        let check = set
            .verify(
                &storage,
                |name| (name == b"alpha.bin").then_some(&source),
                &cancel,
            )
            .await
            .unwrap();
        let alpha = set
            .files()
            .iter()
            .position(|file| file.name == b"alpha.bin")
            .unwrap();
        let beta = set
            .files()
            .iter()
            .position(|file| file.name == b"beta.bin")
            .unwrap();
        assert_eq!(
            check.files()[alpha].blocks,
            [
                BlockStatus::Verified,
                BlockStatus::Damaged,
                BlockStatus::Verified
            ]
        );
        assert_eq!(
            check.files()[beta].blocks,
            [BlockStatus::Missing, BlockStatus::Missing]
        );
        assert_eq!(check.missing_blocks(), 3);
        let plan = check.repair_plan().unwrap();
        let ranges = CountingRanges {
            storage: &storage,
            reads: Cell::new(0),
        };
        let executor = InlineExecutor(&ranges);
        let fixed = plan
            .stage_files(
                &executor,
                &storage,
                job,
                &[(alpha, "alpha".into()), (beta, "beta".into())],
                &cancel,
            )
            .await
            .unwrap();
        let [fixed_alpha, fixed_beta] = fixed.as_slice() else {
            panic!("expected both repaired files");
        };
        assert_eq!(ranges.reads.get(), 5 + 4 + 4);
        assert_eq!(
            storage.get(fixed_alpha.key()).unwrap(),
            b"12345678abcdefghZ"
        );
        assert_eq!(storage.get(fixed_beta.key()).unwrap(), b"ABCDEFGHijk");

        let repaired = set
            .verify(
                &storage,
                |name| match name {
                    b"alpha.bin" => Some(fixed_alpha),
                    b"beta.bin" => Some(fixed_beta),
                    _ => None,
                },
                &cancel,
            )
            .await
            .unwrap();
        assert!(repaired.files().iter().all(|file| file.complete));
        let plan = repaired.repair_plan().unwrap();
        for (offset, length) in [(1, 2), (0, 3), (8, 2), (u64::MAX - 1, 2)] {
            assert!(matches!(
                plan.recovery_stripe(&executor, 1, offset, length, &cancel)
                    .await,
                Err(Error::Invalid("recovery stripe range"))
            ));
        }
        for (&exponent, slice) in &set.recovery {
            let mut generated = Vec::new();
            for offset in [0, 4] {
                generated.extend(
                    plan.recovery_stripe(&executor, exponent.into(), offset, 4, &cancel)
                        .await
                        .unwrap(),
                );
            }
            let original = storage.read_range(recovery.key(), slice.offset, 8).await?;
            assert_eq!(generated, original);
        }
        Ok(())
    }))
    .unwrap();
    assert!(storage.get("_staging/test/alpha").is_none());
}

struct CountingRanges<'a> {
    storage: &'a support::Memory,
    reads: Cell<usize>,
}

impl nzb_storage::MultipartStore for CountingRanges<'_> {
    async fn begin(&self, key: &str) -> nzb_storage::Result<String> {
        self.storage.begin(key).await
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        number: u16,
        bytes: &[u8],
    ) -> nzb_storage::Result<String> {
        self.storage
            .upload_part(key, upload_id, number, bytes)
            .await
    }

    async fn complete(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[nzb_storage::Part],
    ) -> nzb_storage::Result<String> {
        self.storage.complete(key, upload_id, parts).await
    }

    async fn abort(&self, key: &str, upload_id: &str) -> nzb_storage::Result<()> {
        self.storage.abort(key, upload_id).await
    }

    async fn put_empty(&self, key: &str) -> nzb_storage::Result<()> {
        self.storage.put_empty(key).await
    }
}

impl RangeStore for CountingRanges<'_> {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        self.reads.set(self.reads.get() + 1);
        self.storage.read_range(key, offset, length).await
    }
}

#[test]
fn indexing_reuses_first_window_without_hiding_short_reads_or_cancellation() {
    use nzb_storage::{StorageError, MAX_RANGE_BYTES};

    struct FaultyRanges<'a> {
        storage: &'a support::Memory,
        short_at: Option<u64>,
        cancel_on_read: Option<&'a CancellationToken>,
    }

    impl RangeStore for FaultyRanges<'_> {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            let mut bytes = self.storage.read_range(key, offset, length).await?;
            if self.short_at == Some(offset) {
                bytes.pop();
            }
            if let Some(cancel) = self.cancel_on_read {
                cancel.cancel();
            }
            Ok(bytes)
        }
    }

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "index-read",
        &cancel,
        async |job| {
            let mut padded = PARITY.to_vec();
            padded.resize(MAX_RANGE_BYTES + 64, 0);
            let volume = job.stage("volume", stream::iter([Ok(padded)])).await?;
            let volumes = [&volume];
            let mut ranges = FaultyRanges {
                storage: &storage,
                short_at: Some(MAX_RANGE_BYTES as u64),
                cancel_on_read: None,
            };
            let set = RecoverySet::read(&ranges, &volumes, &cancel).await.unwrap();
            assert_eq!(set.files().len(), 2);
            assert!(set.recovery.is_empty());

            ranges.short_at = Some(0);
            assert!(matches!(
                RecoverySet::read(&ranges, &volumes, &cancel).await,
                Err(Error::Storage(StorageError::SizeMismatch { .. }))
            ));
            assert!(matches!(
                RecoverySet::find_id(&ranges, std::slice::from_ref(&volume), &cancel).await,
                Err(Error::Storage(StorageError::SizeMismatch { .. }))
            ));
            assert!(matches!(
                RecoverySet::framed_sets(&ranges, &volume, &cancel).await,
                Err(Error::Storage(StorageError::SizeMismatch { .. }))
            ));

            let during_read = CancellationToken::new();
            ranges.short_at = None;
            ranges.cancel_on_read = Some(&during_read);
            assert!(matches!(
                RecoverySet::read(&ranges, &volumes, &during_read).await,
                Err(Error::Storage(StorageError::Cancelled))
            ));

            let gone = job
                .stage("gone", stream::iter([Ok(PARITY.to_vec())]))
                .await?;
            storage.delete(gone.key()).await?;
            let blank = job
                .stage("blank", stream::iter([Ok(vec![0; MAX_RANGE_BYTES + 1])]))
                .await?;
            let during_lookup = CancellationToken::new();
            let ranges = FaultyRanges {
                storage: &storage,
                short_at: None,
                cancel_on_read: Some(&during_lookup),
            };
            assert!(matches!(
                RecoverySet::find_id(&ranges, &[gone, blank], &during_lookup).await,
                Err(Error::Storage(StorageError::Cancelled))
            ));
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn one_volume_can_hold_two_sets_and_a_set_without_a_main_packet() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "two-sets",
        &cancel,
        async |job| {
            let main = [4u64.to_le_bytes().as_slice(), &[0; 4]].concat();
            let other: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&main).into();
            let mut both = Vec::new();
            append_packet(&mut both, &other, b"PAR 2.0\0Main\0\0\0\0", &main);
            both.extend_from_slice(PARITY);
            // The first header names the set of the packets after it.
            let first = <[u8; 16]>::try_from(&PARITY[32..48]).unwrap();
            both[32..48].copy_from_slice(&first);
            append_packet(&mut both, &other, b"PAR 2.0\0Main\0\0\0\0", &main);
            let both = job.stage("both", stream::iter([Ok(both)])).await?;
            let found = RecoverySet::framed_sets(&storage, &both, &cancel).await;
            assert_eq!(
                found.unwrap().unwrap().shown,
                BTreeSet::from([first, other])
            );
            for (id, files) in [(first, 2), (other, 0)] {
                let volumes = [&both];
                let set = RecoverySet::read_set(&storage, id, &volumes, &cancel)
                    .await
                    .unwrap();
                assert_eq!((set.id(), set.files().len()), (id, files));
                assert_eq!(set.holds(0), Some(true));
            }

            // A recovery slice shows no set, but the volume that holds it names its set.
            let mut mixed = Vec::new();
            append_packet(&mut mixed, &first, b"PAR 2.0\0RecvSlic", &[0; 8]);
            append_packet(&mut mixed, &other, b"PAR 2.0\0Main\0\0\0\0", &main);
            let mixed = job.stage("mixed", stream::iter([Ok(mixed)])).await?;
            let found = RecoverySet::framed_sets(&storage, &mixed, &cancel).await;
            let found = found.unwrap().unwrap();
            assert_eq!(found.main, Some(other));
            assert_eq!(found.shown, BTreeSet::from([other]));
            assert_eq!(found.named, BTreeSet::from([first, other]));

            let mut named = PARITY.to_vec();
            while let Some(at) = memchr::memmem::find(&named, b"PAR 2.0\0Main") {
                named[at..at + 16].fill(0);
            }
            let named = job.stage("named", stream::iter([Ok(named)])).await?;
            let found = RecoverySet::framed_sets(&storage, &named, &cancel).await;
            assert_eq!(found.unwrap().unwrap().shown, BTreeSet::from([first]));
            let volumes = [&named];
            assert!(matches!(
                RecoverySet::read_set(&storage, first, &volumes, &cancel).await,
                Err(Error::MissingIndex(_))
            ));
            let files = RecoverySet::described(&storage, first, &volumes, &cancel)
                .await
                .unwrap();
            let names: BTreeSet<_> = files.iter().map(|file| file.name.as_slice()).collect();
            assert_eq!(names, BTreeSet::from([&b"alpha.bin"[..], b"beta.bin"]));
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn described_reads_refused_sets_and_rejects_malformed_file_descriptions() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "refused-described",
        &cancel,
        async |job| {
            let extra = b"extra file bytes";
            let extra_md5: [u8; 16] = <md5::Md5 as md5::Digest>::digest(extra).into();
            let extra_len = (extra.len() as u64).to_le_bytes();
            let extra_name = b"extra.bin\0\0\0";
            let file_id: [u8; 16] = <md5::Md5 as md5::Digest>::digest(
                [extra_md5.as_slice(), &extra_len, b"extra.bin"].concat(),
            )
            .into();
            let mut desc_a = Vec::new();
            desc_a.extend_from_slice(&file_id);
            desc_a.extend_from_slice(&extra_md5);
            desc_a.extend_from_slice(&extra_md5);
            desc_a.extend_from_slice(&extra_len);
            desc_a.extend_from_slice(extra_name);
            let mut desc_b = desc_a.clone();
            desc_b[16] ^= 1;

            let main_body = [
                4096u64.to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &file_id,
            ]
            .concat();
            let set_id: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&main_body).into();
            let mut conflicting = Vec::new();
            append_packet(
                &mut conflicting,
                &set_id,
                b"PAR 2.0\0Main\0\0\0\0",
                &main_body,
            );
            append_packet(&mut conflicting, &set_id, b"PAR 2.0\0FileDesc", &desc_a);
            append_packet(&mut conflicting, &set_id, b"PAR 2.0\0FileDesc", &desc_b);
            let conflicting = job
                .stage("conflicting", stream::iter([Ok(conflicting)]))
                .await?;
            assert!(matches!(
                RecoverySet::read_set(&storage, set_id, &[&conflicting], &cancel).await,
                Err(Error::Invalid("conflicting file descriptions"))
            ));
            let described = RecoverySet::described(&storage, set_id, &[&conflicting], &cancel)
                .await
                .unwrap();
            assert_eq!(described.len(), 2);
            assert!(described.iter().all(|file| file.name == b"extra.bin"));

            // A set whose Main packet exceeds the block-size limit still exposes its valid FileDesc.
            let huge_main = [
                (1024u64 * 1024 * 1024).to_le_bytes().as_slice(),
                &1u32.to_le_bytes(),
                &file_id,
            ]
            .concat();
            let huge_id: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&huge_main).into();
            let mut over_limit = Vec::new();
            append_packet(
                &mut over_limit,
                &huge_id,
                b"PAR 2.0\0Main\0\0\0\0",
                &huge_main,
            );
            append_packet(&mut over_limit, &huge_id, b"PAR 2.0\0FileDesc", &desc_a);
            let over_limit = job
                .stage("over-limit", stream::iter([Ok(over_limit)]))
                .await?;
            assert!(matches!(
                RecoverySet::read_set(&storage, huge_id, &[&over_limit], &cancel).await,
                Err(Error::Limit("block size"))
            ));
            let described = RecoverySet::described(&storage, huge_id, &[&over_limit], &cancel)
                .await
                .unwrap();
            assert_eq!(described.len(), 1);
            assert_eq!(described[0].name, b"extra.bin");

            // A malformed FileDesc fails closed so callers do not ignore an unreadable description.
            let mut bad_desc = desc_a.clone();
            bad_desc[0] ^= 1;
            let mut bad_vol = Vec::new();
            append_packet(&mut bad_vol, &set_id, b"PAR 2.0\0FileDesc", &bad_desc);
            let bad_vol = job.stage("bad-desc", stream::iter([Ok(bad_vol)])).await?;
            assert!(matches!(
                RecoverySet::described(&storage, set_id, &[&bad_vol], &cancel).await,
                Err(Error::Invalid("file description ID"))
            ));

            // A checksum-damaged FileDesc is skipped (random damage, not a malformed intact packet),
            // matching promised-bytes and #433.
            let mut damaged_vol = Vec::new();
            append_packet(&mut damaged_vol, &set_id, b"PAR 2.0\0FileDesc", &desc_a);
            damaged_vol[64] ^= 1;
            let damaged_vol = job
                .stage("damaged-desc", stream::iter([Ok(damaged_vol)]))
                .await?;
            let described = RecoverySet::described(&storage, set_id, &[&damaged_vol], &cancel)
                .await
                .unwrap();
            assert!(described.is_empty());

            // A matching FileDesc embedded inside another intact packet's payload is skipped.
            let mut embedded = Vec::new();
            append_packet(&mut embedded, &set_id, b"PAR 2.0\0FileDesc", &desc_a);
            let mut carrier = Vec::new();
            let mut slice_body = vec![0; 4];
            slice_body.extend_from_slice(&embedded);
            let other_set = [0x55; 16];
            append_packet(&mut carrier, &other_set, b"PAR 2.0\0RecvSlic", &slice_body);
            let carrier = job.stage("carrier", stream::iter([Ok(carrier)])).await?;
            let described = RecoverySet::described(&storage, set_id, &[&carrier], &cancel)
                .await
                .unwrap();
            assert!(described.is_empty());
            Ok(())
        },
    ))
    .unwrap();
}

/// A recovery slice of a one-block set is a copy of the file. Nothing that is cut from its volume, and
/// no damage to one byte of it, may make the PAR2 packets in that file a set of the download.
#[test]
fn no_cut_or_flipped_byte_shows_the_set_in_a_copied_file() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "copied",
        &cancel,
        async |job| {
            let inner = <[u8; 16]>::try_from(&PARITY[32..48]).unwrap();
            let file = [&[7; 40], PARITY, &[9; 100]].concat();
            let block = (file.len() as u64 + 400).next_multiple_of(4);
            let main = [block.to_le_bytes().as_slice(), &[0; 4]].concat();
            let outer: [u8; 16] = <md5::Md5 as md5::Digest>::digest(&main).into();
            let mut slice = [&[0; 4], file.as_slice()].concat();
            slice.resize(block as usize + 4, 0);
            let mut whole = Vec::new();
            append_packet(&mut whole, &outer, b"PAR 2.0\0RecvSlic", &slice);
            append_packet(&mut whole, &outer, b"PAR 2.0\0Main\0\0\0\0", &main);

            let cuts = (1..=whole.len()).map(|end| (format!("cut-{end}"), whole[..end].to_vec()));
            let flips = (0..whole.len()).map(|at| {
                let mut bytes = whole.clone();
                bytes[at] ^= 1;
                (format!("flip-{at}"), bytes)
            });
            for (label, bytes) in cuts.chain(flips) {
                let volume = job.stage(&label, stream::iter([Ok(bytes)])).await?;
                let found = RecoverySet::framed_sets(&storage, &volume, &cancel).await;
                let sets = found.unwrap().unwrap_or_default();
                assert!(!sets.shown.contains(&inner), "{label}");
                if label == format!("cut-{}", whole.len()) {
                    assert_eq!(sets.shown, BTreeSet::from([outer]));
                }
            }
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn damaged_parity_volume_keeps_intact_packets_and_ignores_unreadable_volume() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "resync",
        &cancel,
        async |job| {
            let index = job
                .stage("index", stream::iter([Ok(INDEX.to_vec())]))
                .await?;
            let unreadable = job
                .stage("gone", stream::iter([Ok(PARITY.to_vec())]))
                .await?;
            storage.delete(unreadable.key()).await?;

            let mut damaged = vec![0; nzb_storage::MAX_RANGE_BYTES - 3];
            let start = damaged.len();
            damaged.extend_from_slice(&PARITY[..952]);
            damaged[start + 452..start + 460].copy_from_slice(&u64::MAX.to_le_bytes());
            let volume = job.stage("damaged", stream::iter([Ok(damaged)])).await?;
            let volumes = [&index, &unreadable, &volume];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            assert_eq!(set.recovery.keys().copied().collect::<Vec<_>>(), [1]);
            assert_eq!(set.files().len(), 2);
            assert_eq!(
                [0, 1, 2].map(|number| set.holds(number)),
                [Some(true), None, Some(true)]
            );
            let id = set.id();
            let volumes = [unreadable, volume, index];
            let found = RecoverySet::find_id(&storage, &volumes, &cancel).await;
            assert_eq!(found.unwrap(), Some(id));

            let mut forged = Vec::new();
            append_packet(
                &mut forged,
                &<md5::Md5 as md5::Digest>::digest([0; 12]),
                b"PAR 2.0\0Main\0\0\0\0",
                &[0; 12],
            );
            let forged = job.stage("forged", stream::iter([Ok(forged)])).await?;
            let [unreadable, _, index] = volumes;
            let volumes = [forged, index];
            let found = RecoverySet::find_id(&storage, &volumes, &cancel).await;
            assert_eq!(found.unwrap(), Some(id));

            let [forged, _] = volumes;
            let mut volumes = [unreadable, forged];
            for _ in 0..2 {
                let found = RecoverySet::find_id(&storage, &volumes, &cancel).await;
                assert!(matches!(found, Err(Error::Storage(_))), "{found:?}");
                volumes.reverse();
            }
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn wrong_size_duplicate_and_foreign_packets_do_not_inflate_recovery() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let first = b"one";
    let second = b"two";
    let parity = two_file_parity(8, first, second);
    let recovery = parity
        .windows(16)
        .position(|kind| kind == b"PAR 2.0\0RecvSlic")
        .unwrap()
        - 48;
    let (index, slices) = parity.split_at(recovery);
    let set_id = &index[32..48];
    let valid = &slices[..76];
    let mut wrong_size = Vec::new();
    append_packet(&mut wrong_size, &[0x92; 16], b"PAR 2.0\0Creator\0", b"test");
    for exponent in [0u32, 1] {
        let mut body = exponent.to_le_bytes().to_vec();
        body.extend([0; 4]);
        append_packet(&mut wrong_size, set_id, b"PAR 2.0\0RecvSlic", &body);
    }
    let mut same_row = 65_535u32.to_le_bytes().to_vec();
    same_row.extend(&valid[68..]);
    let expected_offset = wrong_size.len() as u64 + 68;
    append_packet(&mut wrong_size, set_id, b"PAR 2.0\0RecvSlic", &same_row);

    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "copies",
        &cancel,
        async |job| {
            let bad = job.stage("extra", stream::iter([Ok(wrong_size)])).await?;
            let metadata = job
                .stage("index", stream::iter([Ok(index.to_vec())]))
                .await?;
            let good = job
                .stage("recovery", stream::iter([Ok(valid.to_vec())]))
                .await?;
            let empty = job.stage("empty", stream::empty()).await?;
            let listed = [&bad, &empty, &metadata, &metadata, &good, &good];
            let set = RecoverySet::read(&storage, &listed, &cancel).await.unwrap();
            assert_eq!(set.recovery_slices(), 1);
            let slice = &set.recovery[&0];
            assert_eq!((slice.volume, slice.offset), (0, expected_offset));
            let missing = set
                .verify(&storage, |_| Some(&empty), &cancel)
                .await
                .unwrap();
            assert!(matches!(
                missing.repair_plan(),
                Err(Error::InsufficientRecovery {
                    missing: 2,
                    available: 1
                })
            ));

            let intact = job
                .stage("intact", stream::iter([Ok(second.to_vec())]))
                .await?;
            let verified = set
                .verify(
                    &storage,
                    |name| (name == b"two!").then_some(&intact),
                    &cancel,
                )
                .await
                .unwrap();
            let repaired = verified
                .repair_plan()
                .unwrap()
                .stage_files(
                    &InlineExecutor(&storage),
                    &storage,
                    job,
                    &[(0, "repaired".into())],
                    &cancel,
                )
                .await
                .unwrap();
            assert_eq!(storage.get(repaired[0].key()).unwrap(), first);
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn grouped_repair_assembles_multiple_stripes_and_odd_file_tails() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let block_size = 1024 * 1024 + 8;
    let first = vec![0x92; block_size - 1];
    let second = vec![0xe7; block_size - 5];
    let parity = two_file_parity(block_size, &first, &second);

    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "striped",
        &cancel,
        async |job| {
            let artifact = job.stage("parity", stream::iter([Ok(parity)])).await?;
            let volumes = [&artifact];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            let verification = set.verify(&storage, |_| None, &cancel).await.unwrap();
            let plan = verification.repair_plan().unwrap();
            let ranges = CountingRanges {
                storage: &storage,
                reads: Cell::new(0),
            };
            let output = plan
                .stage_files(
                    &InlineExecutor(&ranges),
                    &storage,
                    job,
                    &[(0, "first".into()), (1, "second".into())],
                    &cancel,
                )
                .await
                .unwrap();
            assert_eq!(storage.get(output[0].key()).unwrap(), first);
            assert_eq!(storage.get(output[1].key()).unwrap(), second);
            assert_eq!(ranges.reads.get(), 6 * 2 + 2 * 6 + 2 * 6);
            Ok(())
        },
    ))
    .unwrap();
}

fn two_file_parity(block_size: usize, first: &[u8], second: &[u8]) -> Vec<u8> {
    parity(block_size, &[(b"one!", first), (b"two!", second)], 2)
}

fn gf_mul(a: u16, b: u16) -> u16 {
    let mut product = 0;
    let mut a = u32::from(a);
    for bit in 0..16 {
        if b >> bit & 1 != 0 {
            product ^= a;
        }
        a <<= 1;
        if a & 0x10000 != 0 {
            a ^= crate::gf::POLYNOMIAL;
        }
    }
    product as u16
}

fn parity(block_size: usize, files: &[(&[u8; 4], &[u8])], rows: u32) -> Vec<u8> {
    use md5::{Digest as _, Md5};

    let mut main = (block_size as u64).to_le_bytes().to_vec();
    main.extend((files.len() as u32).to_le_bytes());
    let mut described = Vec::new();
    let mut blocks = Vec::new();
    for (name, data) in files {
        let mut identity = Md5::digest(&data[..data.len().min(16 * 1024)]).to_vec();
        identity.extend((data.len() as u64).to_le_bytes());
        identity.extend(*name);
        let id = Md5::digest(&identity);
        main.extend(id);
        let mut desc = id.to_vec();
        desc.extend(Md5::digest(data));
        desc.extend(identity);
        let mut checks = id.to_vec();
        for block in data.chunks(block_size) {
            let mut padded = block.to_vec();
            padded.resize(block_size, 0);
            checks.extend(Md5::digest(&padded));
            checks.extend(crc32fast::hash(&padded).to_le_bytes());
            blocks.push(padded);
        }
        described.push((desc, checks));
    }

    let set = Md5::digest(&main);
    let mut packets = Vec::new();
    append_packet(&mut packets, &set, b"PAR 2.0\0Main\0\0\0\0", &main);
    for (desc, checks) in &described {
        append_packet(&mut packets, &set, b"PAR 2.0\0FileDesc", desc);
        append_packet(&mut packets, &set, b"PAR 2.0\0IFSC\0\0\0\0", checks);
    }
    // The PAR2 base for each block is two raised to the next logarithm that
    // is coprime to the field order.
    let mut logs = (1u32..).filter(|log| [3, 5, 17, 257].iter().all(|factor| log % factor != 0));
    let bases: Vec<u16> = blocks
        .iter()
        .map(|_| {
            let log = logs.next().unwrap();
            (0..log).fold(1, |value, _| gf_mul(value, 2))
        })
        .collect();
    for exponent in 0..rows {
        let mut sum = crate::gf::Planes::zeroed(block_size);
        for (block, &base) in blocks.iter().zip(&bases) {
            let factor = (0..exponent).fold(1, |value, _| gf_mul(value, base));
            sum.mul_add(crate::gf::Planes::split(block).words(), factor);
        }
        let mut body = exponent.to_le_bytes().to_vec();
        let start = body.len();
        body.resize(start + block_size, 0);
        sum.join(&mut body[start..]);
        append_packet(&mut packets, &set, b"PAR 2.0\0RecvSlic", &body);
    }
    packets
}

#[test]
fn multi_part_repair_copies_intact_and_rebuilt_ranges_in_order() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let block_size = 4 * 1024 * 1024 + 4;
    let original: Vec<u8> = (0..5 * block_size + 12_345)
        .map(|index| (index * 7 + index / 4099) as u8)
        .collect();
    let index = parity(block_size, &[(b"big!", &original)], 3);
    let mut damaged = original.clone();
    damaged[2 * block_size + 9] ^= 0x40;
    damaged.truncate(4 * block_size + 100);

    futures_executor::block_on(run_job(&storage, &storage, "parts", &cancel, async |job| {
        let index = job.stage("index", stream::iter([Ok(index)])).await?;
        let source = job.stage("source", stream::iter([Ok(damaged)])).await?;
        let volumes = [&index];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        let verified = set
            .verify(&storage, |_| Some(&source), &cancel)
            .await
            .unwrap();
        assert_eq!(verified.missing_blocks(), 3);
        let repaired = verified
            .repair_plan()
            .unwrap()
            .stage_files(
                &InlineExecutor(&storage),
                &storage,
                job,
                &[(0, "big".into())],
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(repaired[0].bytes(), original.len() as u64);
        assert!(storage.get(repaired[0].key()).unwrap() == original);
        Ok(())
    }))
    .unwrap();
}

struct Copier<'a> {
    storage: &'a support::Memory,
    tamper: bool,
    quiet: bool,
    legacy: bool,
    failing_hash: bool,
}

impl VerificationExecutor for Copier<'_> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        if let (true, VerificationJob::Hash { spans, .. }) = (self.failing_hash, &job) {
            if !spans.is_empty() {
                return Err(Error::Worker("source hash failed".into()));
            }
        }
        HashHops {
            storage: self.storage,
            legacy: self.legacy,
            hops: Cell::new(0),
        }
        .verify(job, cancel)
        .await
    }
}

impl StripeExecutor for Copier<'_> {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        job.execute(self.storage, cancel).await
    }

    async fn copy_part(
        &self,
        job: PartJob,
        cancel: &CancellationToken,
    ) -> Result<(String, Option<u32>)> {
        use nzb_storage::{MultipartStore, RangeStore};

        let (etag, crc32) = if self.tamper {
            let mut bytes = Vec::new();
            for span in &job.ranges {
                bytes.extend(
                    self.storage
                        .read_range(&span.key, span.offset, span.length)
                        .await?,
                );
            }
            bytes[0] ^= 1;
            let etag = self
                .storage
                .upload_part(&job.key, &job.upload_id, job.number, &bytes)
                .await?;
            (etag, crc32fast::hash(&bytes))
        } else {
            job.execute(self.storage, cancel).await?
        };
        Ok((etag, (!self.quiet).then_some(crc32)))
    }
}

#[test]
fn repaired_parts_must_hold_the_hashed_bytes() {
    let block_size = 1024 * 1024 + 4;
    let original: Vec<u8> = (0..9 * block_size + 777)
        .map(|index| (index * 13 + index / 5003) as u8)
        .collect();
    let index = parity(block_size, &[(b"big!", &original)], 2);
    let mut damaged = original.clone();
    damaged[3 * block_size + 5] ^= 0x10;
    damaged.truncate(damaged.len() - 1);
    for (tamper, quiet, legacy, failing_hash) in [
        (false, false, false, false),
        (false, true, false, false),
        (false, false, true, false),
        (false, false, false, true),
        (true, false, false, false),
        (true, true, false, false),
        (true, false, true, false),
        (true, false, false, true),
    ] {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        let result = futures_executor::block_on(run_job(
            &storage,
            &storage,
            "copies",
            &cancel,
            async |job| {
                let index = job
                    .stage("index", stream::iter([Ok(index.clone())]))
                    .await?;
                let source = job
                    .stage("source", stream::iter([Ok(damaged.clone())]))
                    .await?;
                let volumes = [&index];
                let set = RecoverySet::read(&storage, &volumes, &cancel)
                    .await
                    .unwrap();
                let verified = set
                    .verify(&storage, |_| Some(&source), &cancel)
                    .await
                    .unwrap();
                let executor = Copier {
                    storage: &storage,
                    tamper,
                    quiet,
                    legacy,
                    failing_hash,
                };
                let repaired = verified
                    .repair_plan()
                    .unwrap()
                    .stage_files(&executor, &storage, job, &[(0, "big".into())], &cancel)
                    .await;
                Ok(repaired.map(|files| storage.get(files[0].key()).unwrap() == original))
            },
        ))
        .unwrap();
        let case =
            format!("tamper={tamper} quiet={quiet} legacy={legacy} failing_hash={failing_hash}");
        if tamper {
            assert!(matches!(result, Err(Error::RepairChecksum)), "{case}");
        } else {
            assert!(result.unwrap(), "{case}");
        }
        assert_eq!(storage.pending(), (0, 0), "{case}");
    }
}

fn named(id: u8, name: &str) -> File {
    described(id, 0, name)
}

fn described(id: u8, md5: u8, name: &str) -> File {
    File {
        id: [id; 16],
        name: name.into(),
        length: 1,
        md5: [md5; 16],
        first_16k_md5: [0; 16],
        slices: Vec::new(),
    }
}

#[test]
fn file_names_describe_one_file_across_sets() {
    let mut names = FileNames::default();
    assert!(names.claim(&[named(1, "a.bin"), named(2, "b.bin")]));
    assert!(names.claim(&[named(1, "a.bin")]));
    assert!(!names.claim(&[named(3, "a.bin")]));
    assert!(!FileNames::default().claim(&[named(1, "x"), named(2, "x")]));
    let mut names = FileNames::default();
    assert!(names.claim(&[described(1, 1, "a.bin")]));
    assert!(!names.claim(&[described(1, 2, "a.bin")]));
    let mut names = FileNames::default();
    assert!(names.claim(&[described(1, 1, "Notes.txt"), described(2, 2, "notes.txt")]));
}

fn with_file_md5(index: &[u8], name: &[u8], md5: [u8; 16]) -> Vec<u8> {
    use md5::{Digest as _, Md5};

    let mut index = index.to_vec();
    let mut at = 0;
    while at + 64 <= index.len() {
        assert_eq!(&index[at..at + 8], b"PAR2\0PKT");
        let length = u64::from_le_bytes(index[at + 8..at + 16].try_into().unwrap()) as usize;
        let body = at + 64..at + length;
        let padded = index.get(body.start + 56..body.end).unwrap_or_default();
        if &index[at + 48..at + 64] == b"PAR 2.0\0FileDesc"
            && padded.starts_with(name)
            && padded[name.len()..].iter().all(|byte| *byte == 0)
        {
            index[body.start + 16..body.start + 32].copy_from_slice(&md5);
            let digest = Md5::digest(&index[at + 32..body.end]);
            index[at + 16..at + 32].copy_from_slice(&digest);
        }
        at = body.end;
    }
    index
}

struct FailingCopier<'a> {
    storage: &'a support::Memory,
    failed: Cell<bool>,
    late_hops: Cell<usize>,
}

impl VerificationExecutor for FailingCopier<'_> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        let mut yielded = false;
        std::future::poll_fn(|context| {
            if std::mem::replace(&mut yielded, true) {
                std::task::Poll::Ready(())
            } else {
                context.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
        if self.failed.get() {
            self.late_hops.set(self.late_hops.get() + 1);
        }
        job.execute(self.storage, cancel).await
    }
}

impl StripeExecutor for FailingCopier<'_> {
    async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
        job.execute(self.storage, cancel).await
    }

    async fn copy_part(&self, _: PartJob, _: &CancellationToken) -> Result<(String, Option<u32>)> {
        self.failed.set(true);
        Err(Error::Invalid("part copy"))
    }
}

#[test]
fn a_failed_copy_stops_the_source_hash() {
    let block_size = 1024 * 1024 + 4;
    let original: Vec<u8> = (0..9 * block_size + 777)
        .map(|index| (index * 7 + index / 4099) as u8)
        .collect();
    let index = parity(block_size, &[(b"big!", &original)], 2);
    let mut damaged = original.clone();
    damaged[3 * block_size + 5] ^= 0x10;
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let executor = FailingCopier {
        storage: &storage,
        failed: Cell::new(false),
        late_hops: Cell::new(0),
    };
    let result = futures_executor::block_on(run_job(
        &storage,
        &storage,
        "failed-copy",
        &cancel,
        async |job| {
            let index = job
                .stage("index", stream::iter([Ok(index.clone())]))
                .await?;
            let source = job
                .stage("source", stream::iter([Ok(damaged.clone())]))
                .await?;
            let volumes = [&index];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            let verified = set
                .verify(&storage, |_| Some(&source), &cancel)
                .await
                .unwrap();
            Ok(verified
                .repair_plan()
                .unwrap()
                .stage_files(&executor, &storage, job, &[(0, "big".into())], &cancel)
                .await
                .map(|_| ()))
        },
    ))
    .unwrap();
    assert!(matches!(result, Err(Error::Invalid("part copy"))));
    assert!(executor.failed.get());
    assert_eq!(executor.late_hops.get(), 0);
    assert_eq!(storage.pending(), (0, 0));
}

fn append_packet(packets: &mut Vec<u8>, set: &[u8], kind: &[u8; 16], body: &[u8]) {
    use md5::{Digest as _, Md5};

    let mut digest = Md5::new();
    digest.update(set);
    digest.update(kind);
    digest.update(body);
    packets.extend(b"PAR2\0PKT");
    packets.extend((64 + body.len() as u64).to_le_bytes());
    packets.extend(digest.finalize());
    packets.extend(set);
    packets.extend(kind);
    packets.extend(body);
}

struct InlineVerifier<'a> {
    storage: &'a support::Memory,
    hashes: Cell<usize>,
}

impl VerificationExecutor for InlineVerifier<'_> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        if matches!(job, VerificationJob::Hash { .. }) {
            self.hashes.set(self.hashes.get() + 1);
        }
        job.execute(self.storage, cancel).await
    }
}

#[test]
fn parallel_verification_matches_local_verification() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(&storage, &storage, "quick", &cancel, async |job| {
        let index = job
            .stage("index", stream::iter([Ok(INDEX.to_vec())]))
            .await?;
        let damaged = job
            .stage("damaged", stream::iter([Ok(b"12345678XXXXXXXxZ".to_vec())]))
            .await?;
        let intact = job
            .stage("intact", stream::iter([Ok(b"12345678abcdefghZ".to_vec())]))
            .await?;
        let volumes = [&index];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        for (source, complete) in [(&damaged, false), (&intact, true)] {
            let executor = InlineVerifier {
                storage: &storage,
                hashes: Cell::new(0),
            };
            let check = set
                .verify_parallel(
                    &executor,
                    |name| (name == b"alpha.bin").then_some(source),
                    &cancel,
                )
                .await
                .unwrap();
            let local = set
                .verify(
                    &storage,
                    |name| (name == b"alpha.bin").then_some(source),
                    &cancel,
                )
                .await
                .unwrap();
            let alpha = set
                .files()
                .iter()
                .position(|file| file.name == b"alpha.bin")
                .unwrap();
            assert_eq!(check.files()[alpha].blocks, local.files()[alpha].blocks);
            assert_eq!(check.files()[alpha].complete, complete);
            assert_eq!(check.files()[alpha].complete, local.files()[alpha].complete);
            assert_eq!(executor.hashes.get(), 1);
        }
        Ok(())
    }))
    .unwrap();
}

struct CountingVerifier<'a> {
    storage: &'a support::Memory,
    jobs: Cell<usize>,
}

impl VerificationExecutor for CountingVerifier<'_> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        self.jobs.set(self.jobs.get() + 1);
        job.execute(self.storage, cancel).await
    }
}

#[test]
fn a_later_pass_reuses_results_only_for_the_same_staged_bytes() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(&storage, &storage, "reuse", &cancel, async |job| {
        let index = job
            .stage("index", stream::iter([Ok(INDEX.to_vec())]))
            .await?;
        let damaged = job
            .stage("damaged", stream::iter([Ok(b"12345678XXXXXXXxZ".to_vec())]))
            .await?;
        let intact = job
            .stage("intact", stream::iter([Ok(b"12345678abcdefghZ".to_vec())]))
            .await?;
        let copy = job
            .stage("copy", stream::iter([Ok(b"12345678abcdefghZ".to_vec())]))
            .await?;
        let volumes = [&index];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        let alpha = set
            .files()
            .iter()
            .position(|file| file.name == b"alpha.bin")
            .unwrap();
        for (source, complete) in [(&damaged, false), (&intact, true)] {
            let executor = CountingVerifier {
                storage: &storage,
                jobs: Cell::new(0),
            };
            let input = |name: &[u8]| (name == b"alpha.bin").then_some((source, None));
            let first = set
                .verify_parallel_reusing(&executor, input, &[], &cancel)
                .await
                .unwrap();
            assert!(executor.jobs.get() > 0);
            let checked: Vec<CheckedFile> =
                serde_json::from_str(&serde_json::to_string(&first.checked()).unwrap()).unwrap();
            executor.jobs.set(0);
            let again = set
                .verify_parallel_reusing(&executor, input, &checked, &cancel)
                .await
                .unwrap();
            assert_eq!(executor.jobs.get(), 0);
            assert_eq!(again.files()[alpha].complete, complete);
            assert_eq!(again.files()[alpha].blocks, first.files()[alpha].blocks);

            let mut changed = serde_json::to_value(&checked).unwrap();
            for file in changed.as_array_mut().unwrap() {
                let first = &mut file["description"][0];
                *first = (first.as_u64().unwrap() ^ 1).into();
            }
            let changed: Vec<CheckedFile> = serde_json::from_value(changed).unwrap();
            let described = set
                .verify_parallel_reusing(&executor, input, &changed, &cancel)
                .await
                .unwrap();
            assert!(executor.jobs.get() > 0);
            assert_eq!(described.files()[alpha].complete, complete);
            executor.jobs.set(0);

            let edited = with_file_md5(INDEX, b"alpha.bin", [0x5a; 16]);
            let edited_index = job
                .stage(&format!("edited-{complete}"), stream::iter([Ok(edited)]))
                .await?;
            let edited_volumes = [&edited_index];
            let edited_set = RecoverySet::read(&storage, &edited_volumes, &cancel)
                .await
                .unwrap();
            assert_eq!(edited_set.files()[alpha].id, set.files()[alpha].id);
            let fresh = edited_set
                .verify_parallel_reusing(&executor, input, &checked, &cancel)
                .await
                .unwrap();
            assert!(executor.jobs.get() > 0);
            assert!(!fresh.files()[alpha].complete);
            executor.jobs.set(0);

            let other = set
                .verify_parallel_reusing(
                    &executor,
                    |name| (name == b"alpha.bin").then_some((&copy, None)),
                    &checked,
                    &cancel,
                )
                .await
                .unwrap();
            assert!(executor.jobs.get() > 0);
            assert!(other.files()[alpha].complete);
        }
        Ok(())
    }))
    .unwrap();
}

struct ReadBytes<'a> {
    storage: &'a support::Memory,
    bytes: Cell<u64>,
    blocks: Cell<usize>,
}

impl RangeStore for ReadBytes<'_> {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        self.bytes.set(self.bytes.get() + length as u64);
        self.storage.read_range(key, offset, length).await
    }
}

impl VerificationExecutor for ReadBytes<'_> {
    async fn verify(
        &self,
        job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        if matches!(job, VerificationJob::Blocks { .. }) {
            self.blocks.set(self.blocks.get() + 1);
        }
        job.execute(self, cancel).await
    }
}

#[test]
fn an_intact_file_is_read_once_and_a_damaged_one_still_plans_repair() {
    let block_size = 4 * 1024 * 1024 + 4;
    let length = 100 << 20;
    let original: Vec<u8> = (0..length)
        .map(|index| (index * 7 + index / 4099) as u8)
        .collect();
    let mut damaged = original.clone();
    damaged[3 * block_size + 5] ^= 0x10;
    let mut truncated = original.clone();
    truncated.truncate(7 * block_size + 100);
    let index = parity(block_size, &[(b"big!", &original)], 2);
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "hash-first",
        &cancel,
        async |job| {
            let index = job.stage("index", stream::iter([Ok(index)])).await?;
            let volumes = [&index];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            for (name, bytes, complete) in [
                ("intact", original, true),
                ("damaged", damaged, false),
                ("truncated", truncated, false),
            ] {
                let source = job.stage(name, stream::iter([Ok(bytes)])).await?;
                let executor = ReadBytes {
                    storage: &storage,
                    bytes: Cell::new(0),
                    blocks: Cell::new(0),
                };
                let input = |_: &[u8]| Some((&source, None));
                let check = set
                    .verify_parallel_reusing(&executor, input, &[], &cancel)
                    .await
                    .unwrap();
                let local = set
                    .verify(&storage, |_| Some(&source), &cancel)
                    .await
                    .unwrap();
                assert_eq!(check.files()[0].complete, complete);
                assert_eq!(check.files()[0].complete, local.files()[0].complete);
                assert_eq!(check.files()[0].blocks, local.files()[0].blocks);
                if complete {
                    assert_eq!(executor.bytes.get(), length as u64);
                    assert_eq!(executor.blocks.get(), 0);
                } else {
                    assert!(executor.blocks.get() > 0);
                }

                let checked: Vec<CheckedFile> =
                    serde_json::from_str(&serde_json::to_string(&check.checked()).unwrap())
                        .unwrap();
                executor.bytes.set(0);
                let again = set
                    .verify_parallel_reusing(&executor, input, &checked, &cancel)
                    .await
                    .unwrap();
                assert_eq!(executor.bytes.get(), 0);
                assert_eq!(again.files()[0].complete, check.files()[0].complete);
                assert_eq!(again.files()[0].blocks, check.files()[0].blocks);

                // Neither a saved verdict nor a fresh hash or block read may accept another generation.
                let stale = source.clone().with_etag(Some("older".into()));
                let result = set
                    .verify_parallel_reusing(
                        &InlineExecutor(&storage),
                        |_| Some((&stale, None)),
                        &checked,
                        &cancel,
                    )
                    .await;
                assert!(matches!(
                    result,
                    Err(Error::Storage(StorageError::ChangedObject))
                ));
            }
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn whole_file_hash_reads_a_laid_out_file_across_objects() {
    use md5::{Digest as _, Md5};
    use verify_stripes::STRIPE_BYTES;

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let data: Vec<u8> = (0..STRIPE_BYTES + 11).map(|i| (i % 251) as u8).collect();
    let split = STRIPE_BYTES as usize - 5;
    futures_executor::block_on(run_job(&storage, &storage, "spans", &cancel, async |job| {
        let head = job
            .stage("head", stream::iter([Ok(data[..split].to_vec())]))
            .await?;
        let tail = job
            .stage(
                "tail",
                stream::iter([Ok([b"pad".as_slice(), &data[split..]].concat())]),
            )
            .await?;
        let span = |key: &str, offset: u64, length: usize| Span {
            etag: None,
            key: key.into(),
            offset,
            length,
        };
        let job = |spans: Vec<Span>| VerificationJob::Hash {
            key: head.key().into(),
            etag: None,
            length: data.len() as u64,
            offset: 0,
            state: None,
            bytes: Some(2 * STRIPE_BYTES),
            spans,
        };
        let whole = vec![
            span(head.key(), 0, split),
            span(tail.key(), 3, data.len() - split),
        ];
        let VerificationReply::Hash { digest, end, .. } =
            job(whole).execute(&storage, &cancel).await.unwrap()
        else {
            panic!("expected a hash reply");
        };
        assert_eq!(digest, <[u8; 16]>::from(Md5::digest(&data)));
        assert_eq!(end, Some(data.len() as u64));
        let short = vec![span(head.key(), 0, split), span(tail.key(), 3, 1)];
        assert!(job(short).execute(&storage, &cancel).await.is_err());
        let implicit = VerificationJob::Hash {
            key: head.key().into(),
            etag: None,
            length: 1 << 53,
            offset: 0,
            state: None,
            bytes: None,
            spans: Vec::new(),
        };
        assert!(matches!(
            implicit.execute(&storage, &cancel).await,
            Err(Error::Invalid("verification hash checkpoint"))
        ));
        for start in [(1 << 53) - 1, (1 << 53) - (data.len() - split) as u64] {
            let far = vec![
                span(head.key(), 0, split),
                span(tail.key(), start, data.len() - split),
            ];
            assert!(matches!(
                job(far).execute(&storage, &cancel).await,
                Err(Error::Invalid("verification hash spans"))
            ));
        }
        Ok(())
    }))
    .unwrap();
}

struct HashHops<'a> {
    storage: &'a support::Memory,
    legacy: bool,
    hops: Cell<usize>,
}

impl VerificationExecutor for HashHops<'_> {
    async fn verify(
        &self,
        mut job: VerificationJob,
        cancel: &CancellationToken,
    ) -> Result<VerificationReply> {
        self.hops.set(self.hops.get() + 1);
        if let (true, VerificationJob::Hash { bytes, spans, .. }) = (self.legacy, &mut job) {
            *bytes = None;
            spans.clear();
        }
        Ok(match job.execute(self.storage, cancel).await? {
            VerificationReply::Hash {
                state,
                digest,
                prefix,
                ..
            } if self.legacy => VerificationReply::Hash {
                state,
                digest,
                prefix,
                end: None,
                crc32: None,
            },
            reply => reply,
        })
    }
}

#[test]
fn whole_file_hash_takes_long_hops_and_still_follows_older_services() {
    use md5::{Digest as _, Md5};
    use verify_stripes::STRIPE_BYTES;

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let data: Vec<u8> = (0..2 * STRIPE_BYTES + 11)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut damaged = data.clone();
    damaged[STRIPE_BYTES as usize + 7] ^= 1;
    futures_executor::block_on(run_job(&storage, &storage, "hops", &cancel, async |job| {
        let file = crate::File {
            id: [0; 16],
            name: b"long.bin".to_vec(),
            length: data.len() as u64,
            md5: Md5::digest(&data).into(),
            first_16k_md5: Md5::digest(&data[..16 * 1024]).into(),
            slices: Vec::new(),
        };
        let intact = job
            .stage("intact", stream::iter([Ok(data.clone())]))
            .await?;
        let broken = job.stage("broken", stream::iter([Ok(damaged)])).await?;
        for (legacy, hops) in [(false, 1), (true, 3)] {
            for (artifact, complete) in [(&intact, true), (&broken, false)] {
                let executor = HashHops {
                    storage: &storage,
                    legacy,
                    hops: Cell::new(0),
                };
                let result = verify_stripes::verify_hash(&executor, artifact, &file, &cancel)
                    .await
                    .unwrap();
                assert_eq!(result, complete);
                assert_eq!(executor.hops.get(), hops);
            }
        }
        Ok(())
    }))
    .unwrap();
}

#[test]
fn rebuilt_file_must_match_its_slice_checksum_and_file_digest() {
    for kind in [*b"PAR 2.0\0IFSC\0\0\0\0", *b"PAR 2.0\0FileDesc"] {
        rebuilt_file_rejects_forged_digest(&kind);
    }
}

fn rebuilt_file_rejects_forged_digest(packet: &[u8; 16]) {
    use md5::{Digest as _, Md5};

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let first = b"one";
    let second = b"two";
    let mut parity = two_file_parity(8, first, second);
    let kind = parity.windows(16).position(|kind| kind == packet).unwrap();
    let start = kind - 48;
    let length = u64::from_le_bytes(parity[start + 8..start + 16].try_into().unwrap()) as usize;
    parity[kind + 16 + 16] ^= 1;
    let digest = Md5::digest(&parity[start + 32..start + length]);
    parity[start + 16..start + 32].copy_from_slice(&digest);

    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "forged",
        &cancel,
        async |job| {
            let artifact = job.stage("parity", stream::iter([Ok(parity)])).await?;
            let intact = job
                .stage("intact", stream::iter([Ok(second.to_vec())]))
                .await?;
            let volumes = [&artifact];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            let verified = set
                .verify(
                    &storage,
                    |name| (name == b"two!").then_some(&intact),
                    &cancel,
                )
                .await
                .unwrap();
            let result = verified
                .repair_plan()
                .unwrap()
                .stage_files(
                    &InlineExecutor(&storage),
                    &storage,
                    job,
                    &[(0, "repaired".into())],
                    &cancel,
                )
                .await;
            assert!(matches!(result, Err(Error::RepairChecksum)));
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn file_digests_decide_completeness_despite_a_stale_slice_checksum() {
    use md5::{Digest as _, Md5};

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let mut parity = two_file_parity(8, b"one", b"two");
    let kind = parity
        .windows(16)
        .position(|kind| kind == b"PAR 2.0\0IFSC\0\0\0\0")
        .unwrap();
    let start = kind - 48;
    let length = u64::from_le_bytes(parity[start + 8..start + 16].try_into().unwrap()) as usize;
    parity[kind + 32] ^= 1;
    let digest = Md5::digest(&parity[start + 32..start + length]);
    parity[start + 16..start + 32].copy_from_slice(&digest);

    futures_executor::block_on(run_job(&storage, &storage, "stale", &cancel, async |job| {
        let index = job.stage("index", stream::iter([Ok(parity)])).await?;
        let one = job
            .stage("one", stream::iter([Ok(b"one".to_vec())]))
            .await?;
        let volumes = [&index];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        let executor = InlineVerifier {
            storage: &storage,
            hashes: Cell::new(0),
        };
        let check = set
            .verify_parallel(&executor, |name| (name == b"one!").then_some(&one), &cancel)
            .await
            .unwrap();
        assert_eq!(check.files()[0].blocks, [BlockStatus::Verified]);
        assert!(check.files()[0].complete);
        assert_eq!(executor.hashes.get(), 1);
        Ok(())
    }))
    .unwrap();
}

#[test]
fn coordinator_copies_parts_with_more_ranges_than_the_service_accepts() {
    use crate::repair::{Span, MAX_PART_RANGES};
    use nzb_storage::MultipartStore;

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let count = MAX_PART_RANGES + 1;
    let source: Vec<u8> = (0..count * 4).map(|index| index as u8).collect();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "ranges",
        &cancel,
        async |job| {
            let staged = job
                .stage("source", stream::iter([Ok(source.clone())]))
                .await?;
            let key = "_staging/ranges/copy";
            let upload = storage.begin(key).await?;
            let part = PartJob {
                key: key.into(),
                upload_id: upload.clone(),
                number: 1,
                ranges: (0..count)
                    .map(|index| Span {
                        etag: staged.etag().map(str::to_owned),
                        key: staged.key().into(),
                        offset: index as u64 * 4,
                        length: 2,
                    })
                    .collect(),
                coalesce_reads: false,
            };
            let (etag, _) = part.execute(&storage, &cancel).await.unwrap();
            storage
                .complete(key, &upload, &[nzb_storage::Part { number: 1, etag }])
                .await?;
            let expected: Vec<u8> = source
                .chunks(4)
                .flat_map(|chunk| chunk[..2].to_vec())
                .collect();
            assert!(storage.get(key).unwrap() == expected);
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn a_mismatched_download_digest_skips_the_hash_chain() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "digest",
        &cancel,
        async |job| {
            let index = job
                .stage("index", stream::iter([Ok(INDEX.to_vec())]))
                .await?;
            let damaged = job
                .stage("damaged", stream::iter([Ok(b"12345678XXXXXXXxZ".to_vec())]))
                .await?;
            let volumes = [&index];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            let digest = DownloadDigest {
                full: [7; 16],
                prefix: [7; 16],
            };
            let executor = InlineVerifier {
                storage: &storage,
                hashes: Cell::new(0),
            };
            let check = set
                .verify_parallel_with_digests(
                    &executor,
                    |name| (name == b"alpha.bin").then_some((&damaged, Some(&digest))),
                    &cancel,
                )
                .await
                .unwrap();
            let alpha = set
                .files()
                .iter()
                .position(|file| file.name == b"alpha.bin")
                .unwrap();
            assert!(!check.files()[alpha].complete);
            assert_eq!(check.files()[alpha].blocks[1], BlockStatus::Damaged);
            assert_eq!(executor.hashes.get(), 0);
            Ok(())
        },
    ))
    .unwrap();
}

#[test]
fn verification_reads_ahead_in_order_across_block_and_chunk_edges() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let block_size = 3 * 1024 * 1024 + 4;
    let original: Vec<u8> = (0..3 * block_size - 99).map(|i| (i % 251) as u8).collect();
    let index = parity(block_size, &[(b"wide", &original)], 1);
    let mut damaged = original.clone();
    damaged[block_size + 5] ^= 1;
    damaged.truncate(2 * block_size + 10);
    futures_executor::block_on(run_job(&storage, &storage, "ahead", &cancel, async |job| {
        let index = job.stage("index", stream::iter([Ok(index)])).await?;
        let intact = job
            .stage("intact", stream::iter([Ok(original.clone())]))
            .await?;
        let damaged = job.stage("damaged", stream::iter([Ok(damaged)])).await?;
        let volumes = [&index];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        let executor = InlineVerifier {
            storage: &storage,
            hashes: Cell::new(0),
        };
        for (source, blocks, complete) in [
            (&intact, [BlockStatus::Verified; 3], true),
            (
                &damaged,
                [
                    BlockStatus::Verified,
                    BlockStatus::Damaged,
                    BlockStatus::Damaged,
                ],
                false,
            ),
        ] {
            let check = set
                .verify_parallel(&executor, |_| Some(source), &cancel)
                .await
                .unwrap();
            assert_eq!(check.files()[0].blocks, blocks);
            assert_eq!(check.files()[0].complete, complete);
        }
        Ok(())
    }))
    .unwrap();
}

struct SizeCounter;

thread_local! {
    static WATCHED: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
}

#[allow(unsafe_code, reason = "GlobalAlloc is an unsafe trait")]
unsafe impl std::alloc::GlobalAlloc for SizeCounter {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        let _ = WATCHED.try_with(|watched| {
            if let Some((size, count)) = watched.get() {
                if layout.size() == size {
                    watched.set(Some((size, count + 1)));
                }
            }
        });
        unsafe { std::alloc::System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: SizeCounter = SizeCounter;

struct Blobs(Vec<(&'static str, Vec<u8>)>);

impl RangeStore for Blobs {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        let (_, bytes) = self.0.iter().find(|(name, _)| *name == key).unwrap();
        Ok(bytes[offset as usize..][..length].to_vec())
    }
}

#[test]
fn stripe_terms_share_one_input_buffer() {
    let length = 64 * 1024;
    let plane_bytes = length / 2;
    let widths = [length, length, 4099, length, 1, 30_001, length];
    let factors = [
        [1u16, 2],
        [0x8000, 0],
        [3, 0xffff],
        [7, 1],
        [0x1234, 9],
        [5, 6],
        [2, 2],
    ];
    let mut blobs = Vec::new();
    let mut terms = Vec::new();
    let mut expected = vec![vec![0u16; length / 2]; 2];
    for (index, (&width, factors)) in widths.iter().zip(&factors).enumerate() {
        let key: &'static str = Box::leak(format!("_staging/{index}").into_boxed_str());
        let bytes: Vec<u8> = (0..width + 3)
            .map(|byte| (byte * 31 + index * 17 + byte / 251) as u8)
            .collect();
        let input = &bytes[3..];
        for (sum, &factor) in expected.iter_mut().zip(factors) {
            for (word, pair) in sum.iter_mut().zip(input.chunks(2)) {
                let value = u16::from(pair[0]) | u16::from(*pair.get(1).unwrap_or(&0)) << 8;
                *word ^= gf_mul(value, factor);
            }
        }
        terms.push(serde_json::json!({
            "key": key,
            "offset": 3,
            "bytes": width,
            "factors": factors,
        }));
        blobs.push((key, bytes));
    }
    let job: StripeJob = serde_json::from_value(serde_json::json!({
        "length": length,
        "outputs": 2,
        "terms": terms,
    }))
    .unwrap();
    let store = Blobs(blobs);
    let cancel = CancellationToken::new();

    WATCHED.set(Some((plane_bytes, 0)));
    let output = futures_executor::block_on(job.execute(&store, &cancel)).unwrap();
    let (_, planes) = WATCHED.replace(None).unwrap();

    assert_eq!(planes, 2 * 2 + 2);
    let expected: Vec<u8> = expected
        .iter()
        .flat_map(|sum| sum.iter().flat_map(|word| word.to_le_bytes()))
        .collect();
    assert_eq!(output, expected);
}

const LARGE_BLOCK: usize = 1024 * 1024;
const LARGE_ROWS: usize = 8;

fn large_block_set(damaged: &[usize]) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let original: Vec<u8> = (0..3 * LARGE_BLOCK)
        .map(|index| (index * 7 + index / 4099) as u8)
        .collect();
    let volume = parity(LARGE_BLOCK, &[(b"big!", &original)], LARGE_ROWS as u32);
    let mut source = original.clone();
    for &block in damaged {
        source[block * LARGE_BLOCK + 9] ^= 0x40;
    }
    (original, volume, source)
}

fn damage_slice(volume: &mut [u8], row: usize) {
    let packet = 64 + 4 + LARGE_BLOCK;
    let start = volume.len() - (LARGE_ROWS - row) * packet;
    volume[start + 64 + 4 + 1000] ^= 0x01;
}

#[test]
fn a_damaged_large_slice_is_not_used() {
    for (blocks, rows, enough) in [
        (&[1][..], 0..0, true),
        (&[1], 0..1, true),
        (&[0, 1], 0..LARGE_ROWS - 1, false),
    ] {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        let (original, mut volume, source) = large_block_set(blocks);
        for row in rows.clone() {
            damage_slice(&mut volume, row);
        }
        futures_executor::block_on(run_job(&storage, &storage, "large", &cancel, async |job| {
            let volume = job.stage("volume", stream::iter([Ok(volume)])).await?;
            let source = job.stage("source", stream::iter([Ok(source)])).await?;
            let volumes = [&volume];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            assert_eq!(set.recovery_slices(), LARGE_ROWS - rows.len());
            // The damage arrived, so the volume is another file.
            assert_eq!(set.may_hold(0, &[]), rows.is_empty());
            let verified = set
                .verify(&storage, |_| Some(&source), &cancel)
                .await
                .unwrap();
            assert_eq!(verified.missing_blocks(), blocks.len());
            let plan = match verified.repair_plan() {
                Ok(plan) if enough => plan,
                Err(Error::InsufficientRecovery {
                    missing: 2,
                    available: 1,
                }) if !enough => return Ok(()),
                other => panic!("{:?}", other.err()),
            };
            let repaired = plan
                .stage_files(
                    &InlineExecutor(&storage),
                    &storage,
                    job,
                    &[(0, "big".into())],
                    &cancel,
                )
                .await
                .unwrap();
            assert!(storage.get(repaired[0].key()).unwrap() == original);
            Ok(())
        }))
        .unwrap();
    }
}

/// Blocks 0 and 1 tell the files apart, block 2 is the same, and block 3 of the first is zeros.
fn versions() -> [Vec<u8>; 2] {
    let version = |start: [u8; 2], end: u8| {
        let blocks = [[start[0]; 16], [start[1]; 16], [9; 16], [end; 16]];
        blocks.concat()
    };
    [version([1, 2], 0), version([3, 4], 5)]
}

fn identified(change: impl Fn(&mut Vec<u8>), mut budget: u64) -> Option<usize> {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let [first, second] = versions();
    let volume = parity(16, &[(b"one!", &first), (b"two!", &second)], 0);
    let mut download = first;
    change(&mut download);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "identify",
        &cancel,
        async |job| {
            let volume = job.stage("volume", stream::iter([Ok(volume)])).await?;
            let download = job.stage("download", stream::iter([Ok(download)])).await?;
            let volumes = [&volume];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            Ok(set
                .identify(&storage, &download, &[0, 1], &mut budget, &cancel)
                .await
                .unwrap())
        },
    ))
    .unwrap()
}

#[test]
fn a_download_is_identified_by_a_block_that_only_one_file_has() {
    assert_eq!(identified(|data| data[..16].fill(0), 64), Some(0));
    assert_eq!(identified(|data| data[..32].fill(0), 64), None, "shared");
    assert_eq!(
        identified(|data| data[48..].fill(5), 64),
        Some(1),
        "block 3"
    );
    assert_eq!(
        identified(|data| data.truncate(63), 64),
        None,
        "other length"
    );
    // The block that tells the files apart is the third one read.
    assert_eq!(identified(|data| data[..16].fill(0), 47), None, "budget");
}

#[test]
fn a_file_is_known_by_the_checksum_of_its_unpadded_bytes() {
    let block_size = 10_000;
    for length in [1, 9_999, 10_000, 10_001, 30_500] {
        let data: Vec<u8> = (0..length)
            .map(|index| (index * 7 % 251 + 1) as u8)
            .collect();
        let file = File {
            id: [0; 16],
            name: b"file.bin".to_vec(),
            length,
            md5: [0; 16],
            first_16k_md5: [0; 16],
            slices: data
                .chunks(block_size)
                .map(|chunk| {
                    let mut block = chunk.to_vec();
                    block.resize(block_size, 0);
                    SliceChecksum {
                        md5: [0; 16],
                        crc32: crc32fast::hash(&block),
                    }
                })
                .collect(),
        };
        let checksum = file.checksum(block_size as u64).unwrap();
        let crc32 = crc32fast::hash(&data);
        assert_eq!(checksum.length(), length);
        assert!(checksum.matches(length, crc32), "{length}");
        assert!(!checksum.matches(length, crc32 ^ 1), "{length}");
        // The same bytes with one of the padding zeros are another file.
        let longer = crc32fast::hash(&[&data[..], &[0]].concat());
        assert!(!checksum.matches(length + 1, longer), "{length}");
        let unchecked = File {
            slices: Vec::new(),
            ..file
        };
        assert!(unchecked.checksum(block_size as u64).is_none());
    }
}

/// Whether a volume of a two-file set is accounted for, given what arrived of it. The second file
/// is lost, so what a damaged slice held is computed from an intact slice of another volume.
fn accounted(change: impl Fn(&mut Vec<u8>), gaps: &[(u64, u64)]) -> bool {
    let (first, second) = two_files();
    let intact = two_file_parity(400, &first, &second);
    let mut volume = intact.clone();
    change(&mut volume);
    let checksum = crc32fast::hash(&volume);
    accounts_for_volume(intact, volume, gaps, checksum)
}

/// The same for any volume that belongs to the set of an intact one, with the checksum that its
/// poster gave.
fn accounts_for_volume(intact: Vec<u8>, volume: Vec<u8>, gaps: &[(u64, u64)], crc32: u32) -> bool {
    accounts_for_named(intact, volume, gaps, Some(crc32), Some(0))
}

fn accounts_for_named(
    intact: Vec<u8>,
    volume: Vec<u8>,
    gaps: &[(u64, u64)],
    crc32: Option<u32>,
    exponent: Option<u32>,
) -> bool {
    accounts_for_counted(intact, volume, gaps, crc32, exponent).0
}

fn accounts_for_counted(
    intact: Vec<u8>,
    mut volume: Vec<u8>,
    gaps: &[(u64, u64)],
    crc32: Option<u32>,
    exponent: Option<u32>,
) -> (bool, usize) {
    struct CountingExecutor<'a, S> {
        inner: InlineExecutor<'a, S>,
        bytes: std::cell::Cell<usize>,
    }

    impl<S: RangeStore + nzb_storage::MultipartStore> StripeExecutor for CountingExecutor<'_, S> {
        async fn execute(&self, job: StripeJob, cancel: &CancellationToken) -> Result<Vec<u8>> {
            let out = self.inner.execute(job, cancel).await?;
            self.bytes.set(self.bytes.get() + out.len());
            Ok(out)
        }

        async fn copy_part(
            &self,
            job: PartJob,
            cancel: &CancellationToken,
        ) -> Result<(String, Option<u32>)> {
            self.inner.copy_part(job, cancel).await
        }
    }

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let (first, _) = two_files();
    for &(start, end) in gaps {
        volume[start as usize..end as usize].fill(0);
    }
    let whole = crc32fast::hash(&intact);
    let mut result = false;
    let mut computed_bytes = 0;
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "layout",
        &cancel,
        async |job| {
            let intact = job.stage("intact", stream::iter([Ok(intact)])).await?;
            let volume = job.stage("volume", stream::iter([Ok(volume)])).await?;
            let first = job.stage("first", stream::iter([Ok(first)])).await?;
            let volumes = [&intact, &volume];
            let set = RecoverySet::read(&storage, &volumes, &cancel)
                .await
                .unwrap();
            assert!(set.may_hold(0, &[]));
            let verified = set
                .verify(
                    &storage,
                    |name| (name == b"one!").then_some(&first),
                    &cancel,
                )
                .await
                .unwrap();
            let plan = verified.repair_plan().unwrap();
            let executor = CountingExecutor {
                inner: InlineExecutor(&storage),
                bytes: std::cell::Cell::new(0),
            };
            // The intact volume is in the list too: one volume does not decide for another.
            let damaged = |volume, gaps: &[(u64, u64)]| Damaged {
                volume,
                gaps: gaps.to_vec(),
                exponent,
                crc32: if volume == 1 { crc32 } else { Some(whole) },
            };
            let proven = plan
                .accounts_for(
                    &executor,
                    &storage,
                    &[damaged(1, gaps), damaged(0, &[])],
                    &cancel,
                )
                .await
                .unwrap();
            assert!(proven[1]);
            result = proven[0];
            computed_bytes = executor.bytes.get();
            Ok(())
        },
    ))
    .unwrap();
    (result, computed_bytes)
}

#[test]
fn accounts_for_tries_volume_name_exponent_before_other_starts() {
    let (first, second) = two_files();
    let parity = two_file_parity(400, &first, &second);
    let size = parity.len() as u64;
    let slice = size - 2 * 468;
    // Strip the slice header (including its exponent) from a one-slice volume so only the name hints it.
    let single = parity[..slice as usize + 468].to_vec();
    let whole = crc32fast::hash(&single);
    let gap = (slice, slice + 80);

    let (ok_hint, hint_bytes) =
        accounts_for_counted(parity.clone(), single.clone(), &[gap], Some(whole), Some(0));
    assert!(ok_hint);
    assert_eq!(
        hint_bytes, 400,
        "right name exponent must compute only one 400-byte slice"
    );

    let (ok_wrong, wrong_bytes) = accounts_for_counted(
        parity.clone(),
        single.clone(),
        &[gap],
        Some(whole),
        Some(99),
    );
    assert!(ok_wrong);
    assert!(
        wrong_bytes > 400,
        "wrong name exponent must fall back to other starts"
    );

    let (ok_none, none_bytes) = accounts_for_counted(parity, single, &[gap], Some(whole), None);
    assert!(ok_none);
    assert!(
        none_bytes > 400,
        "missing name exponent must fall back to other starts"
    );
}

fn two_files() -> (Vec<u8>, Vec<u8>) {
    (
        (0..500).map(|byte| (byte * 7 + 1) as u8).collect(),
        (0..300).map(|byte| (byte * 3 + 5) as u8).collect(),
    )
}

#[test]
fn a_volume_is_accounted_for_by_what_arrived_of_each_packet() {
    let same = |_: &mut Vec<u8>| {};
    let (first, second) = two_files();
    let parity = two_file_parity(400, &first, &second);
    let size = parity.len() as u64;
    let (slice, next) = (size - 2 * 468, size - 468);
    assert!(parity[slice as usize + 48..].starts_with(b"PAR 2.0\0RecvSlic"));

    assert!(accounted(same, &[]));
    assert!(!accounted(|volume| volume.push(0), &[]));
    assert!(!accounted(|volume| volume.fill(7), &[]));
    assert!(!accounted(|volume| volume[slice as usize + 100] ^= 1, &[]));
    // What arrived of a slice is what the files give for it, with its header or without it.
    for gap in [
        (slice + 100, slice + 200),
        (slice + 64, next),
        (slice, slice + 100),
        (slice + 20, slice + 30),
        (next - 20, next + 101),
    ] {
        assert!(accounted(same, &[gap]), "{gap:?}");
        let other = |volume: &mut Vec<u8>| {
            for at in slice + 300..slice + 310 {
                volume[at as usize] ^= 0x55;
            }
        };
        // One of the gaps holds all the other bytes. Only the checksum shows them.
        assert!(!accounted(other, &[gap]), "{gap:?}");
        // The part of the header that arrived counts too.
        if gap.0 > slice + 32 || gap.1 < slice + 50 {
            let other = |volume: &mut Vec<u8>| volume[slice as usize + 18] ^= 1;
            assert!(!accounted(other, &[gap]), "{gap:?}");
        }
    }
    assert!(accounted(
        same,
        &[
            (slice, slice + 300),
            (next, next + 99),
            (next + 201, next + 303)
        ]
    ));
    for left in [7, 100, 300] {
        let other = |volume: &mut Vec<u8>| {
            for byte in &mut volume[(size - left) as usize..] {
                *byte ^= 0x55;
            }
        };
        assert!(!accounted(other, &[(next, size - left)]));
        // The same, after a volume that is whole.
        let longer = |volume: &mut Vec<u8>| volume.extend(vec![7; 468]);
        assert!(!accounted(longer, &[(size, size + 468 - left)]));
    }
    // Little arrived, or nothing. The checksum still shows what was there.
    assert!(accounted(same, &[(next, size - 10)]));
    assert!(accounted(same, &[(next, size)]));
    assert!(accounted(same, &[(0, slice)]));
    let short = |volume: &mut Vec<u8>| volume.extend([0; 468]);
    assert!(!accounted(short, &[(size, size + 468)]));
    assert!(!accounted(short, &[(size, size + 300)]));
}

#[test]
fn a_damaged_packet_without_a_slice_is_compared_with_an_intact_copy() {
    let same = |_: &mut Vec<u8>| {};
    let (first, second) = two_files();
    let parity = two_file_parity(400, &first, &second);
    let checksums = parity
        .windows(16)
        .position(|kind| kind == b"PAR 2.0\0IFSC\0\0\0\0")
        .unwrap() as u64
        - 48;
    assert!(accounted(same, &[(checksums + 70, checksums + 90)]));
    let other = |volume: &mut Vec<u8>| volume[checksums as usize + 95] ^= 1;
    assert!(!accounted(other, &[(checksums + 70, checksums + 90)]));
    // Without the checksum in its header, its place among the other packets says which one it is.
    assert!(accounted(same, &[(checksums + 16, checksums + 32)]));
    assert!(accounted(same, &[(checksums + 20, checksums + 30)]));
    assert!(!accounted(other, &[(checksums + 16, checksums + 32)]));
}

/// An intact index with one slice, and a volume with more. As in the volumes of par2cmdline, the
/// other packets are repeated between the slices: this many after each slice.
fn woven_after(counts: &[usize]) -> (Vec<u8>, Vec<u8>) {
    let (first, second) = two_files();
    let all = parity(
        400,
        &[(b"one!", &first), (b"two!", &second)],
        counts.len() as u32 + 1,
    );
    let mut packets = Vec::new();
    let mut rest = &all[..];
    while !rest.is_empty() {
        let length = u64::from_le_bytes(rest[8..16].try_into().unwrap()) as usize;
        let (packet, after) = rest.split_at(length);
        packets.push(packet);
        rest = after;
    }
    let (others, slices) = packets.split_at(5);
    let index = [others.concat(), slices[0].to_vec()].concat();
    let mut volume = Vec::new();
    let mut repeated = others.iter().cycle();
    for (slice, &count) in slices[1..].iter().zip(counts) {
        volume.extend(*slice);
        for packet in repeated.by_ref().take(count) {
            volume.extend(*packet);
        }
    }
    (index, volume)
}

fn woven() -> (Vec<u8>, Vec<u8>) {
    woven_after(&[1, 2, 5, 7])
}

fn cut(size: usize, article: usize) -> Vec<(u64, u64)> {
    (0..size)
        .step_by(article)
        .map(|start| (start as u64, (start + article).min(size) as u64))
        .collect()
}

#[test]
fn a_lost_article_can_hold_whole_packets_between_damaged_ones() {
    let (index, volume) = woven();
    for article in [150, 240, 710, 1_100] {
        for gap in cut(volume.len(), article) {
            let checksum = crc32fast::hash(&volume);
            let given = |body: &[u8], crc32| {
                accounts_for_volume(index.clone(), body.to_vec(), &[gap], crc32)
            };
            assert!(given(&volume, checksum), "{gap:?}");
            assert!(!given(&volume, checksum ^ 1), "{gap:?}");
            // Only what was lost is different, and only the checksum shows it.
            let mut other = volume.clone();
            other[gap.0 as usize + 3] ^= 0x55;
            assert!(!given(&other, crc32fast::hash(&other)), "{gap:?}");
            // A byte that arrived beside the gap is different.
            for at in [gap.0.wrapping_sub(1), gap.1] {
                if at < volume.len() as u64 {
                    let mut other = volume.clone();
                    other[at as usize] ^= 0x55;
                    assert!(!given(&other, crc32fast::hash(&other)), "{gap:?} {at}");
                    assert!(!given(&other, checksum), "{gap:?} {at}");
                }
            }
            // The gap has another length than the packets that belong there.
            for more in [4, 92] {
                let mut longer = volume.clone();
                longer.splice(gap.1 as usize..gap.1 as usize, vec![0; more]);
                let gap = (gap.0, gap.1 + more as u64);
                let checksum = crc32fast::hash(&longer);
                assert!(
                    !accounts_for_volume(index.clone(), longer, &[gap], checksum),
                    "{gap:?}"
                );
            }
        }
    }
}

#[test]
fn a_lost_article_can_hold_many_packets() {
    let (index, volume) = woven_after(&[1, 1, 2, 1, 1, 2, 1, 1, 2, 5]);
    let checksum = crc32fast::hash(&volume);
    for start in [100, 1_300] {
        let gaps = [(start, start + 3_500)];
        let given = |crc32| accounts_for_volume(index.clone(), volume.clone(), &gaps, crc32);
        assert!(given(checksum), "{gaps:?}");
        assert!(!given(checksum ^ 1), "{gaps:?}");
    }
}

#[test]
fn a_gap_can_hold_the_end_of_the_last_packet_or_all_of_it() {
    let (index, volume) = woven();
    let size = volume.len();
    let checksum = crc32fast::hash(&volume);
    // The last packet has 100 bytes. The index holds a copy of it.
    for gap in [size - 100, size - 90] {
        let gaps = [(gap as u64, size as u64)];
        let given = |crc32| accounts_for_volume(index.clone(), volume.clone(), &gaps, crc32);
        assert!(given(checksum), "{gaps:?}");
        assert!(!given(checksum ^ 1), "{gaps:?}");
    }
}

#[test]
fn two_lost_articles_leave_a_part_of_a_slice_between_them() {
    let (index, volume) = woven();
    let articles = cut(volume.len(), 300);
    for pair in articles.windows(3) {
        let gaps = [pair[0], pair[2]];
        let checksum = crc32fast::hash(&volume);
        assert!(
            accounts_for_volume(index.clone(), volume.clone(), &gaps, checksum),
            "{gaps:?}"
        );
        let mut other = volume.clone();
        other[pair[1].0 as usize + 150] ^= 0x55;
        let checksum = crc32fast::hash(&other);
        assert!(
            !accounts_for_volume(index.clone(), other, &gaps, checksum),
            "{gaps:?}"
        );
    }
}

#[test]
fn zeros_that_a_checksum_proves_still_need_the_checksum_of_the_poster() {
    // The lost bytes are zeros, so the packet with the zeros in the gap matches its checksum.
    let (index, volume) = woven();
    let main = volume
        .windows(16)
        .position(|kind| kind == b"PAR 2.0\0Main\0\0\0\0")
        .unwrap() as u64;
    let gap = [(main + 12, main + 16)];
    let given = |crc32| accounts_for_volume(index.clone(), volume.clone(), &gap, crc32);
    let checksum = crc32fast::hash(&volume);
    assert!(given(checksum));
    assert!(!given(checksum ^ 1));
}

#[test]
fn a_volume_without_a_name_can_follow_any_known_slice() {
    let (index, volume) = woven_after(&[5]);
    // The other packets come first, so a lost article can take the header of the only slice.
    let (slice, others) = volume.split_at(468);
    let volume = [others, slice].concat();
    let start = others.len() as u64;
    let gaps = [(start - 10, start + 100)];
    for crc32 in [None, Some(crc32fast::hash(&volume))] {
        let given = |body: &[u8], exponent| {
            accounts_for_named(index.clone(), body.to_vec(), &gaps, crc32, exponent)
        };
        assert!(given(&volume, None));
        assert!(given(&volume, Some(1)));
        // The number in its name is wrong.
        assert!(given(&volume, Some(0)));
        let mut other = volume.clone();
        other[start as usize + 200] ^= 1;
        assert!(!given(&other, None));
        assert!(!given(&other, Some(1)));
    }
}

/// Whether a volume is accounted for that is the only PAR2 post, while all files are whole.
fn only_volume_accounted(volume: &[u8], gaps: &[(u64, u64)]) -> bool {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let (first, second) = two_files();
    let mut volume = volume.to_vec();
    for &(start, end) in gaps {
        volume[start as usize..end as usize].fill(0);
    }
    let mut result = false;
    futures_executor::block_on(run_job(&storage, &storage, "only", &cancel, async |job| {
        let volume = job.stage("volume", stream::iter([Ok(volume)])).await?;
        let first = job.stage("first", stream::iter([Ok(first)])).await?;
        let second = job.stage("second", stream::iter([Ok(second)])).await?;
        let volumes = [&volume];
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        let file = |name: &[u8]| Some(if name == b"one!" { &first } else { &second });
        let verified = set.verify(&storage, file, &cancel).await.unwrap();
        let damaged = [Damaged {
            volume: 0,
            gaps: gaps.to_vec(),
            exponent: None,
            crc32: None,
        }];
        let plan = verified.repair_plan().unwrap();
        result = plan
            .accounts_for(&InlineExecutor(&storage), &storage, &damaged, &cancel)
            .await
            .unwrap()[0];
        Ok(())
    }))
    .unwrap();
    result
}

#[test]
fn the_only_volume_shows_its_packets_itself() {
    use md5::{Digest as _, Md5};

    let (index, volume) = woven_after(&[5]);
    let (slice, others) = volume.split_at(468);
    // No other post has this packet.
    let mut creator = others[..64].to_vec();
    creator[8..16].copy_from_slice(&84u64.to_le_bytes());
    creator[48..64].copy_from_slice(b"PAR 2.0\0Creator\0");
    creator.extend(b"the only one of them");
    let checksum = Md5::digest(&creator[32..]);
    creator[16..32].copy_from_slice(&checksum);
    let volume = [slice, others, others, others].concat();
    let ended = [&volume[..], &creator].concat();
    let single = volume.len() as u64;
    for (volume, article) in [150, 240, 300, 710, 1_080]
        .into_iter()
        .flat_map(|article| [(&volume, article), (&ended, article)])
    {
        for gap in cut(volume.len(), article) {
            // What arrived of the only copy can be other data if its header is not whole.
            let header = gap.0 < single + 64 && gap.1 > single;
            let unknown = header && (gap.0 > single || gap.1 < volume.len() as u64);
            assert_eq!(only_volume_accounted(volume, &[gap]), !unknown, "{gap:?}");
            for at in [gap.0.wrapping_sub(1), gap.1] {
                // The bytes of the last packet have no other copy.
                if at < volume.len().min(468 + 3 * others.len()) as u64 {
                    let mut other = volume.clone();
                    other[at as usize] ^= 0x55;
                    assert!(!only_volume_accounted(&other, &[gap]), "{gap:?} {at}");
                }
            }
        }
    }
    // Other data comes after the packets, and some of it arrived.
    let size = volume.len() as u64;
    let longer = [&volume[..], &[0x5a; 900]].concat();
    for gap in [
        (size, size + 892),
        (size + 7, size + 900),
        (size - 90, size + 500),
    ] {
        assert!(!only_volume_accounted(&longer, &[gap]), "{gap:?}");
    }
    // If another post shows the last packet, this one cannot end with something else.
    let all = |gap| accounts_for_named(index.clone(), longer.clone(), &[gap], None, None);
    assert!(!all((size, size + 900)));
    assert!(only_volume_accounted(&longer, &[(size, size + 900)]));
}

fn only_packets_in(volume: &[u8], gaps: &[(u64, u64)]) -> bool {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let set = woven().0[32..48].try_into().unwrap();
    let mut volume = volume.to_vec();
    for &(start, end) in gaps {
        volume[start as usize..end as usize].fill(0);
    }
    let mut result = false;
    futures_executor::block_on(run_job(&storage, &storage, "chain", &cancel, async |job| {
        let volume = job.stage("volume", stream::iter([Ok(volume)])).await?;
        result = only_packets(&storage, &volume, set, gaps, &cancel)
            .await
            .unwrap();
        Ok(())
    }))
    .unwrap();
    result
}

fn packet_starts(volume: &[u8]) -> Vec<usize> {
    let (mut starts, mut at) = (Vec::new(), 0);
    while at < volume.len() {
        starts.push(at);
        at += u64::from_le_bytes(volume[at + 8..at + 16].try_into().unwrap()) as usize;
    }
    starts
}

#[test]
fn a_damaged_volume_is_known_by_its_packets() {
    let (_, volume) = woven();
    let size = volume.len() as u64;
    let starts = packet_starts(&volume);
    let last = starts[starts.len() - 1] as u64;
    assert!(only_packets_in(&volume, &[]));
    let set = Some(volume[32..48].try_into().unwrap());
    for at in 0..volume.len() {
        let mut volume = volume.clone();
        volume[at] ^= 0xff;
        assert!(only_packets_in(&volume, &[]), "{at}");
        let named = !(32..48).contains(&at);
        assert_eq!(probe_damaged_set(&volume) == set, named, "{at}");
    }
    assert!(probe_damaged_set(&volume[..63]).is_none());
    for article in [150, 240, 710, 1_100] {
        for gap in cut(volume.len(), article) {
            // The end of the last packet can be other data if its length is lost.
            let open = gap.0 < last + 16 && gap.1 > last + 8 && gap.1 < size;
            assert_eq!(
                only_packets_in(&volume, &[gap]),
                gap.0 != 0 && !open,
                "{gap:?}"
            );
        }
    }
    assert!(!only_packets_in(&volume, &[(0, size)]));
    assert!(!only_packets_in(&[], &[]));
}

#[test]
fn a_file_with_packets_and_other_data_is_not_a_volume() {
    let (index, volume) = woven();
    let (start, other) = (index.len() as u64, vec![0x5a; 900]);
    let after = [&index[..], &other].concat();
    let between = [&index[..], &other, &volume].concat();
    let before = [&other[..], &index].concat();
    for body in [&after, &between, &before] {
        assert!(!only_packets_in(body, &[]));
    }
    // Some of the other data arrived.
    for gap in [
        (start, start + 892),
        (start + 7, start + 900),
        (start + 300, start + 600),
        (start - 70, start + 600),
    ] {
        assert!(!only_packets_in(&after, &[gap]), "{gap:?}");
    }
    for gap in [(start + 7, start + 900), (start + 300, start + 600)] {
        assert!(!only_packets_in(&between, &[gap]), "{gap:?}");
    }
    assert!(!only_packets_in(&before, &[(0, 900)]));
    for left in [1, 40, 63] {
        let body = [&index[..], &other[..left]].concat();
        assert!(!only_packets_in(&body, &[]), "{left}");
    }
}
