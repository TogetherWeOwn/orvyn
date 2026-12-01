use std::cell::Cell;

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
        let set = RecoverySet::read(&storage, &volumes, &cancel)
            .await
            .unwrap();
        assert_eq!(set.block_size(), 8);
        assert_eq!(set.recovery_slices(), 3);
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
        // All three missing blocks share one read of each of two intact
        // blocks and three parity blocks.
        assert_eq!(ranges.reads.get(), 5);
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

            // The first recovery header straddles a range boundary. A second
            // recovery header declares a bad length and the third is truncated.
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
            assert_eq!(set.recovery.keys().copied().collect::<Vec<_>>(), [0]);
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
            assert_eq!(ranges.reads.get(), 10); // Two source reads for each of five stripes.
            Ok(())
        },
    ))
    .unwrap();
}

// Two one-block files with consecutive recovery rows. Row zero XORs the
// blocks, and row one applies the first two PAR2 field bases (2 and 4).
fn two_file_parity(block_size: usize, first: &[u8], second: &[u8]) -> Vec<u8> {
    use md5::{Digest as _, Md5};

    let mut main = (block_size as u64).to_le_bytes().to_vec();
    main.extend(2u32.to_le_bytes());
    let mut files = Vec::new();
    for (name, data) in [(b"one!", first), (b"two!", second)] {
        let mut identity = Md5::digest(&data[..data.len().min(16 * 1024)]).to_vec();
        identity.extend((data.len() as u64).to_le_bytes());
        identity.extend(name);
        let id = Md5::digest(&identity);
        main.extend(id);
        let mut desc = id.to_vec();
        desc.extend(Md5::digest(data));
        desc.extend(identity);
        let mut padded = data.to_vec();
        padded.resize(block_size, 0);
        let mut checks = id.to_vec();
        checks.extend(Md5::digest(&padded));
        checks.extend(crc32fast::hash(&padded).to_le_bytes());
        files.push((desc, checks, padded));
    }

    let set = Md5::digest(&main);
    let mut packets = Vec::new();
    append_packet(&mut packets, &set, b"PAR 2.0\0Main\0\0\0\0", &main);
    for (desc, checks, _) in &files {
        append_packet(&mut packets, &set, b"PAR 2.0\0FileDesc", desc);
        append_packet(&mut packets, &set, b"PAR 2.0\0IFSC\0\0\0\0", checks);
    }
    for exponent in 0u32..=1 {
        let mut body = exponent.to_le_bytes().to_vec();
        for (a, b) in files[0]
            .2
            .as_chunks::<2>()
            .0
            .iter()
            .zip(files[1].2.as_chunks::<2>().0)
        {
            let a = u16::from_le_bytes(*a);
            let b = u16::from_le_bytes(*b);
            let double = |word: u16| (word << 1) ^ if word & 0x8000 != 0 { 0x100b } else { 0 };
            let word = if exponent == 0 {
                a ^ b
            } else {
                double(a) ^ double(double(b))
            };
            body.extend(word.to_le_bytes());
        }
        append_packet(&mut packets, &set, b"PAR 2.0\0RecvSlic", &body);
    }
    packets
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
