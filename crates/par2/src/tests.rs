use futures_util::stream;
use nzb_storage::{run_job, CancellationToken};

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
        let executor = InlineExecutor(&storage);
        let fixed_alpha = plan
            .stage_file(&executor, job, alpha, "alpha", &cancel)
            .await
            .unwrap();
        let fixed_beta = plan
            .stage_file(&executor, job, beta, "beta", &cancel)
            .await
            .unwrap();
        assert_eq!(
            storage.get(fixed_alpha.key()).unwrap(),
            b"12345678abcdefghZ"
        );
        assert_eq!(storage.get(fixed_beta.key()).unwrap(), b"ABCDEFGHijk");

        let repaired = set
            .verify(
                &storage,
                |name| match name {
                    b"alpha.bin" => Some(&fixed_alpha),
                    b"beta.bin" => Some(&fixed_beta),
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
