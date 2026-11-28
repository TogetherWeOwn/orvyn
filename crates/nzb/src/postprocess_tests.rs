use futures_util::stream;
use nzb_par2::InlineExecutor;
use nzb_storage::run_job;

use super::*;

#[path = "../../storage/test_support.rs"]
mod support;

#[test]
fn intact_archive_extracts_even_when_parity_index_is_lost() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "optional-parity",
        &cancel,
        async |job| {
            let archive = job
                .stage(
                    "volume",
                    stream::iter([Ok(
                        include_bytes!("../../unpack/fixtures/encrypted.zip").to_vec()
                    )]),
                )
                .await?;
            let parity = job
                .stage("damaged", stream::iter([Ok(vec![0; 120])]))
                .await?;
            let group = ArchiveGroup {
                downloaded: BTreeMap::from([(&b"volume.zip"[..], &archive)]),
                parity: &[&parity],
                archive_names: &[b"volume.zip"],
                output_prefix: "destination",
            };
            assert_eq!(
                unpack_group(
                    &storage,
                    job,
                    &group,
                    &InlineExecutor(&storage),
                    &destination,
                    |_| Some("fixture-pass".into()),
                    &cancel
                )
                .await
                .unwrap(),
                1
            );
            assert_eq!(
                storage.get("destination/payload.txt").unwrap(),
                b"archive output archive output archive output\n"
            );
            Ok(())
        },
    ))
    .unwrap();
}
