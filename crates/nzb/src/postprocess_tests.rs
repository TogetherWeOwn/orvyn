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

#[test]
fn reordered_split_7z_uses_volume_suffixes_with_obfuscated_stems() {
    let seven_zip = include_bytes!("../../unpack/fixtures/encrypted.7z");
    let pieces = [
        &seven_zip[..32],
        &seven_zip[32..46],
        &seven_zip[46..59],
        &seven_zip[59..],
    ];
    for (case, second_name, order, extracts) in [
        (
            "matching formats, shuffled manifest",
            &b"097f.7z.002"[..],
            [2, 1, 3, 0],
            true,
        ),
        (
            "mixed formats, shuffled manifest",
            &b"097f.zip.002"[..],
            [2, 1, 3, 0],
            false,
        ),
        (
            "mixed formats, logical manifest",
            &b"097f.zip.002"[..],
            [0, 1, 2, 3],
            true,
        ),
    ] {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        let destination = Destination::<_, support::Memory>::R2(&storage);
        futures_executor::block_on(run_job(&storage, &storage, "split", &cancel, async |job| {
            let names: [&[u8]; 4] = [b"ad11.7Z.003", second_name, b"f59e.7z.004", b"62b0.7Z.001"];
            let mut staged = Vec::new();
            for (name, piece) in names.into_iter().zip(order) {
                let key = std::str::from_utf8(name).unwrap();
                staged.push(
                    job.stage(key, stream::iter([Ok(pieces[piece].to_vec())]))
                        .await?,
                );
            }
            let group = ArchiveGroup {
                downloaded: names.into_iter().zip(&staged).collect(),
                parity: &[],
                archive_names: &names,
                output_prefix: "destination",
            };
            let output = unpack_group(
                &storage,
                job,
                &group,
                &InlineExecutor(&storage),
                &destination,
                |_| Some("fixture-pass".into()),
                &cancel,
            )
            .await;
            if extracts {
                assert_eq!(output.unwrap(), 1, "{case}");
                assert_eq!(
                    storage.get("destination/payload.txt").unwrap(),
                    b"archive output archive output archive output\n",
                    "{case}"
                );
            } else {
                assert!(
                    matches!(output, Err(Error::Unpack(_))),
                    "{case}: {output:?}"
                );
                assert_eq!(storage.get("destination/payload.txt"), None, "{case}");
            }
            Ok(())
        }))
        .unwrap();
    }
}

#[test]
fn missing_and_zero_length_archive_volumes_report_the_manifest_position() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "missing",
        &cancel,
        async |job| {
            let intact = job.stage("one", stream::iter([Ok(vec![1])])).await?;
            let empty = job.stage("empty", stream::empty()).await?;
            let names: [&[u8]; 2] = [b"hash.7z.001", b"hash.7z.002"];
            for missing in [None, Some(&empty)] {
                let mut downloaded = BTreeMap::from([(names[0], &intact)]);
                downloaded.extend(missing.map(|artifact| (names[1], artifact)));
                let group = ArchiveGroup {
                    downloaded,
                    parity: &[],
                    archive_names: &names,
                    output_prefix: "destination",
                };
                let error = unpack_group(
                    &storage,
                    job,
                    &group,
                    &InlineExecutor(&storage),
                    &destination,
                    |_| panic!("password requested for a missing volume"),
                    &cancel,
                )
                .await
                .unwrap_err();
                assert!(matches!(error, Error::MissingVolume(1)), "{error}");
            }
            Ok(())
        },
    ))
    .unwrap();
}
