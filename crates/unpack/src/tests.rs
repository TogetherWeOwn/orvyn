use futures_util::stream;
#[cfg(not(target_arch = "wasm32"))]
use nzb_storage::StorageError;
use nzb_storage::{run_job, Destination};

use super::*;

#[path = "../../storage/test_support.rs"]
mod support;

const TEXT: &[u8] = b"archive output archive output archive output\n";
const ZIP: &[u8] = include_bytes!("../fixtures/encrypted.zip");
const SEVEN_ZIP: &[u8] = include_bytes!("../fixtures/encrypted.7z");
const RAR4: &[u8] = include_bytes!("../fixtures/compressed.rar");
const RAR5: &[u8] = include_bytes!("../fixtures/encrypted.rar");
const SPLIT_RAR5: &[&[u8]] = &[
    include_bytes!("../fixtures/split-0.rar"),
    include_bytes!("../fixtures/split-1.rar"),
    include_bytes!("../fixtures/split-2.rar"),
    include_bytes!("../fixtures/split-3.rar"),
    include_bytes!("../fixtures/split-4.rar"),
    include_bytes!("../fixtures/split-5.rar"),
    include_bytes!("../fixtures/split-6.rar"),
];

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn encrypted_archives_extract_via_ranges() {
    futures_executor::block_on(extract_encrypted_archives());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn encrypted_archives_extract_via_ranges() {
    extract_encrypted_archives().await;
}

async fn extract_encrypted_archives() {
    let storage = support::Memory::default();
    let s3 = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<support::Memory, _>::ExternalS3(&s3);
    let seven_zip = vec![&SEVEN_ZIP[..54], &SEVEN_ZIP[54..]];
    let split_zip = split_zip_fixture();
    let split_rar_output = TEXT.repeat(5);

    for (id, format, volumes, expected) in [
        ("zip", Format::Zip, vec![ZIP], TEXT),
        (
            "zip-split",
            Format::Zip,
            split_zip.iter().map(Vec::as_slice).collect(),
            TEXT,
        ),
        ("7z", Format::SevenZip, seven_zip, TEXT),
        ("rar4", Format::Rar, vec![RAR4], TEXT),
        ("rar5", Format::Rar, vec![RAR5], TEXT),
        (
            "rar5-split",
            Format::Rar,
            SPLIT_RAR5.to_vec(),
            &split_rar_output,
        ),
    ] {
        run_job(&storage, &storage, id, &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, volume) in volumes.into_iter().enumerate() {
                staged.push(
                    job.stage(&index.to_string(), stream::iter([Ok(volume.to_vec())]))
                        .await?,
                );
            }
            let volumes = staged.iter().collect::<Vec<_>>();
            let count = extract(
                &storage,
                job,
                &volumes,
                &destination,
                id,
                |actual| {
                    assert_eq!(actual, format);
                    Some("fixture-pass".into())
                },
                &cancel,
            )
            .await
            .unwrap();
            assert_eq!(count, 1);
            assert_eq!(s3.get(&format!("{id}/payload.txt")).unwrap(), expected);
            Ok(())
        })
        .await
        .unwrap();
        assert!(storage.get(&format!("_staging/{id}/0")).is_none());
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn wrong_password_publishes_nothing() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(&storage, &storage, "wrong", &cancel, async |job| {
        let volume = job
            .stage("archive", stream::iter([Ok(ZIP.to_vec())]))
            .await?;
        let result = extract(
            &storage,
            job,
            &[&volume],
            &destination,
            "test",
            |_| Some("bad".into()),
            &cancel,
        )
        .await;
        assert!(matches!(result, Err(Error::Zip(_))));
        Err::<(), _>(StorageError::Cancelled)
    }))
    .unwrap_err();
    assert!(storage.get("test/payload.txt").is_none());
    assert!(storage.get("_staging/wrong/archive").is_none());
}

// Use the encrypted fixture's local header on disk zero and its central
// directory on disk one. Split the payload so the decoder reads both disks.
fn split_zip_fixture() -> [Vec<u8>; 2] {
    let mut zip = ZIP.to_vec();
    let end = zip
        .windows(4)
        .rposition(|signature| signature == b"PK\x05\x06")
        .unwrap();
    let central = u32::from_le_bytes(zip[end + 16..end + 20].try_into().unwrap());
    let split = usize::try_from(central - 5).unwrap();
    zip[end + 4..end + 6].copy_from_slice(&1u16.to_le_bytes());
    zip[end + 6..end + 8].copy_from_slice(&1u16.to_le_bytes());
    zip[end + 16..end + 20].copy_from_slice(&5u32.to_le_bytes());
    let tail = zip.split_off(split);
    [zip, tail]
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn dictionary_limit_is_inclusive() {
    futures_executor::block_on(check_dictionary_limit());
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn dictionary_limit_is_inclusive() {
    check_dictionary_limit().await;
}

async fn check_dictionary_limit() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    run_job(&storage, &storage, "dictionary", &cancel, async |job| {
        for (property, prefix) in [(27, "accepted"), (28, "rejected")] {
            let input = job
                .stage(prefix, stream::iter([Ok(seven_zip_dictionary(property))]))
                .await?;
            let result = extract(
                &storage,
                job,
                &[&input],
                &destination,
                prefix,
                |_| None,
                &cancel,
            )
            .await;
            if property == 27 {
                assert_eq!(result.unwrap(), 1);
                assert_eq!(storage.get("accepted/payload.txt").unwrap(), TEXT);
            } else {
                assert!(matches!(
                    result,
                    Err(Error::DictionaryTooLarge {
                        required: 67_108_864,
                        limit: MAX_DICTIONARY_BYTES,
                    })
                ));
                assert!(storage.get("rejected/payload.txt").is_none());
            }
        }
        Ok(())
    })
    .await
    .unwrap();
}

fn seven_zip_dictionary(property: u8) -> Vec<u8> {
    let mut fixture = include_bytes!("../fixtures/dictionary.7z").to_vec();
    let next_header = 32 + u64::from_le_bytes(fixture[12..20].try_into().unwrap()) as usize;
    let coder = fixture[next_header..]
        .windows(4)
        .position(|bytes| bytes == [0x21, 0x21, 1, 0])
        .unwrap();
    fixture[next_header + coder + 3] = property;
    let crc = crc32fast::hash(&fixture[next_header..]);
    fixture[28..32].copy_from_slice(&crc.to_le_bytes());
    let crc = crc32fast::hash(&fixture[12..32]);
    fixture[8..12].copy_from_slice(&crc.to_le_bytes());
    fixture
}
