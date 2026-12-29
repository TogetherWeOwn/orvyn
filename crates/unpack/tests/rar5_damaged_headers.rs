#![cfg(not(target_arch = "wasm32"))]
#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

use std::{cell::RefCell, io::Cursor, sync::Arc};

use futures_executor::block_on;
use futures_util::stream;
use nzb_storage::{run_job, CancellationToken, StagedArtifact, StorageError};
use nzb_unpack::{stage_archive, stage_streaming_rar, verify_archive, Error, VolumeSource};
use unrar_rs::{crypto::KdfCache, probe_volume, RarArchive, RarError};

#[path = "../../storage/test_support.rs"]
mod support;

const SIGNATURE: &[u8] = b"Rar!\x1a\x07\x01\x00";
const PASSWORD: &str = "fixture-pass";
const ENCRYPTED: &[u8] = include_bytes!("../fixtures/encrypted.rar");
const TEXT: &[u8] = b"archive output archive output archive output\n";

/// The count every RAR release writes, as a power of two.
const USUAL_COUNT: u8 = 15;
/// The highest count the format allows.
const HIGHEST_COUNT: u8 = 24;

/// The 39-byte input of issue 398: an encryption header with a stored checksum
/// of zero that asks for the highest count.
const HOSTILE: [u8; 39] = [
    0x52, 0x61, 0x72, 0x21, 0x1a, 0x07, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x11, 0x04, 0x14, 0x00,
    0xbb, 0x09, 0x18, 0x08, 0x21, 0x00, 0x11, 0x77, 0x50, 0x50, 0x50, 0x50, 0x50, 0x50, 0x50, 0x50,
    0xda, 0x7d, 0x11, 0x00, 0x61, 0x74, 0x6e,
];

fn vint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
    out
}

/// A header with a right checksum.
fn block(body: &[u8]) -> Vec<u8> {
    let sized = [vint(body.len() as u64), body.to_vec()].concat();
    [crc32fast::hash(&sized).to_le_bytes().to_vec(), sized].concat()
}

/// The same header with a wrong stored checksum.
fn with_wrong_checksum(mut block: Vec<u8>) -> Vec<u8> {
    block[0] ^= 0xff;
    block
}

fn extra_record(kind: u8, body: &[u8]) -> Vec<u8> {
    [vint(body.len() as u64 + 1), vec![kind], body.to_vec()].concat()
}

fn main_header(volume: Option<u64>) -> Vec<u8> {
    match volume {
        None => block(&[1, 0, 0]),
        Some(0) => block(&[1, 0, 1]),
        Some(number) => block(&[vec![1, 0, 3], vint(number)].concat()),
    }
}

fn end_header(more_volumes: bool) -> Vec<u8> {
    block(&[5, 0, u8::from(more_volumes)])
}

/// A stored file or service header. `split` is its split-before and
/// split-after flags.
fn stored_header(
    kind: u8,
    name: &str,
    data: &[u8],
    size: usize,
    crc: u32,
    split: u8,
    extra: &[u8],
) -> Vec<u8> {
    let has_extra = u8::from(!extra.is_empty());
    let mut body = vec![kind, 0x02 | split | has_extra];
    if has_extra != 0 {
        body.extend(vint(extra.len() as u64));
    }
    body.extend(vint(data.len() as u64));
    body.push(0x04);
    body.extend(vint(size as u64));
    body.push(0x20);
    body.extend(crc.to_le_bytes());
    body.extend([0, 0]);
    body.extend(vint(name.len() as u64));
    body.extend(name.as_bytes());
    body.extend(extra);
    block(&body)
}

fn file(name: &str, data: &[u8], extra: &[u8]) -> Vec<u8> {
    let crc = crc32fast::hash(data);
    [
        stored_header(2, name, data, data.len(), crc, 0, extra),
        data.to_vec(),
    ]
    .concat()
}

fn archive(blocks: &[Vec<u8>]) -> Vec<u8> {
    [SIGNATURE.to_vec(), blocks.concat()].concat()
}

/// An archive encryption header, which hides every header after it.
fn encryption_header(count: u8) -> Vec<u8> {
    block(&[vec![4, 0, 0, 0, count], vec![0x27; 16]].concat())
}

/// The record that marks one file's data as encrypted.
fn file_encryption(count: u8) -> Vec<u8> {
    extra_record(
        1,
        &[vec![0, 0, count], vec![0x27; 16], vec![0x31; 16]].concat(),
    )
}

/// `archive` with the first byte of its only `name` changed and every
/// checksum left as it was.
fn renamed(archive: &[u8], name: &str) -> Vec<u8> {
    let mut archive = archive.to_vec();
    let mut found = archive
        .windows(name.len())
        .enumerate()
        .filter(|(_, window)| *window == name.as_bytes())
        .map(|(at, _)| at);
    let at = found.next().unwrap();
    assert_eq!(found.next(), None);
    archive[at] ^= 1;
    archive
}

struct Ready(RefCell<Vec<Option<StagedArtifact>>>);

impl VolumeSource for Ready {
    fn volume_count(&self) -> usize {
        self.0.borrow().len()
    }

    async fn volume(&self, index: usize) -> nzb_unpack::Result<StagedArtifact> {
        self.0.borrow_mut()[index]
            .take()
            .ok_or(Error::Invalid("missing archive volume"))
    }
}

#[derive(Clone, Copy, Debug)]
enum Route {
    Staged,
    Streamed,
}

type Written = Vec<(String, Vec<u8>)>;

/// Unpack `volumes` as a job does. Returns the outcome and how many objects
/// the job staged beyond the volumes themselves.
fn unpack(
    volumes: &[Vec<u8>],
    password: Option<&str>,
    route: Route,
) -> (Result<Written, Error>, usize) {
    block_on(async {
        let memory = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&memory, &memory, "damaged", &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, volume) in volumes.iter().enumerate() {
                let bytes = stream::iter([Ok(volume.clone())]);
                staged.push(job.stage(&format!("volume-{index}"), bytes).await?);
            }
            let before = memory.pending().1;
            let password = password.map(str::to_owned);
            let outcome = match route {
                Route::Staged => {
                    let refs = staged.iter().collect::<Vec<_>>();
                    stage_archive(&memory, job, &refs, "out", |_| password, &cancel).await
                }
                Route::Streamed => {
                    stage_streaming_rar(
                        &memory,
                        job,
                        &Ready(RefCell::new(staged.into_iter().map(Some).collect())),
                        "out",
                        password,
                        &cancel,
                        &(),
                    )
                    .await
                }
            };
            let added = memory.pending().1 - before;
            let outcome = outcome.map(|files| {
                files
                    .into_iter()
                    .map(|(name, file)| (name, memory.get(file.key()).unwrap()))
                    .collect()
            });
            Ok::<_, StorageError>((outcome, added))
        })
        .await
        .unwrap()
    })
}

/// Open the archive and decode its members against one shared cache. Returns
/// the outcome and how many keys were derived.
fn derivations(archive: &[u8]) -> (Result<(), RarError>, u64) {
    let cache = Arc::new(KdfCache::new());
    let outcome = RarArchive::open_with_password_and_shared_kdf_cache(
        Cursor::new(archive.to_vec()),
        PASSWORD,
        cache.clone(),
    )
    .and_then(|mut archive| {
        for index in 0..archive.len() {
            archive.by_index(index)?.copy_to(&mut std::io::sink())?;
        }
        Ok(())
    });
    (outcome, cache.rar5_derivation_count())
}

fn is_checksum_error(error: &Error) -> bool {
    matches!(error, Error::Rar(RarError::HeaderCrcMismatch { .. }))
}

#[test]
fn a_wrong_encryption_header_checksum_is_refused_before_a_key_is_derived() {
    for damaged in [
        HOSTILE.to_vec(),
        archive(&[with_wrong_checksum(encryption_header(USUAL_COUNT))]),
        archive(&[
            with_wrong_checksum(main_header(None)),
            encryption_header(USUAL_COUNT),
        ]),
    ] {
        let (outcome, keys) = derivations(&damaged);
        assert!(
            matches!(outcome, Err(RarError::HeaderCrcMismatch { .. })),
            "{outcome:?}"
        );
        assert_eq!(keys, 0);

        for route in [Route::Staged, Route::Streamed] {
            let (outcome, added) = unpack(std::slice::from_ref(&damaged), Some(PASSWORD), route);
            assert!(is_checksum_error(&outcome.unwrap_err()), "{route:?}");
            assert_eq!(added, 0);
        }
    }

    // Volumes of a set are first put in order, which also needs the key.
    let damaged = archive(&[with_wrong_checksum(encryption_header(USUAL_COUNT))]);
    let (outcome, _) = unpack(
        &[damaged.clone(), damaged.clone()],
        Some(PASSWORD),
        Route::Staged,
    );
    assert!(is_checksum_error(&outcome.unwrap_err()));
    let cache = Arc::new(KdfCache::new());
    let facts = RarArchive::parse_volume_facts_with_shared_kdf_cache(
        Cursor::new(damaged),
        Some(PASSWORD),
        cache.clone(),
    );
    assert!(matches!(facts, Err(RarError::HeaderCrcMismatch { .. })));
    assert_eq!(cache.rar5_derivation_count(), 0);

    // The counter moves for the same header with a right checksum.
    let (_, keys) = derivations(&archive(&[encryption_header(USUAL_COUNT)]));
    assert_eq!(keys, 1);
}

/// An archive whose main header points at a quick open header. `cache` gets the
/// distance from that header back to `first`.
fn with_quick_open(
    first: &[u8],
    cache: impl Fn(usize) -> Vec<u8>,
    extra: &[u8],
    damage: fn(Vec<u8>) -> Vec<u8>,
) -> Vec<u8> {
    // The locator counts from the main header, whose own length stays the same
    // while the value needs two bytes.
    let main = |at: usize| {
        let locator = extra_record(1, &[vec![1], vint(at as u64)].concat());
        block(&[vec![1, 1], vint(locator.len() as u64), vec![0], locator].concat())
    };
    let at = main(0x80).len() + first.len();
    assert!((0x80..0x4000).contains(&at));
    let cache = cache(first.len());
    let service = stored_header(3, "QO", &cache, cache.len(), 0, 0, extra);
    archive(&[
        main(at),
        first.to_vec(),
        damage(service),
        cache,
        end_header(false),
    ])
}

/// A quick open record with a right checksum around a copy of `header`.
/// `distance` counts back from the quick open header to the original.
fn cached(distance: usize, header: &[u8]) -> Vec<u8> {
    let sizes = [vint(distance as u64), vint(header.len() as u64)].concat();
    block(&[&[0], sizes.as_slice(), header].concat())
}

#[test]
fn a_wrong_checksum_on_an_encrypted_quick_open_header_derives_no_key() {
    let quick_open = |damage| {
        with_quick_open(
            &file("payload.txt", &TEXT.repeat(2), &[]),
            |_| vec![0x55; 16],
            &file_encryption(USUAL_COUNT),
            damage,
        )
    };

    let (outcome, keys) = derivations(&quick_open(with_wrong_checksum));
    assert!(
        matches!(outcome, Err(RarError::HeaderCrcMismatch { .. })),
        "{outcome:?}"
    );
    assert_eq!(keys, 0);

    let (outcome, keys) = derivations(&quick_open(|service| service));
    outcome.unwrap();
    assert_eq!(keys, 1, "the locator reaches the quick open header");
}

/// Repair looks for recovery data in volumes it knows are damaged, so naming
/// what a volume holds still works when extracting from it does not.
#[test]
fn a_damaged_volume_can_still_be_probed_for_repair() {
    let intact = archive(&[
        main_header(None),
        file("payload.txt", TEXT, &[]),
        end_header(false),
    ]);
    let damaged = renamed(&intact, "payload.txt");
    let probe = probe_volume(&mut Cursor::new(&damaged)).unwrap();
    assert_eq!(probe.files[0].name, "qayload.txt");

    let encrypted = archive(&[with_wrong_checksum(encryption_header(USUAL_COUNT))]);
    let probe = probe_volume(&mut Cursor::new(&encrypted)).unwrap();
    assert!(probe.is_header_encrypted);

    let cut = &intact[..SIGNATURE.len() + main_header(None).len() + 10];
    assert!(matches!(
        probe_volume(&mut Cursor::new(cut)),
        Err(RarError::TruncatedHeader { .. })
    ));
}

/// RAR writes a quick open cache without an end record, so its copy of the
/// right name does not stand in for the damaged header.
#[test]
fn a_changed_file_name_is_refused_when_quick_open_holds_a_copy() {
    let data = TEXT.repeat(2);
    let first = file("payload.txt", &data, &[]);
    let header = &first[..first.len() - data.len()];
    let cache = |distance| cached(distance, header);
    let volume = |first: &[u8]| vec![with_quick_open(first, cache, &[], |service| service)];

    let (outcome, added) = unpack(
        &volume(&renamed(&first, "payload.txt")),
        None,
        Route::Staged,
    );
    assert!(is_checksum_error(&outcome.unwrap_err()));
    assert_eq!(added, 0);

    let (outcome, _) = unpack(&volume(&first), None, Route::Staged);
    assert_eq!(outcome.unwrap(), [("out/payload.txt".to_owned(), data)]);
}

/// A cache with an end record answers for every header, so its copies need
/// right checksums of their own.
#[test]
fn a_damaged_copy_in_a_complete_quick_open_cache_is_not_used() {
    let data = TEXT.repeat(2);
    let end = end_header(false);
    let volume = |physical: &[u8], copy: &[u8]| {
        let prefix = [physical, data.as_slice(), end.as_slice()].concat();
        let cache = |distance| [cached(distance, copy), cached(end.len(), &end)].concat();
        with_quick_open(&prefix, cache, &[], |service| service)
    };
    let header = |extra: &[u8]| {
        let mut header = file("payload.txt", &data, extra);
        header.truncate(header.len() - data.len());
        header
    };

    let plain = header(&[]);
    let damaged_copy = [volume(&plain, &renamed(&plain, "payload.txt"))];
    for route in [Route::Staged, Route::Streamed] {
        let (outcome, _) = unpack(&damaged_copy, None, route);
        assert_eq!(
            outcome.unwrap(),
            [("out/payload.txt".to_owned(), data.clone())],
            "{route:?}"
        );
    }

    let encrypted = header(&file_encryption(USUAL_COUNT));
    let damaged = with_wrong_checksum(encrypted.clone());
    let (outcome, keys) = derivations(&volume(&damaged, &damaged));
    assert!(
        matches!(outcome, Err(RarError::HeaderCrcMismatch { .. })),
        "{outcome:?}"
    );
    assert_eq!(keys, 0);
    assert_eq!(derivations(&volume(&encrypted, &encrypted)).1, 1);
}

#[test]
fn a_changed_file_name_is_refused_and_writes_nothing() {
    let single = vec![archive(&[
        main_header(None),
        file("payload.txt", TEXT, &[]),
        end_header(false),
    ])];

    // The second volume holds the rest of the first file and a whole one, so
    // the damage sits in a volume that is added to an open archive.
    let (head, tail) = TEXT.split_at(20);
    let split = vec![
        archive(&[
            main_header(Some(0)),
            stored_header(
                2,
                "payload.txt",
                head,
                TEXT.len(),
                crc32fast::hash(head),
                0x10,
                &[],
            ),
            head.to_vec(),
            end_header(true),
        ]),
        archive(&[
            main_header(Some(1)),
            stored_header(
                2,
                "payload.txt",
                tail,
                TEXT.len(),
                crc32fast::hash(TEXT),
                0x08,
                &[],
            ),
            tail.to_vec(),
            file("second.txt", TEXT, &[]),
            end_header(false),
        ]),
    ];

    for (intact, name) in [(single, "payload.txt"), (split, "second.txt")] {
        let mut damaged = intact.clone();
        let last = damaged.last_mut().unwrap();
        *last = renamed(last, name);

        let (outcome, added) = unpack(&damaged, None, Route::Staged);
        assert!(is_checksum_error(&outcome.unwrap_err()));
        assert_eq!(added, 0);
        assert!(is_checksum_error(
            &unpack(&damaged, None, Route::Streamed).0.unwrap_err()
        ));

        for route in [Route::Staged, Route::Streamed] {
            let (outcome, added) = unpack(&intact, None, route);
            let files = outcome.unwrap();
            assert_eq!(added, files.len());
            assert!(
                files.contains(&(format!("out/{name}"), TEXT.to_vec())),
                "{route:?}"
            );
        }
    }
}

#[test]
fn the_highest_count_is_refused_before_a_key_is_derived() {
    let encrypted_file = |count| {
        archive(&[
            main_header(None),
            file("payload.txt", &[0x55; 16], &file_encryption(count)),
            end_header(false),
        ])
    };
    let encrypted_headers = |count| archive(&[encryption_header(count)]);
    let shapes: [&dyn Fn(u8) -> Vec<u8>; 2] = [&encrypted_headers, &encrypted_file];

    for shape in shapes {
        let hostile = shape(HIGHEST_COUNT);
        let (outcome, keys) = derivations(&hostile);
        assert!(
            matches!(
                outcome,
                Err(RarError::UnsupportedEncryptionKdf {
                    count: HIGHEST_COUNT,
                    ..
                })
            ),
            "{outcome:?}"
        );
        assert_eq!(keys, 0);

        for route in [Route::Staged, Route::Streamed] {
            let (outcome, _) = unpack(std::slice::from_ref(&hostile), Some(PASSWORD), route);
            assert_eq!(
                outcome.unwrap_err().to_string(),
                "RAR extraction failed: unsupported encryption KDF log2 count 24 (maximum 16)"
            );
        }

        for (count, expected) in [(USUAL_COUNT, 1), (16, 1), (17, 0)] {
            assert_eq!(derivations(&shape(count)).1, expected, "2^{count}");
        }
    }
}

#[test]
fn an_archive_with_the_usual_count_still_opens() {
    let volumes = [ENCRYPTED.to_vec()];
    let (outcome, _) = unpack(&volumes, Some(PASSWORD), Route::Staged);
    assert_eq!(
        outcome.unwrap(),
        [("out/payload.txt".to_owned(), TEXT.to_vec())]
    );
    assert_eq!(derivations(ENCRYPTED).1, 1);

    block_on(async {
        let memory = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&memory, &memory, "usual", &cancel, async |job| {
            let staged = job
                .stage("volume", stream::iter([Ok(ENCRYPTED.to_vec())]))
                .await?;
            verify_archive(
                &memory,
                &[&staged],
                |_| Some(PASSWORD.into()),
                &cancel,
                None::<&()>,
            )
            .await
            .unwrap();
            Ok::<_, StorageError>(())
        })
        .await
        .unwrap();
    });
}
