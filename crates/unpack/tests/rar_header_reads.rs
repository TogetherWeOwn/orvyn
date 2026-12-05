//! Range reads issued while a multi-volume RAR catalog is parsed. The catalog
//! walk visits every volume twice (ordering, then opening), so each head and
//! tail range should reach the store once.
#![cfg(not(target_arch = "wasm32"))]

use std::cell::RefCell;

use futures_executor::block_on;
use futures_util::{stream, StreamExt};
use nzb_storage::{
    run_job, CancellationToken, RangeStore, StagedArtifact, StagingJob, StorageError,
};
use nzb_unpack::{decode_outputs, opaque_rar_sets, stage_streaming_rar, Error, VolumeSource};

#[path = "../../storage/test_support.rs"]
mod support;

const TEXT: &[u8] = b"archive output archive output archive output\n";
const SPLIT: &[&[u8]] = &[
    include_bytes!("../fixtures/split-0.rar"),
    include_bytes!("../fixtures/split-1.rar"),
    include_bytes!("../fixtures/split-2.rar"),
    include_bytes!("../fixtures/split-3.rar"),
    include_bytes!("../fixtures/split-4.rar"),
    include_bytes!("../fixtures/split-5.rar"),
    include_bytes!("../fixtures/split-6.rar"),
];
const ENCRYPTED: &[u8] = include_bytes!("../fixtures/encrypted.rar");
const RAR4_SINGLE: &[u8] = include_bytes!("../fixtures/compressed.rar");

type Read = (String, u64, usize);

/// A store that records every range it serves and can fail chosen reads.
struct Counting<'a> {
    store: &'a support::Memory,
    reads: RefCell<Vec<Read>>,
    /// Fail the read of this key at this offset instead of serving it.
    fail: Option<(String, u64)>,
    /// Serve this key's reads one byte short instead of the requested length.
    short: Option<String>,
}

impl<'a> Counting<'a> {
    fn new(store: &'a support::Memory) -> Self {
        Self {
            store,
            reads: RefCell::default(),
            fail: None,
            short: None,
        }
    }
}

impl RangeStore for Counting<'_> {
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
    ) -> nzb_storage::Result<Vec<u8>> {
        self.reads
            .borrow_mut()
            .push((key.to_owned(), offset, length));
        if self
            .fail
            .as_ref()
            .is_some_and(|(fail, at)| fail == key && *at == offset)
        {
            return Err(StorageError::MissingObject);
        }
        let mut bytes = self.store.read_range(key, offset, length).await?;
        if self.short.as_deref() == Some(key) {
            bytes.pop();
        }
        Ok(bytes)
    }
}

/// What a decode produced and the store reads it took.
#[derive(Debug, PartialEq)]
struct Run {
    outputs: Result<Vec<(String, Vec<u8>)>, String>,
    /// Reads made before the first output entry began, minus the format probe.
    header: usize,
    /// Reads made after the first output entry began.
    data: usize,
    reads: Vec<Read>,
}

/// Decode `volumes` staged in the given order. `configure` can fail reads.
fn decode(
    volumes: &[Vec<u8>],
    password: Option<&str>,
    configure: impl FnOnce(&mut Counting, &[StagedArtifact]),
) -> Run {
    block_on(async {
        let memory = support::Memory::default();
        let cancel = CancellationToken::new();
        let password = password.map(str::to_owned);
        run_job(&memory, &memory, "header-reads", &cancel, async |job| {
            let staged = stage(job, volumes).await?;
            let refs = staged.iter().collect::<Vec<_>>();
            let mut store = Counting::new(&memory);
            configure(&mut store, &staged);
            let began = RefCell::new(None);
            let outputs = decode_outputs(
                &store,
                &refs,
                "",
                |_| password,
                &cancel,
                None::<&()>,
                async |path: &str, _, mut output| {
                    began.borrow_mut().get_or_insert(store.reads.borrow().len());
                    let mut bytes = Vec::new();
                    while let Some(chunk) = output.next().await {
                        bytes.extend(chunk?);
                    }
                    Ok((path.to_owned(), bytes))
                },
            )
            .await
            .map(|outputs| outputs.into_iter().map(|(_, entry)| entry).collect())
            .map_err(|error| error.to_string());
            let reads = store.reads.into_inner();
            // The format check reads the first volume's signature once.
            let before = began.into_inner().unwrap_or(reads.len());
            let header = before.saturating_sub(1);
            let data = reads.len() - before;
            Ok(Run {
                outputs,
                header,
                data,
                reads,
            })
        })
        .await
        .unwrap()
    })
}

async fn stage(
    job: &mut StagingJob<'_, support::Memory, support::Memory>,
    volumes: &[Vec<u8>],
) -> nzb_storage::Result<Vec<StagedArtifact>> {
    let mut staged = Vec::new();
    for (index, volume) in volumes.iter().enumerate() {
        // Keys carry no volume order or extension.
        staged.push(
            job.stage(
                &format!("opaque-{:03}", (index * 7919) % 1000),
                stream::iter([Ok(volume.clone())]),
            )
            .await?,
        );
    }
    Ok(staged)
}

fn vint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// A RAR5 block: header CRC, header size, then the fields.
fn rar5_block(fields: &[u8]) -> Vec<u8> {
    let mut sized = Vec::new();
    vint(fields.len() as u64, &mut sized);
    sized.extend_from_slice(fields);
    let mut block = crc32fast::hash(&sized).to_le_bytes().to_vec();
    block.extend(sized);
    block
}

/// Stored RAR5 volumes that split one file of `size` bytes into `count` parts.
fn rar5_set(count: usize, volume_bytes: usize) -> (Vec<Vec<u8>>, Vec<u8>) {
    // Leave room for the headers around each part's data.
    let part = volume_bytes - 96;
    let payload: Vec<u8> = (0..part * count)
        .map(|index| (index * 31 + index / 251) as u8)
        .collect();
    let whole = crc32fast::hash(&payload);
    let mut volumes = Vec::new();
    for index in 0..count {
        let data = &payload[index * part..(index + 1) * part];
        let mut volume = b"Rar!\x1a\x07\x01\x00".to_vec();
        let mut main = vec![];
        vint(1, &mut main);
        vint(0, &mut main);
        if index == 0 {
            vint(1, &mut main);
        } else {
            vint(3, &mut main);
            vint(index as u64, &mut main);
        }
        volume.extend(rar5_block(&main));
        let mut file = vec![];
        vint(2, &mut file);
        let mut flags = 0x02;
        if index != 0 {
            flags |= 0x08;
        }
        if index + 1 != count {
            flags |= 0x10;
        }
        vint(flags, &mut file);
        vint(data.len() as u64, &mut file);
        vint(0x04, &mut file);
        vint(payload.len() as u64, &mut file);
        vint(0x20, &mut file);
        let crc = if index + 1 == count {
            whole
        } else {
            crc32fast::hash(data)
        };
        file.extend(crc.to_le_bytes());
        vint(0, &mut file);
        vint(0, &mut file);
        vint(11, &mut file);
        file.extend(b"payload.bin");
        volume.extend(rar5_block(&file));
        volume.extend(data);
        let mut end = vec![];
        vint(5, &mut end);
        vint(0, &mut end);
        vint(u64::from(index + 1 != count), &mut end);
        volume.extend(rar5_block(&end));
        volumes.push(volume);
    }
    (volumes, payload)
}

/// RAR4 block: header CRC16, type, flags, size, then the fields.
fn rar4_block(kind: u8, flags: u16, fields: &[u8]) -> Vec<u8> {
    let mut block = vec![kind];
    block.extend(flags.to_le_bytes());
    block.extend((7 + fields.len() as u16).to_le_bytes());
    block.extend(fields);
    let crc = (crc32fast::hash(&block) & 0xffff) as u16;
    [crc.to_le_bytes().as_slice(), &block].concat()
}

/// Stored RAR4 volumes splitting one file. Only numbered volumes say where
/// they belong, so unnumbered ones must be supplied in order.
fn rar4_set(count: usize, volume_bytes: usize, numbered: bool) -> (Vec<Vec<u8>>, Vec<u8>) {
    let part = volume_bytes - 128;
    let payload: Vec<u8> = (0..part * count)
        .map(|index| (index * 17 + index / 241) as u8)
        .collect();
    let whole = crc32fast::hash(&payload);
    let mut volumes = Vec::new();
    for index in 0..count {
        let data = &payload[index * part..(index + 1) * part];
        let mut volume = b"Rar!\x1a\x07\x00".to_vec();
        let archive = 0x0001 | if index == 0 { 0x0100 } else { 0 };
        volume.extend(rar4_block(0x73, archive, &[0; 6]));
        let mut file = vec![];
        file.extend((data.len() as u32).to_le_bytes());
        file.extend((payload.len() as u32).to_le_bytes());
        file.push(2);
        let crc = if index + 1 == count {
            whole
        } else {
            crc32fast::hash(data)
        };
        file.extend(crc.to_le_bytes());
        file.extend(0u32.to_le_bytes());
        file.extend([20, 0x30]);
        file.extend(11u16.to_le_bytes());
        file.extend(0x20u32.to_le_bytes());
        file.extend(b"payload.bin");
        let mut flags = 0x8000;
        if index != 0 {
            flags |= 0x0001;
        }
        if index + 1 != count {
            flags |= 0x0002;
        }
        volume.extend(rar4_block(0x74, flags, &file));
        volume.extend(data);
        let mut end = vec![];
        let mut flags = u16::from(index + 1 != count);
        if numbered {
            flags |= 0x0008;
            end.extend((index as u16).to_le_bytes());
        }
        volume.extend(rar4_block(0x7b, flags, &end));
        volumes.push(volume);
    }
    (volumes, payload)
}

fn fixture(order: impl Iterator<Item = usize>) -> Vec<Vec<u8>> {
    order.map(|index| SPLIT[index].to_vec()).collect()
}

fn text() -> Vec<(String, Vec<u8>)> {
    vec![("payload.txt".to_owned(), TEXT.repeat(5))]
}

fn payload(bytes: Vec<u8>) -> Vec<(String, Vec<u8>)> {
    vec![("payload.bin".to_owned(), bytes)]
}

fn reversed<T: Clone>(items: &[T]) -> Vec<T> {
    items.iter().rev().cloned().collect()
}

const VOLUME: usize = 200 * 1024;
const FAILED: &str = "staged object is missing";

/// Check a decode against the output and read counts of a set whose catalog
/// is walked twice. `header` was twice the volume count before ranges were
/// remembered; `data` has never changed.
#[track_caller]
fn check(
    volumes: &[Vec<u8>],
    password: Option<&str>,
    outputs: Result<Vec<(String, Vec<u8>)>, &str>,
    header: usize,
    data: usize,
) {
    let run = decode(volumes, password, |_, _| {});
    assert_eq!(
        run.outputs,
        outputs.map_err(str::to_owned),
        "header {} data {}",
        run.header,
        run.data
    );
    assert_eq!((run.header, run.data), (header, data), "{:?}", run.reads);
}

#[test]
fn generated_volumes_are_a_valid_archive() {
    let (volumes, bytes) = rar5_set(3, 4096);
    // Each volume is one range: 6 header reads before.
    check(&volumes, None, Ok(payload(bytes)), 3, 3);
}

#[test]
fn seven_volume_fixture_reads_each_catalog_range_once() {
    // 14 header reads before; the reversed set saved one by a cache hit.
    check(&fixture(0..7), None, Ok(text()), 7, 7);
    check(&fixture((0..7).rev()), None, Ok(text()), 7, 7);
}

#[test]
fn reads_each_range_of_a_thirty_two_volume_set_once() {
    let (volumes, bytes) = rar5_set(32, VOLUME);
    // 128 header reads before.
    check(&volumes, None, Ok(payload(bytes.clone())), 64, 32);
    check(&reversed(&volumes), None, Ok(payload(bytes)), 64, 32);
}

#[test]
fn saving_is_capped_at_sixty_four_reads() {
    let (volumes, bytes) = rar5_set(100, VOLUME);
    // 4N = 400 header reads before. Only the first 64 ranges are remembered,
    // so the second pass still reads the other 136 of the 200.
    check(&volumes, None, Ok(payload(bytes.clone())), 400 - 64, 100);
    check(&reversed(&volumes), None, Ok(payload(bytes)), 400 - 64, 100);
}

#[test]
fn rar4_sets_read_each_range_once() {
    let (unnumbered, bytes) = rar4_set(8, VOLUME, false);
    let (numbered, _) = rar4_set(8, VOLUME, true);
    // 32 header reads before.
    check(&unnumbered, None, Ok(payload(bytes.clone())), 16, 8);
    check(&numbered, None, Ok(payload(bytes.clone())), 16, 8);
    check(&reversed(&numbered), None, Ok(payload(bytes)), 16, 8);
}

#[test]
fn single_volumes_are_unchanged() {
    let single = |bytes: &[u8]| vec![bytes.to_vec()];
    let one = |name: &str| vec![(name.to_owned(), TEXT.to_vec())];
    check(&single(RAR4_SINGLE), None, Ok(one("payload.txt")), 1, 0);
    check(
        &single(ENCRYPTED),
        Some("fixture-pass"),
        Ok(one("payload.txt")),
        1,
        0,
    );
    check(
        &single(ENCRYPTED),
        Some("bad"),
        Err("the archive rejected the supplied password"),
        1,
        0,
    );
    check(
        &single(ENCRYPTED),
        None,
        Err("an archive password is required"),
        1,
        0,
    );
}

#[test]
fn header_encrypted_volumes_in_a_split_set_fail_as_before() {
    let pair = vec![ENCRYPTED.to_vec(), ENCRYPTED.to_vec()];
    check(
        &pair,
        Some("fixture-pass"),
        Err("invalid archive: standalone RAR in a split archive"),
        1,
        0,
    );
    check(&pair, None, Err("an archive password is required"), 1, 0);
}

#[test]
fn damaged_sets_fail_with_the_same_errors() {
    let (set, _) = rar5_set(8, VOLUME);
    let (rar4, _) = rar4_set(8, VOLUME, false);

    let mut truncated = set.clone();
    truncated[3].truncate(1000);
    check(
        &truncated,
        None,
        Err("invalid archive: range exceeds archive volume"),
        15,
        2,
    );

    let mut junk = set.clone();
    junk[3] = vec![0; VOLUME];
    let bad_signature = "RAR extraction failed: not a RAR archive (bad signature)";
    check(&junk, None, Err(bad_signature), 10, 0);

    let mut tiny = set.clone();
    tiny[3] = vec![1, 2, 3];
    check(&tiny, None, Err(bad_signature), 7, 0);

    let mut missing = set.clone();
    missing.remove(3);
    check(
        &missing,
        None,
        Err("invalid archive: missing RAR volumes"),
        14,
        0,
    );

    let mut duplicate = set.clone();
    duplicate[3] = duplicate[2].clone();
    check(
        &duplicate,
        None,
        Err("invalid archive: duplicate RAR volume number"),
        8,
        0,
    );

    let mut mixed = set.clone();
    mixed[3] = rar4[3].clone();
    check(
        &mixed,
        None,
        Err("invalid archive: RAR volume format changed"),
        8,
        0,
    );
}

#[test]
fn storage_errors_are_never_replayed_from_memory() {
    let (set, _) = rar5_set(8, VOLUME);
    let failed = |volume: usize, offset: u64| {
        decode(&set, None, |store, staged| {
            store.fail = Some((staged[volume].key().to_owned(), offset));
        })
    };
    let run = failed(3, 0);
    assert_eq!(run.outputs, Err(FAILED.to_owned()));
    assert_eq!(run.header, 7);
    // The tail range is reached after the heads of volumes 0..=4.
    let run = failed(5, 196_608);
    assert_eq!(run.outputs, Err(FAILED.to_owned()));
    assert_eq!(run.header, 12);

    let run = decode(&set, None, |store, staged| {
        store.short = Some(staged[2].key().to_owned());
    });
    assert_eq!(
        run.outputs,
        Err("RAR extraction failed: I/O error: unexpected end of file".to_owned())
    );
    assert_eq!(run.header, 6);
}

#[test]
fn opaque_set_discovery_reads_each_volume_once() {
    block_on(async {
        let memory = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&memory, &memory, "opaque", &cancel, async |job| {
            let staged = stage(job, &fixture((0..7).rev())).await?;
            let refs = staged.iter().collect::<Vec<_>>();
            let store = Counting::new(&memory);
            assert_eq!(
                opaque_rar_sets(&store, &refs, &cancel).await.unwrap(),
                vec![(0..7).rev().collect::<Vec<_>>()]
            );
            assert_eq!(store.reads.borrow().len(), 7);
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[test]
fn streaming_decoder_still_extracts_the_split_set() {
    struct Source(RefCell<Vec<Option<StagedArtifact>>>);

    impl VolumeSource for Source {
        fn volume_count(&self) -> usize {
            self.0.borrow().len()
        }

        async fn volume(&self, index: usize) -> nzb_unpack::Result<StagedArtifact> {
            self.0.borrow_mut()[index]
                .take()
                .ok_or(Error::Invalid("missing archive volume"))
        }
    }

    block_on(async {
        let memory = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&memory, &memory, "streaming", &cancel, async |job| {
            let staged = stage(job, &fixture(0..7)).await?;
            let source = Source(RefCell::new(staged.into_iter().map(Some).collect()));
            let outputs = stage_streaming_rar(&memory, job, &source, "out", None, &cancel, &())
                .await
                .unwrap();
            assert_eq!(outputs.len(), 1);
            assert_eq!(outputs[0].0, "out/payload.txt");
            assert_eq!(memory.get(outputs[0].1.key()).unwrap(), TEXT.repeat(5));
            Ok(())
        })
        .await
        .unwrap();
    });
}
