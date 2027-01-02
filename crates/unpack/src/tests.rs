use futures_util::stream;
#[cfg(not(target_arch = "wasm32"))]
use nzb_storage::StorageError;
use nzb_storage::{run_job, Destination};

use super::*;

#[path = "../../storage/test_support.rs"]
mod support;

#[cfg(target_arch = "wasm32")]
#[global_allocator]
static HEAP: ArchiveHeap = ArchiveHeap;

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
fn empty_rar4() -> Vec<u8> {
    // Keep the signature, archive header and end record.
    [&RAR4[..7 + 13], &RAR4[RAR4.len() - 7..]].concat()
}

#[cfg(not(target_arch = "wasm32"))]
fn empty_rar5(quick_open: bool, more_volumes: bool) -> Vec<u8> {
    // All sizes in these headers and Quick Open records fit a one-byte vint.
    fn record(body: &[u8]) -> Vec<u8> {
        let data = [&[body.len() as u8][..], body].concat();
        [crc32fast::hash(&data).to_le_bytes().as_slice(), &data].concat()
    }

    let mut archive = b"Rar!\x1a\x07\x01\x00".to_vec();
    // Both the main volume flag and the end's more-volumes flag are bit 0.
    let flags = u8::from(more_volumes);
    let end = record(&[5, 0, flags]);
    if quick_open {
        // Main header with a locator pointing immediately past itself.
        archive.extend(record(&[1, 1, 4, flags, 3, 1, 1, 13]));
        let cached = record(&[&[0, 1, end.len() as u8][..], &end].concat());
        let size = cached.len() as u8;
        archive.extend(record(&[3, 2, size, 0, size, 0, 0, 1, 2, b'Q', b'O']));
        archive.extend(cached);
    } else {
        archive.extend(record(&[1, 0, flags]));
    }
    archive.extend(end);
    archive
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn rar_empty_catalog_budget() {
    for (bytes, more_volumes) in [
        (empty_rar4(), false),
        (empty_rar5(false, false), false),
        (empty_rar5(false, true), true),
    ] {
        let size = bytes.len();
        let mut events = bridge::start(move |bridge| {
            let reader = input::Reader::new(bridge, &[size as u64])?;
            // Signature detection reads one extra byte for RAR4.
            reader.set_catalog_budget(Some((64, size + 1)))?;
            let archive =
                codecs::rar_open(reader, None, None, Default::default(), MAX_DICTIONARY_BYTES)?;
            assert!(archive.is_empty());
            assert_eq!(archive.more_volumes(), more_volumes);
            Ok(())
        })
        .unwrap();
        futures_executor::block_on(async {
            loop {
                match events.next().await {
                    Some(Event::Read(0, offset, length, reply)) => {
                        let start = offset as usize;
                        reply
                            .send(Ok(bytes[start..start + length].to_vec()))
                            .unwrap();
                    }
                    Some(Event::Done(result)) => break result.unwrap(),
                    _ => panic!("unexpected decoder event"),
                }
            }
        });
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn rar_header_truncation() {
    // Keep the seven-byte signature and the 13-byte archive header.
    let rar4_header = &RAR4[..7 + 13];
    let empty = empty_rar4();
    let quick_open = empty_rar5(true, false);
    let truncated = &quick_open[..quick_open.len() - 8];
    // Ensure the cached end is usable even without the physical end.
    let walk = unrar_rs::RarArchive::parse_volume_facts_walk(
        std::io::Cursor::new(truncated.to_vec()),
        None,
    )
    .unwrap();
    assert!(walk.facts.headers_from_quick_open);
    assert!(walk.short_at.is_none());
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    for (id, bytes, expected_entries) in [
        ("rar5-signature", &b"Rar!\x1a\x07\x01\x00"[..], None),
        ("rar5-quick-open-truncated", truncated, None),
        ("rar5-quick-open", quick_open.as_slice(), Some(0)),
        ("rar4-header", rar4_header, None),
        ("rar4-empty", empty.as_slice(), Some(0)),
        ("rar4-intact", RAR4, Some(1)),
    ] {
        futures_executor::block_on(run_job(&storage, &storage, id, &cancel, async |job| {
            let input = job
                .stage("input.rar", stream::iter([Ok(bytes.to_vec())]))
                .await?;
            let verified =
                verify_archive(&storage, &[&input], |_| None, &cancel, None::<&()>).await;
            let decoded = decode_outputs(
                &storage,
                &[&input],
                "",
                |_| None,
                &cancel,
                None::<&()>,
                async |key: &str, size, output| stage_entry(job, key, size, output).await,
            )
            .await;
            match expected_entries {
                Some(count) => {
                    verified.unwrap();
                    assert_eq!(decoded.unwrap().len(), count, "{id}");
                }
                None => {
                    for (operation, result) in [("verify", verified), ("decode", decoded.map(drop))]
                    {
                        assert!(
                            matches!(result, Err(Error::Invalid("truncated RAR archive"))),
                            "{id} {operation} returned {result:?}"
                        );
                    }
                }
            }
            Ok(())
        }))
        .unwrap();
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn retries_rar5_slice_from_committed_dictionary_and_checksum() {
    use std::{cell::RefCell, collections::BTreeMap, io};

    type Slots = BTreeMap<usize, bool>;
    type Pages = RefCell<BTreeMap<(usize, bool), Vec<u8>>>;

    struct Slice<'a> {
        pages: &'a Pages,
        committed: &'a Slots,
        slots: RefCell<Slots>,
        fail_on_rewrite: bool,
    }

    impl WindowPool for Slice<'_> {
        async fn read(&self, _: u32, page: usize) -> io::Result<Vec<u8>> {
            let slot = self.slots.borrow()[&page];
            self.pages
                .borrow()
                .get(&(page, slot))
                .cloned()
                .ok_or(io::ErrorKind::NotFound.into())
        }

        async fn write(&self, _: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
            let bytes = bytes.to_vec();
            let previous = self.committed.get(&page).copied();
            let slot = !previous.unwrap_or(false);
            self.pages.borrow_mut().insert((page, slot), bytes);
            if self.fail_on_rewrite && previous.is_some() {
                return Err(io::Error::other(
                    "interrupted after writing a dictionary page",
                ));
            }
            self.slots.borrow_mut().insert(page, slot);
            Ok(())
        }

        async fn release(&self, _: u32) {}
    }

    futures_executor::block_on(async {
        let storage = support::Memory::default();
        let pages = Pages::default();
        let cancel = CancellationToken::new();
        run_job(&storage, &storage, "resumable-rar5", &cancel, async |job| {
            let input = include_bytes!("../fixtures/history-128.rar");
            let artifact = job
                .stage("archive", stream::iter([Ok(input.to_vec())]))
                .await?;
            let volumes = [&artifact];
            let member = crate::rar5::catalog_member(&storage, &volumes, &cancel, 0)
                .await
                .unwrap()
                .expect("checkpointable member");
            let mut crc = crc32fast::Hasher::new();
            let first_slice = Slice {
                pages: &pages,
                committed: &Slots::new(),
                slots: RefCell::default(),
                fail_on_rewrite: false,
            };
            let budget = nzb_storage::PART_SIZE as u64 + 1;
            let first = crate::rar5::decode_rar5_range_with_budget(
                &storage,
                &cancel,
                &first_slice,
                member.clone(),
                None,
                budget,
                async |bytes| {
                    crc.update(&bytes);
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert!(!first.finished());
            assert!((budget..budget + 0x1004).contains(&first.output_bytes));
            let checkpoint = serde_json::to_vec(&first).unwrap();
            let committed = first_slice.slots.into_inner();
            let page = (first.output_bytes as usize - 1) / nzb_window::PAGE_BYTES;
            let slot = committed[&page];
            let original = pages.borrow()[&(page, slot)].clone();
            let interrupted = Slice {
                pages: &pages,
                committed: &committed,
                slots: RefCell::new(committed.clone()),
                fail_on_rewrite: true,
            };
            let failure = decode_rar5_range(
                &storage,
                &cancel,
                &interrupted,
                member.clone(),
                Some(serde_json::from_slice(&checkpoint).unwrap()),
                async |_| Ok(()),
            )
            .await;
            assert!(failure.is_err());
            assert_eq!(pages.borrow()[&(page, slot)], original);
            assert_ne!(pages.borrow()[&(page, !slot)], original);

            let retry = Slice {
                fail_on_rewrite: false,
                slots: RefCell::new(committed.clone()),
                ..interrupted
            };
            let result = decode_rar5_range(
                &storage,
                &cancel,
                &retry,
                member,
                Some(serde_json::from_slice(&checkpoint).unwrap()),
                async |bytes| {
                    crc.update(&bytes);
                    Ok(())
                },
            )
            .await
            .unwrap();
            assert!(result.finished());
            assert_eq!(result.output_bytes, 64 * 1024 * 1024 + 16_384);
            assert_eq!(crc.finalize(), 0xB737_EB85);
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn rar5_catalog_preserves_storage_errors() {
    struct Unavailable(std::cell::Cell<usize>);

    impl nzb_storage::RangeStore for Unavailable {
        async fn read_range(&self, _: &str, _: u64, _: usize) -> nzb_storage::Result<Vec<u8>> {
            self.0.set(self.0.get() + 1);
            Err(nzb_storage::StorageError::MissingObject)
        }
    }

    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(
            &store,
            &store,
            "catalog-storage-error",
            &cancel,
            async |job| {
                let artifact = job
                    .stage("archive", stream::iter([Ok(SPLIT_RAR5[0].to_vec())]))
                    .await?;
                let unavailable = Unavailable(std::cell::Cell::new(0));
                assert!(matches!(
                    large_rar5_member(&unavailable, &[&artifact], &cancel).await,
                    Err(Error::Storage(nzb_storage::StorageError::MissingObject))
                ));
                assert_eq!(unavailable.0.replace(0), 1);

                let next_volume = job
                    .stage("next-volume", stream::iter([Ok(SPLIT_RAR5[1].to_vec())]))
                    .await?;
                let volumes = [&artifact, &next_volume];
                assert!(matches!(
                    crate::rar5::catalog_member(&unavailable, &volumes, &cancel, 0).await,
                    Err(Error::Storage(nzb_storage::StorageError::MissingObject))
                ));
                assert_eq!(unavailable.0.replace(0), 3);

                let cancelled = CancellationToken::new();
                cancelled.cancel();
                assert!(matches!(
                    crate::rar5::catalog_member(&unavailable, &volumes, &cancelled, 0).await,
                    Err(Error::Storage(nzb_storage::StorageError::Cancelled))
                ));
                assert_eq!(unavailable.0.get(), 0);
                Ok(())
            },
        )
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn rar5_catalog_reads_only_requested_tails() {
    use std::{cell::RefCell, future::pending};

    use crate::input::CATALOG_RANGE_BYTES;

    struct Traced<'a> {
        store: &'a support::Memory,
        reads: RefCell<Vec<(String, u64)>>,
        cancel_on_tail: Option<&'a CancellationToken>,
    }

    impl RangeStore for Traced<'_> {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            self.reads.borrow_mut().push((key.to_owned(), offset));
            if let Some(cancel) = self.cancel_on_tail.filter(|_| offset != 0) {
                cancel.cancel();
                return pending().await;
            }
            self.store.read_range(key, offset, length).await
        }
    }

    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&store, &store, "catalog-tails", &cancel, async |job| {
            let mut volumes = Vec::new();
            for (index, volume) in SPLIT_RAR5.iter().enumerate() {
                let mut bytes = volume.to_vec();
                bytes.resize(CATALOG_RANGE_BYTES as usize + 64, 0);
                volumes.push(
                    job.stage(&format!("part{index}"), stream::iter([Ok(bytes)]))
                        .await?,
                );
            }
            let mut refs: Vec<_> = volumes.iter().collect();
            let mut traced = Traced {
                store: &store,
                reads: RefCell::default(),
                cancel_on_tail: None,
            };
            assert!(crate::rar5::catalog_member(&traced, &refs, &cancel, 0)
                .await
                .unwrap()
                .is_none());
            assert_eq!(traced.reads.borrow().len(), volumes.len());
            assert!(traced
                .reads
                .get_mut()
                .drain(..)
                .all(|(_, offset)| offset == 0));

            let original = &volumes[0];
            let bytes = store.get(original.key()).unwrap();
            let mut replacement = bytes.clone();
            replacement[0] ^= 1;
            store.put(original.key(), replacement);
            for inputs in [vec![original], vec![original, &volumes[1]]] {
                assert!(matches!(
                    crate::rar5::catalog_member(&store, &inputs, &cancel, 0).await,
                    Err(Error::Storage(StorageError::ChangedObject))
                ));
            }
            store.put(original.key(), bytes);

            let last = SPLIT_RAR5.last().unwrap();
            let (prefix, end) = last.split_at(last.len() - 8);
            let mut delayed_end = prefix.to_vec();
            let header = [5, 0x7f, 6, 0x80, 0x80, 4];
            delayed_end.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
            delayed_end.extend_from_slice(&header);
            delayed_end.resize(delayed_end.len() + CATALOG_RANGE_BYTES as usize, 0);
            delayed_end.extend_from_slice(end);
            let last = job.stage("tail", stream::iter([Ok(delayed_end)])).await?;
            *refs.last_mut().unwrap() = &last;
            assert!(crate::rar5::catalog_member(&traced, &refs, &cancel, 0)
                .await
                .unwrap()
                .is_none());
            let reads = std::mem::take(traced.reads.get_mut());
            assert_eq!(reads.len(), volumes.len() + 1);
            assert_eq!(
                reads.last(),
                Some(&(last.key().to_owned(), CATALOG_RANGE_BYTES))
            );

            let parse_cancel = CancellationToken::new();
            traced.cancel_on_tail = Some(&parse_cancel);
            assert!(matches!(
                crate::rar5::catalog_member(&traced, &refs, &parse_cancel, 0).await,
                Err(Error::Storage(StorageError::Cancelled))
            ));
            assert_eq!(traced.reads.get_mut(), &reads);

            let mut malformed = SPLIT_RAR5[0].to_vec();
            malformed[12] = 0; // A main header must contain a type and flags.
            malformed.resize(CATALOG_RANGE_BYTES as usize, 0);
            let _ = job
                .stage("malformed", stream::iter([Ok(malformed)]))
                .await?;
            let malformed = job.artifact("malformed", 256 * 1024 * 1024)?;
            refs[0] = &malformed;
            *refs.last_mut().unwrap() = volumes.last().unwrap();
            traced.reads.get_mut().clear();
            traced.cancel_on_tail = None;
            assert!(large_rar5_member(&traced, &refs, &cancel)
                .await
                .unwrap()
                .is_none());
            assert_eq!(traced.reads.borrow().len(), volumes.len());
            assert!(traced.reads.borrow().iter().all(|(_, offset)| *offset == 0));
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn lists_unencrypted_seven_zip_paths_and_rejects_encrypted_entries() {
    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&store, &store, "catalog", &cancel, async |job| {
            let plain = job
                .stage(
                    "plain",
                    stream::iter([Ok(include_bytes!("../fixtures/dictionary.7z").to_vec())]),
                )
                .await?;
            let encrypted = job
                .stage("encrypted", stream::iter([Ok(SEVEN_ZIP.to_vec())]))
                .await?;
            assert_eq!(
                catalog_paths(&store, &[&plain], &cancel).await.unwrap(),
                ["payload.txt"]
            );
            assert!(catalog_paths(&store, &[&encrypted], &cancel).await.is_err());
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn seven_zip_links_are_refused_and_never_published() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(&storage, &storage, "link", &cancel, async |job| {
        let volume = job
            .stage(
                "archive",
                stream::iter([Ok(include_bytes!("../fixtures/link.7z").to_vec())]),
            )
            .await?;
        assert!(extract(
            &storage,
            job,
            &[&volume],
            &destination,
            "link",
            |_| None,
            &cancel
        )
        .await
        .is_err());
        Ok(())
    }))
    .unwrap();
    assert!(storage.get("link/link.txt").is_none());
    assert!(storage.get("link/payload.txt").is_none());
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn discovers_reversed_opaque_rar_volumes_without_filenames() {
    futures_executor::block_on(async {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&storage, &storage, "opaque", &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, volume) in SPLIT_RAR5.iter().rev().enumerate() {
                staged.push(
                    job.stage(
                        &format!("arbitrary-{index}"),
                        stream::iter([Ok(volume.to_vec())]),
                    )
                    .await?,
                );
            }
            let inputs = staged.iter().collect::<Vec<_>>();
            assert_eq!(
                opaque_rar_sets(&storage, &inputs, &cancel).await.unwrap(),
                vec![(0..inputs.len()).rev().collect::<Vec<_>>()]
            );
            assert!(opaque_rar_sets(&storage, &inputs[1..], &cancel)
                .await
                .unwrap()
                .is_empty());
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn opaque_rar_probe_prefetches_heads_and_tails_four_at_a_time() {
    use std::{
        cell::{Cell, RefCell},
        future::poll_fn,
        task::Poll,
    };

    use crate::input::CATALOG_RANGE_BYTES;

    struct TrackedRanges<'a> {
        storage: &'a support::Memory,
        reads: RefCell<Vec<(String, u64)>>,
        in_flight: Cell<usize>,
        max_in_flight: Cell<usize>,
        rounds: Cell<usize>,
        cancel_at: Cell<Option<(usize, &'a CancellationToken)>>,
    }

    impl RangeStore for TrackedRanges<'_> {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            len: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            self.reads.borrow_mut().push((key.to_owned(), offset));
            if let Some((count, token)) = self.cancel_at.get() {
                if self.reads.borrow().len() == count {
                    token.cancel();
                }
            }
            if self.in_flight.get() == 0 {
                self.rounds.set(self.rounds.get() + 1);
            }
            self.in_flight.set(self.in_flight.get() + 1);
            self.max_in_flight
                .set(self.max_in_flight.get().max(self.in_flight.get()));
            let mut first_poll = true;
            poll_fn(|cx| {
                if std::mem::take(&mut first_poll) {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Poll::Ready(())
            })
            .await;
            self.in_flight.set(self.in_flight.get() - 1);
            self.storage.read_range(key, offset, len).await
        }
    }

    futures_executor::block_on(async {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&storage, &storage, "probe-prefetch", &cancel, async |job| {
            let mut staged = Vec::new();
            for index in 0..32 {
                let volume = SPLIT_RAR5[index % SPLIT_RAR5.len()];
                let (prefix, end) = volume.split_at(volume.len() - 8);
                let mut bytes = prefix.to_vec();
                let header = [5, 0x7f, 6, 0x80, 0x80, 4];
                bytes.extend_from_slice(&crc32fast::hash(&header).to_le_bytes());
                bytes.extend_from_slice(&header);
                bytes.resize(bytes.len() + CATALOG_RANGE_BYTES as usize, 0);
                bytes.extend_from_slice(end);
                staged.push(
                    job.stage(&format!("probe{index}"), stream::iter([Ok(bytes)]))
                        .await?,
                );
            }
            let inputs = staged.iter().collect::<Vec<_>>();
            let store = TrackedRanges {
                storage: &storage,
                reads: RefCell::default(),
                in_flight: Cell::new(0),
                max_in_flight: Cell::new(0),
                rounds: Cell::new(0),
                cancel_at: Cell::new(None),
            };
            let expected = opaque_rar_sets(&storage, &inputs, &cancel).await.unwrap();
            let sets = opaque_rar_sets(&store, &inputs, &cancel).await.unwrap();
            assert_eq!(sets, expected);
            assert_eq!(store.reads.borrow().len(), 64);
            assert_eq!(store.max_in_flight.get(), 4);
            assert!(store.rounds.get() <= 16, "{} rounds", store.rounds.get());

            let mut mixed = Vec::new();
            for (index, bytes) in [
                SPLIT_RAR5[0][..SPLIT_RAR5[0].len() / 2].to_vec(),
                b"not an archive".to_vec(),
            ]
            .into_iter()
            .enumerate()
            {
                mixed.push(
                    job.stage(&format!("mixed{index}"), stream::iter([Ok(bytes)]))
                        .await?,
                );
            }
            let mut inputs = staged[..30].iter().collect::<Vec<_>>();
            inputs.extend(mixed.iter());
            assert_eq!(inputs.len(), 32);
            let plain = opaque_rar_sets(&storage, &inputs, &cancel).await.unwrap();
            let before = store.reads.borrow().len();
            assert_eq!(
                opaque_rar_sets(&store, &inputs, &cancel).await.unwrap(),
                plain
            );
            assert!(store.reads.borrow().len() - before >= inputs.len());
            assert_eq!(store.max_in_flight.get(), 4);

            let cancelled = CancellationToken::new();
            store
                .cancel_at
                .set(Some((store.reads.borrow().len() + 5, &cancelled)));
            assert!(matches!(
                opaque_rar_sets(&store, &inputs, &cancelled).await,
                Err(Error::Storage(StorageError::Cancelled))
            ));
            store.cancel_at.set(None);
            let precancelled = CancellationToken::new();
            precancelled.cancel();
            assert!(matches!(
                opaque_rar_sets(&store, &inputs, &precancelled).await,
                Err(Error::Storage(StorageError::Cancelled))
            ));
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn reads_stored_rar_volumes_concurrently_and_verifies_in_archive_order() {
    use std::{cell::RefCell, future::poll_fn, task::Poll};

    struct TrackedRanges<'a> {
        storage: &'a support::Memory,
        pending: RefCell<Vec<String>>,
        overlapped: std::cell::Cell<bool>,
    }

    impl RangeStore for TrackedRanges<'_> {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            len: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            let mut first_poll = true;
            poll_fn(|cx| {
                let mut pending = self.pending.borrow_mut();
                if std::mem::take(&mut first_poll) {
                    if pending.iter().any(|other| other != key) {
                        self.overlapped.set(true);
                    }
                    pending.push(key.to_owned());
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                pending.retain(|other| other != key);
                Poll::Ready(())
            })
            .await;
            self.storage.read_range(key, offset, len).await
        }
    }

    futures_executor::block_on(async {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&storage, &storage, "read-ahead", &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, volume) in SPLIT_RAR5.iter().rev().enumerate() {
                staged.push(
                    job.stage(&index.to_string(), stream::iter([Ok(volume.to_vec())]))
                        .await?,
                );
            }
            let store = TrackedRanges {
                storage: &storage,
                pending: Default::default(),
                overlapped: Default::default(),
            };
            let volumes = staged.iter().collect::<Vec<_>>();
            verify_archive(&store, &volumes, |_| None, &cancel, None::<&()>)
                .await
                .unwrap();
            assert!(store.overlapped.get());
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn prefetches_the_next_range_of_a_sequential_read() {
    use futures_util::FutureExt;
    use std::cell::RefCell;

    struct LoggedRanges<'a> {
        storage: &'a support::Memory,
        started: RefCell<Vec<u64>>,
    }

    impl RangeStore for LoggedRanges<'_> {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            len: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            self.started.borrow_mut().push(offset);
            self.storage.read_range(key, offset, len).await
        }
    }

    const RANGE: usize = nzb_storage::MAX_RANGE_BYTES;
    futures_executor::block_on(async {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        run_job(&storage, &storage, "prefetch", &cancel, async |job| {
            let bytes: Vec<u8> = (0..4 * RANGE + 7).map(|i| (i % 251) as u8).collect();
            let volume = job
                .stage("volume", stream::iter([Ok(bytes.clone())]))
                .await?;
            let store = LoggedRanges {
                storage: &storage,
                started: RefCell::default(),
            };
            let (sender, receiver) = futures_channel::mpsc::unbounded();
            let volumes = [&volume];
            let mut events = Events {
                store: &store,
                volumes: &volumes[..],
                receiver,
                cancel: &cancel,
                pool: None::<&()>,
                ahead: None,
                last_read: None,
                packed_volumes: 0,
            };
            for (index, offset) in [0, RANGE, 2 * RANGE, 4 * RANGE].into_iter().enumerate() {
                let length = if index == 3 { 7 } else { RANGE };
                let (reply, read) = futures_channel::oneshot::channel();
                sender
                    .unbounded_send(Event::Read(0, offset as u64, length, reply))
                    .unwrap();
                assert!(events.next().now_or_never().is_none());
                let read = read.await.unwrap().unwrap();
                assert_eq!(read, bytes[offset..offset + length]);
            }
            assert_eq!(
                *store.started.borrow(),
                [0, RANGE, 2 * RANGE, 3 * RANGE, 4 * RANGE].map(|offset| offset as u64)
            );

            const PROBE: usize = 64 * 1024;
            store.started.borrow_mut().clear();
            for offset in [RANGE - 2 * PROBE, RANGE - PROBE] {
                let (reply, read) = futures_channel::oneshot::channel();
                sender
                    .unbounded_send(Event::Read(0, offset as u64, PROBE, reply))
                    .unwrap();
                assert!(events.next().now_or_never().is_none());
                assert_eq!(read.await.unwrap().unwrap(), bytes[offset..offset + PROBE]);
            }
            assert_eq!(
                *store.started.borrow(),
                [RANGE - 2 * PROBE, RANGE - PROBE].map(|offset| offset as u64)
            );
            Ok(())
        })
        .await
        .unwrap();
    });
}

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
    let seven_zip = vec![&SEVEN_ZIP[54..], &SEVEN_ZIP[..54]];
    let [zip_first, zip_middle, zip_last] = split_zip_fixture();
    let mut split_rar = SPLIT_RAR5.to_vec();
    split_rar.reverse();
    let split_rar_output = TEXT.repeat(5);

    for (id, format, volumes, expected) in [
        ("zip", Format::Zip, vec![ZIP], TEXT),
        (
            "zip-split",
            Format::Zip,
            vec![&zip_middle[..], &zip_last, &zip_first],
            TEXT,
        ),
        ("7z", Format::SevenZip, seven_zip, TEXT),
        ("rar4", Format::Rar, vec![RAR4], TEXT),
        ("rar5", Format::Rar, vec![RAR5], TEXT),
        ("rar5-split", Format::Rar, split_rar, &split_rar_output),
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
fn distinguishes_missing_and_rejected_passwords_without_publishing() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    for (id, data, supplied) in [
        ("zip-missing", ZIP, None),
        ("zip-wrong", ZIP, Some("bad")),
        ("7z-missing", SEVEN_ZIP, None),
        ("7z-wrong", SEVEN_ZIP, Some("bad")),
        ("rar-missing", RAR5, None),
        ("rar-wrong", RAR5, Some("bad")),
    ] {
        futures_executor::block_on(run_job(&storage, &storage, id, &cancel, async |job| {
            let volume = job
                .stage("archive", stream::iter([Ok(data.to_vec())]))
                .await?;
            let error = extract(
                &storage,
                job,
                &[&volume],
                &destination,
                id,
                |_| supplied.map(str::to_owned),
                &cancel,
            )
            .await
            .unwrap_err();
            assert!(error.is_password_error(), "{id}: {error}");
            match supplied {
                None => assert!(matches!(error, Error::PasswordRequired), "{id}: {error}"),
                Some(_) => assert!(
                    matches!(error, Error::PasswordRejected | Error::EncryptedSevenZip(_)),
                    "{id}: {error}"
                ),
            }
            Err::<(), _>(StorageError::Cancelled)
        }))
        .unwrap_err();
        assert!(storage.get(&format!("{id}/payload.txt")).is_none());
        assert!(storage.get(&format!("_staging/{id}/archive")).is_none());
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn publishes_inner_release_name_and_keeps_multifile_layout() {
    const HASH: &str = "015ab04fdc3a846988f256aa";
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    let main = "Wrapper/Inner/Été & 雪.mkv";
    let extras = [
        "Wrapper/notes.NFO",
        "Wrapper/readme.txt",
        "Wrapper/check.SFV",
        "Wrapper/Sample/clip.mkv",
        "Wrapper/Proof/cover.jpg",
    ];
    let paths = [main].into_iter().chain(extras).collect::<Vec<_>>();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "single",
        &cancel,
        async |job| {
            let volume = job
                .stage("opaque", stream::iter([Ok(zip_members(&paths))]))
                .await?;
            let staged = stage_archive(&storage, job, &[&volume], HASH, |_| None, &cancel)
                .await
                .unwrap();
            let keys = staged
                .iter()
                .map(|(key, _)| key.as_str())
                .collect::<Vec<_>>();
            assert_eq!(
                publication_paths(HASH, &keys).unwrap(),
                [(0, "Été & 雪.mkv".into())]
            );
            assert_eq!(
                staged[0].1.key(),
                format!("_staging/single/unpacked/{HASH}/{main}")
            );
            Ok(())
        },
    ))
    .unwrap();
    for (id, prefix, paths, expected) in [
        ("promoted", HASH, paths.as_slice(), vec!["Été & 雪.mkv"]),
        (
            "multiple",
            "collection",
            &[main, "Wrapper/Alt/Été & 雪.mkv", extras[0]],
            vec![
                "collection/Inner/Été & 雪.mkv",
                "collection/Alt/Été & 雪.mkv",
                "collection/notes.NFO",
            ],
        ),
        (
            "all-text",
            "docs",
            &["Wrapper/chapter1.txt", "Wrapper/chapter2.txt"],
            vec!["docs/chapter1.txt", "docs/chapter2.txt"],
        ),
    ] {
        futures_executor::block_on(run_job(&storage, &storage, id, &cancel, async |job| {
            let volume = job
                .stage("opaque", stream::iter([Ok(zip_members(paths))]))
                .await?;
            let count = extract(
                &storage,
                job,
                &[&volume],
                &destination,
                prefix,
                |_| None,
                &cancel,
            )
            .await
            .unwrap();
            assert_eq!(count, expected.len());
            for key in expected {
                assert_eq!(storage.get(key).unwrap(), TEXT);
            }
            Ok(())
        }))
        .unwrap();
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn damaged_payload_is_not_reported_as_a_password_error() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "bad-crc",
        &cancel,
        async |job| {
            let mut zip = zip_members(&["Nested/Release.mkv"]);
            let offset = zip
                .windows(TEXT.len())
                .position(|data| data == TEXT)
                .unwrap();
            zip[offset] ^= 1;
            let volume = job.stage("opaque", stream::iter([Ok(zip)])).await?;
            let error = extract(
                &storage,
                job,
                &[&volume],
                &destination,
                "release",
                |_| Some("supplied".into()),
                &cancel,
            )
            .await
            .unwrap_err();
            assert!(!error.is_password_error(), "{error}");
            assert!(storage.get("release/Release.mkv").is_none());
            Ok(())
        },
    ))
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
fn zip_members(paths: &[&str]) -> Vec<u8> {
    use std::io::Write;
    use zip::{write::SimpleFileOptions, CompressionMethod, ZipWriter};

    let mut writer = ZipWriter::new(io::Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
    for path in paths {
        writer.start_file(*path, options).unwrap();
        writer.write_all(TEXT).unwrap();
    }
    writer.finish().unwrap().into_inner()
}

fn split_zip_fixture() -> [Vec<u8>; 3] {
    let mut zip = ZIP.to_vec();
    let end = zip
        .windows(4)
        .rposition(|signature| signature == b"PK\x05\x06")
        .unwrap();
    let central = u32::from_le_bytes(zip[end + 16..end + 20].try_into().unwrap());
    let split = usize::try_from(central - 5).unwrap();
    zip[end + 4..end + 6].copy_from_slice(&2u16.to_le_bytes());
    zip[end + 6..end + 8].copy_from_slice(&1u16.to_le_bytes());
    zip[end + 8..end + 10].copy_from_slice(&0u16.to_le_bytes());
    zip[end + 16..end + 20].copy_from_slice(&5u32.to_le_bytes());
    let tail = zip.split_off(central as usize + 47);
    let middle = zip.split_off(split);
    [zip, middle, tail]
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

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn extracts_paged_rar_and_seven_zip_dictionaries() {
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
        io,
    };

    #[derive(Default)]
    struct Store {
        pages: RefCell<BTreeMap<(u32, usize), Vec<u8>>>,
        written: Cell<usize>,
    }

    impl WindowPool for Store {
        async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
            self.pages
                .borrow()
                .get(&(window, page))
                .cloned()
                .ok_or_else(|| io::Error::other("expected an evicted page"))
        }

        async fn write(&self, window: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
            let bytes = bytes.to_vec();
            self.written.set(self.written.get() + 1);
            self.pages.borrow_mut().insert((window, page), bytes);
            Ok(())
        }

        async fn release(&self, window: u32) {
            self.pages.borrow_mut().retain(|(id, _), _| *id != window);
        }
    }

    let inputs: &[&[u8]] = &[
        include_bytes!("../fixtures/history-128.rar"),
        include_bytes!("../fixtures/history-1024.7z"),
    ];
    for input in inputs {
        let storage = support::Memory::default();
        let pool = Store::default();
        let cancel = CancellationToken::new();
        futures_executor::block_on(run_job(
            &storage,
            &storage,
            "history",
            &cancel,
            async |job| {
                let volume = job
                    .stage("input", stream::iter([Ok(input.to_vec())]))
                    .await?;
                let [(name, output)] = stage_archive_with_pool(
                    &storage,
                    job,
                    &[&volume],
                    "decoded",
                    |_| None,
                    &cancel,
                    Some(&pool),
                )
                .await
                .unwrap()
                .try_into()
                .expect("one output");
                assert_eq!(name, "decoded/payload.bin");
                assert!(pool.written.get() > 24);
                assert!(pool.pages.borrow().is_empty());
                let bytes = storage.get(output.key()).expect("staged output");
                assert_eq!(bytes.len(), 64 * 1024 * 1024 + 16_384);
                let marker: Vec<_> = (0..8192).map(|i| (i * 37 + (i >> 8) * 11) as u8).collect();
                assert_eq!(&bytes[..8192], marker);
                assert_eq!(&bytes[bytes.len() - 8192..], marker);
                for (i, chunk) in bytes[8192..bytes.len() - 8192]
                    .as_chunks::<{ 1024 * 1024 }>()
                    .0
                    .iter()
                    .enumerate()
                {
                    assert!(chunk.iter().all(|&byte| usize::from(byte) == i + 1));
                }
                Ok(())
            },
        ))
        .unwrap();
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn spanned_stored_zip(members: &[(&str, &[u8])], disk: usize) -> Vec<Vec<u8>> {
    let mut data = b"PK\x07\x08".to_vec();
    let mut central = Vec::new();
    for (name, body) in members {
        let (number, offset) = (data.len() / disk, data.len() % disk);
        let crc = crc32fast::hash(body);
        let mut header = b"PK\x03\x04".to_vec();
        header.extend(10u16.to_le_bytes());
        header.extend([0; 8]);
        header.extend(crc.to_le_bytes());
        header.extend((body.len() as u32).to_le_bytes());
        header.extend((body.len() as u32).to_le_bytes());
        header.extend((name.len() as u16).to_le_bytes());
        header.extend(0u16.to_le_bytes());
        central.extend(b"PK\x01\x02");
        central.extend(10u16.to_le_bytes());
        central.extend(&header[4..30]);
        central.extend([0; 2]);
        central.extend((number as u16).to_le_bytes());
        central.extend([0; 6]);
        central.extend((offset as u32).to_le_bytes());
        central.extend(name.as_bytes());
        header.extend(name.as_bytes());
        data.extend(header);
        data.extend(*body);
    }
    let mut volumes = data.chunks(disk).map(<[u8]>::to_vec).collect::<Vec<_>>();
    let last = volumes.len() as u16;
    let mut end = central.clone();
    end.extend(b"PK\x05\x06");
    end.extend(last.to_le_bytes());
    end.extend(last.to_le_bytes());
    end.extend((members.len() as u16).to_le_bytes());
    end.extend((members.len() as u16).to_le_bytes());
    end.extend((central.len() as u32).to_le_bytes());
    end.extend(0u32.to_le_bytes());
    end.extend(0u16.to_le_bytes());
    volumes.push(end);
    volumes
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn locates_stored_members_across_spanned_zip_volumes() {
    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        let first = (0..3000u32).map(|value| value as u8).collect::<Vec<_>>();
        let second = TEXT.repeat(40);
        let volumes = spanned_stored_zip(&[("a/first.bin", &first), ("second.txt", &second)], 1024);
        assert!(volumes.len() > 4);
        run_job(&store, &store, "stored", &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, volume) in volumes.iter().enumerate() {
                staged.push(
                    job.stage(&format!("v{index}"), stream::iter([Ok(volume.clone())]))
                        .await?,
                );
            }
            let order = staged.iter().collect::<Vec<_>>();
            let layout = stored_zip(&store, &order, "out", &cancel)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                layout.volumes(),
                staged
                    .iter()
                    .map(|volume| (volume.key().to_owned(), volume.bytes()))
                    .collect::<Vec<_>>()
            );
            let joined = volumes.concat();
            let found = layout
                .members
                .iter()
                .map(|member| {
                    let start = member.offset as usize;
                    let body = &joined[start..start + member.size as usize];
                    assert_eq!(crc32fast::hash(body), member.crc32);
                    (member.path.as_str(), body.to_vec())
                })
                .collect::<Vec<_>>();
            assert_eq!(
                found,
                [
                    ("out/a/first.bin", first.clone()),
                    ("out/second.txt", second.clone())
                ]
            );

            let decoded = stage_archive(&store, job, &order, "", |_| None, &cancel)
                .await
                .unwrap();
            assert_eq!(decoded.len(), 2);
            let encrypted = job
                .stage("encrypted", stream::iter([Ok(ZIP.to_vec())]))
                .await?;
            assert!(stored_zip(&store, &[&encrypted], "", &cancel)
                .await
                .unwrap()
                .is_none());
            let rar = job.stage("rar", stream::iter([Ok(RAR4.to_vec())])).await?;
            assert!(stored_zip(&store, &[&rar], "", &cancel)
                .await
                .unwrap()
                .is_none());
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn stored_ranges_split_at_volumes_and_the_range_limit() {
    const SPAN: u64 = 1024 * 1024;
    let layout = StoredZip::new(
        vec![("a".to_owned(), 3 * SPAN / 2), ("b".to_owned(), 2 * SPAN)],
        Vec::new(),
    );
    let range = |key: &str, offset, length: u64| (key.to_owned(), offset, length as usize);
    assert_eq!(
        layout.ranges(SPAN / 2, 2 * SPAN, SPAN),
        [range("a", SPAN / 2, SPAN), range("b", 0, SPAN)]
    );
    assert_eq!(
        layout.ranges(10, SPAN + 20, SPAN),
        [range("a", 10, SPAN), range("a", SPAN + 10, 20)]
    );
    assert_eq!(
        layout.ranges(SPAN, SPAN, SPAN),
        [range("a", SPAN, SPAN / 2), range("b", 0, SPAN / 2)]
    );
    assert!(layout.ranges(0, 0, SPAN).is_empty());
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn stored_plans_match_linear_scan_on_late_multipart_members() {
    const PART: u64 = nzb_storage::PART_SIZE as u64;
    const SPAN: u64 = 1024 * 1024;
    let layout = StoredZip::new(
        (0..256)
            .map(|index| {
                let size = match index {
                    0 | 250 | 251 | 253 | 255 => 0,
                    _ => PART + index,
                };
                (format!("volume-{index}"), size)
            })
            .collect(),
        Vec::new(),
    );
    let boundary = |index| {
        layout.volumes()[..index]
            .iter()
            .map(|(_, size)| size)
            .sum::<u64>()
    };
    let member_start = boundary(250) - 13;
    let member_size = boundary(255) - member_start;
    let cases = (0..member_size)
        .step_by(PART as usize)
        .map(|offset| (member_start + offset, (member_size - offset).min(PART)))
        .chain([
            (boundary(250), PART),
            (boundary(253), 20),
            (boundary(255), 20),
            (boundary(255) + 1, 20),
            (member_start, 0),
            (member_start, u64::MAX),
        ]);
    for (offset, length) in cases {
        let mut start = 0u64;
        let mut pieces = Vec::new();
        let mut ranges = Vec::new();
        for (index, (key, size)) in layout.volumes().iter().enumerate() {
            let stop = start + size;
            let from = offset.max(start);
            let to = offset.saturating_add(length).min(stop);
            if from < to {
                pieces.push((index, from - start, to - from));
                ranges.extend(
                    (from..to)
                        .step_by(SPAN as usize)
                        .map(|range| (key.clone(), range - start, (to - range).min(SPAN) as usize)),
                );
            }
            start = stop;
        }
        assert_eq!(layout.pieces(offset, length), pieces);
        assert_eq!(layout.ranges(offset, length, SPAN), ranges);
    }

    assert_eq!(
        layout.ranges(boundary(250), 2, 0),
        [
            ("volume-252".to_owned(), 0, 1),
            ("volume-252".to_owned(), 1, 1)
        ],
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn run_checksums_combine_into_the_whole_checksum() {
    let data = (0..5_000_000u32)
        .map(|value| value.wrapping_mul(2_654_435_761) as u8)
        .collect::<Vec<_>>();
    let runs = data
        .chunks(1_234_567)
        .map(|chunk| (crc32fast::hash(chunk), chunk.len() as u64))
        .collect::<Vec<_>>();
    assert_eq!(combine_crc32(&runs), crc32fast::hash(&data));
    assert_eq!(combine_crc32(&[]), crc32fast::hash(&[]));
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn stored_member_bodies_may_not_reach_the_directory() {
    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        let mut zip = zip_members(&["only.txt"]);
        let central = zip
            .windows(4)
            .position(|signature| signature == b"PK\x01\x02")
            .unwrap();
        let grown = (TEXT.len() as u32 + 8).to_le_bytes();
        zip[central + 20..central + 24].copy_from_slice(&grown);
        zip[central + 24..central + 28].copy_from_slice(&grown);
        run_job(&store, &store, "overlap", &cancel, async |job| {
            let archive = job
                .stage("archive", stream::iter([Ok(zip.clone())]))
                .await?;
            assert!(matches!(
                stored_zip(&store, &[&archive], "", &cancel).await,
                Err(Error::Invalid("ZIP member overlaps its directory"))
            ));
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn stored_layouts_need_ordered_members_and_nonempty_volumes() {
    futures_executor::block_on(async {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        let ordered = zip_members(&["a.txt", "b.txt"]);
        let mut swapped = ordered.clone();
        let first = ordered
            .windows(4)
            .position(|signature| signature == b"PK\x01\x02")
            .unwrap();
        let second = first
            + 4
            + ordered[first + 4..]
                .windows(4)
                .position(|signature| signature == b"PK\x01\x02")
                .unwrap();
        let length = second - first;
        swapped[first..second].copy_from_slice(&ordered[second..second + length]);
        swapped[second..second + length].copy_from_slice(&ordered[first..second]);
        run_job(&store, &store, "order", &cancel, async |job| {
            let ordered = job
                .stage("ordered", stream::iter([Ok(ordered.clone())]))
                .await?;
            let swapped = job
                .stage("swapped", stream::iter([Ok(swapped.clone())]))
                .await?;
            let empty = job.stage("empty", stream::iter([Ok(Vec::new())])).await?;
            let layout = stored_zip(&store, &[&ordered], "", &cancel).await.unwrap();
            assert_eq!(layout.unwrap().members.len(), 2);
            assert!(stored_zip(&store, &[&swapped], "", &cancel)
                .await
                .unwrap()
                .is_none());
            assert!(matches!(
                stored_zip(&store, &[&ordered, &empty], "", &cancel).await,
                Err(Error::Invalid("invalid archive volume list"))
            ));
            Ok(())
        })
        .await
        .unwrap();
    });
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore]
#[allow(clippy::print_stderr, reason = "the probe reports decode progress")]
fn rar5_probe() {
    use std::{
        cell::{Cell, RefCell},
        collections::HashMap,
        io,
        time::Instant,
    };

    #[derive(Default)]
    struct Pool {
        pages: RefCell<HashMap<usize, Vec<u8>>>,
        reads: Cell<usize>,
        fragment_calls: Cell<usize>,
        fragments: Cell<usize>,
        single: Cell<usize>,
        writes: Cell<usize>,
    }

    impl WindowPool for Pool {
        fn batches_reads(&self) -> bool {
            std::env::var("RAR5_PROBE_UNBATCHED").is_err()
        }

        async fn read(&self, _: u32, page: usize) -> io::Result<Vec<u8>> {
            self.reads.set(self.reads.get() + 1);
            self.pages
                .borrow()
                .get(&page)
                .cloned()
                .ok_or_else(|| io::Error::other("missing page"))
        }

        async fn read_fragments(&self, _: u32, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
            self.fragment_calls.set(self.fragment_calls.get() + 1);
            if indices.len() == 1 {
                self.single.set(self.single.get() + 1);
            }
            self.fragments.set(self.fragments.get() + indices.len());
            let per = nzb_window::PAGE_BYTES / nzb_window::FRAGMENT_BYTES;
            let pages = self.pages.borrow();
            indices
                .iter()
                .map(|&index| {
                    let page = pages
                        .get(&(index / per))
                        .ok_or_else(|| io::Error::other("missing page"))?;
                    let start = index % per * nzb_window::FRAGMENT_BYTES;
                    Ok(page[start..start + nzb_window::FRAGMENT_BYTES].to_vec())
                })
                .collect()
        }

        async fn write(&self, _: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
            let bytes = bytes.to_vec();
            self.writes.set(self.writes.get() + 1);
            self.pages.borrow_mut().insert(page, bytes);
            Ok(())
        }

        async fn release(&self, _: u32) {}
    }

    let Ok(dir) = std::env::var("RAR5_PROBE_DIR") else {
        return;
    };
    let mut paths: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "rar"))
        .collect();
    paths.sort();
    let storage = support::Memory::default();
    let pool = Pool::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(&storage, &storage, "probe", &cancel, async |job| {
        let mut volumes = Vec::new();
        for path in &paths {
            let bytes = std::fs::read(path).unwrap();
            volumes.push(job.stage(&path.file_name().unwrap().to_string_lossy(), stream::iter([Ok(bytes)])).await?);
        }
        let refs: Vec<_> = volumes.iter().collect();
        let member = crate::rar5::catalog_member(&storage, &refs, &cancel, 0)
            .await
            .unwrap()
            .expect("checkpointable member");
        let started = Instant::now();
        let mut progress = None;
        let mut crc = crc32fast::Hasher::new();
        let mut slices = 0;
        loop {
            let slice = Instant::now();
            let next = decode_rar5_range(&storage, &cancel, &pool, member.clone(), progress, async |bytes| {
                crc.update(&bytes);
                Ok(())
            })
            .await
            .unwrap();
            slices += 1;
            eprintln!(
                "slice {slices}: {} bytes {:.3}s reads={} fragment_calls={} single={} fragments={} writes={}",
                next.output_bytes,
                slice.elapsed().as_secs_f64(),
                pool.reads.get(),
                pool.fragment_calls.get(),
                pool.single.get(),
                pool.fragments.get(),
                pool.writes.get()
            );
            if next.finished() {
                let seconds = started.elapsed().as_secs_f64();
                eprintln!(
                    "done {} bytes in {seconds:.3}s = {:.1} MB/s crc={:08x}",
                    next.output_bytes,
                    next.output_bytes as f64 / seconds / 1e6,
                    crc.clone().finalize()
                );
                break;
            }
            progress = Some(next);
        }
        Ok(())
    }))
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn stored_member_checksums_read_only_ends_and_volumes_without_part_checksums() {
    use std::{cell::RefCell, collections::BTreeMap};

    const SLICE: usize = nzb_storage::PART_SIZE;

    #[derive(Default)]
    struct Volumes {
        data: BTreeMap<String, Vec<u8>>,
        reads: RefCell<Vec<(String, u64, usize)>>,
    }

    impl RangeStore for Volumes {
        async fn read_range(
            &self,
            key: &str,
            offset: u64,
            length: usize,
        ) -> nzb_storage::Result<Vec<u8>> {
            assert!(length <= SLICE);
            self.reads
                .borrow_mut()
                .push((key.to_owned(), offset, length));
            Ok(self.data[key][offset as usize..offset as usize + length].to_vec())
        }
    }

    let sizes = [("a", 2 * SLICE + 5), ("b", 2 * SLICE), ("c", SLICE / 3)];
    let mut volumes = Volumes::default();
    let mut joined = Vec::new();
    for (index, (key, size)) in sizes.iter().enumerate() {
        let bytes = (0..*size)
            .map(|at| {
                (at as u32)
                    .wrapping_mul(2_654_435_761)
                    .rotate_left(index as u32) as u8
            })
            .collect::<Vec<_>>();
        joined.extend_from_slice(&bytes);
        volumes.data.insert((*key).to_owned(), bytes);
    }
    let crcs = volumes
        .data
        .iter()
        .map(|(key, bytes)| {
            (
                key.clone(),
                bytes.chunks(SLICE).map(crc32fast::hash).collect(),
            )
        })
        .collect::<BTreeMap<String, Vec<u32>>>();
    let layout = StoredZip::new(
        sizes
            .iter()
            .map(|(key, size)| ((*key).to_owned(), *size as u64))
            .collect(),
        Vec::new(),
    );
    let (offset, size) = (7u64, joined.len() as u64 - 7 - 100);
    let member = StoredMember {
        path: "member".into(),
        offset,
        size,
        crc32: 0,
    };
    let expected = crc32fast::hash(&joined[offset as usize..(offset + size) as usize]);
    let cancel = CancellationToken::new();
    let crc = |known: &dyn Fn(&str) -> bool| {
        volumes.reads.borrow_mut().clear();
        let lookup = |key: &str| known(key).then(|| crcs[key].as_slice());
        futures_executor::block_on(stored_member_crc(
            &volumes, &layout, &member, lookup, &cancel,
        ))
        .unwrap()
    };

    assert_eq!(crc(&|_| true), expected);
    assert_eq!(
        *volumes.reads.borrow(),
        [
            ("a".to_owned(), 7, SLICE - 7),
            ("c".to_owned(), 0, SLICE / 3 - 100)
        ]
    );

    assert_eq!(crc(&|key| key != "b"), expected);
    assert_eq!(
        volumes
            .reads
            .borrow()
            .iter()
            .filter(|read| read.0 == "b")
            .count(),
        2
    );

    assert_eq!(crc(&|_| false), expected);
    assert_eq!(volumes.reads.borrow().len(), 6);

    let short = vec![0u32; 1];
    volumes.reads.borrow_mut().clear();
    let lookup = |key: &str| {
        Some(if key == "b" {
            short.as_slice()
        } else {
            crcs[key].as_slice()
        })
    };
    assert_eq!(
        futures_executor::block_on(stored_member_crc(
            &volumes, &layout, &member, lookup, &cancel
        ))
        .unwrap(),
        expected
    );

    let mut damaged = crcs.clone();
    damaged.get_mut("b").unwrap()[1] ^= 1;
    let lookup = |key: &str| Some(damaged[key].as_slice());
    assert_ne!(
        futures_executor::block_on(stored_member_crc(
            &volumes, &layout, &member, lookup, &cancel
        ))
        .unwrap(),
        expected
    );

    assert_eq!(
        layout.pieces(offset, size),
        [
            (0, 7, 2 * SLICE as u64 - 2),
            (1, 0, 2 * SLICE as u64),
            (2, 0, SLICE as u64 / 3 - 100)
        ]
    );
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod counting {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    const LARGE: usize = 1024;

    thread_local! {
        static ARMED: Cell<bool> = const { Cell::new(false) };
        static BYTES: Cell<usize> = const { Cell::new(0) };
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    #[derive(Clone, Copy, Debug, Default)]
    pub(crate) struct Tally {
        pub bytes: usize,
        pub count: usize,
    }

    pub(crate) struct Counting;

    fn record(size: usize) {
        if size >= LARGE && ARMED.try_with(Cell::get).unwrap_or(false) {
            let _ = BYTES.try_with(|bytes| bytes.set(bytes.get() + size));
            let _ = COUNT.try_with(|count| count.set(count.get() + 1));
        }
    }

    #[allow(unsafe_code, reason = "GlobalAlloc is an unsafe trait")]
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            record(new_size);
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: Counting = Counting;

    pub(crate) fn measure<T>(work: impl FnOnce() -> T) -> (T, Tally) {
        BYTES.set(0);
        COUNT.set(0);
        ARMED.set(true);
        let result = work();
        ARMED.set(false);
        (
            result,
            Tally {
                bytes: BYTES.get(),
                count: COUNT.get(),
            },
        )
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod output_capacity {
    use std::{
        io::Write,
        sync::{Arc, Mutex},
    };

    use futures_util::StreamExt;

    use super::{counting::measure, *};

    const MEMBERS: usize = 1000;
    const MEMBER: usize = 4096;
    const BLOCK: usize = 512;

    fn payload(index: usize) -> Vec<u8> {
        (0..MEMBER)
            .map(|offset| (index * 31 + offset) as u8)
            .collect()
    }

    fn tar_header(name: &str, size: usize) -> [u8; BLOCK] {
        let mut header = [0; BLOCK];
        header[..name.len()].copy_from_slice(name.as_bytes());
        header[124..136].copy_from_slice(format!("{size:011o}\0").as_bytes());
        header[148..156].fill(b' ');
        header[156] = b'0';
        let checksum: u64 = header.iter().copied().map(u64::from).sum();
        header[148..156].copy_from_slice(format!("{checksum:06o}\0 ").as_bytes());
        header
    }

    fn tar_archive() -> Vec<u8> {
        let mut archive = Vec::new();
        for index in 0..MEMBERS {
            archive.extend_from_slice(&tar_header(&format!("member-{index}"), MEMBER));
            archive.extend_from_slice(&payload(index));
        }
        archive.resize(archive.len() + 2 * BLOCK, 0);
        archive
    }

    fn zip_archive() -> Vec<u8> {
        use zip::{write::SimpleFileOptions, CompressionMethod, ZipWriter};

        let mut writer = ZipWriter::new(io::Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Stored);
        for index in 0..MEMBERS {
            writer
                .start_file(format!("member-{index}"), options)
                .unwrap();
            writer.write_all(&payload(index)).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    type Members = Vec<(String, u64, Vec<usize>, Vec<u8>)>;

    fn serve(
        mut events: futures_channel::mpsc::UnboundedReceiver<Event>,
        archive: &[u8],
    ) -> Members {
        let mut members = Members::new();
        futures_executor::block_on(async {
            loop {
                match events.next().await.unwrap() {
                    Event::VolumeSize(0, reply) => reply.send(Ok(archive.len() as u64)).unwrap(),
                    Event::Read(0, offset, length, reply) => {
                        let start = (offset as usize).min(archive.len());
                        let end = (start + length).min(archive.len());
                        reply.send(Ok(archive[start..end].to_vec())).unwrap();
                    }
                    Event::Begin(path, size, reply) => {
                        members.push((path, size, Vec::new(), Vec::new()));
                        reply.send(Ok(())).unwrap();
                    }
                    Event::Write(bytes, reply) => {
                        let member = members.last_mut().unwrap();
                        member.2.push(bytes.len());
                        member.3.extend_from_slice(&bytes);
                        reply.send(Ok(())).unwrap();
                    }
                    Event::End(reply) => reply.send(Ok(())).unwrap(),
                    Event::Done(result) => {
                        result.unwrap();
                        break;
                    }
                    _ => panic!("unexpected archive decoder event"),
                }
            }
        });
        members
    }

    fn extract_counting(format: Format, archive: &[u8]) -> (Members, counting::Tally) {
        let size = archive.len() as u64;
        let tally = Arc::new(Mutex::new(counting::Tally::default()));
        let measured = tally.clone();
        let events = bridge::start(move |bridge| {
            let (result, tally) = measure(|| {
                codecs::decode(format, vec![size], None, bridge, None, MAX_DICTIONARY_BYTES)
            });
            *measured.lock().unwrap() = tally;
            result
        })
        .unwrap();
        let members = serve(events, archive);
        let tally = *tally.lock().unwrap();
        (members, tally)
    }

    fn check_small_members(format: Format, archive: &[u8]) {
        let (members, tally) = extract_counting(format, archive);
        assert_eq!(members.len(), MEMBERS);
        for (index, (path, size, chunks, bytes)) in members.iter().enumerate() {
            assert_eq!(path, &format!("member-{index}"));
            assert_eq!(*size, MEMBER as u64);
            assert_eq!(chunks, &[MEMBER]);
            assert_eq!(bytes, &payload(index));
        }
        assert!(
            tally.bytes <= 8_000_000,
            "{format:?} requested {} bytes in {} buffers",
            tally.bytes,
            tally.count
        );
    }

    #[test]
    fn tar_members_request_buffers_no_larger_than_their_size() {
        check_small_members(Format::Tar, &tar_archive());
    }

    #[test]
    fn refuses_a_tar_volume_that_changed_after_it_was_staged() {
        let storage = support::Memory::default();
        let cancel = CancellationToken::new();
        let destination = Destination::<_, support::Memory>::R2(&storage);
        let extracted = futures_executor::block_on(run_job(
            &storage,
            &storage,
            "changed",
            &cancel,
            async |job| {
                let mut archive = tar_archive();
                let volume = job
                    .stage("archive", stream::iter([Ok(archive.clone())]))
                    .await?;
                archive[BLOCK] ^= 1;
                storage.put(volume.key(), archive);
                let volumes = [&volume];
                Ok(extract(
                    &storage,
                    job,
                    &volumes,
                    &destination,
                    "out",
                    |_| None,
                    &cancel,
                )
                .await)
            },
        ))
        .unwrap();
        assert!(matches!(
            extracted,
            Err(Error::Storage(StorageError::ChangedObject))
        ));
        assert!(storage.get("out/member-0").is_none());
    }

    #[test]
    fn zip_members_request_buffers_no_larger_than_their_size() {
        check_small_members(Format::Zip, &zip_archive());
    }

    #[test]
    fn finishing_a_member_allocates_no_buffer() {
        let tally = Arc::new(Mutex::new(counting::Tally::default()));
        let measured = tally.clone();
        let mut events = bridge::start(move |bridge| {
            let (mut finish, mut begin) = (counting::Tally::default(), counting::Tally::default());
            for index in 0..MEMBERS {
                let (output, started) =
                    measure(|| Output::begin(&bridge, format!("member-{index}"), MEMBER as u64));
                let mut output = output?;
                output.write_all(&payload(index))?;
                let (result, finished) = measure(|| output.finish());
                result?;
                begin.bytes += started.bytes;
                begin.count += started.count;
                finish.bytes += finished.bytes;
                finish.count += finished.count;
            }
            *measured.lock().unwrap() = counting::Tally {
                bytes: begin.bytes,
                count: finish.count,
            };
            Ok(())
        })
        .unwrap();
        let mut writes = 0;
        futures_executor::block_on(async {
            loop {
                match events.next().await.unwrap() {
                    Event::Begin(_, _, reply) | Event::End(reply) => reply.send(Ok(())).unwrap(),
                    Event::Write(bytes, reply) => {
                        assert_eq!(bytes.len(), MEMBER);
                        writes += 1;
                        reply.send(Ok(())).unwrap();
                    }
                    Event::Done(result) => {
                        result.unwrap();
                        break;
                    }
                    _ => panic!("unexpected output event"),
                }
            }
        });
        assert_eq!(writes, MEMBERS);
        let tally = *tally.lock().unwrap();
        assert_eq!(tally.count, 0, "final flush allocated a buffer");
        assert_eq!(tally.bytes, MEMBERS * MEMBER);
    }

    #[test]
    fn large_members_keep_their_chunk_boundaries() {
        let sizes = [
            0,
            1,
            OUTPUT_CHUNK - 1,
            OUTPUT_CHUNK,
            OUTPUT_CHUNK + 1,
            2 * OUTPUT_CHUNK,
            2 * OUTPUT_CHUNK + 44 * 1024,
        ];
        let mut archive = Vec::new();
        let mut expected = Vec::new();
        for (index, &size) in sizes.iter().enumerate() {
            let data: Vec<u8> = (0..size).map(|offset| (offset * 7 + index) as u8).collect();
            archive.extend_from_slice(&tar_header(&format!("big-{index}"), size));
            archive.extend_from_slice(&data);
            archive.resize(archive.len().next_multiple_of(BLOCK), 0);
            expected.push(data);
        }
        archive.resize(archive.len() + 2 * BLOCK, 0);

        let (members, _) = extract_counting(Format::Tar, &archive);
        assert_eq!(members.len(), sizes.len());
        for ((member, &size), data) in members.iter().zip(&sizes).zip(&expected) {
            assert_eq!(member.1, size as u64);
            let mut chunks = vec![OUTPUT_CHUNK; size / OUTPUT_CHUNK];
            if size % OUTPUT_CHUNK != 0 {
                chunks.push(size % OUTPUT_CHUNK);
            }
            assert_eq!(member.2, chunks, "{}", member.0);
            assert_eq!(&member.3, data, "{}", member.0);
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod zip_names {
    use super::*;

    fn check(volumes: &[Vec<u8>], expected: Option<&[&str]>) {
        let store = support::Memory::default();
        let cancel = CancellationToken::new();
        futures_executor::block_on(run_job(&store, &store, "names", &cancel, async |job| {
            let mut staged = Vec::new();
            for (index, bytes) in volumes.iter().enumerate() {
                staged.push(
                    job.stage(&format!("v{index}"), stream::iter([Ok(bytes.clone())]))
                        .await?,
                );
            }
            let refs = staged.iter().collect::<Vec<_>>();
            let decoded = decode_outputs(
                &store,
                &refs,
                "",
                |_| None,
                &cancel,
                None::<&()>,
                async |path, _, mut stream| {
                    let mut body = Vec::new();
                    while let Some(chunk) = stream.next().await {
                        body.extend(chunk?);
                    }
                    Ok((path.to_owned(), body))
                },
            )
            .await;
            let stored = stored_zip(&store, &refs, "", &cancel).await;
            let catalog = catalog_paths(&store, &refs, &cancel).await;
            if let Some(paths) = expected {
                let outputs = decoded.unwrap();
                assert_eq!(
                    outputs
                        .iter()
                        .map(|(path, _)| path.as_str())
                        .collect::<Vec<_>>(),
                    paths
                );
                assert!(outputs.iter().all(|(_, body)| body == TEXT));
                let layout = stored.unwrap().unwrap();
                assert_eq!(
                    layout
                        .members
                        .iter()
                        .map(|m| m.path.as_str())
                        .collect::<Vec<_>>(),
                    paths
                );
                assert_eq!(catalog.unwrap(), paths);
            } else {
                assert!(decoded.is_err(), "{decoded:?}");
                assert!(stored.is_err());
                assert!(catalog.is_err(), "{catalog:?}");
            }
            Ok(())
        }))
        .unwrap();
    }

    fn central(zip: &[u8]) -> usize {
        zip.windows(4)
            .position(|bytes| bytes == b"PK\x01\x02")
            .unwrap()
    }

    #[test]
    fn refuses_renamed_truncated_and_hidden_members() {
        let original = zip_members(&["a.txt"]);
        check(std::slice::from_ref(&original), Some(&["a.txt"]));
        let start = central(&original);
        for (offset, value) in [(46, b'c'), (50, b'/'), (28, 4)] {
            let mut zip = original.clone();
            zip[start + offset] = value;
            check(&[zip], None);
        }

        let mut zip = zip_members(&["a.txt", "b.txt"]);
        let first = central(&zip);
        zip[first + 46] = b'b';
        check(std::slice::from_ref(&zip), None);
        zip[30] = b'b';
        check(&[zip], Some(&["b.txt"]));
    }

    #[test]
    fn accepts_streamed_masked_and_different_encodings() {
        let mut streamed = zip_members(&["a.txt"]);
        // Move the local name into a padding extra field without moving the data.
        streamed[26..35].copy_from_slice(&[0, 0, 5, 0, 0xff, 0xff, 1, 0, 0]);
        check(&[streamed], Some(&["a.txt"]));

        let mut masked = zip_members(&["a.txt"]);
        masked[7] |= 0x20;
        masked[30] = b'0';
        check(&[masked], Some(&["a.txt"]));

        let mut encoded = zip_members(&["é.txt"]);
        encoded[7] &= !8;
        encoded[30..32].copy_from_slice(b"ee");
        check(&[encoded], None);

        // Equivalent legacy CP437 local name against UTF-8 central name passes.
        let mut cp437_local = zip_members(&["é.txt"]);
        let start = central(&cp437_local);
        cp437_local[7] &= !8;
        cp437_local[26..28].copy_from_slice(&5u16.to_le_bytes());
        cp437_local[30..35].copy_from_slice(b"\x82.txt");
        cp437_local.remove(35);
        let new_start = start - 1;
        let end = cp437_local.len() - 22;
        cp437_local[new_start + 42..new_start + 46].copy_from_slice(&0u32.to_le_bytes());
        cp437_local[end + 16..end + 20].copy_from_slice(&(new_start as u32).to_le_bytes());
        check(&[cp437_local], Some(&["é.txt"]));

        let mut ascii = zip_members(&["a.txt"]);
        ascii[7] ^= 8;
        ascii[30] = b'b';
        check(&[ascii], None);
    }

    #[test]
    fn permits_separator_and_timestamp_differences() {
        let mut zip = zip_members(&["a/b.txt"]);
        zip[31] = b'\\';
        zip[10] ^= 1;
        check(&[zip], Some(&["a/b.txt"]));
    }

    fn legacy_zip(raw: &[u8], path: &str, local: bool, central_override: bool) -> Vec<u8> {
        let mut field = 0x7075u16.to_le_bytes().to_vec();
        field.extend((5 + path.len() as u16).to_le_bytes());
        field.push(1);
        field.extend(crc32fast::hash(raw).to_le_bytes());
        field.extend(path.as_bytes());
        let mut zip = zip_members(&[&"a".repeat(raw.len())]);
        let start = central(&zip);
        zip[30..30 + raw.len()].copy_from_slice(raw);
        zip[start + 46..start + 46 + raw.len()].copy_from_slice(raw);
        if central_override {
            let at = start + 46 + raw.len();
            zip[start + 30..start + 32].copy_from_slice(&(field.len() as u16).to_le_bytes());
            zip.splice(at..at, field.iter().copied());
        }
        if local {
            let at = 30 + raw.len();
            zip[28..30].copy_from_slice(&(field.len() as u16).to_le_bytes());
            zip.splice(at..at, field);
        }
        let end = zip.len() - 22;
        let start = central(&zip);
        zip[end + 12..end + 16].copy_from_slice(&((end - start) as u32).to_le_bytes());
        zip[end + 16..end + 20].copy_from_slice(&(start as u32).to_le_bytes());
        zip
    }

    #[test]
    fn accepts_local_unicode_path_for_cp437() {
        let zip = legacy_zip(b"caf\x82.txt", "café.txt", true, false);
        check(&[zip], Some(&["café.txt"]));
        // Trailing CP437 byte (0x82 overlaps Shift-JIS lead range) must pass
        // with a one-sided Unicode Path in either header.
        check(
            &[legacy_zip(b"caf\x82", "café", true, false)],
            Some(&["café"]),
        );
        check(
            &[legacy_zip(b"caf\x82", "café", false, true)],
            Some(&["café"]),
        );
    }

    #[test]
    fn accepts_local_unicode_path_for_shift_jis() {
        let zip = legacy_zip(b"\x82\xa0.txt", "あ.txt", true, false);
        check(&[zip], Some(&["あ.txt"]));
    }

    #[test]
    fn shift_jis_trail_byte_is_not_a_path_separator() {
        let zip = legacy_zip(b"\x83\x5c.txt", "ソ.txt", true, false);
        check(&[zip], Some(&["ソ.txt"]));
    }

    #[test]
    fn shift_jis_trail_byte_is_not_a_directory_marker() {
        let zip = legacy_zip(b"\x83\x5c", "ソ", true, false);
        check(&[zip], Some(&["ソ"]));
    }

    #[test]
    fn rejects_conflicting_local_unicode_path() {
        let zip = legacy_zip(b"a.txt", "b.txt", true, false);
        check(&[zip], None);
    }

    #[test]
    fn rejects_damaged_legacy_name_with_local_unicode_path() {
        let mut zip = legacy_zip(b"caf\x82.txt", "café.txt", true, false);
        let start = central(&zip);
        zip[start + 46 + 3] ^= 1;
        check(&[zip], None);
    }

    #[test]
    fn rejects_conflicting_unicode_path_with_same_non_ascii_legacy_bytes() {
        let zip = legacy_zip(b"dir/caf\x82.txt", "other/café.txt", true, false);
        check(&[zip], None);
    }

    #[test]
    fn accepts_local_unicode_path_when_legacy_differs_only_in_separator() {
        let mut zip = legacy_zip(b"dir/caf\x82.txt", "dir/café.txt", true, false);
        let start = central(&zip);
        zip[start + 46 + 3] = b'\\';
        check(&[zip], Some(&["dir/café.txt"]));
    }

    #[test]
    fn rejects_mismatched_central_only_unicode_path() {
        let mut zip = legacy_zip(b"a.txt", "b.txt", false, true);
        let start = central(&zip);
        zip[start + 46] = b'a';
        check(&[zip], None);
    }

    #[test]
    fn checks_unicode_paths_against_shift_jis_names() {
        let raw = b"\x82\xa0.txt";
        let path = "あ.txt";
        check(&[legacy_zip(raw, path, false, true)], Some(&[path]));
        let zip = legacy_zip(raw, path, true, true);
        check(std::slice::from_ref(&zip), Some(&[path]));
        let start = central(&zip);
        // Per APPNOTE §4.6.9, a central Unicode Path with a stale CRC or invalid
        // bytes falls back to the raw filename; with matching raw names and a
        // valid local Unicode Path, it is accepted.
        let mut stale_crc = zip.clone();
        stale_crc[start + 52 + 5] ^= 1;
        check(&[stale_crc], Some(&[path]));
        // A conflicting raw central filename is still rejected.
        let mut wrong_raw = zip.clone();
        wrong_raw[start + 46 + 3] ^= 1;
        check(&[wrong_raw], None);
    }

    #[test]
    fn accepts_split_zip64_end_record_on_penultimate_volume() {
        let base = zip_members(&["a.txt"]);
        let cd_start = central(&base);
        let cd_end = base.len() - 22;
        let cd_size = (cd_end - cd_start) as u64;
        let mut v0 = base[..cd_end].to_vec();
        let zip64_end_offset = v0.len() as u64;
        v0.extend(b"PK\x06\x06");
        v0.extend(44u64.to_le_bytes());
        v0.extend(45u16.to_le_bytes());
        v0.extend(45u16.to_le_bytes());
        v0.extend(0u32.to_le_bytes());
        v0.extend(0u32.to_le_bytes());
        v0.extend(1u64.to_le_bytes());
        v0.extend(1u64.to_le_bytes());
        v0.extend(cd_size.to_le_bytes());
        v0.extend((cd_start as u64).to_le_bytes());
        let mut v1 = Vec::new();
        v1.extend(b"PK\x06\x07");
        v1.extend(0u32.to_le_bytes()); // ZIP64 EOCD is on volume 0 (penultimate)
        v1.extend(zip64_end_offset.to_le_bytes());
        v1.extend(2u32.to_le_bytes()); // 2 disks total
        v1.extend(b"PK\x05\x06");
        v1.extend(1u16.to_le_bytes());
        v1.extend(0u16.to_le_bytes());
        v1.extend([0xff; 12]);
        v1.extend(0u16.to_le_bytes());
        check(&[v0, v1], Some(&["a.txt"]));
    }

    #[test]
    fn split_header_does_not_reread_the_previous_volume() {
        use std::cell::Cell;

        #[derive(Default)]
        struct Counted {
            storage: support::Memory,
            reads: Cell<usize>,
        }

        impl RangeStore for Counted {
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

        let store = Counted::default();
        let cancel = CancellationToken::new();
        // The second header starts at byte 84 and its body starts at byte 119.
        let volumes = spanned_stored_zip(&[("a.txt", TEXT), ("b.txt", TEXT)], 100);
        futures_executor::block_on(run_job(
            &store.storage,
            &store.storage,
            "reads",
            &cancel,
            async |job| {
                let mut staged = Vec::new();
                for (index, bytes) in volumes.into_iter().enumerate() {
                    staged.push(
                        job.stage(&format!("v{index}"), stream::iter([Ok(bytes)]))
                            .await?,
                    );
                }
                let refs = staged.iter().collect::<Vec<_>>();
                let outputs = decode_outputs(
                    &store,
                    &refs,
                    "",
                    |_| None,
                    &cancel,
                    None::<&()>,
                    async |_, _, mut stream| {
                        while let Some(chunk) = stream.next().await {
                            chunk?;
                        }
                        Ok(store.reads.get())
                    },
                )
                .await
                .unwrap();
                assert_eq!(outputs[1] - outputs[0], 1);
                Ok(())
            },
        ))
        .unwrap();
    }

    #[test]
    fn checks_split_members_after_rebasing() {
        let mut volumes = spanned_stored_zip(&[("a.txt", TEXT), ("b.txt", TEXT)], 49);
        check(&volumes, Some(&["a.txt", "b.txt"]));
        volumes.last_mut().unwrap()[51 + 46] = b'c';
        check(&volumes, None);
    }
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
async fn archives_leave_room_for_two_parts_in_javascript() {
    use futures_util::StreamExt;
    use nzb_storage::PART_SIZE;

    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    for (id, archive) in [
        ("window", &include_bytes!("../fixtures/window.7z")[..]),
        ("arenas", include_bytes!("../fixtures/arenas.rar")),
        ("windows", include_bytes!("../fixtures/windows.rar")),
    ] {
        run_job(&storage, &storage, id, &cancel, async |job| {
            let volume = job
                .stage("archive", stream::iter([Ok(archive.to_vec())]))
                .await?;
            decode_outputs(
                &storage,
                &[&volume],
                id,
                |_| None,
                &cancel,
                None::<&()>,
                async |_, _, mut bytes| {
                    let mut part = Vec::with_capacity(PART_SIZE);
                    while let Some(chunk) = bytes.next().await {
                        part.clear();
                        part.extend(chunk?);
                    }
                    Ok(())
                },
            )
            .await
            .unwrap();
            Ok(())
        })
        .await
        .unwrap();
        let held = core::arch::wasm32::memory_size::<0>() * 64 * 1024;
        assert!(
            held <= 128_000_000 - 2 * PART_SIZE,
            "{id} leaves linear memory at {held} bytes"
        );
    }

    let free = 128_000_000 - 2 * PART_SIZE - core::arch::wasm32::memory_size::<0>() * 64 * 1024;
    assert_ne!(
        core::arch::wasm32::memory_grow::<0>(free / (64 * 1024)),
        usize::MAX
    );
    let mut events = bridge::start(|bridge| {
        std::io::Read::read(
            &mut input::Reader::new(bridge, &[PART_SIZE as u64])?,
            &mut [0],
        )?;
        Ok(())
    })
    .unwrap();
    let Some(Event::Read(_, _, length, _)) = events.next().await else {
        panic!("the decoder reads first");
    };
    assert_eq!(length, 4 * 1024 * 1024);
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn literal_tables_count_toward_the_decoder_limit() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    let destination = Destination::<_, support::Memory>::R2(&storage);
    futures_executor::block_on(run_job(&storage, &storage, "coders", &cancel, async |job| {
        let input = include_bytes!("../fixtures/coders.7z").to_vec();
        let volume = job.stage("archive", stream::iter([Ok(input)])).await?;
        let error = extract(
            &storage,
            job,
            &[&volume],
            &destination,
            "coders",
            |_| None,
            &cancel,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(error, Error::DictionaryTooLarge { required, .. } if required > MAX_DICTIONARY_BYTES),
            "{error}"
        );
        Ok(())
    }))
    .unwrap();
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn a_compressed_seven_zip_header_shares_one_memory_limit() {
    let storage = support::Memory::default();
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &storage,
        &storage,
        "header",
        &cancel,
        async |job| {
            let input = include_bytes!("../fixtures/header.7z").to_vec();
            let volume = job.stage("archive", stream::iter([Ok(input)])).await?;
            let error = verify_archive(&storage, &[&volume], |_| None, &cancel, None::<&()>)
                .await
                .unwrap_err();
            assert!(
                matches!(error, Error::Invalid("7z catalog exceeds metadata limit")),
                "{error}"
            );
            Ok(())
        },
    ))
    .unwrap();
}

/// How much the module has grown since a decoder last had a window and the Worker a whole part.
#[cfg(target_arch = "wasm32")]
fn growth() -> impl Fn() -> usize {
    let held = || core::arch::wasm32::memory_size::<0>() * 64 * 1024;
    drop(passing_buffer(1024 * 1024));
    drop(Vec::<u8>::with_capacity(nzb_storage::PART_SIZE));
    let before = held();
    move || held() - before
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
fn articles_share_the_regions_with_the_parts_they_fill() {
    use nzb_storage::PART_SIZE;

    let grown = growth();
    let part = Vec::<u8>::with_capacity(PART_SIZE);
    let articles: Vec<_> = (0..16).map(|_| passing_buffer(768 * 1024)).collect();
    let next = Vec::<u8>::with_capacity(PART_SIZE);
    assert_eq!(grown(), 0);
    drop((part, articles, next));
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
fn output_chunks_leave_no_gaps_between_the_pages_of_a_window() {
    use nzb_storage::PART_SIZE;
    use nzb_window::PAGE_BYTES;

    let grown = growth();
    heap::start();
    heap::gather_behind_pages(1024 * 1024);
    let (pages, chunks): (Vec<_>, Vec<_>) = (0..16)
        .map(|_| {
            let page = Vec::<u8>::with_capacity(PAGE_BYTES);
            (page, Vec::<u8>::with_capacity(1024 * 1024))
        })
        .unzip();
    drop(chunks);
    let parts = [(); 2].map(|()| Vec::<u8>::with_capacity(PART_SIZE));
    assert_eq!(grown(), 0);
    drop((pages, parts));
    heap::start();
    heap::pause();
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen_test::wasm_bindgen_test]
fn the_largest_window_leaves_a_part_its_space() {
    let grown = growth();
    heap::start();
    let window = Vec::<u8>::with_capacity(MAX_DICTIONARY_BYTES as usize);
    heap::pause();
    let part = Vec::<u8>::with_capacity(nzb_storage::PART_SIZE);
    let read = Vec::<u8>::with_capacity(4 * 1024 * 1024);
    assert_eq!(grown(), 0);
    drop((window, part, read));
}
