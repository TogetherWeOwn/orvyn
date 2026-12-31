pub mod builders;
pub mod corpus;
pub mod memory;
pub mod store;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    io,
};

use futures_util::{future::join, stream, StreamExt};
use md5::{Digest as _, Md5};
use nzb_index::{
    archive_volume, parity_name,
    postprocess::{unpack_group, ArchiveGroup},
    subject_filename, NzbDocument, NzbXmlFiles,
};
use nzb_par2::{
    probe_set_id, FileNames, InlineExecutor, PartJob, RecoverySet, StripeJob, VerificationJob,
};
use nzb_storage::{run_job, CancellationToken, Destination, StagedArtifact};
use nzb_transport::{nntp, yenc};
use nzb_unpack::{
    catalog_paths, decode_outputs, index_bundle, is_index_bundle, large_rar5_member,
    opaque_rar_sets, publication_paths, stored_member_crc, stored_zip, verify_archive,
    Error as UnpackError, Format, WindowPool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub use memory::CountingAlloc;
use memory::MemoryGuard;
use store::FuzzStore;

const MIB: usize = 1024 * 1024;
const WORKER_MEMORY_LIMIT: usize = 80 * MIB;
const LIGHT_MEMORY_LIMIT: usize = 32 * MIB;
const MAX_FUZZ_INPUT: usize = 512 * 1024;

/// In-memory paged window pool for exercising `nzb-window` / `WindowPool` paths
/// inside `nzb-unpack` without exceeding Worker memory limits.
struct FuzzWindowPool {
    heap: usize,
    max_pages: usize,
    batched: bool,
    pages: RefCell<BTreeMap<(u32, usize), Vec<u8>>>,
}

impl FuzzWindowPool {
    fn new(heap: usize, max_pages: usize, batched: bool) -> Self {
        Self {
            heap,
            max_pages,
            batched,
            pages: RefCell::new(BTreeMap::new()),
        }
    }
}

impl WindowPool for FuzzWindowPool {
    fn heap_limit(&self) -> usize {
        self.heap
    }

    fn batches_reads(&self) -> bool {
        self.batched
    }

    async fn read(&self, window: u32, page: usize) -> io::Result<Vec<u8>> {
        self.pages
            .borrow()
            .get(&(window, page))
            .cloned()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing dictionary page"))
    }

    async fn read_fragments(&self, window: u32, indices: &[usize]) -> io::Result<Vec<Vec<u8>>> {
        let pages = self.pages.borrow();
        let mut out = Vec::with_capacity(indices.len());
        for &idx in indices {
            let page = idx / 16;
            let bytes = pages
                .get(&(window, page))
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing page"))?;
            let frag_size = bytes.len() / 16;
            let slot = idx % 16;
            out.push(bytes[slot * frag_size..(slot + 1) * frag_size].to_vec());
        }
        Ok(out)
    }

    async fn write(&self, window: u32, page: usize, bytes: &[u8]) -> io::Result<()> {
        let mut pages = self.pages.borrow_mut();
        if !pages.contains_key(&(window, page)) && pages.len() >= self.max_pages {
            return Err(io::Error::other("fuzz window pool page limit reached"));
        }
        pages.insert((window, page), bytes.to_vec());
        Ok(())
    }

    async fn release(&self, window: u32) {
        self.pages.borrow_mut().retain(|&(id, _), _| id != window);
    }
}

fn assert_safe_relative_path(path: &str) {
    assert!(!path.is_empty(), "empty extracted path");
    assert!(
        path.len() <= 1024,
        "extracted path exceeds 1024 bytes: {}",
        path.len()
    );
    assert!(
        !path.contains(['\\', ':']),
        "unsafe separator in path: {path:?}"
    );
    assert!(
        !path.chars().any(char::is_control),
        "control char in path: {path:?}"
    );
    assert!(
        path != "_staging" && !path.starts_with("_staging/"),
        "path escaped into _staging: {path:?}"
    );
    for component in path.split('/') {
        assert!(
            !component.is_empty() && component != "." && component != "..",
            "unsafe path component in {path:?}"
        );
    }
}

fn split_multivolume(data: &[u8]) -> Vec<&[u8]> {
    if let Some(rest) = data.strip_prefix(b"FZMV") {
        let mut cursor = rest;
        let mut volumes = Vec::new();
        while cursor.len() >= 4 && volumes.len() < 16 {
            let len = u32::from_le_bytes([cursor[0], cursor[1], cursor[2], cursor[3]]) as usize;
            cursor = &cursor[4..];
            if len > cursor.len() {
                if !cursor.is_empty() {
                    volumes.push(cursor);
                }
                break;
            }
            if len > 0 {
                volumes.push(&cursor[..len]);
            }
            cursor = &cursor[len..];
        }
        if !volumes.is_empty() {
            return volumes;
        }
    }
    vec![data]
}

// ---------------------------------------------------------------------------
// 1. NZB XML + name/volume/parity parsers (`crates/nzb`)
// ---------------------------------------------------------------------------

pub fn fuzz_nzb(data: &[u8]) {
    if data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let mem_limit = data
        .len()
        .saturating_mul(64)
        .clamp(4 * MIB, LIGHT_MEMORY_LIMIT);
    let guard = MemoryGuard::start("nzb", mem_limit);

    let text = String::from_utf8_lossy(data);
    let _ = subject_filename(&text);
    let _ = archive_volume(&text);
    let _ = parity_name(&text);

    if let Ok(xml) = std::str::from_utf8(data) {
        let doc_res = NzbDocument::parse(xml);
        let xml_files_res = NzbXmlFiles::parse(xml);

        assert_eq!(
            doc_res.is_ok(),
            xml_files_res.is_ok(),
            "NzbDocument::parse ({:?}) and NzbXmlFiles::parse ({:?}) disagreed",
            doc_res.as_ref().err(),
            xml_files_res.as_ref().err()
        );

        if let (Ok(doc), Ok(xml_files)) = (doc_res, xml_files_res) {
            assert_eq!(doc.files().len(), xml_files.file_count());
            let mut sum_bytes = 0u64;
            let mut sum_segments = 0usize;
            let mut expected_incomplete = false;
            for file in doc.files() {
                let _ = file.filename_hint();
                let _ = archive_volume(&file.subject);
                let _ = parity_name(&file.subject);
                let file_bytes: u64 = file.segments().iter().map(|s| s.bytes).sum();
                assert_eq!(file_bytes, file.total_bytes());
                assert_eq!(file.segments().len(), file.segment_count());
                sum_bytes = sum_bytes.checked_add(file_bytes).unwrap_or_else(|| {
                    panic!("NzbDocument total_bytes overflowed after successful parse")
                });
                sum_segments += file.segment_count();
                let mut prev = 0u32;
                for seg in file.segments() {
                    assert!(seg.number > prev, "segments not strictly increasing");
                    assert!(
                        seg.message_id.starts_with('<') && seg.message_id.ends_with('>'),
                        "segment message_id not bracketed"
                    );
                    prev = seg.number;
                }
                if file.segments().is_empty() || u64::from(prev) != file.segments().len() as u64 {
                    expected_incomplete = true;
                }
            }
            assert_eq!(doc.total_bytes(), sum_bytes);
            assert_eq!(doc.segment_count(), sum_segments);
            assert_eq!(doc.is_incomplete(), expected_incomplete);

            assert!(xml_files.select(&[]).is_none());
            let n = xml_files.file_count();
            assert!(xml_files.select(&[n]).is_none());
            if n >= 2 {
                let subset = if n >= 3 { vec![n - 1, 0] } else { vec![0] };
                assert!(xml_files.select(&[0, 0]).is_none());
                let selected_xml = xml_files
                    .select(&subset)
                    .unwrap_or_else(|| panic!("valid subset selection returned None"));
                let reparsed = NzbDocument::parse(&selected_xml).unwrap_or_else(|err| {
                    panic!("NzbXmlFiles::select produced invalid NZB: {err}")
                });
                let expected = doc
                    .clone()
                    .into_selection(&subset)
                    .unwrap_or_else(|| panic!("into_selection failed on valid subset"));
                assert_eq!(
                    reparsed, expected,
                    "select() XML diverged from into_selection()"
                );
            }
        }
    }

    guard.finish();
}

// ---------------------------------------------------------------------------
// 2. yEnc decoder (`crates/transport/src/yenc.rs`)
// ---------------------------------------------------------------------------

pub fn fuzz_yenc(data: &[u8]) {
    if data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let mem_limit = data
        .len()
        .saturating_mul(16)
        .clamp(2 * MIB, LIGHT_MEMORY_LIMIT);
    let guard = MemoryGuard::start("yenc", mem_limit);

    let fname_top = yenc::filename(data);
    let fname_begin = yenc::begin(data).and_then(|b| b.filename());
    assert_eq!(fname_top, fname_begin);

    let owned = yenc::decode_owned(data);
    thread_local! {
        static SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    }
    SCRATCH.with(|cell| {
        let mut buf = cell.borrow_mut();
        if buf.len() < data.len() {
            buf.resize(data.len(), 0);
        }
        let slice = yenc::decode(data, &mut buf[..data.len()]);
        match (owned, slice) {
            (Ok((bytes, info_owned)), Ok(info_slice)) => {
                assert_eq!(info_owned, info_slice);
                assert_eq!(bytes.len(), info_owned.bytes_written);
                assert!(bytes.len() <= data.len());
                assert_eq!(&buf[..info_slice.bytes_written], bytes.as_slice());
                assert_eq!(crc32fast::hash(&bytes), info_owned.crc32);
                if info_owned.part.is_none() {
                    assert_eq!(info_owned.file_crc32, None);
                }

                // Round-trip exactness check: re-encoding decoded bytes must decode identically.
                if bytes.len() <= 16 * 1024 {
                    let reencoded = builders::encode_yenc("rt.bin", &bytes, None);
                    let (rt_bytes, rt_info) = yenc::decode_owned(&reencoded)
                        .unwrap_or_else(|err| panic!("re-encoded yEnc failed to decode: {err}"));
                    assert_eq!(rt_bytes, bytes);
                    assert_eq!(rt_info.crc32, info_owned.crc32);
                }
            }
            (Err(_), Err(_)) => {}
            (owned, slice) => {
                panic!("yenc::decode_owned ({owned:?}) and yenc::decode ({slice:?}) disagreed");
            }
        }
    });

    guard.finish();
}

// ---------------------------------------------------------------------------
// 3. NNTP framing & pipeline parser (`crates/transport/src/nntp.rs`)
// ---------------------------------------------------------------------------

pub fn fuzz_nntp(data: &[u8]) {
    if data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let mem_limit = data
        .len()
        .saturating_mul(16)
        .clamp(2 * MIB, LIGHT_MEMORY_LIMIT);
    let guard = MemoryGuard::start("nntp", mem_limit);

    thread_local! {
        static RT: tokio::runtime::Runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap_or_else(|err| panic!("failed to create tokio runtime: {err}"));
    }

    RT.with(|rt| {
        rt.block_on(async {
            if let Some(payload) = data.strip_prefix(b"FZNN") {
                // Exactness mode: dot-stuff arbitrary payload lines and assert byte-exact decode.
                let mut wire = b"200 ready\r\n200 reader\r\n222 body\r\n".to_vec();
                let mut expected = Vec::new();
                for line in payload.split(|&b| b == b'\n') {
                    let clean = line.strip_suffix(b"\r").unwrap_or(line);
                    if clean.starts_with(b".") {
                        wire.push(b'.');
                    }
                    wire.extend_from_slice(clean);
                    wire.extend_from_slice(b"\r\n");
                    expected.extend_from_slice(clean);
                    expected.extend_from_slice(b"\r\n");
                }
                wire.extend_from_slice(b".\r\n205 bye\r\n");
                let limit = expected.len().max(1);
                if let Ok(limits) = nntp::Limits::new(1, limit) {
                    let (client_io, mut server_io) = tokio::io::duplex(4096);
                    let server = async {
                        let _ = server_io.write_all(&wire).await;
                        let mut sink = [0u8; 256];
                        while server_io.read(&mut sink).await.unwrap_or(0) > 0 {}
                    };
                    let client = async {
                        let mut c = nntp::Client::connect(client_io, None, limits)
                            .await
                            .unwrap_or_else(|e| panic!("valid NNTP handshake failed: {e}"));
                        let replies = c
                            .pipeline(&[nntp::Request::Body("<msg@test>")])
                            .await
                            .unwrap_or_else(|e| panic!("valid NNTP body failed: {e}"));
                        assert_eq!(replies, vec![Ok(nntp::Response::Body(expected.clone()))]);
                        let _ = c.quit().await;
                    };
                    join(server, client).await;
                }
                return;
            }

            // Hostile server bytes mode: feed raw bytes to Client::connect + pipeline.
            let max_article = data.len().clamp(64, 256 * 1024);
            let Ok(limits) = nntp::Limits::new(4, max_article) else {
                return;
            };
            let (client_io, mut server_io) = tokio::io::duplex(1024);
            let server_bytes = data.to_vec();
            let server = async move {
                let mut pos = 0;
                while pos < server_bytes.len() {
                    let end = (pos + 257).min(server_bytes.len());
                    if server_io.write_all(&server_bytes[pos..end]).await.is_err() {
                        break;
                    }
                    pos = end;
                }
                let _ = server_io.shutdown().await;
            };
            let client = async {
                let use_creds = data.first().is_some_and(|&b| b & 1 == 1);
                let creds = if use_creds && data.len() >= 3 {
                    let user: String = data[1..]
                        .iter()
                        .take(8)
                        .map(|&b| char::from(b'a' + (b % 26)))
                        .collect();
                    let secret: String = data[2..]
                        .iter()
                        .take(8)
                        .map(|&b| char::from(b'a' + (b % 26)))
                        .collect();
                    nntp::Credentials::new(user, secret).ok()
                } else {
                    None
                };
                if let Ok(mut c) = nntp::Client::connect(client_io, creds.as_ref(), limits).await {
                    let reqs = [
                        nntp::Request::Stat("<a@test>"),
                        nntp::Request::Body("<b@test>"),
                        nntp::Request::Article("<c@test>"),
                    ];
                    if let Ok(replies) = c.pipeline(&reqs).await {
                        assert_eq!(replies.len(), reqs.len());
                        for reply in replies {
                            if let Ok(nntp::Response::Body(b) | nntp::Response::Article(b)) = reply
                            {
                                assert!(
                                    b.len() <= max_article,
                                    "NNTP article exceeded configured limit"
                                );
                            }
                        }
                    }
                    let _ = c.quit().await;
                }
            };
            join(server, client).await;
        });
    });

    guard.finish();
}

// ---------------------------------------------------------------------------
// 4. PAR2 parser, verifier, stripe verifier & repairer (`crates/par2`)
// ---------------------------------------------------------------------------

pub fn fuzz_par2(data: &[u8]) {
    if data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let guard = MemoryGuard::start("par2", WORKER_MEMORY_LIMIT);

    // Sub-mode A: fuzz untrusted Worker JSON RPC payloads (`VerificationJob`, `StripeJob`, `PartJob`).
    if let Some(json_bytes) = data.strip_prefix(b"FZJB") {
        let store = FuzzStore::new(512, 8 * MIB as u64, 8 * MIB as u64);
        store.insert_raw("_staging/fuzz/a", vec![0x5a; 4096]);
        let cancel = CancellationToken::new();
        if let Ok(job) = serde_json::from_slice::<VerificationJob>(json_bytes) {
            let _ = futures_executor::block_on(job.execute(&store, &cancel));
        }
        if let Ok(job) = serde_json::from_slice::<StripeJob>(json_bytes) {
            let _ = futures_executor::block_on(job.execute(&store, &cancel));
        }
        if let Ok(job) = serde_json::from_slice::<PartJob>(json_bytes) {
            let _ = futures_executor::block_on(job.execute(&store, &cancel));
        }
        store.assert_within_budget("par2-rpc", data.len());
        guard.finish();
        return;
    }

    // Sub-mode B: structured PAR2 ground-truth damage/repair oracle.
    if let Some(spec) = data.strip_prefix(b"FZOR") {
        fuzz_par2_oracle(spec);
        guard.finish();
        return;
    }

    // Sub-mode C: raw or checksum-repaired PAR2 volume(s).
    let repaired_storage;
    let payload: &[u8] = if let Some(inner) = data.strip_prefix(b"FZP2") {
        repaired_storage = builders::repair_par2_packets(inner);
        &repaired_storage
    } else {
        data
    };

    let volumes = split_multivolume(payload);
    for vol in &volumes {
        let _ = probe_set_id(vol);
    }

    let max_reads = (data.len() as u64)
        .saturating_mul(128)
        .clamp(4 * MIB as u64, 32 * MIB as u64);
    let max_writes = (data.len() as u64)
        .saturating_mul(64)
        .clamp(4 * MIB as u64, 32 * MIB as u64);
    let store = FuzzStore::new(4096, max_reads, max_writes);
    let cancel = CancellationToken::new();

    let _ = futures_executor::block_on(run_job(&store, &store, "par2", &cancel, async |job| {
        let mut staged_vols = Vec::with_capacity(volumes.len());
        for (i, vol) in volumes.iter().enumerate() {
            let art = job
                .stage(&format!("vol-{i}.par2"), stream::iter([Ok(vol.to_vec())]))
                .await?;
            staged_vols.push(art);
        }
        if let Some(first) = staged_vols.first() {
            let _ = RecoverySet::read_index(&store, first, &cancel).await;
        }
        let refs: Vec<&StagedArtifact> = staged_vols.iter().collect();
        if let Ok(set) = RecoverySet::read(&store, &refs, &cancel).await {
            let mut names = FileNames::default();
            let _ = names.claim(set.files());

            // Stage small candidate files for the first 4 described files (if length <= 64 KiB)
            // so verification & repair code paths execute without blowing test storage.
            let mut candidates: BTreeMap<Vec<u8>, StagedArtifact> = BTreeMap::new();
            for (i, file) in set.files().iter().take(4).enumerate() {
                if file.length <= 64 * 1024 {
                    let take_len = (file.length as usize).min(payload.len());
                    let mut content = payload[..take_len].to_vec();
                    if content.len() < file.length as usize && i % 2 == 0 {
                        content.resize(file.length as usize, (i as u8).wrapping_add(1));
                    }
                    let art = job
                        .stage(&format!("cand-{i}"), stream::iter([Ok(content)]))
                        .await?;
                    candidates.insert(file.name.clone(), art);
                }
            }

            // Exercise `File::checksum` and `RecoverySet::identify` (from #343) on bounded block sizes.
            if set.block_size() <= 16 * MIB as u64 {
                let targets: Vec<usize> = (0..set.files().len().min(4)).collect();
                for file in set.files().iter().take(4) {
                    if let Some(cs) = file.checksum(set.block_size()) {
                        assert_eq!(cs.length(), file.length);
                        let _ = cs.matches(file.length, 0);
                    }
                }
                if let Some(first_cand) = candidates.values().next() {
                    let mut budget = 2 * MIB as u64;
                    let _ = set
                        .identify(&store, first_cand, &targets, &mut budget, &cancel)
                        .await;
                }
            }

            let v_local = set
                .verify(&store, |name| candidates.get(name), &cancel)
                .await;
            let executor = InlineExecutor(&store);
            let v_parallel = set
                .verify_parallel(&executor, |name| candidates.get(name), &cancel)
                .await;

            if let (Ok(local), Ok(parallel)) = (&v_local, &v_parallel) {
                assert_eq!(local.files().len(), parallel.files().len());
                for (index, (a, b)) in local.files().iter().zip(parallel.files()).enumerate() {
                    assert_eq!(
                        a.complete, b.complete,
                        "verify vs verify_parallel complete mismatch"
                    );
                    assert_eq!(
                        a.blocks, b.blocks,
                        "verify vs verify_parallel blocks mismatch"
                    );
                    if a.complete {
                        let file = &set.files()[index];
                        let staged = candidates
                            .get(&file.name)
                            .unwrap_or_else(|| panic!("complete file had no candidate"));
                        let raw = store
                            .get(staged.key())
                            .unwrap_or_else(|| panic!("missing staged candidate"));
                        assert_eq!(raw.len() as u64, file.length);
                        assert_eq!(Md5::digest(&raw)[..], file.md5);
                        let p = raw.len().min(16 * 1024);
                        assert_eq!(Md5::digest(&raw[..p])[..], file.first_16k_md5);
                    }
                }
                if local.missing_blocks() > 0 && local.missing_blocks() <= set.recovery_slices() {
                    if let Ok(plan) = local.repair_plan(&store, &cancel).await {
                        let req: Vec<(usize, String)> = set
                            .files()
                            .iter()
                            .enumerate()
                            .take(set.recoverable_files().min(2))
                            .filter(|(i, f)| !local.files()[*i].complete && f.length <= 256 * 1024)
                            .map(|(i, _)| (i, format!("repaired-{i}")))
                            .collect();
                        if !req.is_empty() {
                            if let Ok(repaired) = plan
                                .stage_files(&executor, &store, job, &req, &cancel)
                                .await
                            {
                                for ((file_idx, _), art) in req.iter().zip(&repaired) {
                                    let file = &set.files()[*file_idx];
                                    let raw = store
                                        .get(art.key())
                                        .unwrap_or_else(|| panic!("missing repaired output"));
                                    assert_eq!(raw.len() as u64, file.length);
                                    assert_eq!(Md5::digest(&raw)[..], file.md5);
                                    let p = raw.len().min(16 * 1024);
                                    assert_eq!(Md5::digest(&raw[..p])[..], file.first_16k_md5);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }));

    store.assert_within_budget("par2", data.len());
    guard.finish();
}

fn fuzz_par2_oracle(spec: &[u8]) {
    const MAX_PAR2_BLOCKS: usize = 32_768;
    if spec.len() < 8 {
        return;
    }
    let mut block_size = (usize::from(spec[0] % 32) + 1) * 4;
    let file_count = usize::from(spec[1] % 3) + 1;
    let rec_count = usize::from(spec[2] % 6) + 1;
    let exp_base = u32::from(spec[3]);
    let damage_mask = spec[4];
    let body = &spec[5..];
    if body.is_empty() {
        return;
    }
    let chunk = (body.len() / file_count).max(1);
    let mut files_owned: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(file_count);
    for i in 0..file_count {
        let start = (i * chunk).min(body.len());
        let end = if i + 1 == file_count {
            body.len()
        } else {
            ((i + 1) * chunk).min(body.len())
        };
        if start < end {
            files_owned.push((format!("f{i}.bin").into_bytes(), body[start..end].to_vec()));
        }
    }
    if files_owned.is_empty() {
        return;
    }
    while files_owned
        .iter()
        .map(|(_, d)| d.len().div_ceil(block_size))
        .sum::<usize>()
        > MAX_PAR2_BLOCKS
    {
        block_size = block_size.saturating_mul(2);
    }
    let file_refs: Vec<(&[u8], &[u8])> = files_owned
        .iter()
        .map(|(n, d)| (n.as_slice(), d.as_slice()))
        .collect();
    let exps: Vec<u32> = (0..rec_count as u32).map(|i| exp_base + i).collect();
    let (index_vol, rec_vol) = builders::build_par2_set(&file_refs, block_size, &exps);

    let store = FuzzStore::new(4096, 16 * MIB as u64, 16 * MIB as u64);
    let cancel = CancellationToken::new();
    futures_executor::block_on(run_job(
        &store,
        &store,
        "par2-oracle",
        &cancel,
        async |job| {
            let idx_art = job.stage("set.par2", stream::iter([Ok(index_vol)])).await?;
            let rec_art = job
                .stage("set.vol.par2", stream::iter([Ok(rec_vol)]))
                .await?;
            let vols = [&idx_art, &rec_art];
            let set = RecoverySet::read(&store, &vols, &cancel)
                .await
                .unwrap_or_else(|e| panic!("valid built PAR2 failed to read: {e}"));

            // Apply fuzzer-driven damage to copies of files.
            let mut staged: BTreeMap<Vec<u8>, StagedArtifact> = BTreeMap::new();
            for (i, (name, orig)) in files_owned.iter().enumerate() {
                let mode = (damage_mask >> (i * 2)) & 0b11;
                match mode {
                    0 => {
                        // Intact
                        let a = job
                            .stage(&format!("in-{i}"), stream::iter([Ok(orig.clone())]))
                            .await?;
                        staged.insert(name.clone(), a);
                    }
                    1 => {
                        // Flip 1 byte in first block
                        let mut damaged = orig.clone();
                        damaged[0] ^= 0xff;
                        let a = job
                            .stage(&format!("in-{i}"), stream::iter([Ok(damaged)]))
                            .await?;
                        staged.insert(name.clone(), a);
                    }
                    2 => {
                        // Truncate
                        let mut damaged = orig.clone();
                        damaged.truncate(orig.len() / 2);
                        let a = job
                            .stage(&format!("in-{i}"), stream::iter([Ok(damaged)]))
                            .await?;
                        staged.insert(name.clone(), a);
                    }
                    _ => {
                        // Missing completely
                    }
                }
            }

            let executor = InlineExecutor(&store);
            let v_local = set
                .verify(&store, |name| staged.get(name), &cancel)
                .await
                .unwrap_or_else(|e| panic!("verify failed on valid set: {e}"));
            let v_par = set
                .verify_parallel(&executor, |name| staged.get(name), &cancel)
                .await
                .unwrap_or_else(|e| panic!("verify_parallel failed on valid set: {e}"));
            for (a, b) in v_local.files().iter().zip(v_par.files()) {
                assert_eq!(a.complete, b.complete);
                assert_eq!(a.blocks, b.blocks);
            }

            let missing = v_local.missing_blocks();
            if missing == 0 {
                for (idx, file) in set.files().iter().enumerate() {
                    assert!(v_local.files()[idx].complete);
                    let orig = files_owned
                        .iter()
                        .find(|(n, _)| n == &file.name)
                        .map(|(_, d)| d.as_slice())
                        .unwrap_or_else(|| panic!("unknown file in set"));
                    let got = store
                        .get(
                            staged
                                .get(&file.name)
                                .unwrap_or_else(|| panic!("missing"))
                                .key(),
                        )
                        .unwrap_or_else(|| panic!("missing bytes"));
                    assert_eq!(
                        got.as_slice(),
                        orig,
                        "complete file differed from ground truth"
                    );
                }
            } else if missing <= rec_count {
                let plan = v_local
                    .repair_plan(&store, &cancel)
                    .await
                    .unwrap_or_else(|e| panic!("sufficient PAR2 repair_plan failed: {e}"));
                let req: Vec<(usize, String)> = set
                    .files()
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| !v_local.files()[*i].complete)
                    .map(|(i, _)| (i, format!("fixed-{i}")))
                    .collect();
                let fixed = plan
                    .stage_files(&executor, &store, job, &req, &cancel)
                    .await
                    .unwrap_or_else(|e| panic!("sufficient PAR2 stage_files failed: {e}"));
                for ((file_idx, _), art) in req.iter().zip(&fixed) {
                    let file = &set.files()[*file_idx];
                    let orig = files_owned
                        .iter()
                        .find(|(n, _)| n == &file.name)
                        .map(|(_, d)| d.as_slice())
                        .unwrap_or_else(|| panic!("unknown file"));
                    let got = store
                        .get(art.key())
                        .unwrap_or_else(|| panic!("missing repaired file"));
                    assert_eq!(
                        got.as_slice(),
                        orig,
                        "PAR2 repaired file differed from ground truth!"
                    );
                }
            } else {
                assert!(
                v_local.repair_plan(&store, &cancel).await.is_err(),
                "repair_plan succeeded with insufficient recovery blocks ({missing} > {rec_count})"
            );
            }
            Ok(())
        },
    ))
    .unwrap_or_else(|e| panic!("run_job failed in par2 oracle: {e}"));
    store.assert_within_budget("par2-oracle", spec.len());
}

// ---------------------------------------------------------------------------
// 5-8. Archive parsers (`crates/unpack` + vendored unrar/sevenz/lzma/zip/tar)
// ---------------------------------------------------------------------------

struct DecodedSummary {
    members: Vec<(String, u64, u32)>,
}

fn fuzz_archive_common(
    target: &'static str,
    data: &[u8],
    volumes: &[&[u8]],
    password: Option<&str>,
    use_pool: bool,
    expected_format: Format,
) {
    if volumes.is_empty() || volumes.iter().any(|v| v.is_empty()) {
        return;
    }
    let total_input: u64 = volumes.iter().map(|v| v.len() as u64).sum();
    if total_input > MAX_FUZZ_INPUT as u64 {
        return;
    }

    let guard = MemoryGuard::start(target, WORKER_MEMORY_LIMIT);

    // Exercise single-volume index_bundle intake path as well.
    if volumes.len() == 1 && is_index_bundle(volumes[0]) {
        if let Ok(Some(entries)) = futures_executor::block_on(index_bundle(
            volumes[0],
            password.map(str::to_owned),
            16,
            64 * 1024,
            256 * 1024,
        )) {
            let mut sum = 0usize;
            for (name, bytes) in &entries {
                assert!(!name.is_empty() && name.to_ascii_lowercase().ends_with(".nzb"));
                assert!(!bytes.is_empty() && bytes.len() <= 64 * 1024);
                sum += bytes.len();
            }
            assert!(sum <= 256 * 1024);
        }
    }

    let max_read_calls = (total_input as usize / 64).clamp(512, 8192);
    let max_read_bytes = total_input
        .saturating_mul(128)
        .clamp(4 * MIB as u64, 32 * MIB as u64);

    let store = FuzzStore::new(max_read_calls, max_read_bytes, 4 * MIB as u64);
    let cancel = CancellationToken::new();
    let pool = FuzzWindowPool::new(256 * 1024, 16, expected_format == Format::Rar);

    let _ = futures_executor::block_on(run_job(&store, &store, target, &cancel, async |job| {
        let mut staged = Vec::with_capacity(volumes.len());
        for (i, vol) in volumes.iter().enumerate() {
            let art = job
                .stage(&format!("vol-{i}"), stream::iter([Ok(vol.to_vec())]))
                .await?;
            staged.push(art);
        }
        let refs: Vec<&StagedArtifact> = staged.iter().collect();

        // Format-specific auxiliary parsers.
        let mut stored_zip_layout = None;
        match expected_format {
            Format::Rar => {
                let _ = opaque_rar_sets(&store, &refs, &cancel).await;
                if let Ok(Some(member)) = large_rar5_member(&store, &refs, &cancel).await {
                    let mut budget = 0usize;
                    let first = nzb_unpack::decode_rar5_range(
                        &store,
                        &cancel,
                        &pool,
                        member.clone(),
                        None,
                        async |chunk| {
                            budget = budget.saturating_add(chunk.len());
                            if budget > 512 * 1024 {
                                Err(UnpackError::Invalid("fuzz slice budget"))
                            } else {
                                Ok(())
                            }
                        },
                    )
                    .await;
                    if let Ok(progress) = first {
                        if !progress.finished() {
                            if let Ok(encoded) = serde_json::to_vec(&progress) {
                                if let Ok(resumed) =
                                    serde_json::from_slice::<nzb_unpack::Rar5Progress>(&encoded)
                                {
                                    let _ = nzb_unpack::decode_rar5_range(
                                        &store,
                                        &cancel,
                                        &pool,
                                        member,
                                        Some(resumed),
                                        async |_| Err(UnpackError::Invalid("stop after resume")),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                }
            }
            Format::SevenZip => {
                let _ = catalog_paths(&store, &refs, &cancel).await;
            }
            Format::Zip => {
                let cat = catalog_paths(&store, &refs, &cancel).await;
                let stored = stored_zip(&store, &refs, "out", &cancel).await;
                if let Ok(Some(layout)) = stored {
                    for member in &layout.members {
                        assert_safe_relative_path(&member.path);
                        let _ = stored_member_crc(&store, &layout, member, |_| None, &cancel).await;
                    }
                    if let Ok(paths) = &cat {
                        assert_eq!(paths.len(), layout.members.len());
                    }
                    stored_zip_layout = Some(layout);
                }
            }
            Format::Tar => {}
        }

        // Stream decode into a zero-retention verifier sink so memory tracks decoder state
        // accurately while checking path safety, declared length, and output proportionality.
        // Record the actual format detected by `decode_outputs` so the TAR uncompressed-size
        // invariant only applies to TAR inputs and does not falsely fire on compressed ZIPs.
        let total_emitted = Cell::new(0u64);
        let output_exceeded = Cell::new(false);
        let detected_format = Cell::new(None);
        let decode_res = if use_pool {
            decode_outputs(
                &store,
                &refs,
                "out",
                |fmt| {
                    detected_format.set(Some(fmt));
                    password.map(str::to_owned)
                },
                &cancel,
                Some(&pool),
                async |key: &str, declared_size: u64, mut stream| {
                    let max_output_bytes = if detected_format.get() == Some(Format::Tar) {
                        total_input
                    } else {
                        4 * MIB as u64
                    };
                    stream_verify_entry(
                        key,
                        declared_size,
                        &mut stream,
                        &total_emitted,
                        max_output_bytes,
                        &output_exceeded,
                    )
                    .await
                },
            )
            .await
        } else {
            decode_outputs(
                &store,
                &refs,
                "out",
                |fmt| {
                    detected_format.set(Some(fmt));
                    password.map(str::to_owned)
                },
                &cancel,
                None::<&()>,
                async |key: &str, declared_size: u64, mut stream| {
                    let max_output_bytes = if detected_format.get() == Some(Format::Tar) {
                        total_input
                    } else {
                        4 * MIB as u64
                    };
                    stream_verify_entry(
                        key,
                        declared_size,
                        &mut stream,
                        &total_emitted,
                        max_output_bytes,
                        &output_exceeded,
                    )
                    .await
                },
            )
            .await
        };

        if detected_format.get() == Some(Format::Tar) {
            assert!(
                !output_exceeded.get(),
                "{target}: uncompressed TAR output exceeded archive size ({total_input} bytes)"
            );
        }

        if let Ok(members) = &decode_res {
            let summary = DecodedSummary {
                members: members
                    .iter()
                    .map(|(path, (size, crc))| (path.clone(), *size, *crc))
                    .collect(),
            };
            let mut seen = BTreeSet::new();
            let path_refs: Vec<&str> = summary
                .members
                .iter()
                .map(|(p, _, _)| {
                    assert_safe_relative_path(p);
                    assert!(
                        seen.insert(p.as_str()),
                        "{target}: duplicate output path {p:?}"
                    );
                    p.as_str()
                })
                .collect();
            let pub_paths = publication_paths("out", &path_refs).unwrap_or_else(|e| {
                panic!("{target}: publication_paths failed on valid decoded paths: {e}")
            });
            let mut pub_seen = BTreeSet::new();
            for (idx, dest_key) in &pub_paths {
                assert!(*idx < path_refs.len());
                assert_safe_relative_path(dest_key);
                assert!(
                    pub_seen.insert(dest_key.as_str()),
                    "{target}: publication_paths produced duplicate key {dest_key:?}"
                );
            }

            // Cross-check verify_archive agrees with decode_outputs on valid archives.
            if !use_pool {
                verify_archive(
                    &store,
                    &refs,
                    |_| password.map(str::to_owned),
                    &cancel,
                    None::<&()>,
                )
                .await
                .unwrap_or_else(|err| {
                    panic!("{target}: decode_outputs succeeded but verify_archive failed: {err}")
                });
            }

            // For stored ZIPs, stored_zip + stored_member_crc must match decoded CRC-32 exactly.
            if let Some(layout) = stored_zip_layout {
                assert_eq!(layout.members.len(), summary.members.len());
                for (stored_m, (dec_path, dec_size, dec_crc)) in
                    layout.members.iter().zip(&summary.members)
                {
                    assert_eq!(&stored_m.path, dec_path);
                    assert_eq!(stored_m.size, *dec_size);
                    let computed = stored_member_crc(&store, &layout, stored_m, |_| None, &cancel)
                        .await
                        .unwrap_or_else(|e| panic!("stored_member_crc failed: {e}"));
                    assert_eq!(computed, *dec_crc);
                    assert_eq!(computed, stored_m.crc32);
                }
            }
        }
        Ok(())
    }));

    assert_eq!(
        store.pending_uploads(),
        0,
        "{target}: leaked pending upload"
    );
    assert_eq!(
        store.pending_records(),
        0,
        "{target}: leaked cleanup record"
    );
    assert!(
        store.staging_keys().is_empty(),
        "{target}: leaked staging objects: {:?}",
        store.staging_keys()
    );
    store.assert_within_budget(target, data.len());
    guard.finish();
}

async fn stream_verify_entry(
    key: &str,
    declared_size: u64,
    stream: &mut nzb_storage::ByteStream<'_>,
    total_emitted: &Cell<u64>,
    max_output_bytes: u64,
    output_exceeded: &Cell<bool>,
) -> nzb_unpack::Result<(u64, u32)> {
    assert_safe_relative_path(key);
    let mut crc = crc32fast::Hasher::new();
    let mut written = 0u64;
    while let Some(chunk) = stream.next().await {
        let bytes = chunk?;
        written = written.saturating_add(bytes.len() as u64);
        let next_total = total_emitted.get().saturating_add(bytes.len() as u64);
        total_emitted.set(next_total);
        if next_total > max_output_bytes {
            output_exceeded.set(true);
            return Err(UnpackError::Invalid("output exceeded fuzz budget"));
        }
        crc.update(&bytes);
    }
    if written != declared_size {
        return Err(UnpackError::Invalid("decoded entry size mismatch"));
    }
    Ok((written, crc.finalize()))
}

pub fn fuzz_rar(data: &[u8]) {
    if data.is_empty() || data.len() > MAX_FUZZ_INPUT {
        return;
    }
    if let Some(rest) = data.strip_prefix(b"FZRR") {
        let repaired = builders::repair_rar_crcs(rest);
        fuzz_archive_common(
            "rar",
            data,
            &[&repaired],
            Some("fixture-pass"),
            false,
            Format::Rar,
        );
        return;
    }
    if let Some(json_bytes) = data.strip_prefix(b"FZMP") {
        fuzz_rar5_rpc(data.len(), json_bytes);
        return;
    }
    if let Some(rest) = data.strip_prefix(b"FZST") {
        fuzz_rar_streaming(data, rest);
        return;
    }
    let (use_pool, pass, body) = if let Some(rest) = data.strip_prefix(b"FZPW") {
        (false, Some("fixture-pass"), rest)
    } else if let Some(rest) = data.strip_prefix(b"FZPG") {
        (true, None, rest)
    } else {
        (false, Some("fixture-pass"), data)
    };
    let volumes = split_multivolume(body);
    fuzz_archive_common("rar", data, &volumes, pass, use_pool, Format::Rar);
}

struct FuzzVolumeSource {
    staged: RefCell<Vec<Option<StagedArtifact>>>,
    count: usize,
}

impl FuzzVolumeSource {
    fn new(staged: Vec<StagedArtifact>) -> Self {
        let count = staged.len();
        Self {
            staged: RefCell::new(staged.into_iter().map(Some).collect()),
            count,
        }
    }
}

impl nzb_unpack::VolumeSource for FuzzVolumeSource {
    fn volume_count(&self) -> usize {
        self.count
    }

    async fn volume(&self, index: usize) -> nzb_unpack::Result<StagedArtifact> {
        self.staged
            .borrow_mut()
            .get_mut(index)
            .and_then(Option::take)
            .ok_or(UnpackError::Invalid("missing streaming volume"))
    }
}

fn fuzz_rar5_rpc(raw_len: usize, json_bytes: &[u8]) {
    let guard = MemoryGuard::start("rar5-rpc", WORKER_MEMORY_LIMIT);
    let store = FuzzStore::new(512, 8 * MIB as u64, 4 * MIB as u64);
    store.insert_raw("_staging/fuzz/vol0", vec![0x5a; 4096]);
    let cancel = CancellationToken::new();
    let pool = FuzzWindowPool::new(256 * 1024, 16, true);
    if let Ok((member, progress)) = serde_json::from_slice::<(
        nzb_unpack::Rar5Member,
        Option<nzb_unpack::Rar5Progress>,
    )>(json_bytes)
    {
        let _ = member.volume_count();
        let _ = member.is_prefix();
        let _ = member.can_decode(progress.as_ref());
        let mut emitted = 0usize;
        let _ = futures_executor::block_on(nzb_unpack::decode_rar5_range(
            &store,
            &cancel,
            &pool,
            member,
            progress,
            async |chunk| {
                emitted = emitted.saturating_add(chunk.len());
                if emitted > 512 * 1024 {
                    Err(UnpackError::Invalid("fuzz rpc output cap"))
                } else {
                    Ok(())
                }
            },
        ));
    }
    store.assert_within_budget("rar5-rpc", raw_len);
    guard.finish();
}

fn fuzz_rar_streaming(raw: &[u8], body: &[u8]) {
    let volumes = split_multivolume(body);
    if volumes.is_empty() || volumes.iter().any(|v| v.is_empty()) {
        return;
    }
    let guard = MemoryGuard::start("rar-streaming", WORKER_MEMORY_LIMIT);
    let store = FuzzStore::new(4096, 16 * MIB as u64, 8 * MIB as u64);
    let cancel = CancellationToken::new();
    let pool = FuzzWindowPool::new(256 * 1024, 16, true);
    let _ = futures_executor::block_on(run_job(&store, &store, "rar-st", &cancel, async |job| {
        let mut staged_cat = Vec::with_capacity(volumes.len());
        let mut staged_dec = Vec::with_capacity(volumes.len());
        for (i, vol) in volumes.iter().enumerate() {
            let a = job
                .stage(&format!("cat-{i}"), stream::iter([Ok(vol.to_vec())]))
                .await?;
            let b = job
                .stage(&format!("dec-{i}"), stream::iter([Ok(vol.to_vec())]))
                .await?;
            staged_cat.push(a);
            staged_dec.push(b);
        }
        let cat_source = FuzzVolumeSource::new(staged_cat);
        let _ = nzb_unpack::stream_rar5_catalog(&store, &cat_source, &cancel, async |member| {
            let _ = member.volume_count();
            let _ = member.is_prefix();
            let _ = member.can_decode(None);
            Ok(true)
        })
        .await;
        let dec_source = FuzzVolumeSource::new(staged_dec);
        if let Ok(entries) = nzb_unpack::stage_streaming_rar(
            &store,
            job,
            &dec_source,
            "out",
            Some("fixture-pass".to_owned()),
            &cancel,
            &pool,
        )
        .await
        {
            for (path, _) in &entries {
                assert_safe_relative_path(path);
            }
        }
        Ok(())
    }));
    if let Some(reason) = store.budget_violation() {
        assert_eq!(
            reason, "write bytes exceeded",
            "rar-streaming: work budget violated ({reason}) on {}-byte input: read_calls={}, read_bytes={}",
            raw.len(),
            store.read_calls(),
            store.read_bytes(),
        );
    }
    guard.finish();
}

pub fn fuzz_sevenz(data: &[u8]) {
    if data.is_empty() || data.len() > MAX_FUZZ_INPUT {
        return;
    }
    if let Some(rest) = data.strip_prefix(b"FZS7") {
        let repaired = builders::repair_sevenz_crcs(rest);
        fuzz_archive_common(
            "sevenz",
            data,
            &[&repaired],
            Some("fixture-pass"),
            false,
            Format::SevenZip,
        );
        return;
    }
    let (use_pool, pass, body) = if let Some(rest) = data.strip_prefix(b"FZPG") {
        (true, Some("fixture-pass"), rest)
    } else {
        (false, Some("fixture-pass"), data)
    };
    let volumes = split_multivolume(body);
    fuzz_archive_common("sevenz", data, &volumes, pass, use_pool, Format::SevenZip);
}

pub fn fuzz_zip(data: &[u8]) {
    if data.is_empty() || data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let volumes = split_multivolume(data);
    fuzz_archive_common(
        "zip",
        data,
        &volumes,
        Some("fixture-pass"),
        false,
        Format::Zip,
    );
}

pub fn fuzz_tar(data: &[u8]) {
    if data.is_empty() || data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let repaired;
    let body: &[u8] = if let Some(inner) = data.strip_prefix(b"FZTR") {
        repaired = builders::repair_tar_checksums(inner);
        &repaired
    } else {
        data
    };
    fuzz_archive_common("tar", data, &[body], None, false, Format::Tar);
}

// ---------------------------------------------------------------------------
// 9. Whole path: NZB -> yEnc -> staging -> PAR2 verify/repair -> unpack -> publish
// ---------------------------------------------------------------------------

pub fn fuzz_pipeline(data: &[u8]) {
    if data.is_empty() || data.len() > MAX_FUZZ_INPUT {
        return;
    }
    let guard = MemoryGuard::start("pipeline", WORKER_MEMORY_LIMIT);

    if let Some(spec) = data.strip_prefix(b"FZEO") {
        fuzz_pipeline_oracle(spec);
        guard.finish();
        return;
    }

    // Hostile raw end-to-end mode:
    // Record layout (or raw fallback): chunks delimited by `b"\n--FZN--\n"`:
    //   chunk 0: NZB XML
    //   chunks 1..: raw yEnc article payloads mapped in order to NZB segments.
    let mut parts = split_delimiter(data, b"\n--FZN--\n");
    let nzb_bytes = parts.next().unwrap_or(data);
    let Ok(nzb_xml) = std::str::from_utf8(nzb_bytes) else {
        guard.finish();
        return;
    };
    let Ok(doc) = NzbDocument::parse(nzb_xml) else {
        guard.finish();
        return;
    };
    let articles: Vec<&[u8]> = parts.take(64).collect();
    if articles.is_empty() {
        guard.finish();
        return;
    }

    let store = FuzzStore::new(4096, 16 * MIB as u64, 16 * MIB as u64);
    let cancel = CancellationToken::new();
    let dest = Destination::<_, FuzzStore>::R2(&store);

    let _ = futures_executor::block_on(run_job(&store, &store, "pipeline", &cancel, async |job| {
        let mut assembled: Vec<(Vec<u8>, StagedArtifact)> = Vec::new();
        let mut art_cursor = 0usize;
        for (file_idx, file) in doc.files().iter().take(16).enumerate() {
            let mut decoded_name: Option<Vec<u8>> = None;
            let mut file_bytes: Vec<u8> = Vec::new();
            for _seg in file.segments().iter().take(16) {
                if art_cursor >= articles.len() {
                    break;
                }
                let raw_article = articles[art_cursor];
                art_cursor += 1;
                if let Some(begin) = yenc::begin(raw_article) {
                    if decoded_name.is_none() {
                        decoded_name = begin.filename().map(<[u8]>::to_vec);
                    }
                    if let Ok((chunk, info)) = begin.decode_owned() {
                        let end = info.offset.saturating_add(chunk.len() as u64);
                        if end <= 256 * 1024 {
                            let end = end as usize;
                            if file_bytes.len() < end {
                                file_bytes.resize(end, 0);
                            }
                            let start = info.offset as usize;
                            file_bytes[start..start + chunk.len()].copy_from_slice(&chunk);
                        }
                    }
                }
            }
            let name = decoded_name
                .or_else(|| file.filename_hint().map(|s| s.as_bytes().to_vec()))
                .unwrap_or_else(|| format!("file-{file_idx}.bin").into_bytes());
            if !file_bytes.is_empty() {
                let staged = job
                    .stage(&format!("dl-{file_idx}"), stream::iter([Ok(file_bytes)]))
                    .await?;
                assembled.push((name, staged));
            }
        }
        if assembled.is_empty() {
            return Ok(());
        }

        let mut downloaded: BTreeMap<&[u8], &StagedArtifact> = BTreeMap::new();
        let mut parity: Vec<&StagedArtifact> = Vec::new();
        let mut archive_names: Vec<&[u8]> = Vec::new();
        for (name, art) in &assembled {
            downloaded.insert(name.as_slice(), art);
            let is_par2 = std::str::from_utf8(name)
                .ok()
                .and_then(parity_name)
                .is_some()
                || store
                    .get(art.key())
                    .is_some_and(|b| probe_set_id(&b).is_some());
            if is_par2 {
                parity.push(art);
            } else {
                archive_names.push(name.as_slice());
            }
        }
        if archive_names.is_empty() {
            return Ok(());
        }
        let group = ArchiveGroup {
            downloaded,
            parity: &parity,
            archive_names: &archive_names,
            output_prefix: "dest",
        };
        let result = unpack_group(
            &store,
            job,
            &group,
            &InlineExecutor(&store),
            &dest,
            |_| Some("fixture-pass".to_owned()),
            &cancel,
        )
        .await;
        let published = store.published();
        match result {
            Ok(count) => {
                assert_eq!(
                    published.len(),
                    count,
                    "published file count disagreed with unpack_group"
                );
                for key in published.keys() {
                    assert_safe_relative_path(key);
                    assert!(
                        key.starts_with("dest/"),
                        "published key escaped output_prefix: {key:?}"
                    );
                }
            }
            Err(_) => {
                assert!(
                    published.is_empty(),
                    "failed unpack_group left partial published files: {:?}",
                    published.keys().collect::<Vec<_>>()
                );
            }
        }
        Ok(())
    }));

    assert_eq!(store.pending_uploads(), 0, "pipeline leaked pending upload");
    assert_eq!(store.pending_records(), 0, "pipeline leaked cleanup record");
    assert!(
        store.staging_keys().is_empty(),
        "pipeline leaked staging objects"
    );
    store.assert_within_budget("pipeline", data.len());
    guard.finish();
}

/// Structured end-to-end exact-or-refused oracle:
/// Builds ground-truth payload -> archive (TAR / stored ZIP / deflated ZIP) -> PAR2 set ->
/// yEnc segments -> NZB XML -> applies fuzzer-directed corruption/drops -> runs full
/// NZB -> yEnc -> staging -> PAR2 verify+repair -> unpack -> publish pipeline ->
/// asserts every published file matches ground truth byte-for-byte, or 0 files on error!
fn fuzz_pipeline_oracle(spec: &[u8]) {
    if spec.len() < 8 {
        return;
    }
    let format_sel = spec[0] % 3;
    let damage_mode = spec[1] % 6;
    let corrupt_pos = usize::from(spec[2]);
    let block_size = (usize::from(spec[3] % 8) + 1) * 16;
    let rec_blocks = usize::from(spec[4] % 4) + 1;
    let payload = &spec[5..];
    if payload.is_empty() {
        return;
    }

    let archive_name: &str;
    let archive_bytes: Vec<u8> = match format_sel {
        0 => {
            archive_name = "release.tar";
            builders::build_tar_archive(&[("payload.bin", payload)])
        }
        1 => {
            archive_name = "release.zip";
            let Some(z) = builders::build_zip_archive(&[("payload.bin", payload)], false) else {
                return;
            };
            z
        }
        _ => {
            archive_name = "release.zip";
            let Some(z) = builders::build_zip_archive(&[("payload.bin", payload)], true) else {
                return;
            };
            z
        }
    };

    let exps: Vec<u32> = (0..rec_blocks as u32).collect();
    let (par2_idx, par2_rec) = builders::build_par2_set(
        &[(archive_name.as_bytes(), &archive_bytes)],
        block_size,
        &exps,
    );

    // Split archive into 2 yEnc segments and build NZB XML.
    let mid = (archive_bytes.len() / 2).max(1);
    let mut art_archive_1 = builders::encode_yenc(
        archive_name,
        &archive_bytes[..mid],
        Some((1, 2, 1, archive_bytes.len() as u64)),
    );
    let art_archive_2 = if mid < archive_bytes.len() {
        Some(builders::encode_yenc(
            archive_name,
            &archive_bytes[mid..],
            Some((2, 2, mid as u64 + 1, archive_bytes.len() as u64)),
        ))
    } else {
        None
    };
    let mut art_par2_idx = builders::encode_yenc("release.par2", &par2_idx, None);
    let art_par2_rec = builders::encode_yenc("release.vol0+4.par2", &par2_rec, None);

    // Apply hostile corruption based on fuzzer bits.
    let drop_seg1 = match damage_mode {
        0 => false, // clean
        1 => true,  // drop segment 1 (missing first half, PAR2 may repair)
        2 => {
            // Corrupt yEnc body -> yEnc CRC fails, leaving segment missing
            if art_archive_1.len() > 80 {
                let p = 60 + (corrupt_pos % (art_archive_1.len() - 70));
                art_archive_1[p] ^= 0x55;
            }
            false
        }
        3 => {
            // Corrupt raw archive bytes BEFORE yEnc encoding (valid yEnc, corrupt archive!)
            let mut bad_seg = archive_bytes[..mid].to_vec();
            let p = corrupt_pos % bad_seg.len();
            bad_seg[p] ^= 0x7f;
            art_archive_1 = builders::encode_yenc(
                archive_name,
                &bad_seg,
                Some((1, 2, 1, archive_bytes.len() as u64)),
            );
            false
        }
        4 => {
            // Corrupt PAR2 index AND archive segment 1
            if art_par2_idx.len() > 80 {
                let p = 50 + (corrupt_pos % (art_par2_idx.len() - 60));
                art_par2_idx[p] ^= 0xff;
            }
            let mut bad_seg = archive_bytes[..mid].to_vec();
            let p = corrupt_pos % bad_seg.len();
            bad_seg[p] ^= 0x33;
            art_archive_1 = builders::encode_yenc(
                archive_name,
                &bad_seg,
                Some((1, 2, 1, archive_bytes.len() as u64)),
            );
            false
        }
        _ => {
            // Corrupt only PAR2 index while archive is intact
            if !art_par2_idx.is_empty() {
                let p = corrupt_pos % art_par2_idx.len();
                art_par2_idx[p] ^= 0xff;
            }
            false
        }
    };

    let seg2_xml = if art_archive_2.is_some() {
        format!(
            "<segment bytes=\"{}\" number=\"2\">arch2@fuzz.invalid</segment>",
            archive_bytes.len() - mid
        )
    } else {
        String::new()
    };
    let nzb_xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <nzb xmlns=\"http://www.newzbin.com/DTD/2003/nzb\">\
           <file poster=\"f@fuzz.invalid\" date=\"1700000000\" subject=\"&quot;{archive_name}&quot; yEnc (1/2)\">\
             <groups><group>alt.binaries.fuzz</group></groups>\
             <segments>\
               <segment bytes=\"{mid}\" number=\"1\">arch1@fuzz.invalid</segment>\
               {seg2_xml}\
             </segments>\
           </file>\
           <file poster=\"f@fuzz.invalid\" date=\"1700000000\" subject=\"&quot;release.par2&quot; yEnc (1/1)\">\
             <groups><group>alt.binaries.fuzz</group></groups>\
             <segments><segment bytes=\"{}\" number=\"1\">par1@fuzz.invalid</segment></segments>\
           </file>\
           <file poster=\"f@fuzz.invalid\" date=\"1700000000\" subject=\"&quot;release.vol0+4.par2&quot; yEnc (1/1)\">\
             <groups><group>alt.binaries.fuzz</group></groups>\
             <segments><segment bytes=\"{}\" number=\"1\">par2@fuzz.invalid</segment></segments>\
           </file>\
         </nzb>",
        par2_idx.len(),
        par2_rec.len()
    );

    let doc =
        NzbDocument::parse(&nzb_xml).unwrap_or_else(|e| panic!("oracle NZB failed to parse: {e}"));
    assert_eq!(doc.files().len(), 3);

    let mut wire_map: BTreeMap<&str, &[u8]> = BTreeMap::new();
    if !drop_seg1 {
        wire_map.insert("<arch1@fuzz.invalid>", &art_archive_1);
    }
    if let Some(ref seg2) = art_archive_2 {
        wire_map.insert("<arch2@fuzz.invalid>", seg2);
    }
    wire_map.insert("<par1@fuzz.invalid>", &art_par2_idx);
    wire_map.insert("<par2@fuzz.invalid>", &art_par2_rec);

    let store = FuzzStore::new(4096, 16 * MIB as u64, 16 * MIB as u64);
    let cancel = CancellationToken::new();
    let dest = Destination::<_, FuzzStore>::R2(&store);

    futures_executor::block_on(run_job(
        &store,
        &store,
        "pipeline-oracle",
        &cancel,
        async |job| {
            let mut assembled: Vec<(Vec<u8>, StagedArtifact)> = Vec::new();
            for (i, file) in doc.files().iter().enumerate() {
                let mut name: Option<Vec<u8>> = None;
                let mut buf: Vec<u8> = Vec::new();
                let mut any_decoded = false;
                for seg in file.segments() {
                    if let Some(&raw) = wire_map.get(seg.message_id.as_str()) {
                        if let Some(begin) = yenc::begin(raw) {
                            if name.is_none() {
                                name = begin.filename().map(<[u8]>::to_vec);
                            }
                            if let Ok((chunk, info)) = begin.decode_owned() {
                                let target_len = info.file_size as usize;
                                if buf.len() < target_len {
                                    buf.resize(target_len, 0);
                                }
                                let start = info.offset as usize;
                                buf[start..start + chunk.len()].copy_from_slice(&chunk);
                                any_decoded = true;
                            }
                        }
                    }
                }
                if any_decoded {
                    let final_name = name
                        .or_else(|| file.filename_hint().map(|s| s.as_bytes().to_vec()))
                        .unwrap_or_else(|| format!("file-{i}").into_bytes());
                    let art = job
                        .stage(&format!("dl-{i}"), stream::iter([Ok(buf)]))
                        .await?;
                    assembled.push((final_name, art));
                }
            }

            let mut downloaded: BTreeMap<&[u8], &StagedArtifact> = BTreeMap::new();
            let mut parity: Vec<&StagedArtifact> = Vec::new();
            for (name, art) in &assembled {
                downloaded.insert(name.as_slice(), art);
                if std::str::from_utf8(name)
                    .ok()
                    .and_then(parity_name)
                    .is_some()
                {
                    parity.push(art);
                }
            }
            let arch_names = [archive_name.as_bytes()];
            let group = ArchiveGroup {
                downloaded,
                parity: &parity,
                archive_names: &arch_names,
                output_prefix: "dest",
            };
            let res = unpack_group(
                &store,
                job,
                &group,
                &InlineExecutor(&store),
                &dest,
                |_| None,
                &cancel,
            )
            .await;

            let published = store.published();
            match res {
                Ok(count) => {
                    assert_eq!(count, 1, "expected 1 published file, got {count}");
                    assert_eq!(published.len(), 1);
                    let (key, bytes) = published
                        .iter()
                        .next()
                        .unwrap_or_else(|| panic!("missing published file"));
                    assert_eq!(key, "dest/payload.bin");
                    assert_eq!(
                        bytes.as_slice(),
                        payload,
                        "WRONG FILE PUBLISHED! format={format_sel} damage_mode={damage_mode}"
                    );
                }
                Err(_) => {
                    assert!(
                        published.is_empty(),
                        "refused pipeline published partial files: {:?}",
                        published.keys().collect::<Vec<_>>()
                    );
                    // On clean mode (damage_mode == 0), pipeline MUST succeed!
                    assert_ne!(
                        damage_mode, 0,
                        "clean end-to-end pipeline unexpectedly refused valid archive"
                    );
                }
            }
            Ok(())
        },
    ))
    .unwrap_or_else(|e| panic!("run_job failed in pipeline oracle: {e}"));

    assert_eq!(store.pending_uploads(), 0);
    assert_eq!(store.pending_records(), 0);
    assert!(store.staging_keys().is_empty());
    store.assert_within_budget("pipeline-oracle", spec.len());
}

fn split_delimiter<'a>(mut data: &'a [u8], delim: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        if let Some(pos) = data.windows(delim.len()).position(|w| w == delim) {
            let chunk = &data[..pos];
            data = &data[pos + delim.len()..];
            Some(chunk)
        } else {
            done = true;
            Some(data)
        }
    })
}
