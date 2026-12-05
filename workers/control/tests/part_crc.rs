#![cfg(not(target_arch = "wasm32"))]

#[path = "../src/part_crc.rs"]
mod part_crc;

use part_crc::PartCrc;

/// The staged multipart part size (`nzb_storage::multipart::PART_SIZE`).
const PART: usize = 16 * 1024 * 1024;

struct Part {
    body: Vec<u8>,
    crc: Option<u32>,
    hashed: usize,
}

/// Splits decoded articles into parts the way `FileStream::append` does: each part takes
/// `body[consumed..]` up to the part's remaining room and resumes the split article next.
fn assemble(articles: &[(Vec<u8>, Option<u32>)], tracked: bool) -> Vec<Part> {
    let (mut index, mut consumed) = (0, 0);
    let mut parts = Vec::new();
    while index < articles.len() {
        let (mut body, mut crc, mut hashed) = (Vec::new(), PartCrc::new(tracked), 0);
        while body.len() < PART && index < articles.len() {
            let (article, article_crc) = &articles[index];
            let end = (consumed + PART - body.len()).min(article.len());
            hashed += crc.article(article, *article_crc, consumed..end);
            body.extend_from_slice(&article[consumed..end]);
            consumed = end;
            if end == article.len() {
                (index, consumed) = (index + 1, 0);
            }
        }
        parts.push(Part {
            crc: crc.receipt(true),
            body,
            hashed,
        });
    }
    parts
}

fn articles(sizes: impl IntoIterator<Item = usize>, carried: bool) -> Vec<(Vec<u8>, Option<u32>)> {
    let mut state = 0x9e37_79b9_u32;
    sizes
        .into_iter()
        .map(|size| {
            let body: Vec<u8> = (0..size)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 17;
                    state ^= state << 5;
                    state as u8
                })
                .collect();
            let crc = carried.then(|| crc32fast::hash(&body));
            (body, crc)
        })
        .collect()
}

fn check(name: &str, articles: &[(Vec<u8>, Option<u32>)], max_hashed: usize) -> Vec<Part> {
    let parts = assemble(articles, true);
    for (number, part) in parts.iter().enumerate() {
        assert_eq!(
            part.crc,
            Some(crc32fast::hash(&part.body)),
            "{name} part {number}"
        );
        assert!(
            part.hashed <= max_hashed,
            "{name} part {number} hashed {} bytes",
            part.hashed
        );
        println!(
            "{name} part {number}: {} bytes, {} hashed (was {})",
            part.body.len(),
            part.hashed,
            part.body.len()
        );
    }
    parts
}

#[test]
fn aligned_parts_hash_no_bytes() {
    // 512 KiB articles fill each 16 MiB part exactly.
    let parts = check("aligned", &articles([512 * 1024; 64], true), 0);
    assert_eq!(parts.len(), 2);
    assert!(parts.iter().all(|part| part.body.len() == PART));
}

#[test]
fn straddling_parts_hash_only_boundary_slices() {
    // A typical 750,000-byte article straddles each boundary; a part hashes only the
    // tail of the article split at its start and the head of the one split at its end.
    let articles = articles([750_000; 60], true);
    let parts = check("straddling", &articles, 2 * 750_000);
    assert_eq!(parts.len(), 3);
    let full = &parts[1];
    assert_eq!(full.body.len(), PART);
    let head = PART - (PART / 750_000) * 750_000;
    let tail = 750_000 - head;
    assert_eq!(parts[0].hashed, head);
    assert!(full.hashed < 750_000 * 2 && full.hashed >= tail);
    assert!(full.hashed * 10 < PART);
}

#[test]
fn partial_last_part_matches_its_bytes() {
    let sizes = (0..30).map(|n| 600_000 + n * 1_013).chain([1, 77]);
    let parts = check("partial", &articles(sizes, true), 2 * 700_000);
    let last = parts.last().unwrap();
    assert!(last.body.len() < PART && !last.body.is_empty());
}

#[test]
fn articles_without_a_carried_crc_are_hashed() {
    // An Articles Worker from before carried CRCs sends none; its bytes are hashed in full.
    let articles = articles([750_000; 30], false);
    let parts = check("legacy worker", &articles, PART);
    assert_eq!(parts[0].hashed, PART);
}

#[test]
fn gap_fill_and_mixed_sources_combine_in_order() {
    let articles = articles([300_000, 5, 900_000], true);
    let mut crc = PartCrc::new(true);
    let mut body = Vec::new();
    assert_eq!(crc.article(&articles[0].0, articles[0].1, 0..300_000), 0);
    body.extend_from_slice(&articles[0].0);
    assert_eq!(crc.update(&[0; 1_000]), 1_000);
    body.extend_from_slice(&[0; 1_000]);
    assert_eq!(crc.article(&articles[1].0, None, 0..5), 5);
    body.extend_from_slice(&articles[1].0);
    // A carried CRC is ignored for a slice of its article.
    assert_eq!(
        crc.article(&articles[2].0, articles[2].1, 10..900_000),
        899_990
    );
    body.extend_from_slice(&articles[2].0[10..]);
    assert_eq!(crc.receipt(true), Some(crc32fast::hash(&body)));
}

#[test]
fn legacy_incomplete_and_empty_receipts_record_no_crc() {
    let articles = articles([750_000; 30], true);
    // A legacy receipt neither records a CRC nor hashes any bytes.
    assert!(assemble(&articles, false)
        .iter()
        .all(|part| part.crc.is_none() && part.hashed == 0));
    let mut crc = PartCrc::new(true);
    crc.article(&articles[0].0, articles[0].1, 0..750_000);
    assert_eq!(crc.receipt(false), None);
    assert_eq!(PartCrc::new(true).receipt(true), None);
}

#[test]
fn skipped_parts_hash_nothing_further() {
    // Missing articles and gap fill mark a part partial; it then records no CRC, so the
    // rest of its bytes are not hashed.
    let articles = articles([100, 750_000], false);
    let mut crc = PartCrc::new(true);
    assert_eq!(crc.article(&articles[0].0, None, 0..100), 100);
    crc.skip();
    assert_eq!(crc.article(&articles[1].0, None, 0..750_000), 0);
    assert_eq!(crc.update(&[0; 4_096]), 0);
    assert_eq!(crc.receipt(true), None);
}
