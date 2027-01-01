#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

#[path = "../src/download/decode.rs"]
#[allow(dead_code, reason = "the test exercises the shared article decoder")]
mod article_decode;

use nzb_core::observability::ArticleRejection;

const MAX_FILE_SIZE: u64 = 1024;

#[test]
fn accepts_valid_yenc_article() {
    // Byte 0x01 encoded in yEnc is (0x01 + 42) = 0x2b = '+'.
    let crc = crc32fast::hash(&[1]);
    let article = format!("=ybegin size=1 name=sample.bin\n+\n=yend size=1 crc32={crc:08x}\n");
    let decoded = article_decode::decode(article.as_bytes(), MAX_FILE_SIZE).unwrap();
    assert_eq!(decoded.name, "sample.bin");
    assert_eq!(decoded.decoded, vec![1]);
    assert_eq!(decoded.info.crc32, crc);
}

#[test]
fn classifies_each_rejection_reason() {
    let framing_cases: &[&[u8]] = &[
        b"preamble only",
        b"=ybegin size=1 name=sample.bin\n+\n",
        b"=ybegin size=1 name=sample.bin\n=\n=yend size=1\n",
        b"=ybegin part=1 size=2 name=sample.bin\n=ypart begin=1 end=3\n+\n=yend size=2\n",
    ];
    for case in framing_cases {
        assert_eq!(
            article_decode::decode(case, MAX_FILE_SIZE).err(),
            Some(ArticleRejection::Framing)
        );
    }

    let name_cases: &[&[u8]] = &[
        b"=ybegin size=1\n+\n=yend size=1\n",
        b"=ybegin size=1 name=../sample.bin\n+\n=yend size=1\n",
        b"=ybegin size=1 name=dir:sample.bin\n+\n=yend size=1\n",
        b"=ybegin size=1 name=..\n+\n=yend size=1\n",
    ];
    for case in name_cases {
        assert_eq!(
            article_decode::decode(case, MAX_FILE_SIZE).err(),
            Some(ArticleRejection::Name)
        );
    }

    let bad_crc = b"=ybegin size=1 name=sample.bin\n+\n=yend size=1 crc32=00000000\n";
    assert_eq!(
        article_decode::decode(bad_crc, MAX_FILE_SIZE).err(),
        Some(ArticleRejection::Checksum)
    );

    let size_cases: &[&[u8]] = &[
        b"=ybegin size=2 name=sample.bin\n+\n=yend size=1\n",
        b"=ybegin size=1 name=sample.bin\n+\n=yend size=2\n",
        b"=ybegin size=2000 name=sample.bin\n+\n=yend size=2000\n",
    ];
    for case in size_cases {
        assert_eq!(
            article_decode::decode(case, MAX_FILE_SIZE).err(),
            Some(ArticleRejection::Size)
        );
    }

    let crc = crc32fast::hash(&[1]);
    let oversized_file =
        format!("=ybegin size=1 name=sample.bin\n+\n=yend size=1 crc32={crc:08x}\n");
    assert_eq!(
        article_decode::decode(oversized_file.as_bytes(), 0).err(),
        Some(ArticleRejection::Size)
    );
}
