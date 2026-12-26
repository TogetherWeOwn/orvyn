#![allow(clippy::print_stdout, reason = "seed generator reports seed counts")]

use std::{
    fs,
    path::{Path, PathBuf},
};

use nzb_fuzz_harness::builders;

fn write_seed(dir: &Path, name: &str, bytes: &[u8]) {
    fs::create_dir_all(dir).unwrap_or_else(|e| panic!("mkdir {}: {e}", dir.display()));
    let path = dir.join(name);
    fs::write(&path, bytes).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
}

fn pack_multivolume(volumes: &[&[u8]]) -> Vec<u8> {
    let mut out = b"FZMV".to_vec();
    for vol in volumes {
        out.extend_from_slice(&(vol.len() as u32).to_le_bytes());
        out.extend_from_slice(vol);
    }
    out
}

fn main() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fuzz_dir = manifest_dir
        .parent()
        .unwrap_or_else(|| panic!("missing fuzz parent dir"));
    let repo_root = fuzz_dir
        .parent()
        .unwrap_or_else(|| panic!("missing repo root"));
    let corpus = fuzz_dir.join("corpus");

    // 1. NZB seeds
    let nzb_dir = corpus.join("nzb");
    write_seed(
        &nzb_dir,
        "standard.nzb",
        br#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE nzb PUBLIC "-//newzBin//DTD NZB 1.1//EN" "http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd">
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <head><meta type="title">Test &amp; Title</meta><meta type="password">secret</meta></head>
  <file poster="Alice &lt;a@example&gt;" date="1700000000" subject="[01/02] &quot;archive.part01.rar&quot; yEnc (1/2)">
    <groups><group>alt.binaries.test</group></groups>
    <segments>
      <segment bytes="12" number="2">second@example</segment>
      <segment bytes="7" number="1">&lt;first@example&gt;</segment>
    </segments>
  </file>
  <file poster="Bob" date="1700000001" subject="[02/02] &quot;archive.vol01+02.par2&quot; yEnc (1/1)">
    <groups><group>alt.binaries.test</group></groups>
    <segments>
      <segment bytes="9" number="1"><![CDATA[par@example]]></segment>
    </segments>
  </file>
</nzb>"#,
    );
    write_seed(
        &nzb_dir,
        "namespaced_bom.nzb",
        "\u{feff}<n:nzb xmlns:n='http://www.newzbin.com/DTD/2003/nzb'><n:file subject='0123456789abcdef01234567' date='1' poster='p'><n:groups><n:group>g</n:group></n:groups><n:segments><n:segment number='1' bytes='1'>a@b</n:segment></n:segments></n:file></n:nzb>".as_bytes(),
    );
    write_seed(
        &nzb_dir,
        "empty_segments.nzb",
        br#"<nzb><file poster="p" date="0" subject="foo.7z.001"><groups><group>g</group></groups><segments></segments></file></nzb>"#,
    );

    // 2. yEnc seeds
    let yenc_dir = corpus.join("yenc");
    let all_bytes: Vec<u8> = (0..=255).collect();
    write_seed(
        &yenc_dir,
        "single_full_range.yenc",
        &builders::encode_yenc("full range.bin", &all_bytes, None),
    );
    write_seed(
        &yenc_dir,
        "multipart.yenc",
        &builders::encode_yenc("split.rar", b"123456789", Some((2, 3, 10, 900))),
    );
    write_seed(
        &yenc_dir,
        "no_crc.yenc",
        b"=ybegin size=4 name=a\r\nABCD\r\n=yend size=4\r\n",
    );

    // 3. NNTP seeds
    let nntp_dir = corpus.join("nntp");
    write_seed(
        &nntp_dir,
        "pipeline_ok.nntp",
        b"200 ready\r\n201 reader\r\n223 present\r\n222 body\r\n..dot\r\nhello\r\n.\r\n220 art\r\nSubject: x\r\n\r\nline\r\n.\r\n205 bye\r\n",
    );
    write_seed(
        &nntp_dir,
        "auth_flow.nntp",
        b"201 ready\r\n480 auth\r\n381 pass\r\n281 ok\r\n200 reader\r\n430 missing\r\n423 missing\r\n430 missing\r\n205 bye\r\n",
    );
    let mut exact_nntp = b"FZNN".to_vec();
    exact_nntp.extend_from_slice(b"first line\n.dot line\n..two dots\nlast");
    write_seed(&nntp_dir, "exact_dotstuff.nntp", &exact_nntp);

    // 4. PAR2 seeds (all existing repo PAR2 fixtures + repaired + oracle + RPC JSON)
    let par2_dir = corpus.join("par2");
    let par2_fixtures = [
        ("set.par2", repo_root.join("crates/par2/fixtures/set.par2")),
        (
            "set.vol1+3.par2",
            repo_root.join("crates/par2/fixtures/set.vol1+3.par2"),
        ),
        (
            "ambiguous-names.par2",
            repo_root.join("workers/control/tests/fixtures/ambiguous-names.par2"),
        ),
        (
            "swap.par2",
            repo_root.join("workers/control/tests/fixtures/swap.par2"),
        ),
        (
            "swap.vol0+2.par2",
            repo_root.join("workers/control/tests/fixtures/swap.vol0+2.par2"),
        ),
        (
            "volume.par2",
            repo_root.join("workers/control/tests/fixtures/volume.par2"),
        ),
        (
            "volume.vol0+6.par2",
            repo_root.join("workers/control/tests/fixtures/volume.vol0+6.par2"),
        ),
    ];
    for (name, path) in &par2_fixtures {
        let bytes = fs::read(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        write_seed(&par2_dir, name, &bytes);
    }
    let set_idx = fs::read(repo_root.join("crates/par2/fixtures/set.par2"))
        .unwrap_or_else(|e| panic!("read set.par2: {e}"));
    let set_vol = fs::read(repo_root.join("crates/par2/fixtures/set.vol1+3.par2"))
        .unwrap_or_else(|e| panic!("read set.vol1+3.par2: {e}"));
    write_seed(
        &par2_dir,
        "set_pair.fzmv",
        &pack_multivolume(&[&set_idx, &set_vol]),
    );
    let mut fzp2 = b"FZP2".to_vec();
    fzp2.extend_from_slice(&set_vol);
    write_seed(&par2_dir, "set_repaired.fzp2", &fzp2);
    let (single_block_idx, single_block_rec) =
        builders::build_par2_set(&[(b"one.bin", b"12345")], 16, &[0, 1]);
    let mut fzp2_one = b"FZP2".to_vec();
    fzp2_one.extend_from_slice(&single_block_idx);
    write_seed(&par2_dir, "single_block.fzp2", &fzp2_one);
    write_seed(&par2_dir, "single_block_rec.par2", &single_block_rec);
    let mut fzor = b"FZOR".to_vec();
    fzor.extend_from_slice(&[
        3, 1, 2, 0, 0b01_10, b'h', b'e', b'l', b'l', b'o', b' ', b'p', b'a', b'r', b'2', b'!',
    ]);
    write_seed(&par2_dir, "oracle_small.fzor", &fzor);
    write_seed(
        &par2_dir,
        "rpc_blocks.fzjb",
        br#"FZJB{"Blocks":{"key":"_staging/fuzz/a","length":64,"available":64,"first":0,"block_size":16,"checksums":[{"md5":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"crc32":0}]}}"#,
    );
    write_seed(
        &par2_dir,
        "rpc_stripe.fzjb",
        br#"FZJB{"length":16,"outputs":2,"terms":[{"key":"_staging/fuzz/a","offset":0,"bytes":16,"factors":[1,2]}]}"#,
    );
    write_seed(
        &par2_dir,
        "rpc_hash.fzjb",
        br#"FZJB{"Hash":{"key":"_staging/fuzz/a","length":64,"offset":0,"state":null,"spans":[{"key":"_staging/fuzz/a","offset":0,"length":64}]}}"#,
    );
    write_seed(
        &par2_dir,
        "rpc_part.fzjb",
        br#"FZJB{"key":"_staging/fuzz/out","upload_id":"u1","number":1,"ranges":[{"key":"_staging/fuzz/a","offset":0,"length":64}]}"#,
    );

    // 5. RAR seeds (all existing RAR fixtures + multi-volume split-0..6.rar)
    let rar_dir = corpus.join("rar");
    for (name, rel) in [
        ("compressed.rar", "crates/unpack/fixtures/compressed.rar"),
        ("encrypted.rar", "crates/unpack/fixtures/encrypted.rar"),
        ("history-128.rar", "crates/unpack/fixtures/history-128.rar"),
        ("indexes.rar", "workers/control/tests/fixtures/indexes.rar"),
        ("mixed.rar", "workers/control/tests/fixtures/mixed.rar"),
        ("resume.rar", "workers/control/tests/fixtures/resume.rar"),
    ] {
        let bytes = fs::read(repo_root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        write_seed(&rar_dir, name, &bytes);
    }
    let split_rars: Vec<Vec<u8>> = (0..=6)
        .map(|i| {
            fs::read(repo_root.join(format!("crates/unpack/fixtures/split-{i}.rar")))
                .unwrap_or_else(|e| panic!("read split-{i}.rar: {e}"))
        })
        .collect();
    let split_refs: Vec<&[u8]> = split_rars.iter().map(Vec::as_slice).collect();
    write_seed(
        &rar_dir,
        "split_0_to_6.fzmv",
        &pack_multivolume(&split_refs),
    );
    let large1 = fs::read(repo_root.join("workers/control/tests/fixtures/large.part00001.rar"))
        .unwrap_or_else(|e| panic!("read large.part00001.rar: {e}"));
    let large2 = fs::read(repo_root.join("workers/control/tests/fixtures/large.part00002.rar"))
        .unwrap_or_else(|e| panic!("read large.part00002.rar: {e}"));
    write_seed(
        &rar_dir,
        "large_rar5_pair.fzmv",
        &pack_multivolume(&[&large1, &large2]),
    );
    let mut paged_rar = b"FZPG".to_vec();
    paged_rar.extend_from_slice(
        &fs::read(repo_root.join("crates/unpack/fixtures/history-128.rar"))
            .unwrap_or_else(|e| panic!("read history-128.rar: {e}")),
    );
    write_seed(&rar_dir, "history_128_paged.fzpg", &paged_rar);
    for (name, rel) in [
        (
            "compressed_crc.fzrr",
            "crates/unpack/fixtures/compressed.rar",
        ),
        ("encrypted_crc.fzrr", "crates/unpack/fixtures/encrypted.rar"),
        (
            "indexes_crc.fzrr",
            "workers/control/tests/fixtures/indexes.rar",
        ),
    ] {
        let mut buf = b"FZRR".to_vec();
        buf.extend_from_slice(
            &fs::read(repo_root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}")),
        );
        write_seed(&rar_dir, name, &buf);
    }
    let mut stream_split = b"FZST".to_vec();
    stream_split.extend_from_slice(&pack_multivolume(&split_refs));
    write_seed(&rar_dir, "split_streaming.fzst", &stream_split);
    let mut stream_large = b"FZST".to_vec();
    stream_large.extend_from_slice(&pack_multivolume(&[&large1, &large2]));
    write_seed(&rar_dir, "large_streaming.fzst", &stream_large);
    write_seed(
        &rar_dir,
        "rar5_rpc.fzmp",
        br#"FZMP[{"path":"a.bin","size":268435456,"dictionary":67108864,"version":50,"crc32":0,"packed":[{"start":0,"end":16,"volume":0,"offset":0,"crc32":null}],"volumes":[{"key":"_staging/fuzz/vol0","bytes":4096}],"incomplete":false},null]"#,
    );

    // 6. 7z seeds (all existing 7z fixtures + split 7z + paged)
    let sevenz_dir = corpus.join("sevenz");
    for (name, rel) in [
        ("dictionary.7z", "crates/unpack/fixtures/dictionary.7z"),
        ("encrypted.7z", "crates/unpack/fixtures/encrypted.7z"),
        ("history-1024.7z", "crates/unpack/fixtures/history-1024.7z"),
        ("link.7z", "crates/unpack/fixtures/link.7z"),
        ("indexes.7z", "workers/control/tests/fixtures/indexes.7z"),
    ] {
        let bytes = fs::read(repo_root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"));
        write_seed(&sevenz_dir, name, &bytes);
    }
    let enc_7z = fs::read(repo_root.join("crates/unpack/fixtures/encrypted.7z"))
        .unwrap_or_else(|e| panic!("read encrypted.7z: {e}"));
    write_seed(
        &sevenz_dir,
        "split_encrypted.fzmv",
        &pack_multivolume(&[
            &enc_7z[..32],
            &enc_7z[32..46],
            &enc_7z[46..59],
            &enc_7z[59..],
        ]),
    );
    let mut paged_7z = b"FZPG".to_vec();
    paged_7z.extend_from_slice(
        &fs::read(repo_root.join("crates/unpack/fixtures/history-1024.7z"))
            .unwrap_or_else(|e| panic!("read history-1024.7z: {e}")),
    );
    write_seed(&sevenz_dir, "history_1024_paged.fzpg", &paged_7z);
    for (name, rel) in [
        (
            "dictionary_crc.fzs7",
            "crates/unpack/fixtures/dictionary.7z",
        ),
        ("encrypted_crc.fzs7", "crates/unpack/fixtures/encrypted.7z"),
        ("link_crc.fzs7", "crates/unpack/fixtures/link.7z"),
        (
            "indexes_crc.fzs7",
            "workers/control/tests/fixtures/indexes.7z",
        ),
    ] {
        let mut buf = b"FZS7".to_vec();
        buf.extend_from_slice(
            &fs::read(repo_root.join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}")),
        );
        write_seed(&sevenz_dir, name, &buf);
    }

    // 7. ZIP seeds (encrypted.zip + stored + deflated + split ZIP)
    let zip_dir = corpus.join("zip");
    let enc_zip = fs::read(repo_root.join("crates/unpack/fixtures/encrypted.zip"))
        .unwrap_or_else(|e| panic!("read encrypted.zip: {e}"));
    write_seed(&zip_dir, "encrypted.zip", &enc_zip);
    if let Some(stored) = builders::build_zip_archive(
        &[
            ("dir/a.txt", b"hello stored zip\n"),
            ("dir/b.txt", b"second file"),
        ],
        false,
    ) {
        write_seed(&zip_dir, "stored.zip", &stored);
    }
    if let Some(deflated) = builders::build_zip_archive(
        &[("file.txt", b"repeated repeated repeated repeated payload")],
        true,
    ) {
        write_seed(&zip_dir, "deflated.zip", &deflated);
    }
    // Split ZIP seed (matching crates/unpack/src/tests.rs::split_zip_fixture)
    let mut split_base = enc_zip.clone();
    if let Some(end) = split_base.windows(4).rposition(|w| w == b"PK\x05\x06") {
        let central = u32::from_le_bytes([
            split_base[end + 16],
            split_base[end + 17],
            split_base[end + 18],
            split_base[end + 19],
        ]);
        let split = (central - 5) as usize;
        split_base[end + 4..end + 6].copy_from_slice(&2u16.to_le_bytes());
        split_base[end + 6..end + 8].copy_from_slice(&1u16.to_le_bytes());
        split_base[end + 8..end + 10].copy_from_slice(&0u16.to_le_bytes());
        split_base[end + 16..end + 20].copy_from_slice(&5u32.to_le_bytes());
        let tail = split_base.split_off(central as usize + 47);
        let middle = split_base.split_off(split);
        write_seed(
            &zip_dir,
            "split_3vol.fzmv",
            &pack_multivolume(&[&split_base, &middle, &tail]),
        );
    }
    let [z64_0, z64_1] = builders::build_split_zip64("zip64.txt", b"zip64 split payload\n");
    write_seed(
        &zip_dir,
        "split_zip64.fzmv",
        &pack_multivolume(&[&z64_0, &z64_1]),
    );

    // 8. TAR seeds (plain ustar + PAX + GNU longname + checksum-repaired)
    let tar_dir = corpus.join("tar");
    let plain_tar = builders::build_tar_archive(&[
        ("dir/payload.txt", b"hello tar world\n"),
        ("./second.bin", b"\x00\x01\x02\x03"),
    ]);
    write_seed(&tar_dir, "plain.tar", &plain_tar);
    let mut pax_tar = Vec::new();
    let pax_rec = b"20 path=sub/pax.txt\n";
    pax_tar.extend_from_slice(&builders::build_tar_header(
        "PaxHeader",
        pax_rec.len() as u64,
        b'x',
    ));
    pax_tar.extend_from_slice(pax_rec);
    pax_tar.resize(pax_tar.len() + (512 - pax_rec.len()), 0);
    pax_tar.extend_from_slice(&builders::build_tar_header("ignored", 5, b'0'));
    pax_tar.extend_from_slice(b"hello");
    pax_tar.resize(pax_tar.len() + 507 + 1024, 0);
    write_seed(&tar_dir, "pax.tar", &pax_tar);
    let mut fztr = b"FZTR".to_vec();
    fztr.extend_from_slice(&pax_tar);
    write_seed(&tar_dir, "pax_repaired.fztr", &fztr);

    // 9. Pipeline end-to-end seeds (oracle + raw NZB->yEnc->PAR2->unpack)
    let pipe_dir = corpus.join("pipeline");
    for (name, mode_bytes) in [
        ("oracle_tar_clean.fzeo", [0u8, 0, 0, 1, 2]),
        ("oracle_zip_corrupt_repair.fzeo", [1u8, 3, 2, 2, 3]),
        ("oracle_deflate_missing_seg.fzeo", [2u8, 1, 0, 1, 3]),
        ("oracle_bad_par2_and_archive.fzeo", [0u8, 4, 1, 1, 1]),
    ] {
        let mut seed = b"FZEO".to_vec();
        seed.extend_from_slice(&mode_bytes);
        seed.extend_from_slice(b"exact end-to-end pipeline payload bytes 0123456789\n");
        write_seed(&pipe_dir, name, &seed);
    }
    // Raw pipeline seed using encrypted.zip + damaged par2
    let mut raw_pipe = Vec::new();
    raw_pipe.extend_from_slice(
        br#"<nzb><file poster="p" date="1" subject="&quot;volume.zip&quot;"><groups><group>g</group></groups><segments><segment bytes="221" number="1">z@t</segment></segments></file></nzb>"#,
    );
    raw_pipe.extend_from_slice(b"\n--FZN--\n");
    raw_pipe.extend_from_slice(&builders::encode_yenc("volume.zip", &enc_zip, None));
    write_seed(&pipe_dir, "raw_encrypted_zip.pipe", &raw_pipe);

    println!("Generated initial seeds in {}", corpus.display());
}
