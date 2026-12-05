use super::*;
use std::cell::Cell;

thread_local! {
    pub(super) static XML_PARSES: Cell<usize> = const { Cell::new(0) };
}

fn file(segments: &str) -> String {
    format!(
        r#"<file poster="poster" date="1700000000" subject="subject">
            <groups><group>alt.binaries.example</group></groups>
            <segments>{segments}</segments>
        </file>"#
    )
}

fn parse_files(files: &str) -> Result<NzbDocument, NzbError> {
    NzbDocument::parse(&format!("<nzb>{files}</nzb>"))
}

const SEGMENT: &str = r#"<segment bytes="9" number="1">part@example</segment>"#;

#[test]
fn selects_retry_xml_from_one_parse() {
    let prefix = format!(
        "<?xml version='1.0'?>\r\n<!DOCTYPE n:nzb SYSTEM 'nzb.dtd'>\r\n\
         <n:nzb xmlns:n='{NZB_NAMESPACE}'><n:head><n:meta type='title'>試験 🗃</n:meta>\
         <n:meta type='password'>a&amp;β</n:meta></n:head>\r\n"
    );
    let suffix = "\r\n<!-- trailer --></n:nzb>\r\n";
    let files: Vec<_> = (0..512)
        .map(|id| {
            format!(
                "<n:file subject='é &amp; {id}' date='1' poster='p'>\r\n\
                 <n:groups><n:group>alt.example</n:group></n:groups>\r\n\
                 <n:segments><!-- original bytes --><n:segment number='1' bytes='9'>\
                 <![CDATA[part{id}@example]]></n:segment></n:segments></n:file>"
            )
        })
        .collect();
    let input = format!(
        "{prefix}{}{suffix}",
        files.join("\r\n<!-- between files -->\r\n")
    );
    let positions = [511, 12, 233, 0, 76];
    let expected = format!(
        "{prefix}{}{suffix}",
        positions
            .iter()
            .map(|&id| files[id].as_str())
            .collect::<String>()
    );

    XML_PARSES.with(|count| count.set(0));
    let index = NzbXmlFiles::parse(&input).unwrap();
    assert_eq!(index.file_count(), 512);
    let selected = index.select(&positions).unwrap();
    assert_eq!(selected, expected);
    assert_eq!(selected.capacity(), selected.len());
    assert!(index.select(&[]).is_none());
    assert!(index.select(&(0..512).collect::<Vec<_>>()).is_none());
    assert!(index.select(&[511, 512]).is_none());
    assert!(index.select(&[511, 12, 511]).is_none());
    let parses = XML_PARSES.with(Cell::get);
    assert_eq!(parses, 1);
    eprintln!(
        "retained_files=512 selected_files={} input_bytes={} output_bytes={} output_capacity={} xml_parses={parses}",
        positions.len(),
        input.len(),
        selected.len(),
        selected.capacity()
    );

    let invalid = input.replace("part0@example", "invalid message id");
    assert!(matches!(
        NzbXmlFiles::parse(&invalid),
        Err(NzbError::MessageId(_))
    ));
}

#[test]
fn parses_standard_namespace_doctype_entities_and_multiple_files() {
    let input = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
        <!-- an ordinary NZB -->
        <!DOCTYPE nzb PUBLIC "-//newzBin//DTD NZB 1.1//EN" "http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd">
        <nzb xmlns="{NZB_NAMESPACE}">
          <head>
            <meta type="title"> Test &amp; &#x1F680; </meta>
            <meta type="tag">a<!-- comment -->b<![CDATA[<c>]]></meta>
          </head>
          <file poster="Alice &lt;a@example&gt;" date="1700000000" subject="Part &quot;A&quot;">
            <groups><group> alt.binaries.example </group><group>alt.example</group></groups>
            <segments>
              <segment bytes="12" number="02">second@example</segment>
              <!-- posted out of order -->
              <segment number="1" bytes="7"> &lt;first&amp;one@example&gt; </segment>
            </segments>
          </file>
          {}
        </nzb>"#,
        file(SEGMENT)
    );
    let document = NzbDocument::parse(&input).unwrap();
    assert_eq!(
        document.metadata,
        [
            NzbMeta {
                kind: "title".into(),
                value: "Test & 🚀".into()
            },
            NzbMeta {
                kind: "tag".into(),
                value: "ab<c>".into()
            }
        ]
    );
    assert_eq!(document.total_bytes(), 28);
    assert_eq!(document.segment_count(), 3);
    let first = &document.files()[0];
    assert_eq!(first.poster, "Alice <a@example>");
    assert_eq!(first.subject, "Part \"A\"");
    assert_eq!(first.date, 1_700_000_000);
    assert_eq!(first.groups, ["alt.binaries.example", "alt.example"]);
    assert_eq!(first.total_bytes(), 19);
    assert_eq!(
        first.segments(),
        [
            NzbSegment {
                number: 1,
                bytes: 7,
                message_id: "<first&one@example>".into()
            },
            NzbSegment {
                number: 2,
                bytes: 12,
                message_id: "<second@example>".into()
            }
        ]
    );
}

#[test]
fn normalizes_plain_and_split_segment_text_in_download_order() {
    let segments = r#"
        <segment number="3" bytes="12">  &lt;already@example&gt;  </segment>
        <segment number="2" bytes="7"> part<![CDATA[+tag]]><!-- ignored -->@<?part ignored?>example </segment>
        <segment number="1" bytes="9">   plain@example   </segment>"#;
    let document = parse_files(&file(segments)).unwrap();
    assert_eq!(
        document.files()[0].segments(),
        [
            NzbSegment {
                number: 1,
                bytes: 9,
                message_id: "<plain@example>".into(),
            },
            NzbSegment {
                number: 2,
                bytes: 7,
                message_id: "<part+tag@example>".into(),
            },
            NzbSegment {
                number: 3,
                bytes: 12,
                message_id: "<already@example>".into(),
            },
        ]
    );
    assert_eq!(document.total_bytes(), 28);
}

#[test]
fn accepts_namespace_free_xml_and_utf8_bom() {
    let input = format!("\u{feff}<nzb>{}</nzb>", file(SEGMENT));
    let parsed = NzbDocument::parse(&input).unwrap();
    assert_eq!(parsed.files()[0].segments()[0].message_id, "<part@example>");
}

#[test]
fn reports_each_missing_required_attribute() {
    for (source, element, attribute) in [
        (r#" poster="poster""#, "file", "poster"),
        (r#" subject="subject""#, "file", "subject"),
        (r#" date="1700000000""#, "file", "date"),
        (r#" bytes="9""#, "segment", "bytes"),
        (r#" number="1""#, "segment", "number"),
    ] {
        let input = file(SEGMENT).replace(source, "");
        let error = parse_files(&input).unwrap_err();
        assert!(matches!(error, NzbError::MissingAttribute {
            element: e, attribute: a, position
        } if e == element && a == attribute && position.row >= 1));
    }
    assert!(matches!(
        parse_files(&format!("<head><meta>title</meta></head>{}", file(SEGMENT))),
        Err(NzbError::MissingAttribute {
            element: "meta",
            attribute: "type",
            ..
        })
    ));
}

#[test]
fn rejects_malformed_numeric_attributes() {
    for (source, value, attribute) in [
        ("1700000000", "-1", "date"),
        ("1700000000", "18446744073709551616", "date"),
        (r#"bytes="9"#, r#"bytes="1.5"#, "bytes"),
        (r#"number="1"#, r#"number="0"#, "number"),
        (r#"number="1"#, r#"number="4294967296"#, "number"),
        (r#"number="1"#, r#"number="+1"#, "number"),
    ] {
        assert!(matches!(
            parse_files(&file(SEGMENT).replace(source, value)),
            Err(NzbError::InvalidAttribute { attribute: found, .. }) if found == attribute
        ));
    }
}

#[test]
fn preserves_missing_segment_numbers_for_downstream_repair() {
    let second = SEGMENT.replace("number=\"1\"", "number=\"2\"");
    let fourth = SEGMENT.replace("number=\"1\"", "number=\"4\"");
    let document = parse_files(&file(&format!("{fourth}{second}"))).unwrap();
    let numbers: Vec<_> = document.files()[0]
        .segments()
        .iter()
        .map(|part| part.number)
        .collect();
    assert_eq!(numbers, [2, 4]);
    assert_eq!(document.segment_count(), 2);
    assert_eq!(document.total_bytes(), 18);
}

#[test]
fn ordered_and_shuffled_large_indexes_have_the_same_plan() {
    const SEGMENTS: u32 = 20_000;
    let segments: Vec<_> = (1..=SEGMENTS)
        .map(|index| {
            // Deliberately leave gaps between segment numbers.
            let number = index * 2;
            format!(r#"<segment number="{number}" bytes="9">part{number}@example</segment>"#)
        })
        .collect();
    let ordered = parse_files(&file(&segments.concat())).unwrap();
    let shuffled: String = segments
        .iter()
        .step_by(2)
        .chain(segments.iter().skip(1).step_by(2))
        .map(String::as_str)
        .collect();
    assert_eq!(ordered, parse_files(&file(&shuffled)).unwrap());
    assert_eq!(ordered.segment_count(), SEGMENTS as usize);
    assert_eq!(ordered.total_bytes(), u64::from(SEGMENTS) * 9);
    assert!(ordered.is_incomplete());
    for (index, segment) in (1..=SEGMENTS).zip(ordered.files()[0].segments()) {
        assert_eq!(segment.number, index * 2);
        assert_eq!(segment.message_id, format!("<part{}@example>", index * 2));
    }
}

#[test]
fn preserves_zero_size_hints_and_empty_files_for_parity() {
    let zero = SEGMENT.replace("bytes=\"9\"", "bytes=\"0\"");
    let unindexed = file("").replace(
        "subject=\"subject\"",
        "subject=\"[01/50] 893fe.PART02.RAR\"",
    );
    let document = parse_files(&format!("{}{}", file(&zero), unindexed)).unwrap();
    assert_eq!(document.total_bytes(), 0);
    assert_eq!(document.segment_count(), 1);
    assert_eq!(
        document.files()[0].segments()[0].message_id,
        "<part@example>"
    );
    assert!(document.files()[1].segments().is_empty());
    assert_eq!(
        document.files()[1].filename_hint(),
        Some("893fe.PART02.RAR")
    );
}

#[test]
fn finds_obfuscated_and_unicode_names_in_posting_subjects() {
    for (subject, expected) in [
        (
            r#"[01/50] "tag" - "581f69.Vol01+09.PaR2" yEnc (1/2)"#,
            "581f69.Vol01+09.PaR2",
        ),
        (r#""nested "9bd9.PAR2"" [01/50]"#, "9bd9.PAR2"),
        (r#"[01/50] "9bd9.PAR2 yEnc (1/2)"#, "9bd9.PAR2"),
        (r#"[01/50] 9bd9.PAR2" yEnc"#, "9bd9.PAR2"),
        (
            "(01/50) Café & 雪! [1080p].mkv(02/12)",
            "Café & 雪! [1080p].mkv",
        ),
        (
            "prelude - “Été & 夜.Part01.RAR” yEnc (1/6)",
            "Été & 夜.Part01.RAR",
        ),
        (
            "[00/50] 015ab04fdc3a846988f256aa yEnc",
            "015ab04fdc3a846988f256aa",
        ),
        (
            r#"tag "filename without extension" yEnc"#,
            "filename without extension",
        ),
    ] {
        assert_eq!(subject_filename(subject), Some(expected), "{subject}");
    }
    for subject in [
        "[01/50] (2/10)",
        "ordinary words yEnc",
        "../bad.rar",
        "folder\\bad.rar",
    ] {
        assert_eq!(subject_filename(subject), None, "{subject}");
    }
}

#[test]
fn interprets_conventional_volume_names_without_folding_unicode() {
    use nzb_unpack::Format;

    for (name, base, format, index) in [
        ("Café.PART01.RAR", "Café", Format::Rar, 1),
        ("00ab.RAR", "00ab", Format::Rar, 0),
        ("21bc.R00", "21bc", Format::Rar, 1),
        ("21bc.R99", "21bc", Format::Rar, 100),
        ("雪.7Z.004", "雪", Format::SevenZip, 4),
        ("00ab.ZIP.003", "00ab", Format::Zip, 3),
        ("00ab.Z01", "00ab", Format::Zip, 1),
        ("00ab.ZIP", "00ab", Format::Zip, u32::MAX),
    ] {
        assert_eq!(
            archive_volume(name),
            Some(ArchiveVolume {
                base,
                format,
                index
            })
        );
    }
    assert_eq!(
        parity_name("雪.VoL001+12.PaR2"),
        Some(ParityName {
            base: "雪",
            range: Some((1, 12))
        })
    );
    assert_eq!(
        parity_name("9ab.PAR2"),
        Some(ParityName {
            base: "9ab",
            range: None
        })
    );
    assert_eq!(
        parity_name("9ab.vol1+wrong.par2"),
        Some(ParityName {
            base: "9ab.vol1+wrong",
            range: None
        })
    );
    assert!(archive_volume("prefix.é0").is_none());
    assert!(parity_name("9ab.vol01+09.par2.bak").is_none());
}

#[test]
fn rejects_duplicate_numbers_and_checked_byte_overflow() {
    assert!(matches!(
        parse_files(&file(&SEGMENT.repeat(2))),
        Err(NzbError::DuplicateSegment { number: 1, .. })
    ));
    let max = file(&SEGMENT.replace("bytes=\"9\"", "bytes=\"18446744073709551615\""));
    assert_eq!(parse_files(&max).unwrap().total_bytes(), u64::MAX);
    assert!(matches!(
        parse_files(&format!("{max}{}", file(SEGMENT))),
        Err(NzbError::TotalsOverflow)
    ));
}

#[test]
fn preserves_error_precedence_when_segments_are_unordered() {
    let fourth = SEGMENT.replace("number=\"1\"", "number=\"4\"");
    let duplicates = format!("{fourth}{fourth}{SEGMENT}{SEGMENT}");
    assert!(matches!(
        parse_files(&file(&duplicates)),
        Err(NzbError::DuplicateSegment { number: 1, .. })
    ));

    let invalid = SEGMENT.replace("part@example", "invalid message id");
    assert!(matches!(
        parse_files(&file(&format!("{duplicates}{invalid}"))),
        Err(NzbError::MessageId(_))
    ));
}

#[test]
fn rejects_invalid_message_ids_and_malformed_structure() {
    for value in [
        "",
        "  ",
        "&lt;only-start",
        "&lt; already@example &gt;",
        "extra space",
        "extra<![CDATA[ ]]>space",
        "x&#10;y",
        "雪",
        "&lt;&gt;",
    ] {
        let input = file(&SEGMENT.replace("part@example", value));
        assert!(
            matches!(parse_files(&input), Err(NzbError::MessageId(_))),
            "{input}"
        );
    }
    assert!(matches!(
        NzbDocument::parse("<wrong/>"),
        Err(NzbError::Root)
    ));
    assert!(matches!(NzbDocument::parse("<nzb>"), Err(NzbError::Xml(_))));
    assert!(matches!(
        parse_files(&file("").replace("<segments></segments>", "")),
        Err(NzbError::Structure { .. })
    ));
    assert!(matches!(
        parse_files(&file(SEGMENT).replace("<group>", "<group xmlns='urn:other'>")),
        Err(NzbError::Structure { .. })
    ));
    assert!(matches!(
        parse_files(&file(
            &SEGMENT.replace("part@example", "part<extra/>@example")
        )),
        Err(NzbError::Structure {
            expected: "text",
            ..
        })
    ));
    assert!(matches!(
        parse_files(&file(&SEGMENT.replace("part@example", "&unknown;"))),
        Err(NzbError::Xml(_))
    ));
}

#[test]
fn rejects_internal_subsets_without_expanding_entities() {
    let input = format!(
        r#"<!DOCTYPE nzb [<!ENTITY sample "x">]><nzb>{}</nzb>"#,
        file(SEGMENT),
    );
    assert!(matches!(
        NzbDocument::parse(&input),
        Err(NzbError::InternalSubset)
    ));
}

#[test]
fn validation_walk_matches_the_full_parse_for_every_fixture() {
    let fourth = SEGMENT.replace("number=\"1\"", "number=\"4\"");
    let max = file(&SEGMENT.replace("bytes=\"9\"", "bytes=\"18446744073709551615\""));
    let ok = file(SEGMENT);
    let mut inputs: Vec<String> = vec![
        "<wrong/>".into(),
        "<nzb>".into(),
        "<nzb/>".into(),
        "<nzb xmlns=\"urn:other\"/>".into(),
        format!("<nzb xmlns=\"urn:other\">{ok}</nzb>"),
        format!("<nzb>{ok}<head/></nzb>"),
        format!("<nzb><head/><head/>{ok}</nzb>"),
        format!("<nzb><head><meta type=\"a\">x</meta><meta type=\"b\">y</meta></head>{ok}</nzb>"),
        format!("<nzb><head><meta>x</meta></head>{ok}</nzb>"),
        format!("<nzb><head><meta type=\"a\"><b/></meta></head>{ok}</nzb>"),
        format!("<nzb><head><other/></head>{ok}</nzb>"),
        format!("<nzb>{ok}<extra/></nzb>"),
        format!("<nzb>{ok}text</nzb>"),
        format!("<nzb>{max}{ok}</nzb>"),
        format!("<nzb>{max}</nzb>"),
        format!("<!DOCTYPE nzb [<!ENTITY sample \"x\">]><nzb>{ok}</nzb>"),
        format!("<!DOCTYPE nzb PUBLIC \"-//newzBin//DTD NZB 1.1//EN\" \"http://www.newzbin.com/DTD/nzb/nzb-1.1.dtd\"><nzb>{ok}</nzb>"),
        format!("<nzb>{}</nzb>", file(&SEGMENT.repeat(2))),
        format!("<nzb>{}</nzb>", file(&format!("{fourth}{fourth}{SEGMENT}{SEGMENT}"))),
        format!("<nzb>{}</nzb>", file(&format!("{fourth}{SEGMENT}"))),
        format!("<nzb>{}</nzb>", file("")),
        format!("<nzb>{}</nzb>", file(&SEGMENT.replace("part@example", "<![CDATA[ <x@y> ]]>"))),
        format!("<nzb>{}</nzb>", file(&SEGMENT.replace("part@example", "pa<!--c-->rt@example"))),
        format!("<nzb>{}</nzb>", file(&SEGMENT.replace("part@example", "pa<b/>rt"))),
        format!("<nzb>{}</nzb>", file("<segment bytes=\"9\" number=\"1\">a b</segment>")),
        format!("<nzb>{}</nzb>", ok.replace("<group>alt.binaries.example</group>", "")),
        format!("<nzb>{}</nzb>", ok.replace("alt.binaries.example", "alt binaries")),
        format!("<nzb>{}</nzb>", ok.replace("alt.binaries.example", "")),
        format!("<nzb>{}</nzb>", ok.replace("<group>", "<group xmlns='urn:other'>")),
        format!("<nzb>{}</nzb>", ok.replace("<groups>", "<x/><groups>")),
        format!("<nzb>{}</nzb>", ok.replace("</segments>", "</segments><extra/>")),
        format!("<nzb>{}</nzb>", ok.replace("<segments>", "<segment/><segments>")),
        format!("<nzb>{}</nzb>", ok.replace("</groups>", "</groups><groups/>")),
    ];
    for source in [
        r#" poster="poster""#,
        r#" subject="subject""#,
        r#" date="1700000000""#,
        r#" bytes="9""#,
        r#" number="1""#,
    ] {
        inputs.push(format!("<nzb>{}</nzb>", ok.replace(source, "")));
    }
    for (source, value) in [
        ("1700000000", "-1"),
        ("1700000000", "18446744073709551616"),
        (r#"bytes="9"#, r#"bytes="1.5"#),
        (r#"number="1"#, r#"number="0"#),
        (r#"number="1"#, r#"number="4294967296"#),
        (r#"number="1"#, r#"number="+1"#),
    ] {
        inputs.push(format!("<nzb>{}</nzb>", ok.replace(source, value)));
    }
    for value in [
        "",
        "  ",
        "&lt;only-start",
        "&lt; a@b &gt;",
        "x y",
        "x&#10;y",
        "雪",
        "&lt;&gt;",
    ] {
        inputs.push(format!(
            "<nzb>{}</nzb>",
            file(&SEGMENT.replace("part@example", value))
        ));
    }
    // Several defects at once: the first one in walk order must win.
    let bad_group = ok.replace("alt.binaries.example", "alt binaries");
    let bad_id = SEGMENT.replace("part@example", "x y");
    let two_max = file(&format!(
        "{}{}",
        SEGMENT.replace("bytes=\"9\"", "bytes=\"18446744073709551615\""),
        fourth.replace("bytes=\"9\"", "bytes=\"18446744073709551615\"")
    ));
    inputs.push(format!("<nzb>{bad_group}{}</nzb>", file(&bad_id)));
    inputs.push(format!("<nzb>{}{bad_group}</nzb>", file(&bad_id)));
    inputs.push(format!("<nzb>{two_max}</nzb>"));
    inputs.push(format!("<nzb>{max}{}</nzb>", file(&bad_id)));
    inputs.push(format!(
        "<nzb>{}</nzb>",
        file(&format!("{fourth}{SEGMENT}{fourth}{bad_id}"))
    ));
    inputs.push(format!(
        "<nzb>{}{max}</nzb>",
        file(&format!("{fourth}{SEGMENT}{fourth}"))
    ));
    inputs.push(format!("<nzb>{ok}</nzb>"));
    inputs.push(format!("<nzb xmlns=\"{NZB_NAMESPACE}\">{ok}</nzb>"));

    for input in &inputs {
        let validated = NzbXmlFiles::parse(input).map(|files| files.file_count());
        let full = NzbDocument::parse(input).map(|document| document.files().len());
        match (validated, full) {
            (Ok(left), Ok(right)) => assert_eq!(left, right, "{input}"),
            (Err(left), Err(right)) => assert_eq!(
                (format!("{left:?}"), left.to_string()),
                (format!("{right:?}"), right.to_string()),
                "{input}"
            ),
            (left, right) => panic!("diverged on {input}: {left:?} vs {right:?}"),
        }
    }
}
