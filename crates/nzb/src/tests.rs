use super::*;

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
fn rejects_invalid_message_ids_and_malformed_structure() {
    for value in [
        "",
        "&lt;only-start",
        "extra space",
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
        parse_files(&file("")),
        Err(NzbError::Structure { .. })
    ));
    assert!(matches!(
        parse_files(&file(SEGMENT).replace("<group>", "<group xmlns='urn:other'>")),
        Err(NzbError::Structure { .. })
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
