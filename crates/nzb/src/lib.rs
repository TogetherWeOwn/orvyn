//! Parse NZB indexes and normalize each file's segments into download order.

use std::{borrow::Cow, ops::Range};

mod names;
pub mod postprocess;

pub use names::{archive_volume, parity_name, subject_filename, ArchiveVolume, ParityName};

use quick_xml::{events::Event, Reader};
use roxmltree::{Node, ParsingOptions, TextPos};
use thiserror::Error;

const NZB_NAMESPACE: &str = "http://www.newzbin.com/DTD/2003/nzb";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbDocument {
    pub metadata: Vec<NzbMeta>,
    files: Vec<NzbFile>,
    total_bytes: u64,
    total_segments: usize,
}

/// Byte ranges from a validated NZB, indexed by original file position.
pub struct NzbXmlFiles<'a> {
    xml: &'a str,
    ranges: Vec<Range<usize>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbFile {
    pub subject: String,
    pub poster: String,
    /// Seconds since the Unix epoch.
    pub date: u64,
    pub groups: Vec<String>,
    /// Sorted by the one-based segment number. Gaps identify articles absent
    /// from the index and are preserved for downstream repair.
    segments: Vec<NzbSegment>,
    total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbSegment {
    pub number: u32,
    /// Byte count advertised by the index.
    pub bytes: u64,
    /// The NNTP message ID, including angle brackets.
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NzbMeta {
    pub kind: String,
    pub value: String,
}

#[derive(Debug, Error)]
pub enum NzbError {
    #[error("invalid XML: {0}")]
    Xml(#[from] roxmltree::Error),
    #[error("invalid XML prologue: {0}")]
    Prologue(#[from] quick_xml::Error),
    #[error("NZB DTD internal subsets are unsupported")]
    InternalSubset,
    #[error("expected an NZB root element")]
    Root,
    #[error("<{element}> at {position} requires a {attribute} attribute")]
    MissingAttribute {
        element: &'static str,
        attribute: &'static str,
        position: TextPos,
    },
    #[error("<{element}> at {position} has an invalid {attribute} attribute")]
    InvalidAttribute {
        element: &'static str,
        attribute: &'static str,
        position: TextPos,
    },
    #[error("expected {expected} at {position}")]
    Structure {
        expected: &'static str,
        position: TextPos,
    },
    #[error("invalid NNTP message ID in <segment> at {0}")]
    MessageId(TextPos),
    #[error("duplicate segment number {number} in <file> at {position}")]
    DuplicateSegment { number: u32, position: TextPos },
    #[error("NZB totals exceed the supported range")]
    TotalsOverflow,
}

impl<'a> NzbXmlFiles<'a> {
    pub fn parse(xml: &'a str) -> Result<Self, NzbError> {
        let doc = xml_document(xml)?;
        let root = doc.root_element();
        validate_root(root)?;
        let ranges = root
            .children()
            .filter(|node| node.has_tag_name("file"))
            .map(|node| node.range())
            .collect();
        Ok(Self { xml, ranges })
    }

    pub fn file_count(&self) -> usize {
        self.ranges.len()
    }

    /// Copy selected file elements in queue order while preserving the original
    /// root namespaces and metadata, including any archive password.
    pub fn select(&self, positions: &[usize]) -> Option<String> {
        if positions.is_empty() || positions.len() >= self.file_count() {
            return None;
        }
        let first = self.ranges.first()?;
        let last = self.ranges.last()?;
        let prefix = &self.xml[..first.start];
        let suffix = &self.xml[last.end..];
        let mut capacity = prefix.len() + suffix.len();
        let mut used = vec![false; self.file_count()];
        for &position in positions {
            let range = self.ranges.get(position)?;
            if std::mem::replace(&mut used[position], true) {
                return None;
            }
            capacity += range.len();
        }

        let mut selected = String::with_capacity(capacity);
        selected.push_str(prefix);
        for &position in positions {
            selected.push_str(&self.xml[self.ranges[position].clone()]);
        }
        selected.push_str(suffix);
        Some(selected)
    }
}

impl NzbDocument {
    pub fn parse(xml: &str) -> Result<Self, NzbError> {
        let doc = xml_document(xml)?;
        Self::from_root(doc.root_element())
    }

    fn from_root(root: Node<'_, '_>) -> Result<Self, NzbError> {
        let namespace = root.tag_name().namespace();
        if root.tag_name().name() != "nzb" || !matches!(namespace, None | Some(NZB_NAMESPACE)) {
            return Err(NzbError::Root);
        }

        let mut metadata = Vec::new();
        let mut files = Vec::new();
        let mut total_bytes = 0;
        let mut total_segments = 0usize;
        let mut seen_head = false;

        for child in structural_children(root) {
            let child = child?;
            match child.tag_name().name() {
                "head" if !seen_head && files.is_empty() => {
                    seen_head = true;
                    for meta in structural_children(child) {
                        let meta = expect(meta?, "meta")?;
                        metadata.push(NzbMeta {
                            kind: text_attribute(meta, "meta", "type")?.into(),
                            value: leaf_text(meta)?.into_owned(),
                        });
                    }
                }
                "file" => {
                    let file = NzbFile::parse(child)?;
                    total_bytes = add_bytes(total_bytes, file.total_bytes())?;
                    total_segments = total_segments
                        .checked_add(file.segment_count())
                        .ok_or(NzbError::TotalsOverflow)?;
                    files.push(file);
                }
                _ => return Err(structure(child, "<file> or an initial <head>")),
            }
        }
        if files.is_empty() {
            return Err(structure(root, "at least one <file>"));
        }

        Ok(Self {
            metadata,
            files,
            total_bytes,
            total_segments,
        })
    }

    pub fn files(&self) -> &[NzbFile] {
        &self.files
    }

    /// Keep a subset of the original file positions in the supplied order.
    pub fn into_selection(mut self, positions: &[usize]) -> Option<Self> {
        if positions.is_empty() {
            return None;
        }
        let mut files: Vec<_> = std::mem::take(&mut self.files)
            .into_iter()
            .map(Some)
            .collect();
        let selected = positions
            .iter()
            .map(|&position| files.get_mut(position)?.take())
            .collect::<Option<Vec<_>>>()?;
        self.total_bytes = selected.iter().map(NzbFile::total_bytes).sum();
        self.total_segments = selected.iter().map(NzbFile::segment_count).sum();
        self.files = selected;
        Some(self)
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Detect files with empty indexes or missing one-based segment numbers.
    pub fn is_incomplete(&self) -> bool {
        self.files.iter().any(|file| {
            file.segments.last().map(|segment| segment.number as usize) != Some(file.segments.len())
        })
    }

    pub fn segment_count(&self) -> usize {
        self.total_segments
    }
}

/// Apply every check of [`NzbDocument::from_root`] without collecting
/// metadata, groups or segments.
fn validate_root(root: Node<'_, '_>) -> Result<(), NzbError> {
    let namespace = root.tag_name().namespace();
    if root.tag_name().name() != "nzb" || !matches!(namespace, None | Some(NZB_NAMESPACE)) {
        return Err(NzbError::Root);
    }

    let mut files = 0usize;
    let mut total_bytes = 0u64;
    let mut total_segments = 0usize;
    let mut seen_head = false;

    for child in structural_children(root) {
        let child = child?;
        match child.tag_name().name() {
            "head" if !seen_head && files == 0 => {
                seen_head = true;
                for meta in structural_children(child) {
                    let meta = expect(meta?, "meta")?;
                    text_attribute(meta, "meta", "type")?;
                    leaf_text(meta)?;
                }
            }
            "file" => {
                let (bytes, segments) = validate_file(child)?;
                total_bytes = add_bytes(total_bytes, bytes)?;
                total_segments = total_segments
                    .checked_add(segments)
                    .ok_or(NzbError::TotalsOverflow)?;
                files += 1;
            }
            _ => return Err(structure(child, "<file> or an initial <head>")),
        }
    }
    if files == 0 {
        return Err(structure(root, "at least one <file>"));
    }
    Ok(())
}

/// Validate one `<file>`; returns its advertised byte total and segment count.
fn validate_file(node: Node<'_, '_>) -> Result<(u64, usize), NzbError> {
    text_attribute(node, "file", "subject")?;
    text_attribute(node, "file", "poster")?;
    number_attribute::<u64>(node, "file", "date")?;
    let mut children = structural_children(node);
    let groups_node = expect(next_child(&mut children, node, "<groups>")?, "groups")?;
    let segments_node = expect(next_child(&mut children, node, "<segments>")?, "segments")?;
    if let Some(child) = children.next() {
        return Err(structure(child?, "the end of <file>"));
    }

    let mut groups = 0usize;
    for group in structural_children(groups_node) {
        group_name(expect(group?, "group")?)?;
        groups += 1;
    }
    if groups == 0 {
        return Err(structure(groups_node, "at least one <group>"));
    }

    let mut total_bytes = 0;
    let mut count = 0usize;
    let mut ordered = true;
    let mut previous_number = 0;
    for segment in structural_children(segments_node) {
        let (number, bytes, _) = segment_parts(expect(segment?, "segment")?)?;
        total_bytes = add_bytes(total_bytes, bytes)?;
        ordered &= previous_number < number;
        previous_number = number;
        count += 1;
    }
    if !ordered {
        // Rare: out-of-order segments. Collect only the numbers to find a
        // duplicate; every segment was already validated above.
        let mut numbers: Vec<u32> = Vec::with_capacity(count);
        numbers.extend(structural_children(segments_node).filter_map(|segment| {
            segment
                .ok()
                .and_then(|segment| number_attribute::<u32>(segment, "segment", "number").ok())
        }));
        numbers.sort_unstable();
        if let Some(pair) = numbers.windows(2).find(|pair| pair[0] == pair[1]) {
            return Err(NzbError::DuplicateSegment {
                number: pair[0],
                position: position(node),
            });
        }
    }
    Ok((total_bytes, count))
}

fn xml_document(xml: &str) -> Result<roxmltree::Document<'_>, NzbError> {
    #[cfg(test)]
    tests::XML_PARSES.with(|count| count.set(count.get() + 1));
    Ok(roxmltree::Document::parse_with_options(
        xml,
        ParsingOptions {
            allow_dtd: has_external_doctype(xml)?,
            ..Default::default()
        },
    )?)
}

impl NzbFile {
    fn parse(node: Node<'_, '_>) -> Result<Self, NzbError> {
        let subject = text_attribute(node, "file", "subject")?.into();
        let poster = text_attribute(node, "file", "poster")?.into();
        let date = number_attribute(node, "file", "date")?;
        let mut children = structural_children(node);
        let groups_node = expect(next_child(&mut children, node, "<groups>")?, "groups")?;
        let segments_node = expect(next_child(&mut children, node, "<segments>")?, "segments")?;
        if let Some(child) = children.next() {
            return Err(structure(child?, "the end of <file>"));
        }

        let mut groups = Vec::new();
        for group in structural_children(groups_node) {
            let group = expect(group?, "group")?;
            groups.push(group_name(group)?.into_owned());
        }
        if groups.is_empty() {
            return Err(structure(groups_node, "at least one <group>"));
        }

        let mut total_bytes = 0;
        let mut segments = Vec::new();
        let mut ordered = true;
        // Segment numbers are nonzero.
        let mut previous_number = 0;
        for segment in structural_children(segments_node) {
            let segment = NzbSegment::parse(expect(segment?, "segment")?)?;
            total_bytes = add_bytes(total_bytes, segment.bytes)?;
            ordered &= previous_number < segment.number;
            previous_number = segment.number;
            segments.push(segment);
        }
        if !ordered {
            segments.sort_unstable_by_key(|segment| segment.number);
            if let Some(pair) = segments
                .windows(2)
                .find(|pair| pair[0].number == pair[1].number)
            {
                return Err(NzbError::DuplicateSegment {
                    number: pair[0].number,
                    position: position(node),
                });
            }
        }

        Ok(Self {
            subject,
            poster,
            date,
            groups,
            segments,
            total_bytes,
        })
    }

    pub fn segments(&self) -> &[NzbSegment] {
        &self.segments
    }

    pub fn filename_hint(&self) -> Option<&str> {
        subject_filename(&self.subject)
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }
}

impl NzbSegment {
    fn parse(node: Node<'_, '_>) -> Result<Self, NzbError> {
        let (number, bytes, id) = segment_parts(node)?;
        let mut message_id = String::with_capacity(id.len() + 2);
        message_id.push('<');
        message_id.push_str(&id);
        message_id.push('>');
        Ok(Self {
            number,
            bytes,
            message_id,
        })
    }
}

/// Validate one `<segment>` and return its number, byte count and bare
/// message ID, borrowing the text in the common single-text-node case.
fn segment_parts<'a>(node: Node<'a, '_>) -> Result<(u32, u64, Cow<'a, str>), NzbError> {
    let number = number_attribute::<std::num::NonZeroU32>(node, "segment", "number")?.get();
    let bytes = number_attribute(node, "segment", "bytes")?;
    let text = match node.first_child() {
        Some(child) if child.is_text() && child.next_sibling().is_none() => {
            Cow::Borrowed(child.text().unwrap_or_default().trim())
        }
        _ => leaf_text(node)?,
    };
    let id = strip_brackets(&text);
    if id.is_empty()
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_graphic() && !matches!(byte, b'<' | b'>'))
    {
        return Err(NzbError::MessageId(position(node)));
    }
    let id = match text {
        Cow::Borrowed(text) => Cow::Borrowed(strip_brackets(text)),
        Cow::Owned(text) => Cow::Owned(strip_brackets(&text).to_owned()),
    };
    Ok((number, bytes, id))
}

fn strip_brackets(text: &str) -> &str {
    text.strip_prefix('<')
        .and_then(|id| id.strip_suffix('>'))
        .unwrap_or(text)
}

/// Validate one `<group>` and return its trimmed newsgroup name.
fn group_name<'a>(group: Node<'a, '_>) -> Result<Cow<'a, str>, NzbError> {
    let name = leaf_text(group)?;
    if name.is_empty() || name.chars().any(char::is_whitespace) {
        return Err(structure(group, "a newsgroup name"));
    }
    Ok(name)
}

fn has_external_doctype(xml: &str) -> Result<bool, NzbError> {
    let mut reader = Reader::from_str(xml);
    loop {
        match reader.read_event()? {
            Event::DocType(value) if value.contains('[') => return Err(NzbError::InternalSubset),
            Event::DocType(_) => return Ok(true),
            Event::Decl(_) | Event::Comment(_) | Event::PI(_) | Event::Text(_) => {}
            _ => return Ok(false),
        }
    }
}

fn structural_children<'a, 'input>(
    node: Node<'a, 'input>,
) -> impl Iterator<Item = Result<Node<'a, 'input>, NzbError>> {
    node.children().filter_map(move |child| {
        if child.is_element() && child.tag_name().namespace() == node.tag_name().namespace() {
            Some(Ok(child))
        } else if child.is_comment()
            || child.is_pi()
            || child.is_text() && child.text().is_some_and(|text| text.trim().is_empty())
        {
            None
        } else {
            Some(Err(structure(child, "an NZB element")))
        }
    })
}

fn next_child<'a, 'input>(
    children: &mut impl Iterator<Item = Result<Node<'a, 'input>, NzbError>>,
    parent: Node<'a, 'input>,
    expected: &'static str,
) -> Result<Node<'a, 'input>, NzbError> {
    children.next().ok_or_else(|| structure(parent, expected))?
}

fn expect<'a, 'input>(
    node: Node<'a, 'input>,
    name: &'static str,
) -> Result<Node<'a, 'input>, NzbError> {
    if node.tag_name().name() == name {
        Ok(node)
    } else {
        Err(structure(node, name))
    }
}

fn leaf_text<'a>(node: Node<'a, '_>) -> Result<Cow<'a, str>, NzbError> {
    let mut value = Cow::Borrowed("");
    let mut seen = false;
    for child in node.children() {
        if let Some(text) = child.text().filter(|_| child.is_text()) {
            if seen {
                value.to_mut().push_str(text);
            } else {
                value = Cow::Borrowed(text);
                seen = true;
            }
        } else if child.is_element() {
            return Err(structure(child, "text"));
        }
    }
    Ok(match value {
        Cow::Borrowed(value) => Cow::Borrowed(value.trim()),
        Cow::Owned(value) => match value.trim() {
            trimmed if trimmed.len() == value.len() => Cow::Owned(value),
            trimmed => Cow::Owned(trimmed.into()),
        },
    })
}

fn text_attribute<'a>(
    node: Node<'a, '_>,
    element: &'static str,
    attribute: &'static str,
) -> Result<&'a str, NzbError> {
    node.attribute(attribute)
        .ok_or_else(|| NzbError::MissingAttribute {
            element,
            attribute,
            position: position(node),
        })
}

fn number_attribute<T: std::str::FromStr>(
    node: Node<'_, '_>,
    element: &'static str,
    attribute: &'static str,
) -> Result<T, NzbError> {
    let value = text_attribute(node, element, attribute)?.trim();
    let invalid = || NzbError::InvalidAttribute {
        element,
        attribute,
        position: position(node),
    };
    if !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    value.parse().map_err(|_| invalid())
}

fn position(node: Node<'_, '_>) -> TextPos {
    node.document().text_pos_at(node.range().start)
}

fn structure(node: Node<'_, '_>, expected: &'static str) -> NzbError {
    NzbError::Structure {
        expected,
        position: position(node),
    }
}

fn add_bytes(total: u64, bytes: u64) -> Result<u64, NzbError> {
    total.checked_add(bytes).ok_or(NzbError::TotalsOverflow)
}

#[cfg(test)]
mod tests;
