/// What is known of a file with lost or unchecked articles. A checkpoint holds it as text, because the
/// code for one more serialized type does not fit in the size limit of the archive Worker.
#[derive(Default)]
pub struct Loss {
    /// The ranges that did not arrive, in order.
    pub gaps: Vec<(u64, u64)>,
    /// The ranges that arrived without a checksum, in order.
    unchecked: Vec<(u64, u64)>,
    /// The checksums that the poster gave for the whole file. Two of them contradict each other, and
    /// the file has at most one of them.
    pub checksums: Vec<u32>,
}

impl Loss {
    /// Reads a download checkpoint, ignoring a truncated final pair.
    pub fn read(text: &str) -> Self {
        let (gaps, checksums) = text.split_once('=').unwrap_or((text, ""));
        let numbers = |text: &str| -> Vec<u64> {
            text.split_ascii_whitespace().flat_map(str::parse).collect()
        };
        let mut loss = Self::default();
        for gap in numbers(gaps).as_chunks::<2>().0 {
            match loss.gaps.last_mut() {
                Some(last) if last.1 == gap[0] => last.1 = gap[1],
                _ => loss.gaps.push((gap[0], gap[1])),
            }
        }
        loss.unchecked = gaps
            .split_ascii_whitespace()
            .filter_map(|range| {
                let (start, end) = range.split_once('?')?;
                Some((start.parse().ok()?, end.parse().ok()?))
            })
            .collect();
        loss.checksums = numbers(checksums)
            .into_iter()
            .map(|crc32| crc32 as u32)
            .collect();
        loss
    }

    /// The ranges whose bytes nothing vouches for, in order.
    pub fn unknown(&self) -> Vec<(u64, u64)> {
        let mut unknown = [&self.gaps[..], &self.unchecked].concat();
        unknown.sort_unstable();
        unknown
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_article_gaps_and_unchecked_ranges_in_file_order() {
        let loss = Loss::read("0 10 10 20 20?30 40 50 60 = 123 456");
        assert_eq!(loss.gaps, [(0, 20), (40, 50)]);
        assert_eq!(loss.unknown(), [(0, 20), (20, 30), (40, 50)]);
        assert_eq!(loss.checksums, [123, 456]);
    }
}
