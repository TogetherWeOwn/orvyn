use std::io::{Read, Seek, SeekFrom, Write};

use serde::{Deserialize, Serialize};

use super::{
    Arc, BitReader, DIST_CACHE_SIZE, Limits, LzDecoder, PendingFilter, RarError, RarResult,
    STREAMING_HEADER_MARGIN, STREAMING_SYMBOL_MARGIN_BITS, StagedInput, block_reader::BlockReader,
    huffman, window::WindowCheckpoint,
};

/// State between bounded slices of a non-solid, unencrypted RAR5 member.
/// The corresponding dictionary pages must be committed with this checkpoint.
#[derive(Debug, Deserialize, Serialize)]
pub struct Rar5Checkpoint {
    input: u64,
    bit: usize,
    window: WindowCheckpoint,
    distances: [usize; DIST_CACHE_SIZE],
    last_length: usize,
    code_lengths: Option<Vec<u8>>,
    block_bits_remaining: i64,
    is_last_block: bool,
    filters: Vec<PendingFilter>,
    written: u64,
    emitted: u64,
}

impl Rar5Checkpoint {
    pub fn input_offset(&self) -> u64 {
        self.input
    }
}

/// Leave a read of the caller's 4 MiB, more than a decoder refill, beyond the slice budget when more input
/// is expected.
pub fn rar5_prefix_budget(available: u64) -> u64 {
    available.saturating_sub(4 * 1024 * 1024)
}

pub struct Rar5Slice {
    pub checkpoint: Option<Rar5Checkpoint>,
    pub emitted: u64,
}

fn corrupt(detail: &'static str) -> RarError {
    RarError::CorruptArchive {
        detail: detail.into(),
    }
}

/// Decode one bounded slice and give the caller a durable continuation.
/// Input must seek within the concatenated packed member, without volume headers.
pub fn decode_rar5_slice(
    input: &mut (impl Read + Seek),
    writer: &mut impl Write,
    slice: Rar5SliceOptions,
    limits: &Limits,
    checkpoint: Option<Rar5Checkpoint>,
) -> RarResult<Rar5Slice> {
    let Rar5SliceOptions {
        dictionary,
        version,
        unpacked,
        input_budget,
        output_budget,
    } = slice;
    if input_budget == 0 || output_budget == 0 || dictionary as u64 > limits.dict_size_ceiling() {
        return Err(corrupt("invalid RAR5 slice limits"));
    }
    let mut decoder = LzDecoder::try_new_in(dictionary, version, &limits.window_source())?;
    decoder.begin_file_decode(unpacked);
    let (mut offset, mut bit) = if let Some(checkpoint) = checkpoint {
        decoder.restore_slice(checkpoint)?
    } else {
        (0, 0)
    };
    input.seek(SeekFrom::Start(offset))?;
    let input_end = offset.saturating_add(input_budget);
    let output_end = decoder.window.total_written().saturating_add(output_budget);
    let mut written = decoder.window.total_written();
    let mut staged = StagedInput::new();
    let mut ended = false;
    while written < decoder.decode_limit() && written < output_end && offset < input_end {
        if !ended && staged.logical_len() < STREAMING_HEADER_MARGIN {
            staged.compact();
            ended = LzDecoder::refill_staged_input(input, &mut staged)? == 0;
        }
        if decoder.block_bits_remaining <= 0 {
            LzDecoder::consume_staged_prefix(&mut staged, &mut offset, usize::from(bit != 0))?;
            bit = 0;
            if decoder.is_last_block {
                break;
            }
            if !ended && staged.logical_len() < STREAMING_HEADER_MARGIN {
                staged.compact();
                ended = LzDecoder::refill_staged_input(input, &mut staged)? == 0;
            }
            let mut reader = BitReader::new(staged.logical_input());
            // A failed slice is discarded. The streaming decoder snapshots
            // its tables to retry with more input, which this caller never
            // needs after a failed header read.
            decoder
                .read_block_header_bitreader(&mut reader)
                .map_err(|error| {
                    if super::parallel::is_truncated_input_error(&error) {
                        corrupt("truncated RAR5 block header")
                    } else {
                        error
                    }
                })?;
            bit = reader.position() as usize;
            LzDecoder::advance_staged_prefix(&mut staged, &mut offset, &mut bit)?;
            continue;
        }
        let available = (staged.logical_len() * 8).saturating_sub(bit) as i64;
        let mut usable = if ended {
            available
        } else {
            available - STREAMING_SYMBOL_MARGIN_BITS
        };
        if usable <= 0 {
            if ended {
                return Err(corrupt("truncated RAR5 block"));
            }
            // A short final buffer still contains symbols. The read above
            // attempted to fill it, so the input is exhausted.
            ended = true;
            usable = available;
        }
        let block_bits = decoder.block_bits_remaining;
        let bits = block_bits.min(usable);
        if bits <= 0 {
            return Err(corrupt("truncated RAR5 block"));
        }
        let mut reader = BlockReader::new(staged.padded_input(), bit, bit + bits as usize)
            .map_err(|_| corrupt("invalid RAR5 block position"))?;
        decoder.block_bits_remaining = bits;
        decoder.decode_block_until(
            &mut reader,
            decoder.decode_limit(),
            output_end,
            &mut written,
            writer,
        )?;
        let position = reader.position() as usize;
        let consumed = (position - bit) as i64;
        if consumed == 0 || consumed > block_bits {
            return Err(corrupt("invalid RAR5 block length"));
        }
        decoder.block_bits_remaining = block_bits - consumed;
        bit = position;
        LzDecoder::advance_staged_prefix(&mut staged, &mut offset, &mut bit)?;
    }
    decoder.flush_filters_and_write(writer)?;
    let emitted = decoder.current_file_emitted;
    let finished = written >= decoder.decode_limit()
        || (decoder.is_last_block && decoder.block_bits_remaining <= 0);
    if finished && emitted != unpacked {
        return Err(corrupt("RAR5 output length differs from member header"));
    }
    let checkpoint = if finished {
        None
    } else {
        Some(decoder.save_slice(offset, bit)?)
    };
    Ok(Rar5Slice {
        checkpoint,
        emitted,
    })
}

pub struct Rar5SliceOptions {
    pub dictionary: usize,
    pub version: u8,
    pub unpacked: u64,
    pub input_budget: u64,
    pub output_budget: u64,
}

impl LzDecoder {
    fn save_slice(&mut self, input: u64, bit: usize) -> RarResult<Rar5Checkpoint> {
        Ok(Rar5Checkpoint {
            input,
            bit,
            window: self.window.checkpoint()?,
            distances: self.dist_cache,
            last_length: self.last_length,
            code_lengths: self.nc_table.is_some().then(|| self.code_lengths.clone()),
            block_bits_remaining: self.block_bits_remaining,
            is_last_block: self.is_last_block,
            filters: self.pending_filters.clone(),
            written: self.current_file_written_size,
            emitted: self.current_file_emitted,
        })
    }

    fn restore_slice(&mut self, checkpoint: Rar5Checkpoint) -> RarResult<(u64, usize)> {
        if checkpoint.bit >= 8
            || checkpoint.emitted > self.current_file_unpacked_size
            || checkpoint.block_bits_remaining < 0
        {
            return Err(corrupt("invalid RAR5 slice checkpoint"));
        }
        if let Some(lengths) = checkpoint.code_lengths {
            if lengths.len() != huffman::total_symbols(self.extra_dist) {
                return Err(corrupt("invalid RAR5 checkpoint Huffman tables"));
            }
            let (nc, dc, ldc, rc) =
                huffman::build_tables_from_combined_lengths(&lengths, self.extra_dist)?;
            self.nc_table = Some(Arc::new(nc));
            self.dc_table = Some(Arc::new(dc));
            self.ldc_table = Some(Arc::new(ldc));
            self.rc_table = Some(Arc::new(rc));
            self.code_lengths = lengths;
        }
        self.window.restore(checkpoint.window)?;
        self.dist_cache = checkpoint.distances;
        self.last_length = checkpoint.last_length;
        self.block_bits_remaining = checkpoint.block_bits_remaining;
        self.is_last_block = checkpoint.is_last_block;
        self.pending_filters = checkpoint.filters;
        self.current_file_written_size = checkpoint.written;
        self.current_file_emitted = checkpoint.emitted;
        self.recompute_flush_border();
        Ok((checkpoint.input, checkpoint.bit))
    }
}
