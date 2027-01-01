use nzb_storage::PART_SIZE;
use nzb_unpack::{StoredMember, StoredZip};

/// S3 accepts a ranged `UploadPartCopy` only from a source larger than 5 MB; parts
/// of volumes this size or smaller are read and uploaded instead.
pub(super) const MIN_COPY_SOURCE: u64 = 5 * 1024 * 1024;

pub(super) fn can_copy_part(
    pieces: &[(usize, u64, u64)],
    volumes: &[(String, u64)],
    length: u64,
) -> Option<(usize, u64, u64)> {
    match pieces {
        [(volume, start, copied)] if *copied == length && volumes[*volume].1 > MIN_COPY_SOURCE => {
            Some((*volume, *start, *copied))
        }
        _ => None,
    }
}

pub(super) fn can_copy_any(layout: &StoredZip, outputs: &[(&StoredMember, String)]) -> bool {
    can_copy_any_with(
        layout.volumes(),
        outputs.iter().map(|(m, _)| (m.offset, m.size)),
        |offset, length| layout.pieces(offset, length),
    )
}

pub(super) fn can_copy_any_with(
    volumes: &[(String, u64)],
    members: impl IntoIterator<Item = (u64, u64)>,
    pieces: impl Fn(u64, u64) -> Vec<(usize, u64, u64)>,
) -> bool {
    if volumes.iter().all(|(_, size)| *size <= MIN_COPY_SOURCE) {
        return false;
    }
    members.into_iter().any(|(member_offset, member_size)| {
        let mut offset = 0u64;
        while offset < member_size {
            let length = (member_size - offset).min(PART_SIZE as u64);
            if can_copy_part(&pieces(member_offset + offset, length), volumes, length).is_some() {
                return true;
            }
            offset += length;
        }
        false
    })
}
