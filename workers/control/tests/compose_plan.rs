#![allow(clippy::unwrap_used, reason = "test helpers panic to fail the test")]

#[path = "../src/pipeline/compose_plan.rs"]
#[allow(dead_code, reason = "the test exercises the shared compose planner")]
mod compose_plan;

use compose_plan::{can_copy_any_with, can_copy_part, MIN_COPY_SOURCE};
use nzb_storage::PART_SIZE;

fn split_pieces(volumes: &[(String, u64)], offset: u64, length: u64) -> Vec<(usize, u64, u64)> {
    let mut out = Vec::new();
    let mut pos = offset;
    let end = offset + length;
    let mut vol_start = 0u64;
    for (index, (_, size)) in volumes.iter().enumerate() {
        let vol_end = vol_start + *size;
        if pos < vol_end && end > vol_start {
            let start = pos.max(vol_start);
            let stop = end.min(vol_end);
            out.push((index, start - vol_start, stop - start));
            pos = stop;
        }
        vol_start = vol_end;
    }
    out
}

#[test]
fn skips_composition_when_a_16_mib_member_spans_two_8_mib_volumes() {
    let half = 8 * 1024 * 1024;
    let volumes = vec![("vol0".into(), half), ("vol1".into(), half)];
    let member_size = PART_SIZE as u64;
    assert_eq!(member_size, 2 * half);
    assert!(!can_copy_any_with(&volumes, [(0, member_size)], |o, l| {
        split_pieces(&volumes, o, l)
    }));
}

#[test]
fn skips_composition_when_all_volumes_are_at_or_below_min_copy_source() {
    let volumes = vec![("vol0".into(), MIN_COPY_SOURCE)];
    assert!(!can_copy_any_with(
        &volumes,
        [(0, MIN_COPY_SOURCE)],
        |o, l| split_pieces(&volumes, o, l)
    ));
}

#[test]
fn skips_composition_when_only_empty_members_are_selected() {
    let volumes = vec![("vol0".into(), MIN_COPY_SOURCE + 1)];
    assert!(!can_copy_any_with(&volumes, [(0, 0)], |o, l| {
        split_pieces(&volumes, o, l)
    }));
}

#[test]
fn allows_composition_when_a_part_fits_inside_a_large_volume() {
    let vol_size = MIN_COPY_SOURCE + 1024 * 1024;
    let volumes = vec![("vol0".into(), vol_size), ("vol1".into(), vol_size)];
    let member_size = 2 * vol_size;
    // Part 0 spans vol0 and vol1 (uncopyable); part 1 fits inside vol1 (copyable).
    let second_part_len = member_size - PART_SIZE as u64;
    let pieces = split_pieces(&volumes, PART_SIZE as u64, second_part_len);
    assert_eq!(
        can_copy_part(&pieces, &volumes, second_part_len),
        Some((1, PART_SIZE as u64 - vol_size, second_part_len))
    );
    assert!(can_copy_any_with(&volumes, [(0, member_size)], |o, l| {
        split_pieces(&volumes, o, l)
    }));
}
