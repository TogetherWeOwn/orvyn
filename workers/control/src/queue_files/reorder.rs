use std::collections::BTreeSet;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FileSelection {
    Unselected,
    Missing,
    Selected,
}

pub(super) fn file_selection(
    order: &[usize],
    file_count: usize,
    selected: &BTreeSet<usize>,
) -> Option<Vec<FileSelection>> {
    let mut selection = vec![FileSelection::Unselected; file_count];
    for &id in selected {
        *selection.get_mut(id)? = FileSelection::Missing;
    }
    let mut missing = selected.len();
    for &id in order {
        if selection[id] == FileSelection::Missing {
            selection[id] = FileSelection::Selected;
            missing -= 1;
        }
    }
    (missing == 0).then_some(selection)
}

pub(super) fn move_up(
    order: &[usize],
    is_selected: impl Fn(usize) -> bool,
    distance: usize,
) -> Vec<usize> {
    let mut unselected = order.iter().copied().filter(|&id| !is_selected(id));
    let mut moved = Vec::with_capacity(order.len());
    for (position, &id) in order.iter().enumerate() {
        if is_selected(id) {
            // Stop at the previous selected file. Fill the intervening positions
            // with unselected files in their original order.
            let gap = position
                .saturating_sub(distance)
                .saturating_sub(moved.len());
            moved.extend(unselected.by_ref().take(gap));
            moved.push(id);
        }
    }
    moved.extend(unselected);
    moved
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    fn rotate_selected(order: &mut [usize], selected: &BTreeSet<usize>, distance: usize) -> usize {
        let mut next = 0;
        let mut moves = 0;
        for position in 0..order.len() {
            if selected.contains(&order[position]) {
                let destination = next.max(position.saturating_sub(distance));
                order[destination..=position].rotate_right(1);
                if destination < position {
                    moves += position - destination + 1;
                }
                next = destination + 1;
            }
        }
        moves
    }

    #[test]
    fn file_movement_preserves_saved_order_semantics() {
        // A saved order may omit IDs or contain duplicates. Moving either way
        // must preserve even the relative order of duplicate occurrences.
        let saved = [5, 0, 3, 5, 4, 1, 0];
        assert!(file_selection(&saved, 6, &BTreeSet::from([2])).is_none());
        assert!(file_selection(&saved, 6, &BTreeSet::from([6])).is_none());
        let mut reversed = saved;
        reversed.reverse();
        for order in [saved, reversed] {
            let ids = [0, 1, 3, 4, 5];
            for mask in 1..1 << ids.len() {
                let selected = ids
                    .into_iter()
                    .enumerate()
                    .filter_map(|(bit, id)| (mask & (1 << bit) != 0).then_some(id))
                    .collect();
                let selection = file_selection(&order, 6, &selected).unwrap();
                for distance in 1..=order.len() {
                    let mut baseline = order;
                    rotate_selected(&mut baseline, &selected, distance);
                    assert_eq!(
                        move_up(
                            &order,
                            |id| selection[id] == FileSelection::Selected,
                            distance
                        ),
                        baseline
                    );
                }
            }
        }
    }

    #[test]
    fn alternating_file_movement_reduces_visits_and_moves() {
        const FILE_COUNT: usize = 512;
        let selected = (0..FILE_COUNT).step_by(2).collect::<BTreeSet<_>>();
        let membership_visits: usize = selected.iter().map(|id| id + 1).sum();
        for backwards in [false, true] {
            let mut saved: Vec<_> = (0..FILE_COUNT).collect();
            if backwards {
                saved.reverse();
            }
            let mut baseline = saved.clone();
            let rotation_moves = rotate_selected(&mut baseline, &selected, 128);
            let selection = file_selection(&saved, FILE_COUNT, &selected).unwrap();
            let movement_visits = Cell::new(0);
            let moved = move_up(
                &saved,
                |id| {
                    movement_visits.set(movement_visits.get() + 1);
                    selection[id] == FileSelection::Selected
                },
                128,
            );
            assert_eq!(moved, baseline);

            // Count order IDs read during membership and movement, plus each
            // moved ID read/written in slice rotations and both down reversals.
            let reversals = if backwards { 2 * saved.len() } else { 0 };
            let baseline_visits = membership_visits + saved.len() + rotation_moves + reversals;
            let baseline_moves = rotation_moves + reversals;
            let visits = saved.len() + movement_visits.get() + reversals;
            let moves = moved.len() + reversals;
            println!(
                "{}: visits {baseline_visits} -> {visits}; moves {baseline_moves} -> {moves}",
                if backwards { "down" } else { "up" }
            );
            assert!(visits * 5 <= baseline_visits);
            assert!(moves * 5 <= baseline_moves);
        }
    }
}
