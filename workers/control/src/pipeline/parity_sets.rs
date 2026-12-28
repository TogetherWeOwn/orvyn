//! Which PAR2 volumes of a download are read for which set.

use std::collections::BTreeSet;

use nzb_par2::{RecoverySet, VolumeSets};
use nzb_storage::StagedArtifact;
use worker::Result;

use super::{hex_bytes, Phase, HEADLESS};
use crate::error;

type SetId = [u8; 16];

/// Volumes that are read together.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Group {
    /// The set of the first Main packet among the volumes that share a first header. Only such a set
    /// may fail a download whose files are all there.
    Set(SetId),
    /// Volumes without a first header that share this key. Their first Main packet selects the set.
    Name(String),
    /// Any other set that `place` finds. It is read last, and only if a file that it describes did not
    /// arrive.
    Further(SetId),
}

pub(super) struct Placed {
    /// From `parity_key`.
    key: String,
    framed: Option<VolumeSets>,
    /// The set of the first Main packet among the volumes that share the key.
    main: Option<SetId>,
}

impl Placed {
    pub(super) fn new(key: String, framed: Option<VolumeSets>) -> Self {
        Self {
            key,
            framed,
            main: None,
        }
    }

    fn headless(&self) -> bool {
        self.key.starts_with(HEADLESS)
    }

    /// Whether the volume is intact and its first header names the set of its own first Main packet.
    pub(super) fn leads_to(&self, id: &SetId) -> bool {
        self.key == hex_bytes(id)
            && self
                .framed
                .as_ref()
                .is_some_and(|sets| sets.main.as_ref() == Some(id))
    }

    /// Whether the volume is intact and has packets of no set but these.
    pub(super) fn only_of(&self, known: &BTreeSet<SetId>) -> bool {
        self.framed
            .as_ref()
            .is_some_and(|sets| !sets.named.is_empty() && sets.named.is_subset(known))
    }

    /// Whether the volume can hold packets of this group. One that shows no set is lent to all.
    pub(super) fn serves(&self, group: &Group) -> bool {
        match (group, &self.framed) {
            (Group::Name(key), _) => self.key == *key,
            (Group::Set(id) | Group::Further(id), Some(sets)) => {
                sets.shown.is_empty() || sets.named.contains(id)
            }
            (Group::Set(id) | Group::Further(id), None) => {
                self.headless()
                    || self.main.is_none_or(|main| main == *id)
                    || self.key == hex_bytes(id)
            }
        }
    }
}

/// Lists the groups to read, and the sets that framed volumes prove to be of this download.
///
/// PAR2 packets anywhere else can be of a posted file that a recovery slice is a copy of. So a volume
/// that is not framed adds no set but the one that its first header leads to.
pub(super) async fn place<A>(
    context: &Phase<'_>,
    volumes: &mut [(StagedArtifact, A, Placed)],
) -> Result<(BTreeSet<Group>, BTreeSet<SetId>)> {
    let proven: BTreeSet<_> = volumes
        .iter()
        .filter_map(|(_, _, placed)| placed.framed.as_ref())
        .flat_map(|sets| sets.shown.iter().copied())
        .collect();
    let mut groups = BTreeSet::new();
    let mut keys = BTreeSet::new();
    for (_, _, placed) in volumes.iter() {
        if placed.headless() {
            groups.insert(Group::Name(placed.key.clone()));
        } else {
            keys.insert(placed.key.clone());
        }
    }
    for key in keys {
        let mut main = Ok(None);
        for (staged, _, placed) in volumes.iter().filter(|part| part.2.key == key) {
            let found = match &placed.framed {
                Some(sets) => Ok(sets.main),
                None => RecoverySet::find_id(&context.store, [staged], &context.cancel).await,
            };
            match found {
                Ok(Some(id)) => {
                    main = Ok(Some(id));
                    break;
                }
                Ok(None) => {}
                Err(err) => main = Err(err),
            }
        }
        let main = main.map_err(|err| error(err.to_string()))?;
        groups.extend(main.map(Group::Set));
        for (_, _, placed) in volumes.iter_mut().filter(|part| part.2.key == key) {
            placed.main = main;
        }
    }
    for &id in &proven {
        if !groups.contains(&Group::Set(id)) {
            groups.insert(Group::Further(id));
        }
    }
    Ok((groups, proven))
}
