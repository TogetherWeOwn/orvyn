//! Which downloads are the files that a PAR2 set describes.

use std::collections::{BTreeMap, BTreeSet};

use nzb_par2::{workers::ServiceExecutor, File};
use worker::Result;

use super::{checks, Artifact, Downloads, Phase};
use crate::error;

/// The scope and the key of a staged object.
type Object = (String, String);

fn object(artifact: &Artifact) -> Object {
    (artifact.scope.clone(), artifact.key.clone())
}

/// Only a checksum of the whole file proves that a download is a described file. Two files can have the
/// same length and the same first 16 KiB, so these only select what to compare.
#[derive(Default)]
pub(super) struct Arrivals {
    /// The length and the MD5 of the files that a set has verified or repaired.
    verified: BTreeSet<(u64, [u8; 16])>,
    proven: BTreeSet<Object>,
    crcs: BTreeMap<Object, u32>,
    md5s: BTreeMap<Object, [u8; 16]>,
}

impl Arrivals {
    /// Adds the files of a set that is used. The job goes on only if all of them are complete.
    pub(super) fn verify(&mut self, files: &[File]) {
        self.verified
            .extend(files.iter().map(|file| (file.length, file.md5)));
    }

    /// Whether the download is, byte for byte, a file that a set describes.
    pub(super) fn is_proven(&self, artifact: &Artifact) -> bool {
        self.proven.contains(&object(artifact))
    }

    /// Whether a set has verified or repaired a file with this content.
    pub(super) fn is_verified(&self, file: &File) -> bool {
        self.verified.contains(&(file.length, file.md5))
    }

    /// The downloads with the content of the file. Without a block size, the MD5 decides.
    pub(super) async fn find(
        &mut self,
        context: &Phase<'_>,
        origins: &Downloads,
        (file, block_size): (&File, Option<u64>),
        downloads: impl Iterator<Item = &Artifact>,
    ) -> Result<Vec<Artifact>> {
        let mut found = Vec::new();
        for artifact in downloads {
            if artifact.complete
                && artifact.is_described(origins, file)
                && self.is(context, artifact, (file, block_size)).await?
            {
                self.proven.insert(object(artifact));
                found.push(artifact.clone());
            }
        }
        Ok(found)
    }

    async fn is(
        &mut self,
        context: &Phase<'_>,
        artifact: &Artifact,
        (file, block_size): (&File, Option<u64>),
    ) -> Result<bool> {
        let object = object(artifact);
        if let Some(checksum) = block_size.and_then(|size| file.checksum(size)) {
            let crc32 = match self.crcs.get(&object) {
                Some(&crc32) => crc32,
                None => checks::sfv_crc(context, artifact, None).await?,
            };
            self.crcs.insert(object, crc32);
            return Ok(checksum.matches(artifact.bytes, crc32));
        }
        let md5 = match self.md5s.get(&object) {
            Some(&md5) => md5,
            None => {
                let executor =
                    ServiceExecutor(context.env.service("PAR2")?, crate::meter::service_call);
                let staged = context.open(artifact).await?;
                nzb_par2::file_md5(&executor, &staged, &context.cancel)
                    .await
                    .map_err(|err| error(err.to_string()))?
            }
        };
        self.md5s.insert(object, md5);
        Ok(md5 == file.md5)
    }
}
