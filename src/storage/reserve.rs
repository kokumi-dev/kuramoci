//! The reserve of free disk space below which pushes are refused (ADR 2,
//! point 6).

use std::io;
use std::path::Path;
use std::sync::Arc;

use rustix::fs::StatVfs;

use super::{Error, PushError, Store, blocking};

/// The free space that pushes leave on the filesystem of the data directory.
/// Zero turns the check off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reserve {
    Bytes(u64),
    /// Of the filesystem's size, below 100.
    Percent(u8),
}

impl Reserve {
    fn is_zero(self) -> bool {
        matches!(self, Self::Bytes(0) | Self::Percent(0))
    }

    /// Whether `free` of `total` bytes falls short of the reserve.
    fn exceeds(self, free: u64, total: u64) -> bool {
        match self {
            Self::Bytes(bytes) => free < bytes,
            // Neither product overflows 128 bits.
            Self::Percent(percent) => {
                u128::from(free) * 100 < u128::from(total) * u128::from(percent)
            }
        }
    }
}

impl Store {
    /// Refuses a push once free space is below the reserve. A request that
    /// pushes calls this before it changes anything, and each batch of its
    /// body is checked again before it is written.
    pub async fn check_reserve(&self) -> Result<(), PushError> {
        if self.0.space.reserve.is_zero() {
            return Ok(());
        }
        let space = self.0.space.clone();
        blocking(move || space.check()).await?
    }
}

/// The filesystem of the data directory, checked against the reserve.
#[derive(Debug, Clone)]
pub(super) struct Space {
    dir: Arc<Path>,
    reserve: Reserve,
}

impl Space {
    pub(super) fn new(dir: &Path, reserve: Reserve) -> Self {
        Self {
            dir: dir.into(),
            reserve,
        }
    }

    /// Refuses with `BelowReserve` once free space is below the reserve. If
    /// `statvfs` fails, so does the push: Kuramoci cannot tell whether it
    /// would eat into the reserve. Unless the reserve is zero, this calls
    /// `statvfs`, so it belongs on a blocking thread.
    pub(super) fn check(&self) -> Result<(), PushError> {
        if self.reserve.is_zero() {
            return Ok(());
        }
        let stat = rustix::fs::statvfs(&*self.dir)
            .map_err(io::Error::from)
            .map_err(Error::io("read the free space of", &self.dir))?;
        let (free, total) = free_and_total(&stat);
        if self.reserve.exceeds(free, total) {
            Err(PushError::BelowReserve)
        } else {
            Ok(())
        }
    }
}

/// Free space counts only the blocks that a user other than root may take,
/// as the image runs Kuramoci as user 65532. Block counts are in units of
/// `f_frsize`, which can differ from `f_bsize`.
fn free_and_total(stat: &StatVfs) -> (u64, u64) {
    (
        stat.f_bavail.saturating_mul(stat.f_frsize),
        stat.f_blocks.saturating_mul(stat.f_frsize),
    )
}

#[cfg(test)]
mod tests {
    use rustix::fs::StatVfsMountFlags;

    use super::*;

    #[test]
    fn free_space_falls_short_only_below_the_reserve() {
        assert!(Reserve::Bytes(100).exceeds(99, 1000));
        assert!(!Reserve::Bytes(100).exceeds(100, 1000));
        assert!(Reserve::Percent(15).exceeds(149, 1000));
        assert!(!Reserve::Percent(15).exceeds(150, 1000));
        assert!(!Reserve::Percent(99).exceeds(u64::MAX, u64::MAX));
        assert!(!Reserve::Bytes(1).is_zero());
        assert!(!Reserve::Percent(1).is_zero());
    }

    #[test]
    fn counts_the_blocks_that_a_user_other_than_root_may_take() {
        let stat = StatVfs {
            f_bsize: 4096,
            f_frsize: 1024,
            f_blocks: 1000,
            f_bfree: 300,
            f_bavail: 200,
            f_files: 0,
            f_ffree: 0,
            f_favail: 0,
            f_fsid: 0,
            f_flag: StatVfsMountFlags::empty(),
            f_namemax: 255,
        };
        assert_eq!(free_and_total(&stat), (200 * 1024, 1000 * 1024));
    }
}
