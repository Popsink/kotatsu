//! Cold footer passes: one per prefix at a time, detached from the requests
//! that wait for it (Popsink/data-plane#7702).
//!
//! A cold prefix costs one ranged GET per segment, and the largest hold tens of
//! thousands. Read inside the request, that work stopped at the API timeout,
//! and concurrent readers each read the same footers.

use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard},
};

use futures::{
    future::{BoxFuture, Shared},
    FutureExt, StreamExt, TryStreamExt,
};
use tokio::sync::Semaphore;

use super::{segment::SegmentFooter, segview::PrefixFooters, StorageError, StorageSource};

/// Segment footers read side by side on a cold pass over a prefix.
///
/// A cold prefix means one footer GET per segment, and a busy connector's
/// prefix holds thousands: at [`super::FANOUT`] (8) at a time the first read of the
/// largest prefixes took ~27 s, round trip after round trip. A footer read is
/// one bounded ranged GET (`SEGMENT_FOOTER_OVER_READ`, 64 KiB), so 64 in
/// flight is at most 4 MiB per prefix being read.
const FOOTER_FANOUT: usize = 64;

/// Footer GETs in flight across every pass of a source: four prefixes at full
/// speed, about 16 MiB of bodies. A pass outlives its request, so without a
/// common bound the requests given up on would add their reads to the next ones'.
const FOOTER_GETS: usize = 4 * FOOTER_FANOUT;

/// What a pass read, by sequence. `None` is a segment with no footer to read
/// (legacy, or deleted since it was listed), as opposed to one the pass was
/// not asked for, which is absent. Handed to the waiting readers directly: the
/// cache may be too small to still hold a large prefix when the pass ends.
type Footers = Arc<BTreeMap<u64, Option<Arc<SegmentFooter>>>>;

type Pass = Shared<BoxFuture<'static, Result<Footers, Arc<StorageError>>>>;

/// The passes running now, by prefix. Shared across a source's clones.
#[derive(Clone)]
pub(super) struct FooterPasses {
    running: Arc<Mutex<HashMap<String, Pass>>>,
    gets: Arc<Semaphore>,
}

impl Default for FooterPasses {
    fn default() -> Self {
        Self {
            running: Default::default(),
            gets: Arc::new(Semaphore::new(FOOTER_GETS)),
        }
    }
}

impl FooterPasses {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Pass>> {
        self.running
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// Unlists a pass when its task ends, on a panic too: a pass left behind would
/// answer every later reader of the prefix with its failure.
struct Unlist {
    passes: FooterPasses,
    prefix: String,
}

impl Drop for Unlist {
    fn drop(&mut self) {
        self.passes.lock().remove(&self.prefix);
    }
}

impl StorageSource {
    /// The footers of `seqs`, in order, leaving out the segments that have none.
    ///
    /// Cached footers are served without waiting. For the others the caller
    /// joins the prefix's running pass, or starts one; it goes round again
    /// when the pass it joined did not cover all it lacks (a segment flushed
    /// since that pass started).
    pub(super) async fn footers_of(
        &self,
        prefix: &str,
        seqs: &[u64],
    ) -> Result<PrefixFooters, StorageError> {
        let mut found: PrefixFooters = Vec::with_capacity(seqs.len());
        let mut missing = Vec::new();
        for &seq in seqs {
            match self.cached_footer(prefix, seq) {
                Some(footer) => found.push((seq, footer)),
                None => missing.push(seq),
            }
        }

        while !missing.is_empty() {
            let read = self
                .join_footer_pass(prefix, &missing)
                .await
                .map_err(StorageError::Shared)?;
            missing.retain(|seq| match read.get(seq) {
                Some(Some(footer)) => {
                    found.push((*seq, footer.clone()));
                    false
                }
                Some(None) => false,
                None => true,
            });
        }
        found.sort_unstable_by_key(|(seq, _)| *seq);
        Ok(found)
    }

    /// The prefix's running pass, or a new one over `missing`.
    fn join_footer_pass(&self, prefix: &str, missing: &[u64]) -> Pass {
        let mut running = self.footer_passes.lock();
        if let Some(pass) = running.get(prefix) {
            return pass.clone();
        }

        let this = self.clone();
        let seqs = missing.to_vec();
        let unlist = Unlist {
            passes: self.footer_passes.clone(),
            prefix: prefix.to_string(),
        };
        let task = tokio::spawn(async move {
            let (this, prefix) = (&this, unlist.prefix.as_str());
            futures::stream::iter(seqs)
                .map(|seq| async move {
                    // Never closed, so this only waits.
                    let _permit = this.footer_passes.gets.acquire().await;
                    Ok::<_, StorageError>((seq, this.segment_footer(prefix, seq).await?))
                })
                .buffer_unordered(FOOTER_FANOUT)
                .try_collect::<BTreeMap<_, _>>()
                .await
        });
        let pass = async move {
            match task.await {
                Ok(Ok(footers)) => Ok(Arc::new(footers)),
                Ok(Err(e)) => Err(Arc::new(e)),
                Err(e) => Err(Arc::new(StorageError::Unreachable(format!(
                    "segment footer pass aborted: {e}"
                )))),
            }
        }
        .boxed()
        .shared();
        running.insert(prefix.to_string(), pass.clone());
        pass
    }
}
