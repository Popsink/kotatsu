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

use super::{segment::SegmentFooter, segview::PrefixFooters, StorageError, StorageSource, FANOUT};

/// Segment footers read side by side on a cold pass over a prefix.
///
/// A cold prefix means one footer GET per segment, and a busy connector's
/// prefix holds thousands: at [`super::FANOUT`] (8) at a time the first read of the
/// largest prefixes took ~27 s, round trip after round trip. A footer read is
/// one bounded ranged GET (`SEGMENT_FOOTER_OVER_READ`, 64 KiB), so 64 in
/// flight is at most 4 MiB per prefix being read.
const FOOTER_FANOUT: usize = 64;

/// Footer GETs in flight across every pass of a source: what one topic listing
/// may need ([`FANOUT`] prefixes at full speed), at most 32 MiB of bodies. A pass
/// outlives its request, so without a common bound the requests given up on
/// would add their reads to the next ones'.
const FOOTER_GETS: usize = FANOUT * FOOTER_FANOUT;

/// What a pass read, by sequence. `None` is a segment with no footer to read
/// (legacy, or deleted since it was listed), as opposed to one the pass was
/// not asked for, which is absent. Handed to the waiting readers directly: the
/// cache may be too small to still hold a large prefix when the pass ends. While
/// nobody waits, a pass keeps nothing here and only fills the cache.
type Footers = Arc<BTreeMap<u64, Option<Arc<SegmentFooter>>>>;

#[derive(Clone)]
struct Pass {
    result: Shared<BoxFuture<'static, Result<Footers, Arc<StorageError>>>>,
    /// Counts who holds the pass: the list, its own task, and each reader
    /// waiting for it.
    _holders: Arc<()>,
}

/// The holders of a pass nobody waits for: the list and the task.
const UNATTENDED: usize = 2;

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
    /// when the pass it joined did not hand it all it lacks (a segment flushed
    /// since that pass started, or read while nobody waited).
    pub(super) async fn footers_of(
        &self,
        prefix: &str,
        seqs: &[u64],
    ) -> Result<PrefixFooters, StorageError> {
        let mut found: PrefixFooters = Vec::with_capacity(seqs.len());
        let mut missing = seqs.to_vec();
        loop {
            missing.retain(|&seq| match self.cached_footer(prefix, seq) {
                Some(footer) => {
                    found.push((seq, footer));
                    false
                }
                None => true,
            });
            if missing.is_empty() {
                break;
            }
            let pass = self.join_footer_pass(prefix, &missing);
            let read = pass.result.clone().await.map_err(StorageError::Shared)?;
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

        let holders = Arc::new(());
        let (this, held, seqs) = (self.clone(), holders.clone(), missing.to_vec());
        // Built inside the task: were it captured, a runtime shutting down would
        // drop it within `spawn`, under the lock it takes.
        let (passes, name) = (self.footer_passes.clone(), prefix.to_string());
        let task = tokio::spawn(async move {
            let unlist = Unlist {
                passes,
                prefix: name,
            };
            let (this, prefix) = (&this, unlist.prefix.as_str());
            let mut reads = futures::stream::iter(seqs)
                .map(|seq| async move {
                    // Never closed, so this only waits.
                    let _permit = this.footer_passes.gets.acquire().await;
                    Ok::<_, StorageError>((seq, this.segment_footer(prefix, seq).await?))
                })
                .buffer_unordered(FOOTER_FANOUT);
            let mut footers = BTreeMap::new();
            while let Some((seq, footer)) = reads.try_next().await.inspect_err(|e| {
                // Its readers may all be gone, with nobody left to report it.
                tracing::warn!(prefix, error = %e, "segment footer pass failed");
            })? {
                if Arc::strong_count(&held) > UNATTENDED {
                    footers.insert(seq, footer);
                } else {
                    footers.clear();
                }
            }
            Ok(footers)
        });
        let result = async move {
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
        let pass = Pass {
            result,
            _holders: holders,
        };
        running.insert(prefix.to_string(), pass.clone());
        pass
    }
}

#[cfg(test)]
mod tests {
    use object_store::{memory::InMemory, ObjectStoreExt, PutPayload};

    use super::{super::segment::build_test_segment, *};

    /// A pass keeps what it read for the readers waiting, and nothing once they
    /// have all given up: the cache's bound is then the only one that counts.
    #[tokio::test]
    async fn a_pass_keeps_nothing_for_nobody() {
        for attended in [true, false] {
            let store = Arc::new(InMemory::new());
            let src = StorageSource::with_store(store.clone(), "c");
            let seqs: Vec<u64> = (0..200).collect();
            for &seq in &seqs {
                let segment = build_test_segment(3, 1, &[("t", 0, seq as i64, 1, &[0], 1, None)]);
                store
                    .put(
                        &src.keys().segment("p", seq),
                        PutPayload::from(segment.to_vec()),
                    )
                    .await
                    .unwrap();
            }

            let Pass { result, _holders } = src.join_footer_pass("p", &seqs);
            let reader = attended.then_some(_holders);
            let kept = result.await.unwrap().len();
            drop(reader);

            assert_eq!(kept, if attended { 200 } else { 0 });
            assert_eq!(src.footer_cache_stats().entries, 200);
        }
    }
}
