use async_channel::{unbounded, Receiver, Sender};
use crossbeam_utils::CachePadded;
use futures_channel::oneshot;
use futures_util::FutureExt;
use smallvec_wrapper::MediumVec;

use core::sync::atomic::{AtomicU64, Ordering};

#[cfg(feature = "std")]
use std::{borrow::Cow, collections::HashMap, sync::Arc};

#[cfg(not(feature = "std"))]
use alloc::borrow::Cow;

#[cfg(not(feature = "std"))]
use hashbrown::HashMap;

use super::tracker::PendingTracker;
use crate::{AsyncCloser, AsyncSpawner, WaterMarkError};

type Result<T> = core::result::Result<T, WaterMarkError>;

#[derive(Debug)]
enum MarkIndex {
  Single(u64),
  Multiple(MediumVec<u64>),
}

#[derive(Debug)]
struct Mark {
  index: MarkIndex,
  waiter: Option<oneshot::Sender<()>>,
  done: bool,
}

#[derive(Debug)]
struct Inner<S> {
  done_until: CachePadded<AtomicU64>,
  last_index: CachePadded<AtomicU64>,
  name: Cow<'static, str>,
  mark_tx: Sender<Mark>,
  mark_rx: Receiver<Mark>,
  _spawner: core::marker::PhantomData<S>,
}

impl<S: AsyncSpawner> Inner<S> {
  async fn process(&self, closer: AsyncCloser<S>) {
    scopeguard::defer!(closer.done(););

    let mut tracker = PendingTracker::new();
    let mut waiters: HashMap<u64, MediumVec<oneshot::Sender<()>>> = HashMap::new();

    #[inline]
    fn notify_waiters(
      waiters: &mut HashMap<u64, MediumVec<oneshot::Sender<()>>>,
      done_until: u64,
      until: u64,
    ) {
      if waiters.is_empty() {
        return;
      }
      if until - done_until <= waiters.len() as u64 {
        // Close channel and remove from waiters.
        (done_until + 1..=until).for_each(|idx| {
          let _ = waiters.remove(&idx);
        });
      } else {
        // Close and drop idx <= until channels.
        waiters.retain(|idx, _| *idx > until);
      }
    }

    let closer = closer.listen();
    loop {
      futures_util::select_biased! {
        _ = closer.wait().fuse() => return,
        mark = self.mark_rx.recv().fuse() => match mark {
          Ok(mark) => {
            if let Some(wait_tx) = mark.waiter {
              if let MarkIndex::Single(index) = mark.index {
                let done_until = self.done_until.load(Ordering::SeqCst);
                if done_until >= index {
                  let _ = wait_tx; // Close channel.
                } else {
                  waiters.entry(index).or_default().push(wait_tx);
                }
              }
            } else {
              let done_until = self.done_until.load(Ordering::SeqCst);
              let until = match mark.index {
                MarkIndex::Single(idx) => {
                  assert!(
                    done_until <= idx,
                    "name: {}, done_until: {}, idx: {}",
                    self.name,
                    done_until,
                    idx
                  );
                  tracker.process_one(idx, mark.done, done_until)
                }
                MarkIndex::Multiple(indices) => {
                  let mut cur = done_until;
                  for idx in indices {
                    assert!(
                      cur <= idx,
                      "name: {}, done_until: {}, idx: {}",
                      self.name,
                      cur,
                      idx
                    );
                    cur = tracker.process_one(idx, mark.done, cur);
                  }
                  cur
                }
              };

              if until != done_until {
                assert_eq!(
                  self
                    .done_until
                    .compare_exchange(done_until, until, Ordering::SeqCst, Ordering::Acquire),
                  Ok(done_until)
                );
                notify_waiters(&mut waiters, done_until, until);
              }
            }
          },
          Err(_) => {
            // Channel closed.
            #[cfg(feature = "tracing")]
            tracing::error!(target: "watermark", err = "watermark has been dropped.");
            return;
          }
        },
      }
    }
  }
}

/// WaterMark is used to keep track of the minimum un-finished index. Typically, an index k becomes
/// finished or "done" according to a WaterMark once `done(k)` has been called
///  1. as many times as `begin(k)` has, AND
///  2. a positive number of times.
///
/// An index may also become "done" by calling `set_done_until` at a time such that it is not
/// inter-mingled with `begin/done` calls.
///
/// Since `done_until` and `last_index` addresses are passed to sync/atomic packages, we ensure that they
/// are 64-bit aligned by putting them at the beginning of the structure.
#[derive(Debug)]
pub struct AsyncWaterMark<S: AsyncSpawner> {
  inner: Arc<Inner<S>>,
  initialized: bool,
}

impl<S: AsyncSpawner> AsyncWaterMark<S> {
  /// Create a new WaterMark with the given name.
  ///
  /// **Note**: Before using the watermark, you must call `init` to start the background thread.
  #[inline]
  pub fn new(name: Cow<'static, str>) -> Self {
    let (mark_tx, mark_rx) = unbounded();
    Self {
      inner: Arc::new(Inner {
        done_until: CachePadded::new(AtomicU64::new(0)),
        last_index: CachePadded::new(AtomicU64::new(0)),
        name,
        mark_tx,
        mark_rx,
        _spawner: core::marker::PhantomData,
      }),
      initialized: false,
    }
  }

  /// Returns the name of the watermark.
  #[inline(always)]
  pub fn name(&self) -> &str {
    self.inner.name.as_ref()
  }

  /// Initializes a WaterMark struct. MUST be called before using it.
  #[inline]
  pub fn init(&mut self, closer: AsyncCloser<S>) {
    if self.initialized {
      return;
    }

    let inner = self.inner.clone();
    self.initialized = true;

    S::spawn_detach(async move {
      inner.process(closer).await;
    });
  }

  /// Sets the last index to the given value.
  #[inline]
  pub fn begin(&self, index: u64) -> Result<()> {
    self.check()?;
    self.inner.last_index.store(index, Ordering::SeqCst);
    self
      .inner
      .mark_tx
      .try_send(Mark {
        index: MarkIndex::Single(index),
        waiter: None,
        done: false,
      })
      .unwrap(); // we hold both rx and tx, so cannot fail
    Ok(())
  }

  /// Works like [`begin`] but accepts multiple indices.
  #[inline]
  pub fn begin_many(&self, indices: MediumVec<u64>) -> Result<()> {
    if indices.is_empty() {
      return Ok(());
    }

    self.check()?;

    let last_index = *indices.last().unwrap();
    self.inner.last_index.store(last_index, Ordering::SeqCst);
    self
      .inner
      .mark_tx
      .try_send(Mark {
        index: MarkIndex::Multiple(indices),
        waiter: None,
        done: false,
      })
      .unwrap(); // we hold both rx and tx, so cannot fail
    Ok(())
  }

  /// Sets a single index as done.
  #[inline]
  pub fn done(&self, index: u64) -> Result<()> {
    self.check()?;
    self
      .inner
      .mark_tx
      .try_send(Mark {
        index: MarkIndex::Single(index),
        waiter: None,
        done: true,
      })
      .unwrap(); // we hold both rx and tx, so cannot fail
    Ok(())
  }

  /// Sets multiple indices as done.
  #[inline]
  pub fn done_many(&self, indices: MediumVec<u64>) -> Result<()> {
    self.check()?;
    self
      .inner
      .mark_tx
      .try_send(Mark {
        index: MarkIndex::Multiple(indices),
        waiter: None,
        done: true,
      })
      .unwrap(); // we hold both rx and tx, so cannot fail
    Ok(())
  }

  /// Returns the maximum index that has the property that all indices
  /// less than or equal to it are done.
  #[inline]
  pub fn done_until(&self) -> Result<u64> {
    self
      .check()
      .map(|_| self.inner.done_until.load(Ordering::SeqCst))
  }

  /// Sets the maximum index that has the property that all indices
  /// less than or equal to it are done.
  #[inline]
  pub fn set_done_util(&self, val: u64) -> Result<()> {
    self
      .check()
      .map(|_| self.inner.done_until.store(val, Ordering::SeqCst))
  }

  /// Returns the last index for which `begin` has been called.
  #[inline]
  pub fn last_index(&self) -> Result<u64> {
    self
      .check()
      .map(|_| self.inner.last_index.load(Ordering::SeqCst))
  }

  /// Waits until the given index is marked as done.
  #[inline]
  pub async fn wait_for_mark(&self, index: u64) -> Result<()> {
    if self.inner.done_until.load(Ordering::SeqCst) >= index {
      return Ok(());
    }

    let (wait_tx, wait_rx) = oneshot::channel();
    self
      .inner
      .mark_tx
      .try_send(Mark {
        index: MarkIndex::Single(index),
        waiter: Some(wait_tx),
        done: false,
      })
      .unwrap(); // we hold both rx and tx, so cannot fail?

    let _ = wait_rx.await;
    Ok(())
  }

  #[inline]
  fn check(&self) -> Result<()> {
    if !self.initialized {
      Err(WaterMarkError::Uninitialized)
    } else {
      Ok(())
    }
  }
}

#[cfg(test)]
#[allow(clippy::needless_return)]
mod tests {
  use super::*;
  use core::future::Future;

  async fn init_and_close<S, Fut, F>(f: F)
  where
    Fut: Future,
    F: FnOnce(AsyncWaterMark<S>) -> Fut,
    S: AsyncSpawner,
  {
    let closer = AsyncCloser::new(1);

    let mut watermark = AsyncWaterMark::new("watermark".into());
    watermark.init(closer.clone());
    assert_eq!(watermark.name(), "watermark");

    f(watermark).await;

    closer.signal_and_wait().await;
  }

  #[tokio::test]
  async fn test_basic() {
    init_and_close::<crate::TokioSpawner, _, _>(|_| async {}).await;
  }

  #[tokio::test]
  async fn test_begin_done() {
    init_and_close::<crate::TokioSpawner, _, _>(|watermark| async move {
      watermark.begin(1).unwrap();
      watermark.begin_many([2, 3].into_iter().collect()).unwrap();

      watermark.done(1).unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();
    })
    .await;
  }

  #[tokio::test]
  async fn test_wait_for_mark() {
    init_and_close::<crate::TokioSpawner, _, _>(|watermark| async move {
      watermark
        .begin_many([1, 2, 3].into_iter().collect())
        .unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();

      assert_eq!(watermark.done_until().unwrap(), 0);

      watermark.done(1).unwrap();
      watermark.wait_for_mark(1).await.unwrap();
      watermark.wait_for_mark(3).await.unwrap();
      assert_eq!(watermark.done_until().unwrap(), 3);
    })
    .await;
  }

  #[tokio::test]
  async fn test_set_done_until() {
    init_and_close::<crate::TokioSpawner, _, _>(|watermark| async move {
      watermark.set_done_util(1).unwrap();
      assert_eq!(watermark.done_until().unwrap(), 1);
    })
    .await;
  }

  #[tokio::test]
  async fn test_last_index() {
    init_and_close::<crate::TokioSpawner, _, _>(|watermark| async move {
      watermark
        .begin_many([1, 2, 3].into_iter().collect())
        .unwrap();
      watermark.done_many([2, 3].into_iter().collect()).unwrap();

      assert_eq!(watermark.last_index().unwrap(), 3);
    })
    .await;
  }

  #[tokio::test]
  async fn test_multiple_singles() {
    let closer = AsyncCloser::<crate::TokioSpawner>::default();
    closer.signal();
    closer.signal();
    closer.signal_and_wait().await;

    let closer = AsyncCloser::<crate::TokioSpawner>::new(1);
    closer.done();
    closer.signal_and_wait().await;
    closer.signal_and_wait().await;
    closer.signal();
  }

  #[tokio::test]
  async fn test_closer() {
    let closer = AsyncCloser::<crate::TokioSpawner>::new(1);
    let tc = closer.clone();
    tokio::spawn(async move {
      tc.listen().wait().await;
      tc.done();
    });
    closer.signal_and_wait().await;
  }

  #[tokio::test]
  async fn test_closer_() {
    use async_channel::unbounded;
    use core::time::Duration;

    let (tx, rx) = unbounded();

    let c = AsyncCloser::<crate::TokioSpawner>::default();

    for _ in 0..10 {
      let c = c.clone();
      let tx = tx.clone();
      tokio::spawn(async move {
        c.listen().wait().await;
        tx.send(()).await.unwrap();
      });
    }
    c.signal();
    for _ in 0..10 {
      tokio::time::timeout(Duration::from_millis(1000), rx.recv())
        .await
        .unwrap()
        .unwrap();
    }
  }
}
