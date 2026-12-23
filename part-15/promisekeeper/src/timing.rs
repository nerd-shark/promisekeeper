//! Part 14: per-promise timing.
//!
//! A promise's wall-clock life splits into two parts. *Busy* time is the time
//! the engine's own code was running, measured as the sum of the time spent
//! inside each `poll` of the promise's task. *Wait* time is everything else:
//! the task was parked on a timer, a lock or a channel. Part 18 prices busy
//! time as compute and treats wait time as the agent's.
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

/// How long a promise's task lived, and how much of that it spent running.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PromiseTiming {
    /// First poll to completion.
    pub wall: Duration,
    /// Sum of the time spent inside `poll`.
    pub busy: Duration,
}

impl PromiseTiming {
    /// Wall time minus busy time: the time the task was parked.
    pub fn wait(&self) -> Duration {
        self.wall.saturating_sub(self.busy)
    }
}

/// Wraps a future and measures it. The output is the inner output plus a
/// [`PromiseTiming`].
///
/// The inner future is boxed so the wrapper stays `Unpin` without `unsafe` or
/// a pin-projection crate. One allocation per promise is cheap next to the
/// work a promise stands for.
pub struct Timed<F: Future> {
    inner: Pin<Box<F>>,
    first_poll: Option<Instant>,
    busy: Duration,
}

impl<F: Future> Timed<F> {
    pub fn new(inner: F) -> Self {
        Timed {
            inner: Box::pin(inner),
            first_poll: None,
            busy: Duration::ZERO,
        }
    }
}

impl<F: Future> Future for Timed<F> {
    type Output = (F::Output, PromiseTiming);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let entered = Instant::now();
        let first = *this.first_poll.get_or_insert(entered);
        let polled = this.inner.as_mut().poll(cx);
        this.busy += entered.elapsed();
        match polled {
            Poll::Ready(output) => {
                let timing = PromiseTiming {
                    wall: first.elapsed(),
                    busy: this.busy,
                };
                Poll::Ready((output, timing))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sleeping_counts_as_wait_and_blocking_counts_as_busy() {
        let work = async {
            tokio::time::sleep(Duration::from_millis(60)).await;
            std::thread::sleep(Duration::from_millis(25));
            7
        };
        let (value, timing) = Timed::new(work).await;
        assert_eq!(value, 7);
        assert!(timing.busy >= Duration::from_millis(25), "{timing:?}");
        assert!(timing.wait() >= Duration::from_millis(50), "{timing:?}");
        assert!(timing.busy < timing.wall, "{timing:?}");
    }

    #[tokio::test]
    async fn a_future_that_never_waits_has_almost_no_wait_time() {
        let (_, timing) = Timed::new(async { 1 + 1 }).await;
        assert!(timing.wait() < Duration::from_millis(5), "{timing:?}");
    }

    #[test]
    fn wait_never_underflows() {
        let timing = PromiseTiming {
            wall: Duration::from_millis(1),
            busy: Duration::from_millis(2),
        };
        assert_eq!(timing.wait(), Duration::ZERO);
    }
}
