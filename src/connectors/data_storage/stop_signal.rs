// Copyright © 2026 Pathway

//! The signal that makes a reader stop when its run is aborted.
//!
//! An aborted run disconnects the readers' channels, so a reader that is
//! sending data stops on its own. A reader that is waiting for new data in
//! the source sends nothing and would outlive the run, keeping its
//! connections and subscriptions open. Such a reader owns a [`StopSignal`],
//! returns it from [`Reader::stop_signal`](super::Reader::stop_signal), and
//! waits through it: when the engine stops the signal, the reader's current
//! and future waits end right away and its `read()` returns
//! [`ReadResult::Finished`](super::ReadResult::Finished).

use std::future::Future;
use std::mem::take;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

type StopCallback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Inner {
    stopped: AtomicBool,
    /// Callbacks to run on stop. The lock also orders `stop` with the start
    /// of a blocking `sleep`, so that a stop is never missed.
    callbacks: Mutex<Vec<StopCallback>>,
    condvar: Condvar,
    notify: Notify,
}

/// A cloneable signal: stopping any clone stops all of them.
#[derive(Clone, Default)]
pub struct StopSignal {
    inner: Arc<Inner>,
}

impl StopSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stops the signal: wakes every wait and runs the `on_stop` callbacks.
    /// Only the first call has an effect.
    pub fn stop(&self) {
        let callbacks = {
            let mut callbacks = self.inner.callbacks.lock().unwrap();
            if self.inner.stopped.swap(true, Ordering::AcqRel) {
                return;
            }
            take(&mut *callbacks)
        };
        self.inner.condvar.notify_all();
        self.inner.notify.notify_waiters();
        for callback in callbacks {
            callback();
        }
    }

    pub fn is_stopped(&self) -> bool {
        self.inner.stopped.load(Ordering::Acquire)
    }

    /// Registers a way to wake a wait that the signal can't reach by itself,
    /// such as a blocking call of a client library. Runs `callback` right away
    /// if the signal is already stopped.
    pub fn on_stop(&self, callback: impl FnOnce() + Send + 'static) {
        let mut callbacks = self.inner.callbacks.lock().unwrap();
        if self.is_stopped() {
            drop(callbacks);
            callback();
        } else {
            callbacks.push(Box::new(callback));
        }
    }

    /// Sleeps for `duration` or until the signal is stopped. Returns whether
    /// it is stopped.
    pub fn sleep(&self, duration: Duration) -> bool {
        let callbacks = self.inner.callbacks.lock().unwrap();
        let _ = self
            .inner
            .condvar
            .wait_timeout_while(callbacks, duration, |_| !self.is_stopped())
            .unwrap();
        self.is_stopped()
    }

    /// Completes when the signal is stopped.
    pub async fn stopped(&self) {
        loop {
            let mut notified = pin!(self.inner.notify.notified());
            // Registered before the check, so a stop between the check and the
            // `await` still wakes this waiter.
            notified.as_mut().enable();
            if self.is_stopped() {
                return;
            }
            notified.await;
        }
    }

    /// Runs `future` until it completes or the signal is stopped, whichever
    /// comes first. Returns `None` if the signal was stopped; the future is
    /// then dropped at its current `await` point.
    pub async fn until_stopped<F: Future>(&self, future: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            () = self.stopped() => None,
            output = future => Some(output),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::thread;
    use std::time::{Duration, Instant};

    use super::StopSignal;

    const LONG: Duration = Duration::from_secs(60);

    #[test]
    fn stop_wakes_a_blocking_sleep() {
        let signal = StopSignal::new();
        let sleeping = {
            let signal = signal.clone();
            thread::spawn(move || signal.sleep(LONG))
        };
        thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        signal.stop();
        assert!(sleeping.join().unwrap());
        assert!(started.elapsed() < LONG / 2);
    }

    #[test]
    fn sleep_ends_after_its_duration_when_not_stopped() {
        let signal = StopSignal::new();
        assert!(!signal.sleep(Duration::from_millis(10)));
        assert!(!signal.is_stopped());
    }

    #[test]
    fn sleep_returns_at_once_after_stop() {
        let signal = StopSignal::new();
        signal.stop();
        let started = Instant::now();
        assert!(signal.sleep(LONG));
        assert!(started.elapsed() < LONG / 2);
    }

    #[test]
    fn stop_cancels_a_pending_future() {
        let signal = StopSignal::new();
        let waiting = {
            let signal = signal.clone();
            thread::spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .unwrap();
                runtime.block_on(signal.until_stopped(std::future::pending::<()>()))
            })
        };
        thread::sleep(Duration::from_millis(50));
        signal.stop();
        assert_eq!(waiting.join().unwrap(), None);
    }

    #[test]
    fn until_stopped_returns_the_output_of_a_ready_future() {
        let signal = StopSignal::new();
        let output = futures::executor::block_on(signal.until_stopped(async { 7 }));
        assert_eq!(output, Some(7));
    }

    #[test]
    fn on_stop_callbacks_run_once_and_late_ones_run_at_once() {
        let signal = StopSignal::new();
        let (sender, receiver) = std::sync::mpsc::channel();
        let early = sender.clone();
        signal.on_stop(move || early.send("early").unwrap());
        signal.stop();
        signal.stop();
        signal.on_stop(move || sender.send("late").unwrap());
        assert_eq!(
            receiver.try_iter().collect::<Vec<_>>(),
            vec!["early", "late"]
        );
    }
}
