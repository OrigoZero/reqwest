//! A process-wide observer of the work a client does for each request on
//! threads no caller's code runs around: the blocking client's runtime
//! thread, and the tasks the connections a request opens run as.
//!
//! The observer's `carry` reads what the code making a request runs for, on
//! its own thread, and what it returns goes with the request: the blocking
//! client hands it to its runtime thread along with the request, and a
//! connection task spawned while a request's work runs takes the request's,
//! else what the code spawning it runs for. Each poll of that work runs
//! between the observer's `enter` and `exit`.

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

/// What a caller's context is carried as, from the thread that made a request
/// to the work done for it.
pub type Carried = Arc<dyn Any + Send + Sync>;

/// Functions called for the work done for a request, installed with
/// [`set_request_observer`].
#[derive(Clone, Copy, Debug)]
pub struct RequestObserver {
    /// Called on the thread making a request, or spawning a connection's task
    /// with no request's work around it: what it returns goes with that work.
    pub carry: fn() -> Option<Carried>,
    /// Called on the thread doing the work just before each poll of it, handed
    /// what `carry` returned. The value it returns is handed to `exit`.
    pub enter: fn(&Carried) -> u64,
    /// Called on the same thread once that poll returns, with the value its
    /// `enter` returned.
    pub exit: fn(u64),
}

static OBSERVER: OnceLock<&'static RequestObserver> = OnceLock::new();

/// Have `observer` told of the work done for each request made from now on.
/// The first observer set stays; answers whether this one was set.
pub fn set_request_observer(observer: &'static RequestObserver) -> bool {
    OBSERVER.set(observer).is_ok()
}

thread_local! {
    /// What the work polled on this thread now was carried with.
    static CURRENT: RefCell<Option<Carried>> = const { RefCell::new(None) };
}

/// What work started here goes with: the request's whose work runs here now,
/// else what the observer reads of the code running here.
pub(crate) fn carry() -> Option<Carried> {
    let observer = OBSERVER.get()?;
    CURRENT.with(|current| current.borrow().clone()).or_else(|| (observer.carry)())
}

/// A future each of whose polls runs between the observer's `enter` and
/// `exit` for what it was carried with.
pub(crate) struct Observed<F> {
    carried: Option<Carried>,
    fut: Pin<Box<F>>,
}

impl<F: Future> Future for Observed<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        let (Some(carried), Some(observer)) = (this.carried.clone(), OBSERVER.get()) else {
            return this.fut.as_mut().poll(cx);
        };
        let entered = (observer.enter)(&carried);
        let outer = CURRENT.with(|current| current.replace(Some(carried)));
        let out = this.fut.as_mut().poll(cx);
        CURRENT.with(|current| *current.borrow_mut() = outer);
        (observer.exit)(entered);
        out
    }
}

/// `fut`, each of its polls run for `carried`.
pub(crate) fn observed<F: Future>(carried: Option<Carried>, fut: F) -> Observed<F> {
    Observed { carried, fut: Box::pin(fut) }
}

/// The executor the client's connections run their tasks on: tokio's, each
/// task run for what the work spawning it was carried with ([`carry`]).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ObservingExecutor;

impl<F> hyper::rt::Executor<F> for ObservingExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        match carry() {
            Some(carried) => drop(tokio::spawn(observed(Some(carried), fut))),
            None => drop(tokio::spawn(fut)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static SEEN: Mutex<Vec<(&'static str, u64)>> = Mutex::new(Vec::new());

    fn carry_probe() -> Option<Carried> {
        Some(Arc::new(7u64))
    }

    fn enter_probe(carried: &Carried) -> u64 {
        let value = *carried.downcast_ref::<u64>().expect("the probe carries a u64");
        SEEN.lock().unwrap().push(("enter", value));
        value
    }

    fn exit_probe(entered: u64) {
        SEEN.lock().unwrap().push(("exit", entered));
    }

    static OBSERVER_PROBE: RequestObserver = RequestObserver { carry: carry_probe, enter: enter_probe, exit: exit_probe };

    /// Work carried with a context runs each poll between `enter` and `exit`
    /// for it, and work spawned inside it takes the same context rather than
    /// reading the code that spawns it.
    #[test]
    fn work_runs_for_what_it_was_carried_with() {
        assert!(set_request_observer(&OBSERVER_PROBE));
        assert!(!set_request_observer(&OBSERVER_PROBE), "the first observer set stays");
        let inner: Arc<Mutex<Option<u64>>> = Arc::default();
        let seen_inside = inner.clone();
        let work = observed(Some(Arc::new(42u64)), async move {
            let carried = carry().expect("work inside carries");
            *seen_inside.lock().unwrap() = carried.downcast_ref::<u64>().copied();
        });
        let mut work = std::pin::pin!(work);
        let ready = work.as_mut().poll(&mut Context::from_waker(std::task::Waker::noop()));
        assert!(ready.is_ready(), "the work finishes in one poll");
        assert_eq!(*inner.lock().unwrap(), Some(42), "work started inside a request's work takes the request's");
        assert_eq!(*SEEN.lock().unwrap(), [("enter", 42), ("exit", 42)]);
        let outside = carry().expect("the observer carries");
        assert_eq!(outside.downcast_ref::<u64>(), Some(&7), "outside a request's work, the observer reads the code running");
    }
}
