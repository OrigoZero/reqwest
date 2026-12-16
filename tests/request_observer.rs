//! A blocking request's caller's context reaches the work done for it on the
//! client's runtime thread: the request's own work and the task of the
//! connection it opens, which reads the response's body.
mod support;

use std::sync::{Arc, Mutex};

use reqwest::request_observer::{set_request_observer, Carried, RequestObserver};
use support::server;

thread_local! {
    /// What the code on this thread runs for, as the test says.
    static RUNS_FOR: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Each poll the observer was told of: the thread it ran on and what it was
/// carried with.
static ENTERED: Mutex<Vec<(String, u64)>> = Mutex::new(Vec::new());

fn carry() -> Option<Carried> {
    let runs_for = RUNS_FOR.with(|r| r.get());
    (runs_for != 0).then(|| Arc::new(runs_for) as Carried)
}

fn enter(carried: &Carried) -> u64 {
    let runs_for = *carried.downcast_ref::<u64>().expect("the test carries a u64");
    let thread = std::thread::current().name().unwrap_or("").to_owned();
    ENTERED.lock().unwrap().push((thread, runs_for));
    runs_for
}

fn exit(_entered: u64) {}

static OBSERVER: RequestObserver = RequestObserver { carry, enter, exit };

#[test]
fn a_blocking_requests_work_runs_for_its_caller() {
    assert!(set_request_observer(&OBSERVER));
    let body = "x".repeat(256 * 1024);
    let served = body.clone();
    let server = server::http(move |_req| {
        let served = served.clone();
        async move { http::Response::new(served.into()) }
    });
    RUNS_FOR.with(|r| r.set(42));
    let url = format!("http://{}/body", server.addr());
    let text = reqwest::blocking::Client::builder()
        .no_proxy()
        .build()
        .expect("client")
        .get(&url)
        .send()
        .expect("request")
        .text()
        .expect("body");
    assert_eq!(text.len(), body.len());
    let entered = ENTERED.lock().unwrap().clone();
    let on_runtime: Vec<&(String, u64)> =
        entered.iter().filter(|(thread, _)| thread == "reqwest-internal-sync-runtime").collect();
    assert!(on_runtime.len() >= 2, "the request's work and its connection's task were polled for it: {entered:?}");
    assert!(on_runtime.iter().all(|(_, runs_for)| *runs_for == 42), "every poll on the runtime thread ran for the caller: {entered:?}");
}
