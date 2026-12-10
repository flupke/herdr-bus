use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use herdr_bus::{Bus, Message, Outcome, Seq};

use crate::watch::{BACKSTOP, SETTLE, instant_of, watch};

/// A request that a prune deleted before its reply was read: it may have been handled.
pub(crate) fn outcome(bus: &Bus, seq: Seq) -> herdr_bus::Result<Outcome> {
    match bus.outcome(seq) {
        Err(herdr_bus::Error::NotARequest(_)) => Ok(Outcome::TimedOut { taken: true }),
        outcome => outcome,
    }
}

pub(crate) fn ask(
    bus: &Bus,
    path: &Path,
    output: &str,
    message: &Message,
    timeout: Duration,
) -> Result<(Seq, Outcome), Box<dyn std::error::Error>> {
    let (written, wakes) = mpsc::channel();
    let to_watcher = written.clone();
    let _watcher = watch(path, move || {
        let _ = to_watcher.send(());
    })
    .ok();
    let seq = bus.request(output, message, timeout)?;
    let mut look = Instant::now();
    loop {
        let now = Instant::now();
        if now >= look {
            match outcome(bus, seq)? {
                Outcome::Pending { deadline } => look = (now + BACKSTOP).min(instant_of(deadline)),
                outcome => return Ok((seq, outcome)),
            }
        }
        match wakes.recv_timeout(look.saturating_duration_since(Instant::now())) {
            Ok(()) => look = look.min(Instant::now() + SETTLE),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => unreachable!("`written` is held here"),
        }
    }
}
