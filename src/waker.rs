//! Keeping the waker of whoever waits.
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
use std::cell::RefCell;
use std::task::Waker;

/// Replaces a registered waker, unless it wakes the same task already.
#[inline]
pub(crate) fn register(slot: &mut Option<Waker>, waker: &Waker) {
    match slot {
        Some(registered) => registered.clone_from(waker),
        None => *slot = Some(waker.clone()),
    }
}

/// Wakes whoever is registered. The slot is free again before that, because the
/// woken task can run at once and register anew.
#[cfg(all(feature = "http1", any(feature = "client", feature = "server")))]
pub(crate) fn wake(slot: &RefCell<Option<Waker>>) {
    let waker = slot.borrow_mut().take();
    if let Some(waker) = waker {
        waker.wake();
    }
}
