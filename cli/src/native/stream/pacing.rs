//! How fast the live screencast is captured (fleetmux fork).
//!
//! Chrome has no capture-rate setting, only a window: it skips a compositor frame, before copying or
//! encoding it, while more than two captured frames are unacknowledged (`PageHandler`'s
//! `kMaxScreencastFramesInFlight`). So the rate of `Page.screencastFrameAck` is the rate of capture.
//!
//! A skipped frame is never sent later. When a page stops changing while the window is closed, its final
//! picture is lost, and only a new cast produces it; [`CapturePacer::recapture_at`] says when.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

/// Unacknowledged frames at which Chrome stops capturing.
const CAPTURE_WINDOW: u32 = 3;

/// How long an open window has to stay quiet before the page counts as settled. Longer than the gap
/// between frames of a page drawing at 10 fps, so a slow animation is not mistaken for a still page.
const SETTLE: Duration = Duration::from_millis(200);

/// The frame cap of every connected client. Capture runs at the highest of them.
#[derive(Default)]
pub(super) struct CaptureDemand {
    next_id: AtomicU64,
    caps: Mutex<HashMap<u64, u32>>,
}

impl CaptureDemand {
    /// Adds a client with its `maxFps` (0 = uncapped). It counts until the returned seat is dropped.
    pub(super) fn join(self: &Arc<Self>, max_fps: u32) -> DemandSeat {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let seat = DemandSeat {
            demand: Arc::clone(self),
            id,
        };
        seat.set(max_fps);
        seat
    }

    /// The rate that satisfies every client. 0 means uncapped, which is also the answer with no clients:
    /// stopping the cast is the caller's decision, not a rate.
    pub(super) fn max_fps(&self) -> u32 {
        let caps = self.caps.lock().unwrap_or_else(|err| err.into_inner());
        if caps.values().any(|fps| *fps == 0) {
            return 0;
        }
        caps.values().copied().max().unwrap_or(0)
    }
}

/// One client's entry in [`CaptureDemand`].
pub(super) struct DemandSeat {
    demand: Arc<CaptureDemand>,
    id: u64,
}

impl DemandSeat {
    pub(super) fn set(&self, max_fps: u32) {
        self.demand
            .caps
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(self.id, max_fps);
    }
}

impl Drop for DemandSeat {
    fn drop(&mut self) {
        self.demand
            .caps
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&self.id);
    }
}

/// Decides when to acknowledge captured frames, and when the page's last picture has to be recaptured.
#[derive(Default)]
pub(super) struct CapturePacer {
    /// Minimum time between acknowledgements. Zero = acknowledge on arrival.
    interval: Duration,
    /// CDP's id for the running cast. It changes on every start, and Chrome's window restarts with it.
    cast: i64,
    unacked: u32,
    last_ack: Option<Instant>,
    /// Chrome may have skipped a frame newer than the last one received.
    may_have_skipped: bool,
    /// The later of the last arrival and the moment the window reopened.
    quiet_since: Option<Instant>,
}

impl CapturePacer {
    pub(super) fn set_max_fps(&mut self, max_fps: u32) {
        self.interval = match max_fps {
            0 => Duration::ZERO,
            fps => Duration::from_micros(1_000_000 / fps as u64),
        };
    }

    pub(super) fn frame_arrived(&mut self, cast: i64, now: Instant) {
        if cast != self.cast {
            *self = Self {
                interval: self.interval,
                cast,
                ..Self::default()
            };
        }
        self.unacked += 1;
        // One below the window: a frame Chrome is still encoding already occupies a slot there.
        self.may_have_skipped = self.unacked + 1 >= CAPTURE_WINDOW;
        self.quiet_since = Some(now);
    }

    /// When the next acknowledgement is due. `None` when nothing is owed.
    pub(super) fn ack_at(&self, now: Instant) -> Option<Instant> {
        (self.unacked > 0).then(|| self.last_ack.map_or(now, |sent| sent + self.interval))
    }

    /// Takes the acknowledgement that is due, as the cast id to acknowledge.
    pub(super) fn take_due_ack(&mut self, now: Instant) -> Option<i64> {
        if self.ack_at(now)? > now {
            return None;
        }
        if self.unacked >= CAPTURE_WINDOW {
            self.quiet_since = Some(now);
        }
        self.unacked -= 1;
        self.last_ack = Some(now);
        Some(self.cast)
    }

    /// When to restart the cast to get the page's current picture. `None` while the newest frame
    /// received is known to be current, or while the window is closed and silence proves nothing.
    pub(super) fn recapture_at(&self) -> Option<Instant> {
        if !self.may_have_skipped || self.unacked >= CAPTURE_WINDOW {
            return None;
        }
        self.quiet_since.map(|since| since + SETTLE)
    }

    /// The cast is being restarted, so nothing from the old one is owed or missing any more.
    pub(super) fn recaptured(&mut self) {
        *self = Self {
            interval: self.interval,
            cast: self.cast,
            ..Self::default()
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn capture_demand_is_the_highest_cap_of_the_connected_clients() {
        let demand = Arc::new(CaptureDemand::default());
        assert_eq!(demand.max_fps(), 0);
        let slow = demand.join(10);
        assert_eq!(demand.max_fps(), 10);
        let fast = demand.join(60);
        assert_eq!(demand.max_fps(), 60);
        slow.set(0);
        assert_eq!(demand.max_fps(), 0, "an uncapped client lifts the cap");
        slow.set(10);
        drop(fast);
        assert_eq!(demand.max_fps(), 10, "a client that left no longer counts");
    }

    #[test]
    fn uncapped_frames_are_acknowledged_on_arrival_and_never_recaptured() {
        let t0 = Instant::now();
        let mut pacer = CapturePacer::default();
        for n in 0..20 {
            let now = t0 + ms(n * 16);
            pacer.frame_arrived(1, now);
            assert_eq!(pacer.take_due_ack(now), Some(1));
            assert_eq!(pacer.recapture_at(), None);
        }
    }

    #[test]
    fn a_frame_after_a_pause_is_acknowledged_at_once() {
        // What keeps a capped pane responsive: the cap spaces a run of frames, it does not delay the first.
        let t0 = Instant::now();
        let mut pacer = CapturePacer::default();
        pacer.set_max_fps(10);
        pacer.frame_arrived(1, t0);
        assert_eq!(pacer.take_due_ack(t0), Some(1));
        pacer.frame_arrived(1, t0 + ms(16));
        assert_eq!(pacer.take_due_ack(t0 + ms(16)), None);
        assert_eq!(pacer.take_due_ack(t0 + ms(100)), Some(1));
        pacer.frame_arrived(1, t0 + ms(500));
        assert_eq!(pacer.take_due_ack(t0 + ms(500)), Some(1));
    }

    #[test]
    fn loosening_the_cap_releases_what_is_held() {
        let t0 = Instant::now();
        let mut pacer = CapturePacer::default();
        pacer.set_max_fps(1);
        for _ in 0..3 {
            pacer.frame_arrived(1, t0);
        }
        assert_eq!(pacer.take_due_ack(t0), Some(1));
        assert_eq!(pacer.take_due_ack(t0 + ms(5)), None);
        pacer.set_max_fps(0);
        assert_eq!(pacer.take_due_ack(t0 + ms(5)), Some(1));
        assert_eq!(pacer.take_due_ack(t0 + ms(5)), Some(1));
        assert_eq!(pacer.take_due_ack(t0 + ms(5)), None);
    }

    #[test]
    fn a_recapture_waits_for_the_window_to_open_and_happens_once() {
        let t0 = Instant::now();
        let mut pacer = CapturePacer::default();
        pacer.set_max_fps(10);
        pacer.frame_arrived(1, t0);
        pacer.take_due_ack(t0);
        for _ in 0..3 {
            pacer.frame_arrived(1, t0 + ms(10));
        }
        assert_eq!(pacer.recapture_at(), None, "the window is closed");
        assert_eq!(pacer.take_due_ack(t0 + ms(100)), Some(1));
        assert_eq!(pacer.recapture_at(), Some(t0 + ms(300)));
        pacer.recaptured();
        assert_eq!(pacer.recapture_at(), None);
        // The new cast's picture must not ask for another one.
        pacer.frame_arrived(2, t0 + ms(310));
        assert_eq!(pacer.take_due_ack(t0 + ms(310)), Some(2));
        assert_eq!(pacer.recapture_at(), None);
    }
}
