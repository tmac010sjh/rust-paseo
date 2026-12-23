//! Append-only oracle: only the scripted writer supplies expected bytes.
use std::io::ErrorKind;

use paseo_pty::{Replay, Session, Subscription};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};

pub struct History {
    bytes: Vec<u8>,
    capacity: usize,
}

impl History {
    pub fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::new(),
            capacity,
        }
    }

    pub fn append(&mut self, frame: &[u8]) {
        self.bytes.extend_from_slice(frame);
    }

    pub fn end(&self) -> usize {
        self.bytes.len()
    }

    fn check(&self, replay: &Replay, from: usize, end: usize) {
        let start = from.max(end.saturating_sub(self.capacity));
        assert_eq!(
            replay.start_offset, start as u64,
            "request {from}, cut {end}"
        );
        assert_eq!(replay.end_offset, end as u64);
        assert_eq!(
            replay.data,
            self.bytes[start..end],
            "replay [{start},{end})"
        );
    }

    // No more output can arrive until the next command. Exercise every retained
    // offset, the eviction boundary on both sides, and a distant stale request.
    pub fn barrier(&self, session: &Session) {
        let end = self.end();
        self.check(&session.replay(), 0, end);
        let oldest = end.saturating_sub(self.capacity);
        for from in std::iter::once(0).chain(oldest.saturating_sub(1)..=end) {
            self.check(&session.replay_from(from as u64).unwrap(), from, end);
        }
        assert_eq!(
            session.replay_from(end as u64 + 1).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[derive(Default)]
pub struct Viewer {
    next: usize,
    live: Option<Subscription>,
}

impl Viewer {
    pub fn detach(&mut self) {
        self.live = None; // keep the acknowledged byte position
    }

    pub fn connected(&self) -> bool {
        self.live.is_some()
    }

    fn consume(&mut self, history: &History, bytes: &[u8]) {
        let end = self.next + bytes.len();
        assert_eq!(
            bytes,
            &history.bytes[self.next..end],
            "viewer [{},{end})",
            self.next
        );
        self.next = end;
    }

    pub fn attach(&mut self, session: &Session, history: &History, min_cut: usize) {
        assert!(!self.connected() && self.next <= min_cut);
        let sub = session.attach();
        let replay = &sub.replay;
        // A racing attach can linearize anywhere inside the one released frame.
        let cut = usize::try_from(replay.end_offset).unwrap();
        assert!(
            (min_cut..=history.end()).contains(&cut),
            "unexpected attach cut {cut}"
        );
        history.check(replay, 0, cut);

        // Ignore already delivered bytes, skipping only a proven eviction gap.
        let oldest = replay.start_offset as usize;
        self.next = self.next.max(oldest);
        self.consume(history, &replay.data[self.next - oldest..]);
        assert_eq!(self.next, cut);
        self.live = Some(sub);
    }

    pub async fn drain(&mut self, history: &History, closed: bool) -> usize {
        let mut chunks = 0;
        while self.next < history.end() {
            let chunk = self
                .live
                .as_mut()
                .unwrap()
                .recv()
                .await
                .expect("live output");
            assert_eq!(chunk.offset, self.next as u64, "live gap or duplicate");
            assert!(!chunk.data.is_empty());
            self.consume(history, &chunk.data);
            assert_eq!(chunk.end_offset(), self.next as u64);
            chunks += 1;
        }
        let expected = if closed {
            TryRecvError::Closed
        } else {
            TryRecvError::Empty
        };
        assert_eq!(self.live.as_mut().unwrap().try_recv(), Err(expected));
        chunks
    }

    pub async fn recover_lag(&mut self, session: &Session, history: &History, published: usize) {
        // Both pauses end in LIVE separately acknowledged single-byte frames.
        // Thus the live queue has a known byte boundary even if earlier writes
        // fragmented. Only the count of earlier chunks comes from the fast peer.
        let buffered = history.end() - super::LIVE;
        assert!(self.next < buffered && published > super::LIVE);
        assert_eq!(
            self.live.as_mut().unwrap().recv().await,
            Err(RecvError::Lagged((published - super::LIVE) as u64))
        );
        let replay = session.replay_from(self.next as u64).unwrap();
        history.check(&replay, self.next, history.end());
        // Take the missing prefix from replay, not the overlap with queued live
        // chunks. A tiny ring may have evicted bytes still in the live queue.
        let start = replay.start_offset as usize;
        self.next = start.min(buffered);
        self.consume(history, &replay.data[..buffered.saturating_sub(start)]);
        assert_eq!(self.next, buffered);
    }
}
