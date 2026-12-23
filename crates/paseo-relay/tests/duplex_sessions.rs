use paseo_relay::{
    ClientHandshake, EncryptedChannel, Frame, KeyPair, SecurityMode, WireFrame,
    accept_daemon_hello, channel::ChannelEvent, protected_records::MAX_CHUNK_DATA_BYTES,
};

const SEED: u64 = 0x6d75_6c74_6970_6c78;
const SESSIONS: usize = 4;
const CYCLE: usize = 6;

fn open_pair() -> Option<[EncryptedChannel; 2]> {
    let key = KeyPair::generate();
    let mut handshake = ClientHandshake::new(key.public_key, SecurityMode::Protected).ok()?;
    let (daemon, ready) =
        accept_daemon_hello(&key, SecurityMode::Protected, handshake.hello()).ok()?;
    let client = handshake.receive_ready(&ready).ok()??;
    Some([client, daemon])
}

// Shuffle only the test schedule, never the handshake's randomness.
fn shuffle(lanes: &mut [usize], state: &mut u64) {
    for i in (1..lanes.len()).rev() {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        lanes.swap(i, (*state % (i + 1) as u64) as usize);
    }
}

// Lane 2*s is client -> daemon for session s; 2*s+1 is daemon -> client.
fn sample(lane: usize, index: usize) -> Frame {
    let len = match (lane + index) % CYCLE {
        0 => return Frame::text(format!("通道{lane}：第{index}帧，你好！")),
        1 => return Frame::text(""),
        2 => MAX_CHUNK_DATA_BYTES - 1,
        3 => MAX_CHUNK_DATA_BYTES,
        4 => MAX_CHUNK_DATA_BYTES + 1,
        _ => 2 * MAX_CHUNK_DATA_BYTES + 1,
    };
    let tag = (lane * 2 * CYCLE + index) as u8;
    let data: Vec<_> = (0..len).map(|i| (i as u8).wrapping_add(tag)).collect();
    Frame::binary(data)
}

#[derive(Default)]
struct Traffic {
    pending: Option<WireFrame>,
    sent: usize,
    received: usize,
    predicted_bytes: u64,
    delivered_bytes: u64,
}

impl Traffic {
    fn send(&mut self, sender: &mut EncryptedChannel, lane: usize) -> WireFrame {
        let index = self.sent;
        let frame = sample(lane, index);
        let predicted = sender.outbound_wire_byte_length(&frame);
        let by_kind = sender.outbound_wire_byte_length_for(frame.kind, frame.data.len());
        let wire = sender
            .encode(&frame)
            .unwrap_or_else(|_| panic!("seed={SEED} lane={lane} index={index}"));
        assert!(
            predicted == by_kind && predicted == wire.byte_length() as u64,
            "seed={SEED} lane={lane} index={index}"
        );
        self.sent += 1;
        self.predicted_bytes += predicted;
        wire
    }

    fn deliver(&mut self, receiver: &mut EncryptedChannel, lane: usize, wire: WireFrame) {
        let index = self.received;
        // Rebuild the expected frame from the receive cursor, not the send queue.
        assert!(
            matches!(receiver.receive(&wire), Ok(ChannelEvent::Frame(got)) if got == sample(lane, index)),
            "seed={SEED} lane={lane} index={index}"
        );
        self.received += 1;
        self.delivered_bytes += wire.byte_length() as u64;
    }
}

#[test]
fn interleaved_duplex_sessions_balance_wire_bytes_across_partial_close() {
    let mut pairs: Vec<_> = (0..SESSIONS)
        .map(|session| {
            let pair = open_pair().unwrap_or_else(|| panic!("seed={SEED} session={session}"));
            assert!(
                pair.iter()
                    .all(|ep| ep.is_open() && ep.security_mode() == SecurityMode::Protected),
                "seed={SEED} session={session}"
            );
            pair
        })
        .collect();
    let mut traffic: [Traffic; SESSIONS * 2] = std::array::from_fn(|_| Traffic::default());
    let mut state = SEED;

    for (phase, keep) in [SESSIONS / 2, 0].into_iter().enumerate() {
        let mut lanes: Vec<_> = (0..pairs.len() * 2).collect();
        for _ in 0..CYCLE {
            shuffle(&mut lanes, &mut state);
            for &lane in &lanes {
                let pair = &mut pairs[lane / 2];
                let flow = &mut traffic[lane];
                // Send before delivering the previous frame: two in flight at most.
                let wire = flow.send(&mut pair[lane % 2], lane);
                if let Some(previous) = flow.pending.replace(wire) {
                    flow.deliver(&mut pair[1 - lane % 2], lane, previous);
                }
            }
        }

        // Only drain the retiring pairs. Survivors keep both directions in flight.
        let count = (phase + 1) * CYCLE;
        for (session, pair) in pairs.iter_mut().enumerate().skip(keep) {
            for direction in 0..2 {
                let lane = 2 * session + direction;
                let flow = &mut traffic[lane];
                let last = flow
                    .pending
                    .take()
                    .unwrap_or_else(|| panic!("seed={SEED} lane={lane} index={count}"));
                flow.deliver(&mut pair[1 - direction], lane, last);
                assert!(
                    flow.sent == count
                        && flow.received == count
                        && flow.predicted_bytes == flow.delivered_bytes,
                    "seed={SEED} lane={lane} index={count}"
                );
            }
            for endpoint in pair {
                endpoint.close(1000, "done");
                assert!(
                    !endpoint.is_open()
                        && endpoint.close_info().is_some_and(|info| info.code == 1000),
                    "seed={SEED} session={session} index={count}"
                );
            }
        }
        pairs.truncate(keep);
    }
}
