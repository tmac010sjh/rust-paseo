//! Bounded public-API checks, not a model of the cryptographic primitives.
use std::{
    collections::VecDeque,
    fmt::Debug,
    panic::{RefUnwindSafe, catch_unwind},
};

use paseo_relay::{
    ClientHandshake, EncryptedChannel, Error, Frame, FrameKind, KeyPair, SecurityMode, WireFrame,
    accept_daemon_hello,
    channel::{ChannelEvent, NOISE_PROLOGUE},
    noise::{CipherState, HandshakeState, NOISE_NK_PROTOCOL_NAME, SymmetricState, TransportKeys},
    protected_records::{decode_protected_record, encode_protected_record},
};

const SEED: u64 = 0x7270_3776_4e4b_0001;

// Public synthetic test inputs only. Never replace the channel's own randomness.
fn fixture(label: u8) -> [u8; 32] {
    let mut bytes = [label; 32];
    bytes[..8].copy_from_slice(&SEED.to_le_bytes());
    bytes
}

// Replay each prefix from scratch, breadth first. No merging of states with
// different histories: the first failing prefix is shortest in this domain.
// The driver returns enabled actions based on its model, not the SUT verdict.
fn explore<A: Copy + Debug + RefUnwindSafe>(
    case: &str,
    depth: usize,
    run: impl Fn(&[A]) -> Vec<A> + RefUnwindSafe,
) -> usize {
    let mut queue = VecDeque::from([Vec::new()]);
    let mut checked = 0;
    while let Some(trace) = queue.pop_front() {
        let actions = catch_unwind(|| run(&trace))
            .unwrap_or_else(|_| panic!("seed={SEED:#018x} case={case} shortest={trace:?}"));
        if !trace.is_empty() {
            checked += 1;
        }
        if trace.len() < depth {
            for action in actions {
                let mut next = trace.clone();
                next.push(action);
                queue.push_back(next);
            }
        }
    }
    checked
}

#[derive(Clone, Copy, Debug)]
enum Nk {
    Write,
    Read,
    DamagedRead,
    Open,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Write,
    Read,
    Complete,
    Open,
    Failed,
}

fn check_transport(mut a: TransportKeys, mut b: TransportKeys) {
    let mut previous = None;
    for (send, recv) in [(&mut a.send, &mut b.receive), (&mut b.send, &mut a.receive)] {
        assert!(send.has_key() && recv.has_key());
        assert_eq!((send.nonce(), recv.nonce()), (0, 0));
        let wire = encode_protected_record(FrameKind::Text, b"open", send).unwrap();
        assert!(previous.as_ref() != Some(&wire));
        assert_eq!(
            decode_protected_record(&wire, recv).unwrap(),
            Frame::text("open")
        );
        assert_eq!((send.nonce(), recv.nonce()), (1, 1));
        previous = Some(wire);
    }
}

fn handshake(initiator: bool, trace: &[Nk]) -> Vec<Nk> {
    let key = KeyPair::from_secret(fixture(1));
    let client = HandshakeState::initiator(
        key.public_key,
        NOISE_PROLOGUE,
        Some(KeyPair::from_secret(fixture(2))),
    );
    let daemon =
        HandshakeState::responder(key, NOISE_PROLOGUE, Some(KeyPair::from_secret(fixture(3))));
    let (mut local, mut peer, mut phase) = if initiator {
        (client, daemon, Phase::Write)
    } else {
        (daemon, client, Phase::Read)
    };
    for action in trace {
        let before = local.handshake_hash();
        match (phase, action) {
            (Phase::Write, Nk::Write) => {
                let msg = local.write_message(&[1, 1]).unwrap();
                assert_eq!(peer.read_message(&msg).unwrap(), [1, 1]);
                phase = if initiator {
                    Phase::Read
                } else {
                    Phase::Complete
                };
            }
            (Phase::Read, Nk::Read | Nk::DamagedRead) => {
                let mut msg = peer.write_message(&[1, 1]).unwrap();
                if matches!(action, Nk::DamagedRead) {
                    *msg.last_mut().unwrap() ^= 1;
                    assert!(matches!(
                        local.read_message(&msg),
                        Err(Error::Authentication)
                    ));
                    phase = Phase::Failed;
                } else {
                    assert_eq!(local.read_message(&msg).unwrap(), [1, 1]);
                    phase = if initiator {
                        Phase::Complete
                    } else {
                        Phase::Write
                    };
                }
            }
            (Phase::Complete, Nk::Open) => {
                check_transport(local.split().unwrap(), peer.split().unwrap());
                phase = Phase::Open;
            }
            _ => {
                let error = match action {
                    Nk::Write => local.write_message(&[1, 1]).err(),
                    Nk::Read | Nk::DamagedRead => local.read_message(&[]).err(),
                    Nk::Open => local.split().err(),
                };
                assert!(matches!(error, Some(Error::Protocol(_))));
                assert!(local.handshake_hash() == before);
            }
        }
        assert_eq!(
            local.is_complete(),
            matches!(phase, Phase::Complete | Phase::Open)
        );
        if phase == Phase::Failed {
            assert!(local.handshake_hash() == [0; 32]);
        } else {
            assert!(local.handshake_hash() == peer.handshake_hash());
        }
    }
    vec![Nk::Write, Nk::Read, Nk::DamagedRead, Nk::Open]
}

#[test]
fn nk_turns_failure_and_single_open() {
    for (case, initiator) in [("initiator", true), ("responder", false)] {
        assert_eq!(explore(case, 4, |trace| handshake(initiator, trace)), 340);
    }
}

#[derive(Clone, Copy, Debug)]
enum Record {
    Send,
    TwoChunks,
    First,
    Latest,
    BadAd,
    Rekey,
}

struct Packet {
    epoch: u8,
    start: u64,
    end: u64,
    frame: Frame,
    wire: Vec<u8>,
}

fn install(tx: &mut CipherState, rx: &mut CipherState, epoch: u8, start: u64) {
    for state in [tx, rx] {
        state.initialize_key(Some(fixture(10 + epoch)), start);
    }
}

fn records(start: u64, trace: &[Record]) -> Vec<Record> {
    use Record::*;
    let (mut tx, mut rx) = (CipherState::new(), CipherState::new());
    let (mut epoch, mut sent, mut received) = (0, start, Some(start));
    let mut saved = Vec::<Packet>::new();
    install(&mut tx, &mut rx, epoch, start);
    for action in trace {
        match action {
            Send | TwoChunks => {
                // Independent of the production chunk count / wire length helpers.
                let (frame, chunks) = match action {
                    Send => (Frame::text(""), 1),
                    _ => (Frame::binary(vec![0xa5; 65_514]), 2),
                };
                let result = encode_protected_record(frame.kind, &frame.data, &mut tx);
                if let Some(end) = sent.checked_add(chunks) {
                    let wire = result.unwrap();
                    assert_eq!(wire.len(), frame.data.len() + 24 * chunks as usize);
                    assert!(saved.iter().all(|p| p.wire != wire));
                    saved.push(Packet {
                        epoch,
                        start: sent,
                        end,
                        frame,
                        wire,
                    });
                    sent = end;
                } else {
                    // A partial encode reserves the last usable nonce, but must
                    // never publish a prefix or allow a later retry to wrap.
                    assert!(matches!(result, Err(Error::Protocol("nonce exhausted"))));
                    sent = u64::MAX;
                }
            }
            First | Latest => {
                let packet = if matches!(action, First) {
                    &saved[0]
                } else {
                    saved.last().unwrap()
                };
                let result = decode_protected_record(&packet.wire, &mut rx);
                if received == Some(packet.start) && packet.epoch == epoch {
                    assert!(result.unwrap() == packet.frame);
                    received = Some(packet.end);
                } else {
                    match received {
                        None => assert!(matches!(
                            result,
                            Err(Error::Protocol("protected record requires a transport key"))
                        )),
                        Some(u64::MAX) => {
                            assert!(matches!(result, Err(Error::Protocol("nonce exhausted"))))
                        }
                        _ => assert!(matches!(result, Err(Error::Authentication))),
                    }
                    received = None;
                }
            }
            BadAd => {
                // Raw AEAD failure (unlike record failure) leaves the expected
                // nonce usable for a subsequent correctly framed delivery.
                let wire = &saved.last().unwrap().wire;
                let len = u16::from_be_bytes([wire[0], wire[1]]) as usize;
                assert!(matches!(
                    rx.decrypt_with_ad(b"not empty", &wire[2..2 + len]),
                    Err(Error::Authentication)
                ));
            }
            Rekey => {
                epoch += 1;
                sent = 0;
                received = Some(0);
                install(&mut tx, &mut rx, epoch, 0);
            }
        }
        assert!(tx.has_key());
        assert_eq!(tx.nonce(), sent);
        assert_eq!(rx.has_key(), received.is_some());
        assert_eq!(rx.nonce(), received.unwrap_or(u64::MAX));
    }
    let mut actions = vec![Send, Rekey];
    if !saved.is_empty() {
        actions.push(First);
    }
    if saved.len() > 1 {
        actions.push(Latest);
    }
    if saved
        .last()
        .is_some_and(|p| p.epoch == epoch && received == Some(p.start))
    {
        actions.push(BadAd);
    }
    // Bound the expensive 65 KiB case to one leading record and two follow-ups.
    if trace.is_empty() {
        actions.push(TwoChunks);
    }
    if matches!(trace.first(), Some(TwoChunks)) && trace.len() == 3 {
        actions.clear();
    }
    actions
}

#[test]
fn records_track_epoch_position_and_exhaustion() {
    for (start, expected) in [
        (0, 400),
        (u64::MAX - 2, 403),
        (u64::MAX - 1, 343),
        (u64::MAX, 156),
    ] {
        let count = explore(&format!("record/{start}"), 5, |trace| records(start, trace));
        assert_eq!(count, expected);
    }
}

#[derive(Clone, Copy, Debug)]
enum Mix {
    Data,
    Rekey,
    Replay,
    Split,
}

// Mirror the transcript without consuming any cipher nonce. The first message
// after mix_key must match this unused instance even after prior traffic.
fn unused(epoch: u8, history: &[Vec<u8>]) -> SymmetricState {
    let mut state = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
    for i in 0..=epoch {
        state.mix_key(&fixture(30 + i)).unwrap();
    }
    for wire in history {
        state.mix_hash(wire).unwrap();
    }
    state
}

fn symmetric(trace: &[Mix]) -> Vec<Mix> {
    use Mix::*;
    let (mut epoch, mut history, mut split) = (0, Vec::<Vec<u8>>::new(), false);
    let (mut tx, mut rx, mut mirror) = (unused(0, &[]), unused(0, &[]), unused(0, &[]));
    for action in trace {
        let before = rx.handshake_hash();
        if split {
            let error = match action {
                Data => tx.encrypt_and_hash(b"data").err(),
                Rekey => tx.mix_key(&fixture(40)).err(),
                Replay => rx.decrypt_and_hash(&history[0]).err(),
                Split => tx.split().err(),
            };
            assert!(matches!(error, Some(Error::Protocol(_))));
        } else {
            match action {
                Data => {
                    let wire = tx.encrypt_and_hash(b"data").unwrap();
                    assert!(wire == mirror.encrypt_and_hash(b"data").unwrap());
                    assert_eq!(rx.decrypt_and_hash(&wire).unwrap(), b"data");
                    history.push(wire);
                }
                Rekey => {
                    // Prepare an old-key message with exactly the current AD.
                    let stale = mirror.encrypt_and_hash(b"data").unwrap();
                    epoch += 1;
                    tx.mix_key(&fixture(30 + epoch)).unwrap();
                    rx.mix_key(&fixture(30 + epoch)).unwrap();
                    assert!(matches!(
                        rx.decrypt_and_hash(&stale),
                        Err(Error::Authentication)
                    ));
                    mirror = unused(epoch, &history);
                }
                Replay => assert!(matches!(
                    rx.decrypt_and_hash(&history[0]),
                    Err(Error::Authentication)
                )),
                Split => {
                    let (send, receive) = tx.split().unwrap();
                    let (peer_receive, peer_send) = rx.split().unwrap();
                    check_transport(
                        TransportKeys { send, receive },
                        TransportKeys {
                            send: peer_send,
                            receive: peer_receive,
                        },
                    );
                    split = true;
                }
            }
        }
        assert!(tx.handshake_hash() == rx.handshake_hash());
        if split || !matches!(action, Data) {
            assert!(rx.handshake_hash() == before);
        }
    }
    let mut actions = vec![Data, Rekey, Split];
    if !history.is_empty() {
        actions.push(Replay);
    }
    actions
}

#[test]
fn mix_key_restarts_position_and_split_is_terminal() {
    assert_eq!(explore("symmetric", 4, symmetric), 174);
}

fn pending(key: &KeyPair) -> (ClientHandshake, EncryptedChannel, WireFrame) {
    let client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    let (daemon, ready) =
        accept_daemon_hello(key, SecurityMode::Protected, client.hello()).unwrap();
    (client, daemon, ready)
}

#[derive(Clone, Copy, Debug)]
enum Envelope {
    Unrelated,
    Open,
    Stripped,
    Malformed,
}

#[test]
fn only_one_recognized_ready_can_finish_a_handshake() {
    use Envelope::*;
    let key = KeyPair::from_secret(fixture(1));
    let count = explore("ready", 2, |trace| {
        let (mut client, mut daemon, ready) = pending(&key);
        let hello = client.hello().clone();
        let mut finished = false;
        for action in trace {
            let input = match action {
                Unrelated => WireFrame::Binary(vec![1]),
                Open => ready.clone(),
                Stripped => WireFrame::Text(r#"{"type":"e2ee_ready"}"#.into()),
                Malformed => WireFrame::Text(r#"{"type":"e2ee_ready","protected":null}"#.into()),
            };
            let result = client.receive_ready(&input);
            if finished {
                assert!(matches!(result, Err(Error::Protocol("handshake complete"))));
            } else {
                match action {
                    Unrelated => assert!(matches!(result, Ok(None))),
                    Open => {
                        let mut channel = result.unwrap().unwrap();
                        assert_eq!(channel.security_mode(), SecurityMode::Protected);
                        transfer(&mut channel, &mut daemon);
                    }
                    Stripped | Malformed => assert!(matches!(result, Err(Error::Protocol(_)))),
                }
                finished = !matches!(action, Unrelated);
            }
            assert!(client.hello() == &hello);
        }
        vec![Unrelated, Open, Stripped, Malformed]
    });
    assert_eq!(count, 20);
}

struct Pair {
    sender: EncryptedChannel,
    receiver: EncryptedChannel,
    hello: WireFrame,
    ready: WireFrame,
}

fn open(key: &KeyPair, to_client: bool) -> Pair {
    let (mut client, daemon, ready) = pending(key);
    let hello = client.hello().clone();
    let client = client.receive_ready(&ready).unwrap().unwrap();
    let (sender, receiver) = if to_client {
        (daemon, client)
    } else {
        (client, daemon)
    };
    for endpoint in [&sender, &receiver] {
        assert!(endpoint.is_open() && endpoint.binary_ciphertext());
        assert_eq!(endpoint.security_mode(), SecurityMode::Protected);
    }
    Pair {
        sender,
        receiver,
        hello,
        ready,
    }
}

fn deliver(rx: &mut EncryptedChannel, wire: &WireFrame) {
    assert!(matches!(rx.receive(wire), Ok(ChannelEvent::Frame(f)) if f == Frame::text("same")));
}

fn transfer(tx: &mut EncryptedChannel, rx: &mut EncryptedChannel) -> WireFrame {
    let wire = tx.encode_text("same").unwrap();
    deliver(rx, &wire);
    wire
}

type CloseCause = (u16, &'static str);

fn check_closed(channel: &mut EncryptedChannel, (code, reason): CloseCause) {
    assert!(!channel.is_open());
    assert!(matches!(channel.encode_text("later"), Err(Error::Closed)));
    assert!(matches!(
        channel.encode(&Frame::binary([])),
        Err(Error::Closed)
    ));
    assert!(matches!(
        channel.receive(&WireFrame::Binary(vec![])),
        Err(Error::Closed)
    ));
    channel.close(1001, "must not replace the first close");
    let info = channel.close_info().unwrap();
    assert_eq!((info.code, info.reason.as_str()), (code, reason));
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Record,
    Retry,
    ChangedHello,
    Replay,
    OutOfOrder,
    OtherConnection,
    Close,
    Reconnect,
}

fn sessions(key: &KeyPair, to_client: bool, trace: &[Step]) -> Vec<Step> {
    use Step::*;
    let mut pair = open(key, to_client);
    let mut other = open(key, to_client);
    let mut history = Vec::new();
    let mut closed: Option<CloseCause> = None;
    for step in trace {
        // Keep a real record in flight on a sibling connection across every
        // operation, including fatal errors and reconnects under the same identity.
        let probe = other.sender.encode_text("same").unwrap();
        match step {
            Record => {
                let wire = transfer(&mut pair.sender, &mut pair.receiver);
                assert!(!history.contains(&wire));
                history.push(wire);
                transfer(&mut pair.receiver, &mut pair.sender);
            }
            Retry => {
                let (client, daemon) = if to_client {
                    (&mut pair.receiver, &mut pair.sender)
                } else {
                    (&mut pair.sender, &mut pair.receiver)
                };
                assert!(
                    matches!(daemon.receive(&pair.hello), Ok(ChannelEvent::Reply(w)) if w == pair.ready)
                );
                assert!(matches!(
                    client.receive(&pair.ready),
                    Ok(ChannelEvent::Ignored)
                ));
            }
            ChangedHello => {
                let WireFrame::Text(hello) = &pair.hello else {
                    unreachable!()
                };
                let changed = WireFrame::Text(format!(" {hello}"));
                assert!(matches!(
                    pair.receiver.receive(&changed),
                    Err(Error::Protocol(_))
                ));
                closed = Some((1008, "E2EE re-handshake transcript mismatch"));
            }
            Replay | OutOfOrder | OtherConnection => {
                let wire = match step {
                    Replay => &history[0],
                    OutOfOrder => {
                        let _skipped = pair.sender.encode_text("same").unwrap();
                        &pair.sender.encode_text("same").unwrap()
                    }
                    _ => &probe,
                };
                assert!(matches!(
                    pair.receiver.receive(wire),
                    Err(Error::Authentication)
                ));
                closed = Some((if to_client { 4003 } else { 1011 }, "authentication failed"));
            }
            Close => {
                pair.receiver.close(1000, "done");
                closed = Some((1000, "done"));
            }
            Reconnect => {
                pair.sender.close(1001, "disconnect");
                pair.receiver.close(1001, "disconnect");
                let next = open(key, to_client);
                check_closed(&mut pair.sender, (1001, "disconnect"));
                check_closed(
                    &mut pair.receiver,
                    closed.take().unwrap_or((1001, "disconnect")),
                );
                pair = next;
                // Retain the archive: the first wire is now from an older session.
            }
        }
        assert!(pair.sender.is_open() && pair.sender.close_info().is_none());
        if let Some(cause) = closed {
            check_closed(&mut pair.receiver, cause);
        } else {
            assert!(pair.receiver.is_open() && pair.receiver.close_info().is_none());
        }
        deliver(&mut other.receiver, &probe);
        transfer(&mut other.receiver, &mut other.sender);
    }
    if closed.is_some() {
        return vec![Reconnect]; // closed-state probes already ran in check_closed
    }
    let mut actions = vec![Record, Retry, Close, Reconnect, OtherConnection, OutOfOrder];
    if !to_client {
        actions.push(ChangedHello);
    }
    if !history.is_empty() {
        actions.push(Replay);
    }
    actions
}

#[test]
fn duplex_retry_close_reconnect_and_connection_isolation() {
    let key = KeyPair::from_secret(fixture(1));
    for (case, to_client, expected) in [("to-client", true, 115), ("to-daemon", false, 142)] {
        let count = explore(case, 3, |trace| sessions(&key, to_client, trace));
        assert_eq!(count, expected);
    }
}
