//! Validation-only JSON-lines peer for tests/node_interop.mjs. No network or home I/O.
use std::io::{self, BufRead, Write};

use paseo_relay::{base64, channel::ChannelEvent, crypto, noise::*, protected_records::*, *};
use serde_json::{Value, json};

enum Peer {
    Empty,
    Daemon(KeyPair, SecurityMode),
    Client(ClientHandshake),
    Open(EncryptedChannel),
}
fn mode(value: &Value) -> SecurityMode {
    if value.as_str() == Some("protected") {
        SecurityMode::Protected
    } else {
        SecurityMode::Legacy
    }
}
fn wire_value(wire: &WireFrame) -> Value {
    match wire {
        WireFrame::Text(text) => json!({"text":text}),
        WireFrame::Binary(bytes) => json!({"binary":base64::encode(bytes)}),
    }
}
fn parse_wire(value: &Value) -> Result<WireFrame> {
    if let Some(text) = value["text"].as_str() {
        Ok(WireFrame::Text(text.into()))
    } else {
        Ok(WireFrame::Binary(base64::decode(
            value["binary"]
                .as_str()
                .ok_or(Error::Protocol("missing wire"))?,
        )?))
    }
}
fn frame_value(frame: &Frame) -> Value {
    json!({"kind":if frame.kind==FrameKind::Text {"text"} else {"binary"},"data":base64::encode(&frame.data)})
}
fn parse_frame(value: &Value) -> Result<Frame> {
    let data = base64::decode(
        value["data"]
            .as_str()
            .ok_or(Error::Protocol("missing frame"))?,
    )?;
    Ok(Frame {
        kind: if value["kind"] == "text" {
            FrameKind::Text
        } else {
            FrameKind::Binary
        },
        data,
    })
}

fn vectors() -> Result<Value> {
    let static_key = KeyPair::from_secret([1; 32]);
    let mut i = HandshakeState::initiator(
        static_key.public_key,
        b"paseo-relay-e2ee/1",
        Some(KeyPair::from_secret([2; 32])),
    );
    let mut r = HandshakeState::responder(
        static_key.clone(),
        b"paseo-relay-e2ee/1",
        Some(KeyPair::from_secret([3; 32])),
    );
    let msg1 = i.write_message(&[1, 1])?;
    r.read_message(&msg1)?;
    let msg2 = r.write_message(&[1, 1])?;
    i.read_message(&msg2)?;
    let mut ik = i.split()?;
    let mut rk = r.split()?;
    let mut records = Vec::new();
    for size in [0, 1, 65512, 65513, 65514, 131026, 131027] {
        let data = (0..size).map(|x| (x % 251) as u8).collect::<Vec<_>>();
        let record = encode_protected_record(FrameKind::Binary, &data, &mut ik.send)?;
        let decoded = decode_protected_record(&record, &mut rk.receive)?;
        if decoded.data != data {
            return Err(Error::Protocol("vector mismatch"));
        }
        records.push(json!({"size":size,"record":base64::encode(&record)}));
    }
    let reverse = encode_protected_record(FrameKind::Text, "中文 🦀".as_bytes(), &mut rk.send)?;
    let mut cipher = CipherState::new();
    cipher.initialize_key(Some([7; 32]), 0x0102030405060708);
    let cipher_vector = cipher.encrypt_with_ad(b"associated data", b"plaintext")?;
    let legacy_pair = KeyPair::from_secret([4; 32]);
    let shared = crypto::derive_shared_key(static_key.secret_key(), &legacy_pair.public_key)?;
    let legacy = crypto::encrypt_with_nonce(&shared, b"legacy vector\0\xff", &[5; 24])?;
    let doc = static_key.to_daemon_json()?;
    Ok(
        json!({"publicKey":crypto::export_public_key(&static_key.public_key),"document":serde_json::from_str::<Value>(&doc).unwrap(),"msg1":base64::encode(&msg1),"msg2":base64::encode(&msg2),"hash":base64::encode(&i.handshake_hash()),"records":records,"reverse":base64::encode(&reverse),"cipher":base64::encode(&cipher_vector),"shared":base64::encode(shared.as_bytes()),"legacy":base64::encode(&legacy)}),
    )
}

fn request(peer: &mut Peer, value: &Value) -> Result<Value> {
    match value["op"].as_str().unwrap_or("") {
        "base64" => Ok(
            json!({"encoded":base64::encode(&base64::decode(value["text"].as_str().ok_or(Error::Protocol("missing text"))?)?)}),
        ),
        "sizing" => {
            let inputs = value["sizes"]
                .as_array()
                .ok_or(Error::Protocol("missing sizes"))?;
            let sizes=inputs.iter().map(|input| {
                let n=input.as_u64().unwrap();
                json!({"size":n,"legacyWire":channel::base64_encrypted_wire_byte_length(n),"legacyMax":channel::max_base64_encrypted_plaintext_byte_length(n),"securedMax":channel::max_secured_plaintext_byte_length(n),"record":protected_record_byte_length(n),"chunks":chunk_count(n)})
            }).collect::<Vec<_>>();
            Ok(json!({"sizes":sizes}))
        }
        "vectors" => vectors(),
        "keys" => {
            let pair = KeyPair::from_daemon_json(&value["document"].to_string())?;
            let doc = pair.to_daemon_json()?;
            Ok(
                json!({"publicKey":crypto::export_public_key(&pair.public_key),"document":serde_json::from_str::<Value>(&doc).unwrap()}),
            )
        }
        "daemon" => {
            let pair = KeyPair::generate();
            let public = crypto::export_public_key(&pair.public_key);
            *peer = Peer::Daemon(pair, mode(&value["minimum"]));
            Ok(json!({"publicKey":public}))
        }
        "client" => {
            let public = crypto::import_public_key(
                value["publicKey"]
                    .as_str()
                    .ok_or(Error::Protocol("missing public key"))?,
            )?;
            let client = if value["legacy"] == true {
                ClientHandshake::legacy(public)?
            } else {
                ClientHandshake::new(public, mode(&value["minimum"]))?
            };
            let response = json!({"wire":wire_value(client.hello())});
            *peer = Peer::Client(client);
            Ok(response)
        }
        "wire" => {
            let wire = parse_wire(&value["wire"])?;
            match peer {
                Peer::Daemon(key, minimum) => {
                    let (endpoint, ready) = accept_daemon_hello(key, *minimum, &wire)?;
                    let response = json!({"wire":wire_value(&ready),"open":true,"mode":if endpoint.security_mode()==SecurityMode::Protected {"protected"} else {"legacy"}});
                    *peer = Peer::Open(endpoint);
                    Ok(response)
                }
                Peer::Client(client) => {
                    let Some(endpoint) = client.receive_ready(&wire)? else {
                        return Ok(json!({"open":false}));
                    };
                    let response = json!({"open":true,"mode":if endpoint.security_mode()==SecurityMode::Protected {"protected"} else {"legacy"}});
                    *peer = Peer::Open(endpoint);
                    Ok(response)
                }
                Peer::Open(endpoint) => match endpoint.receive(&wire) {
                    Ok(ChannelEvent::Frame(frame)) => Ok(json!({"frame":frame_value(&frame)})),
                    Ok(ChannelEvent::Reply(reply)) => Ok(json!({"wire":wire_value(&reply)})),
                    Ok(ChannelEvent::Ignored) => Ok(json!({"ignored":true})),
                    Err(error) => {
                        let close = endpoint.close_info().unwrap();
                        Ok(
                            json!({"error":error.to_string(),"close":{"code":close.code,"reason":close.reason}}),
                        )
                    }
                },
                _ => Err(Error::Protocol("peer not initialized")),
            }
        }
        "send" => {
            let Peer::Open(endpoint) = peer else {
                return Err(Error::Closed);
            };
            let frame = parse_frame(&value["frame"])?;
            let length = endpoint.outbound_wire_byte_length(&frame);
            let wire = endpoint.encode(&frame)?;
            Ok(json!({"wire":wire_value(&wire),"length":length}))
        }
        _ => Err(Error::Protocol("unknown operation")),
    }
}

fn main() -> io::Result<()> {
    let mut peer = Peer::Empty;
    let stdin = io::stdin();
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    for line in stdin.lock().lines() {
        let response = match serde_json::from_str::<Value>(&line?) {
            Ok(value) => request(&mut peer, &value).unwrap_or_else(|error| {
                if let Error::Rejected { code, reason } = error {
                    json!({"error":reason,"close":{"code":code,"reason":reason}})
                } else {
                    json!({"error":error.to_string()})
                }
            }),
            Err(_) => json!({"error":"invalid JSON request"}),
        };
        serde_json::to_writer(&mut stdout, &response)?;
        writeln!(&mut stdout)?;
        stdout.flush()?;
    }
    Ok(())
}
