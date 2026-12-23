//! Daemon-side pairing offer: v2 connection offer, linking URL and terminal QR.
//!
//! Contract frozen from the read-only upstream (`@getpaseo/server` 0.21.0
//! `pairing-offer.js` / `connection-offer.js` / `pairing-qr.js`): the offer is a
//! fixed-order JSON object base64url-encoded into an app fragment URL, and the QR
//! is the `qrcode` npm `utf8` renderer (byte mode, ECC M minimum with automatic
//! same-version ECC boosting, margin 4, half blocks, black-on-white SGR per line).
//! No identity material other than the daemon public key ever leaves this module.

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::Value;
use std::path::Path;

use crate::relay_bridge::RelayConfig;

pub const DEFAULT_APP_BASE_URL: &str = "https://app.paseo.sh";
const QR_MARGIN: usize = 4;
const QR_SGR_START: &str = "\u{1b}[47m\u{1b}[30m";
const QR_SGR_END: &str = "\u{1b}[0m";

/// Deliberately omit config contents, storage paths and identity material.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("Pairing unavailable")]
pub struct PairingError;

/// Persisted fragments that decide whether a pairing offer exists at all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PairingConfig {
    pub relay_enabled: bool,
    pub relay_endpoint: String,
    pub relay_public_endpoint: String,
    pub relay_use_tls: bool,
    pub relay_public_use_tls: bool,
    pub require_protected_security: bool,
    pub app_base_url: String,
}

/// Parse only the public pairing fields. Invalid documents are reported as such
/// instead of being silently repaired, and the document never enters a message.
pub fn parse_config(document: &Value) -> Result<PairingConfig, PairingError> {
    if !document.is_object() {
        return Err(PairingError);
    }
    let defaults = RelayConfig::default().resolve().map_err(|_| PairingError)?;
    let relay = document
        .get("daemon")
        .and_then(|daemon| daemon.get("relay"));
    let mut config = PairingConfig {
        relay_enabled: false,
        relay_endpoint: defaults.endpoint.clone(),
        relay_public_endpoint: defaults.public_endpoint.clone(),
        relay_use_tls: defaults.use_tls,
        relay_public_use_tls: defaults.public_use_tls,
        require_protected_security: defaults.require_protected_security,
        app_base_url: DEFAULT_APP_BASE_URL.into(),
    };
    if let Some(app) = document.get("app") {
        let app = app.as_object().ok_or(PairingError)?;
        if let Some(base) = app.get("baseUrl") {
            config.app_base_url = base
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or(PairingError)?
                .to_owned();
        }
    }
    // A present legacy relay object defaults enabled, matching the daemon core.
    if let Some(relay) = relay {
        let relay = relay.as_object().ok_or(PairingError)?;
        config.relay_enabled = match relay.get("enabled") {
            Some(value) => value.as_bool().ok_or(PairingError)?,
            None => true,
        };
        if let Some(value) = relay.get("endpoint") {
            config.relay_endpoint = nonempty(value)?;
        }
        if let Some(value) = relay.get("publicEndpoint") {
            config.relay_public_endpoint = nonempty(value)?;
        }
        if let Some(value) = relay.get("useTls") {
            config.relay_use_tls = value.as_bool().ok_or(PairingError)?;
        }
        if let Some(value) = relay.get("publicUseTls") {
            config.relay_public_use_tls = value.as_bool().ok_or(PairingError)?;
        }
        if let Some(value) = relay.get("requireProtectedSecurity") {
            config.require_protected_security = value.as_bool().ok_or(PairingError)?;
        }
    }
    if !config.relay_enabled {
        return Ok(config);
    }
    // Validate the dial target exactly like the bridge does, so an offer can
    // never advertise an endpoint the daemon itself would reject.
    RelayConfig::from_config_json(&serde_json::to_vec(document).map_err(|_| PairingError)?)
        .map_err(|_| PairingError)?
        .resolve()
        .map_err(|_| PairingError)?;
    Ok(config)
}

fn nonempty(value: &Value) -> Result<String, PairingError> {
    value
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .ok_or(PairingError)
}

/// Ordered v2 offer exactly as the upstream `createConnectionOfferV2` builds it.
pub fn connection_offer(
    server_id: &str,
    daemon_public_key_b64: &str,
    config: &PairingConfig,
) -> Value {
    let mut offer = serde_json::Map::new();
    offer.insert("v".into(), Value::from(2));
    offer.insert("serverId".into(), Value::from(server_id));
    offer.insert(
        "daemonPublicKeyB64".into(),
        Value::from(daemon_public_key_b64),
    );
    offer.insert(
        "relay".into(),
        serde_json::json!({
            "endpoint": config.relay_public_endpoint,
            "useTls": config.relay_public_use_tls,
        }),
    );
    if config.require_protected_security {
        offer.insert("minimumSecurityMode".into(), Value::from("protected"));
    }
    Value::Object(offer)
}

/// `{baseUrl}/#offer={base64url(offer)}` with one trailing slash trimmed.
pub fn encode_offer_url(offer: &Value, app_base_url: &str) -> Result<String, PairingError> {
    let json = serde_json::to_vec(offer).map_err(|_| PairingError)?;
    let encoded = URL_SAFE_NO_PAD.encode(json);
    let base = app_base_url.trim().trim_end_matches('/');
    if base.is_empty() {
        return Err(PairingError);
    }
    Ok(format!("{base}/#offer={encoded}"))
}

/// The public response payload of `daemon.get_pairing_offer.request`.
pub fn offer_payload(
    request_id: &str,
    relay_enabled: bool,
    url: Option<&str>,
    qr: Option<&str>,
) -> Value {
    // Upstream replies `url: pairing.url ?? ""` and `qr: pairing.qr ?? null`.
    let mut payload = serde_json::Map::new();
    payload.insert("requestId".into(), Value::from(request_id));
    payload.insert("url".into(), Value::from(url.unwrap_or("")));
    payload.insert("qr".into(), qr.map_or(Value::Null, Value::from));
    payload.insert("relayEnabled".into(), Value::from(relay_enabled));
    Value::Object(payload)
}

/// Full offer for one request. `None` means "no public offer" (relay disabled).
pub fn pairing_offer(
    request_id: &str,
    server_id: &str,
    daemon_public_key_b64: &str,
    config: &PairingConfig,
) -> Result<Value, PairingError> {
    if !config.relay_enabled {
        return Ok(offer_payload(request_id, false, None, None));
    }
    let offer = connection_offer(server_id, daemon_public_key_b64, config);
    let url = encode_offer_url(&offer, &config.app_base_url)?;
    let qr = render_qr(&url);
    Ok(offer_payload(request_id, true, Some(&url), qr.as_deref()))
}

/// `qrcode` npm `utf8` renderer: ECC M minimum with same-version ECC boosting,
/// byte mode, margin 4, half blocks, SGR black-on-white per line. `None` only
/// when the payload cannot be encoded.
pub fn render_qr(text: &str) -> Option<String> {
    let code =
        qrcodegen::QrCode::encode_binary(text.as_bytes(), qrcodegen::QrCodeEcc::Medium).ok()?;
    let size = code.size();
    let line = size as usize + QR_MARGIN * 2;
    let margin_row = " ".repeat(line);
    let half_margin = " ".repeat(QR_MARGIN);
    let mut out = String::new();
    // Upstream writes `margin / 2` horizontal margin rows on each side; render
    // the trailing margin as rows so every line is bracketed by the SGR pair.
    let mut rows: Vec<String> = Vec::with_capacity(size as usize / 2 + QR_MARGIN + 1);
    for _ in 0..QR_MARGIN / 2 {
        rows.push(margin_row.clone());
    }
    let mut y = 0;
    while y < size {
        let mut row = String::with_capacity(line);
        row.push_str(&half_margin);
        for x in 0..size {
            let top = code.get_module(x, y);
            // An odd module count leaves the last bottom half light, as upstream
            // treats an undefined module as light.
            let bottom = y + 1 < size && code.get_module(x, y + 1);
            row.push(match (top, bottom) {
                (true, true) => '█',
                (true, false) => '▀',
                (false, true) => '▄',
                (false, false) => ' ',
            });
        }
        row.push_str(&half_margin);
        rows.push(row);
        y += 2;
    }
    for _ in 0..QR_MARGIN / 2 {
        rows.push(margin_row.clone());
    }
    for (index, row) in rows.iter().enumerate() {
        if index > 0 {
            out.push('\n');
        }
        out.push_str(QR_SGR_START);
        out.push_str(row);
        out.push_str(QR_SGR_END);
    }
    Some(out)
}

/// Visible (SGR-free) width of the widest QR line, for terminal-width gating.
pub fn qr_visible_width(qr: &str) -> usize {
    qr.lines()
        .map(|line| strip_sgr(line).chars().map(char_width).sum::<usize>())
        .max()
        .unwrap_or(0)
}

/// Strip `ESC [ ... m` sequences only; other control bytes are left untouched so
/// width accounting never silently hides them.
fn strip_sgr(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            let mut closed = false;
            for next in chars.by_ref() {
                if next == 'm' {
                    closed = true;
                    break;
                }
                if !next.is_ascii_digit() && next != ';' {
                    break;
                }
            }
            if closed {
                continue;
            }
            out.push('\u{fffd}');
            continue;
        }
        out.push(c);
    }
    out
}

/// QR glyphs are one column wide except the ASCII space; anything else is an
/// unknown-width rune and counts as one column to stay conservative.
fn char_width(c: char) -> usize {
    match c {
        '\u{fffd}' => 1,
        _ => unicode_width::UnicodeWidthChar::width(c).unwrap_or(1),
    }
}

/// ECC codewords per block by level (L, M, Q, H), indexed by version.
const ECC_CODEWORDS_PER_BLOCK: [[usize; 41]; 4] = [
    [
        0, 7, 10, 15, 20, 26, 18, 20, 24, 30, 18, 20, 24, 26, 30, 22, 24, 28, 30, 28, 28, 28, 28,
        30, 30, 26, 28, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30,
    ],
    [
        0, 10, 16, 26, 18, 24, 16, 18, 22, 22, 26, 30, 22, 22, 24, 24, 28, 28, 26, 26, 26, 26, 28,
        28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28, 28,
    ],
    [
        0, 13, 22, 18, 26, 18, 24, 18, 22, 20, 24, 28, 26, 24, 20, 30, 24, 28, 28, 26, 30, 28, 30,
        30, 30, 30, 28, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30,
    ],
    [
        0, 17, 28, 22, 16, 22, 28, 26, 26, 24, 28, 24, 28, 22, 24, 24, 30, 28, 28, 26, 28, 30, 24,
        30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30,
    ],
];

/// Error-correction block counts by level (L, M, Q, H), indexed by version.
const NUM_BLOCKS: [[usize; 41]; 4] = [
    [
        0, 1, 1, 1, 1, 1, 2, 2, 2, 2, 4, 4, 4, 4, 4, 6, 6, 6, 6, 7, 8, 8, 9, 9, 10, 12, 12, 12, 13,
        14, 15, 16, 17, 18, 19, 19, 20, 21, 22, 24, 25,
    ],
    [
        0, 1, 1, 1, 2, 2, 4, 4, 4, 5, 5, 5, 8, 9, 9, 10, 10, 11, 13, 14, 16, 17, 17, 18, 20, 21,
        23, 25, 26, 28, 29, 31, 33, 35, 37, 38, 40, 43, 45, 47, 49,
    ],
    [
        0, 1, 1, 2, 2, 4, 4, 6, 6, 8, 8, 8, 10, 12, 16, 12, 17, 16, 18, 21, 20, 23, 23, 25, 27, 29,
        34, 34, 35, 38, 40, 43, 45, 48, 51, 53, 56, 59, 62, 65, 68,
    ],
    [
        0, 1, 1, 2, 4, 4, 4, 5, 6, 8, 8, 11, 11, 16, 16, 18, 16, 19, 21, 25, 25, 25, 34, 30, 32,
        35, 37, 40, 42, 45, 48, 51, 54, 57, 60, 63, 66, 70, 74, 77, 81,
    ],
];

/// Zero-dependency decoder for the terminal half-block QR above: half blocks to
/// modules, format info (both copies plus BCH check), function-module map, mask
/// removal, zigzag codeword read, block de-interleave and byte-mode segments.
/// It never calls the encoder, so a QR is proven to carry the pairing URL
/// instead of merely matching the matrix that produced it.
pub fn decode_qr_payload(qr: &str) -> Option<String> {
    let grid = qr_module_grid(qr)?;
    let width = grid.first()?.len();
    if width <= QR_MARGIN * 2 {
        return None;
    }
    let size = width - QR_MARGIN * 2;
    if size < 21 || !(size - 17).is_multiple_of(4) {
        return None;
    }
    let version = (size - 17) / 4;
    // An odd module count pads one light bottom half, so the module grid is one
    // row taller than the symbol plus both quiet zones.
    if grid.len() != size + QR_MARGIN * 2 + 1 {
        return None;
    }
    let symbol: Vec<Vec<bool>> = grid[QR_MARGIN..QR_MARGIN + size]
        .iter()
        .map(|row| row[QR_MARGIN..QR_MARGIN + size].to_vec())
        .collect();
    // Every module outside the symbol - both quiet zones and the light bottom
    // half left by the odd module count - must be light.
    for (y, row) in grid.iter().enumerate() {
        let inside = (QR_MARGIN..QR_MARGIN + size).contains(&y);
        for (x, &module) in row.iter().enumerate() {
            if module && !(inside && (QR_MARGIN..QR_MARGIN + size).contains(&x)) {
                return None;
            }
        }
    }
    let is_function = qr_function_modules(version);
    let (ecc_index, mask) = qr_mask(symbol.as_slice())?;
    let mut bits: Vec<bool> = Vec::new();
    let mut right = size as i32 - 1;
    while right >= 1 {
        if right == 6 {
            right = 5;
        }
        let upward = (right + 1) & 2 == 0;
        for vert in 0..size {
            for j in 0..2 {
                let x = (right - j) as usize;
                let y = if upward { size - 1 - vert } else { vert };
                if !is_function[y][x] {
                    let module = symbol[y][x];
                    bits.push(module != qr_mask_inverts(mask, x, y));
                }
            }
        }
        right -= 2;
    }
    let raw = qr_raw_data_modules(version) / 8;
    if bits.len() < raw * 8 {
        return None;
    }
    let codewords: Vec<u8> = (0..raw)
        .map(|index| {
            bits[index * 8..index * 8 + 8]
                .iter()
                .fold(0u8, |byte, &bit| (byte << 1) | u8::from(bit))
        })
        .collect();
    let block_ec = ECC_CODEWORDS_PER_BLOCK[ecc_index][version];
    let block_count = NUM_BLOCKS[ecc_index][version];
    if block_ec == 0 || block_count == 0 {
        return None;
    }
    let short_blocks = block_count - raw % block_count;
    let short_len = raw / block_count;
    let mut blocks: Vec<Vec<u8>> = vec![Vec::new(); block_count];
    let mut next = 0usize;
    for column in 0..=short_len {
        for (index, block) in blocks.iter_mut().enumerate() {
            // The padding byte of every short block is not interleaved.
            if column != short_len - block_ec || index >= short_blocks {
                block.push(*codewords.get(next)?);
                next += 1;
            }
        }
    }
    let mut data: Vec<u8> = Vec::new();
    for (index, block) in blocks.iter().enumerate() {
        let length = short_len - block_ec + usize::from(index >= short_blocks);
        data.extend_from_slice(block.get(..length)?);
    }
    let mut offset = 0usize;
    let count_bits = if version <= 9 { 8 } else { 16 };
    let mut bytes: Vec<u8> = Vec::new();
    loop {
        let mode = qr_read_field(&data, &mut offset, 4)?;
        if mode == 0 {
            break;
        }
        if mode != 0b0100 {
            return None;
        }
        let count = qr_read_field(&data, &mut offset, count_bits)? as usize;
        if count * 8 > data.len() * 8 - offset {
            return None;
        }
        for _ in 0..count {
            bytes.push(qr_read_field(&data, &mut offset, 8)? as u8);
        }
    }
    String::from_utf8(bytes).ok()
}

/// Rebuild the module grid from SGR-bracketed half-block lines.
fn qr_module_grid(qr: &str) -> Option<Vec<Vec<bool>>> {
    let mut grid: Vec<Vec<bool>> = Vec::new();
    for line in qr.lines() {
        let body = line
            .strip_prefix(QR_SGR_START)
            .and_then(|line| line.strip_suffix(QR_SGR_END))?;
        let mut top = Vec::with_capacity(body.len());
        let mut bottom = Vec::with_capacity(body.len());
        for glyph in body.chars() {
            let (upper, lower) = match glyph {
                '█' => (true, true),
                '▀' => (true, false),
                '▄' => (false, true),
                ' ' => (false, false),
                _ => return None,
            };
            top.push(upper);
            bottom.push(lower);
        }
        grid.push(top);
        grid.push(bottom);
    }
    let width = grid.first()?.len();
    if width == 0 || !grid.iter().all(|row| row.len() == width) {
        return None;
    }
    Some(grid)
}

/// Positions of every function module of the given version: timing, finders
/// with separators, alignment patterns, both format copies, dark module and the
/// version blocks of versions 7 and up.
fn qr_function_modules(version: usize) -> Vec<Vec<bool>> {
    let size = version * 4 + 17;
    let mut map = vec![vec![false; size]; size];
    fn mark(map: &mut [Vec<bool>], size: usize, x: i32, y: i32) {
        if x >= 0 && y >= 0 && (x as usize) < size && (y as usize) < size {
            map[y as usize][x as usize] = true;
        }
    }
    for i in 0..size as i32 {
        mark(&mut map, size, 6, i);
        mark(&mut map, size, i, 6);
    }
    for (cx, cy) in [(3, 3), (size as i32 - 4, 3), (3, size as i32 - 4)] {
        for dy in -4..=4 {
            for dx in -4..=4 {
                mark(&mut map, size, cx + dx, cy + dy);
            }
        }
    }
    let positions = qr_alignment_positions(version);
    for (i, &x) in positions.iter().enumerate() {
        for (j, &y) in positions.iter().enumerate() {
            let corner = (i == 0 && j == 0)
                || (i == 0 && j == positions.len() - 1)
                || (i == positions.len() - 1 && j == 0);
            if corner {
                continue;
            }
            for dy in -2..=2 {
                for dx in -2..=2 {
                    mark(&mut map, size, x + dx, y + dy);
                }
            }
        }
    }
    for (_, x, y) in qr_format_positions()
        .into_iter()
        .chain(qr_format_positions_second(size))
    {
        mark(&mut map, size, x as i32, y as i32);
    }
    mark(&mut map, size, 8, size as i32 - 8);
    if version >= 7 {
        for i in 0..18i32 {
            let a = size as i32 - 11 + i % 3;
            let b = i / 3;
            mark(&mut map, size, a, b);
            mark(&mut map, size, b, a);
        }
    }
    map
}

fn qr_alignment_positions(version: usize) -> Vec<i32> {
    if version == 1 {
        return Vec::new();
    }
    let size = (version * 4 + 17) as i32;
    let count = version as i32 / 7 + 2;
    let step = if version == 32 {
        26
    } else {
        (version as i32 * 4 + count * 2 + 1) / (count * 2 - 2) * 2
    };
    let mut result: Vec<i32> = (0..count - 1).map(|i| size - 7 - i * step).collect();
    result.push(6);
    result.reverse();
    result
}

fn qr_format_positions() -> Vec<(usize, usize, usize)> {
    let mut positions = Vec::with_capacity(15);
    for i in 0..6 {
        positions.push((i, 8, i));
    }
    positions.push((6, 8, 7));
    positions.push((7, 8, 8));
    positions.push((8, 7, 8));
    for i in 9..15 {
        positions.push((i, 14 - i, 8));
    }
    positions
}

fn qr_format_positions_second(size: usize) -> Vec<(usize, usize, usize)> {
    let mut positions = Vec::with_capacity(15);
    for i in 0..8 {
        positions.push((i, size - 1 - i, 8));
    }
    for i in 8..15 {
        positions.push((i, 8, size - 15 + i));
    }
    positions
}

/// Read both format copies, verify the BCH(15,5) code and return ECC table
/// index plus mask. Format-level bits are L=01, M=00, Q=11, H=10.
fn qr_mask(symbol: &[Vec<bool>]) -> Option<(usize, usize)> {
    let size = symbol.len();
    let read = |positions: Vec<(usize, usize, usize)>| {
        positions
            .into_iter()
            .filter(|&(_, x, y)| symbol[y][x])
            .fold(0u32, |value, (bit, _, _)| value | (1 << bit))
    };
    let first = read(qr_format_positions());
    let second = read(qr_format_positions_second(size));
    if first != second {
        return None;
    }
    let unmasked = first ^ 0x5412;
    let data = unmasked >> 10;
    let mut remainder = data;
    for _ in 0..10 {
        remainder = (remainder << 1) ^ ((remainder >> 9) * 0x537);
    }
    if (data << 10 | remainder) != unmasked {
        return None;
    }
    let ecc_index = match (data >> 3) & 3 {
        1 => 0, // Low
        0 => 1, // Medium
        3 => 2, // Quartile
        2 => 3, // High
        _ => return None,
    };
    Some((ecc_index, (data & 7) as usize))
}

fn qr_mask_inverts(mask: usize, x: usize, y: usize) -> bool {
    match mask {
        0 => (x + y).is_multiple_of(2),
        1 => y.is_multiple_of(2),
        2 => x.is_multiple_of(3),
        3 => (x + y).is_multiple_of(3),
        4 => (x / 3 + y / 2).is_multiple_of(2),
        5 => (x * y) % 2 + (x * y) % 3 == 0,
        6 => ((x * y) % 2 + (x * y) % 3).is_multiple_of(2),
        7 => ((x + y) % 2 + (x * y) % 3).is_multiple_of(2),
        _ => false,
    }
}

fn qr_raw_data_modules(version: usize) -> usize {
    let mut result = (16 * version + 128) * version + 64;
    if version >= 2 {
        let count = version / 7 + 2;
        result -= (25 * count - 10) * count - 55;
        if version >= 7 {
            result -= 36;
        }
    }
    result
}

fn qr_read_field(data: &[u8], offset: &mut usize, count: usize) -> Option<u32> {
    if *offset + count > data.len() * 8 {
        return None;
    }
    let mut value = 0u32;
    for _ in 0..count {
        let bit = (data[*offset / 8] >> (7 - (*offset % 8))) & 1;
        value = (value << 1) | u32::from(bit);
        *offset += 1;
    }
    Some(value)
}

/// Read only the daemon's public identity files. A missing keypair is generated
/// through the storage lease so a first `onboard` and the daemon agree.
pub async fn load_identity(
    home: &paseo_storage::HomeStorage,
) -> Result<(String, String), PairingError> {
    let server_id = home
        .get_or_create_server_id()
        .await
        .map_err(|_| PairingError)?;
    let keypair = home
        .get_or_create_daemon_keypair(|| {
            let pair = paseo_relay::KeyPair::generate();
            let document = pair.to_daemon_json().map_err(|_| {
                paseo_storage::StorageError::Invalid("daemon keypair generation failed")
            })?;
            serde_json::from_str(&document)
                .map_err(|_| paseo_storage::StorageError::Invalid("invalid daemon keypair"))
        })
        .await
        .map_err(|_| PairingError)?;
    Ok((server_id, keypair.public_key_b64))
}

/// Convenience for callers that already hold a home path.
pub async fn load_identity_at(home: &Path) -> Result<(String, String), PairingError> {
    load_identity(&paseo_storage::HomeStorage::new(home)).await
}

#[cfg(test)]
mod tests;
