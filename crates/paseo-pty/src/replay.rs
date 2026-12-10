use std::{collections::VecDeque, io, sync::Arc};

/// One contiguous piece of terminal output. `offset` counts bytes, not characters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputChunk {
    pub offset: u64,
    pub data: Arc<[u8]>,
}

impl OutputChunk {
    pub fn end_offset(&self) -> u64 {
        self.offset + self.data.len() as u64
    }
}

/// A consistent cut of the retained raw output: `[start_offset, end_offset)`.
/// If `start_offset` exceeds the requested offset, older bytes were evicted.
/// A cut can split a UTF-8 character or ANSI sequence; rendering belongs upstream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Replay {
    pub start_offset: u64,
    pub end_offset: u64,
    pub data: Vec<u8>,
}

pub(crate) struct ReplayBuffer {
    bytes: VecDeque<u8>,
    capacity: usize,
    end: u64,
}

impl ReplayBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            bytes: VecDeque::new(),
            capacity,
            end: 0,
        }
    }

    pub fn push(&mut self, data: &[u8]) -> u64 {
        let offset = self.end;
        self.end += data.len() as u64;
        if self.capacity == 0 {
            return offset;
        }
        if data.len() >= self.capacity {
            self.bytes.clear();
            self.bytes.extend(&data[data.len() - self.capacity..]);
        } else {
            let excess = (self.bytes.len() + data.len()).saturating_sub(self.capacity);
            self.bytes.drain(..excess);
            self.bytes.extend(data);
        }
        offset
    }

    pub fn snapshot(&self, from: Option<u64>) -> io::Result<Replay> {
        let earliest = self.end - self.bytes.len() as u64;
        let requested = from.unwrap_or(earliest);
        if requested > self.end {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replay offset is in the future",
            ));
        }
        let start = requested.max(earliest);
        Ok(Replay {
            start_offset: start,
            end_offset: self.end,
            data: self
                .bytes
                .iter()
                .skip((start - earliest) as usize)
                .copied()
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wraps_and_keeps_exact_byte_offsets() {
        let mut ring = ReplayBuffer::new(5);
        assert_eq!(ring.push(b"abc"), 0);
        assert_eq!(ring.push(b"defg"), 3);
        assert_eq!(
            ring.snapshot(None).unwrap(),
            Replay {
                start_offset: 2,
                end_offset: 7,
                data: b"cdefg".to_vec(),
            }
        );
        assert_eq!(ring.snapshot(Some(4)).unwrap().data, b"efg");
        assert_eq!(ring.snapshot(Some(0)).unwrap().start_offset, 2);
        assert!(ring.snapshot(Some(8)).is_err());
        assert!(ring.snapshot(Some(7)).unwrap().data.is_empty());
    }

    #[test]
    fn oversized_binary_chunk_and_zero_capacity() {
        let mut ring = ReplayBuffer::new(3);
        ring.push(b"old");
        ring.push(&[0, 255, 128, 42, 0, 13]);
        assert_eq!(
            ring.snapshot(None).unwrap(),
            Replay {
                start_offset: 6,
                end_offset: 9,
                data: vec![42, 0, 13],
            }
        );
        let mut disabled = ReplayBuffer::new(0);
        disabled.push(b"ignored");
        assert_eq!(
            disabled.snapshot(None).unwrap(),
            Replay {
                start_offset: 7,
                end_offset: 7,
                data: vec![],
            }
        );
    }
}
