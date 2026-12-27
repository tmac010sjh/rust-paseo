use super::*;
use std::fs;

#[test]
fn sparse_publication_stops_at_an_exact_batch_without_publishing_an_empty_tail() {
    let dir = tempfile::tempdir().unwrap();
    let hot = dir.path().join("a.jsonl");
    let lines = [1, 5, 6, 11, 18]
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\r\n"));
    fs::write(&hot, lines.concat()).unwrap();
    let file = File::open(&hot).unwrap();
    let publisher = Publisher {
        directory: dir.path(),
        id: "a",
        hot: &file,
        counters: &Default::default(),
    };
    let mut segments = Vec::new();
    // Use two rows per chunk to hit the same boundary as a full cold index.
    publisher.write_until(&mut segments, 17, 2).unwrap();
    assert_eq!(segments.len(), 2);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 3);
    let sealed = segments.clone();
    publisher.write_until(&mut segments, 19, 2).unwrap();
    assert_eq!(segments.len(), 3);
    assert_eq!(&segments[..2], sealed);
    for (i, (first, last)) in [(1, 5), (6, 11), (18, 18)].into_iter().enumerate() {
        let report = &segments[i];
        let chunk = &lines[2 * i..(2 * i + 2).min(lines.len())];
        assert_eq!((report.first_seq, report.last_seq), (first, last));
        assert_eq!(report.rows, chunk.len() as u64);
        assert_eq!(report.bytes, chunk.concat().len() as u64);
        assert_eq!(
            fs::read_to_string(&report.archive_path).unwrap(),
            chunk.concat()
        );
    }
    let published = segments.clone();
    publisher.write_until(&mut segments, 19, 2).unwrap();
    assert_eq!(segments, published);
    assert_eq!(fs::read_to_string(hot).unwrap(), lines.concat());
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 4);
}
