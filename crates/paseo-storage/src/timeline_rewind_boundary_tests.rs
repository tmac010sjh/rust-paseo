use super::*;
use crate::{TimelineRow, timeline_reduce::Projection};
use serde_json::json;

fn add(view: &mut Projection, message: Option<&str>, provider: Option<&str>, batch: Option<u64>) {
    let mut item = json!({"type":"user_message","text":"offline"});
    if let Some(id) = message {
        item["messageId"] = json!(id);
    }
    let event: TimelineRow = serde_json::from_value(json!({
        "seq":view.head()+1,"timestamp":"offline","item":item,
        "providerMessageId":provider,"providerPromptBatchStartSeq":batch
    }))
    .unwrap();
    view.append(&event).unwrap();
}

#[test]
fn partial_batches_and_folded_segments_cannot_select_a_rewind_target() {
    for (provider, start) in [
        (None, 2),
        (Some(""), 2),
        (Some("native"), 1),
        (Some("other"), 1),
    ] {
        let mut view = Projection::new("pi".into());
        add(&mut view, Some("first"), Some("native"), Some(1));
        add(&mut view, Some("second"), provider, Some(start));
        if provider == Some("native") {
            let prompts = active_prompts(&view).unwrap();
            assert_eq!(prompts.len(), 1);
            assert_eq!(prompts[0].provider_key(), "native");
            let intent = TimelineRewindIntent {
                id: "r".into(),
                message_id: "second".into(),
                target_seq: 1,
                cut: Some(TimelineRewindCut::AtTarget {}),
            };
            assert_eq!(resolve_active(&intent, &view).unwrap(), 1);
        } else {
            assert!(matches!(
                active_prompts(&view),
                Err(StorageError::Invalid("incomplete active prompt batch"))
            ));
        }
        view.discard_oldest(1);
        assert!(matches!(
            active_prompts(&view),
            Err(StorageError::Invalid(
                "rewind requires complete timeline projection"
            ))
        ));
    }
    let mut view = Projection::new("pi".into());
    add(&mut view, None, None, None);
    add(&mut view, Some("late"), Some("native"), Some(1));
    assert!(matches!(
        active_prompts(&view),
        Err(StorageError::Invalid("incomplete active prompt batch"))
    ));
}

#[test]
fn rewind_accepts_the_exact_prompt_count_but_never_a_partial_index() {
    let mut view = Projection::new("pi".into());
    for n in 1..=MAX_PROMPTS {
        add(&mut view, Some(&n.to_string()), None, None);
    }
    let index = active_prompts(&view).unwrap();
    assert_eq!(index.len(), MAX_PROMPTS);
    assert_eq!(index.last().unwrap().seq, MAX_PROMPTS as u64);
    add(&mut view, Some("overflow"), None, None);
    assert!(matches!(
        active_prompts(&view),
        Err(StorageError::Invalid("rewind prompt index exceeds budget"))
    ));
}

#[tokio::test]
async fn empty_rewind_coordinates_create_no_locks_or_control_files() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for (intent, message) in [("", "message"), ("intent", "")] {
        assert!(matches!(
            store.begin_rewind("a", intent, message).await,
            Err(StorageError::Invalid("invalid timeline rewind intent"))
        ));
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}
