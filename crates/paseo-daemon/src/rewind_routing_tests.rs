use super::*;
use serde_json::json;

#[test]
fn replacement_rebinds_subscription_without_inventing_an_epoch_or_leaking_old_route() {
    for (epoch, count, expected) in [
        (None, 2, None),
        (Some("start"), 0, Some("start")),
        (Some("start"), 2, Some("start.r2")),
    ] {
        let mut wire = json!({"type":"agent.timeline.rewind","payload":{"agentId":"a","subscriptionId":"previous","seq":9,"retireFromSeq":5}});
        if let Some(s) = epoch {
            wire["payload"]["epoch"] = json!(s);
        }
        let capsule = StreamCapsule::with_retirement_count(&wire, count);
        let mut legacy = json!({"type":"agent.timeline.replacement","payload":{"agentId":"a"}});
        if let Some(s) = expected {
            legacy["payload"]["epoch"] = json!(s);
        }
        assert_eq!(capsule.legacy_rewind_view(), legacy);
        let next = SubscriptionId::new("new/🦀");
        let n = capsule.encoded_len(&next).unwrap();
        assert!(capsule.render(&next, n - 1).is_none());
        let frame = capsule.render(&next, n).unwrap();
        assert_eq!(frame.len(), n);
        wire["payload"]["subscriptionId"] = json!("new/🦀");
        assert_eq!(
            serde_json::from_str::<Value>(&frame).unwrap(),
            json!({"type":"session","message":wire})
        );
    }
}
