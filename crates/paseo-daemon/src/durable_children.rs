//! Bounded child projection selection on an immutable snapshot.
use super::*;
use crate::dispatch::text;

impl DurableTimeline {
    pub(crate) async fn fetch_child(
        &self,
        request: &Value,
    ) -> Result<serde_json::Map<String, Value>> {
        let permit = self
            .readers
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::conflict("Timeline readers are busy"))?;
        let children = self
            .storage
            .timelines
            .children_snapshot(text(request, "parentAgentId")?)
            .await?;
        let child = text(request, "subagentId")?.to_owned();
        // Descriptor visibility is checked on the exact immutable read version
        // that supplies epoch and rows; a retired private history is never served.
        let descriptor = children
            .get(&child)
            .ok_or_else(|| DispatchError::not_found("Provider subagent not found"))?;
        let request = request.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let epoch = children.epoch(&child).ok_or_else(|| DispatchError::internal("Invalid persisted resource"))?;
            let view = children.projection(&child)?.ok_or_else(|| DispatchError::internal("Invalid persisted resource"))?;
            let head = view.head();
            let cursor = request.get("cursor");
            let direction = request["direction"].as_str().unwrap_or(if cursor.is_some() { "after" } else { "tail" });
            let stale = cursor.is_some_and(|c| c["epoch"] != epoch || c["retirementCount"].as_u64().is_some_and(|count| count != 0));
            let seq = cursor.and_then(|c| c["seq"].as_u64());
            let gap = !stale && direction == "after" && seq.is_some_and(|seq| seq > head);
            let reset = stale || gap;
            let limit = request["limit"].as_u64().unwrap_or(if direction == "after" {0} else {200});
            let selected = view.select(if reset {"tail"} else {direction}, if reset {None} else {seq},
                usize::try_from(limit).unwrap_or(usize::MAX), false, head, paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)?;
            let rows: Vec<_> = selected.entries.into_iter().map(|row| json!({
                "item":row["item"],"timestamp":row["timestamp"],"seq":row["seqEnd"],
                "seqStart":row["seqStart"],"seqEnd":row["seqEnd"],"sourceSeqRanges":row["sourceSeqRanges"]
            })).collect();
            Ok(json!({"provider":descriptor["provider"],"direction":direction,"epoch":epoch,"projection":"projected",
                "startCursor":selected.start.map(|seq|json!({"epoch":epoch,"seq":seq})),
                "endCursor":selected.end.map(|seq|json!({"epoch":epoch,"seq":seq})),
                "reset":reset,"staleCursor":stale,"gap":gap,
                "window":{"minSeq":u64::from(head > 0),"maxSeq":head,"nextSeq":head+1},
                "hasOlder":selected.has_older,"hasNewer":selected.has_newer,"rows":rows
            }).as_object().expect("object").clone())
        }).await.map_err(|_| DispatchError::internal("Timeline reader failed"))?
    }
}
