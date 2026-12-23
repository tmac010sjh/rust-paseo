//! Adjacent timeline publishes share reduction work and one durable write.
use super::*;

#[cfg(test)]
#[path = "durable_commit_tests.rs"]
mod tests;

struct Prepared {
    payload: Value,
    row: Option<TimelineRow>,
}

impl State {
    pub(super) async fn publish(
        &mut self,
        storage: &Storage,
        id: &str,
        event: Value,
        fingerprint: Option<String>,
    ) -> Result<Value> {
        if event["type"] == "timeline" {
            return self
                .publish_batch(storage, id, vec![(event, fingerprint)])
                .await
                .pop()
                .expect("one result");
        }
        admit(storage, id)?;
        let wire = reply(
            "agent_stream",
            json!({"agentId":id,"event":event,"timestamp":now()}),
        );
        self.fanout(&wire);
        Ok(wire)
    }

    pub(super) async fn publish_batch(
        &mut self,
        storage: &Storage,
        id: &str,
        events: Vec<(Value, Option<String>)>,
    ) -> Vec<Result<Value>> {
        let count = events.len();
        if let Err(error) = admit(storage, id) {
            return errors(count, error);
        }
        let view = self.view.clone();
        let agent_id = id.to_owned();
        let prepared = tokio::task::spawn_blocking(move || {
            let mut candidate = view;
            let mut prepared = Vec::with_capacity(events.len());
            for (event, fingerprint) in events {
                prepared.push(prepare(&mut candidate, &agent_id, event, fingerprint));
            }
            (candidate, prepared)
        })
        .await;
        let (candidate, prepared) = match prepared {
            Ok(prepared) => prepared,
            Err(_) => return errors(count, DispatchError::internal("Timeline reduction failed")),
        };
        let entries = prepared
            .iter()
            .filter_map(|result| {
                result
                    .as_ref()
                    .ok()?
                    .row
                    .as_ref()
                    .map(|row| row.entry.clone())
            })
            .collect::<Vec<_>>();
        if entries.is_empty() {
            return prepared
                .into_iter()
                .map(|result| result.map(|_| Value::Null))
                .collect();
        }
        if self.writer.is_none() {
            match storage.timelines.writer(id) {
                Ok(writer) => self.writer = Some(writer),
                Err(error) => {
                    return errors(
                        count,
                        DispatchError::storage_failure(error, "Timeline persistence failed"),
                    );
                }
            }
        }
        let committed = self
            .writer
            .as_ref()
            .expect("active writer")
            .append_batch_if_version(entries, self.head, self.control.generation)
            .await;
        let (rows, manifest) = match committed {
            Ok(committed) if committed.1.head == candidate.head() => committed,
            failed => {
                self.loaded = false;
                let error = match failed {
                    Err(error) => {
                        DispatchError::storage_failure(error, "Timeline persistence failed")
                    }
                    Ok(_) => DispatchError::internal("Timeline persistence failed"),
                };
                return prepared
                    .into_iter()
                    .map(|result| match result {
                        Err(error) => Err(error),
                        Ok(_) => Err(DispatchError::coded(error.code, error.message.clone())),
                    })
                    .collect();
            }
        };
        #[cfg(test)]
        {
            self.committed_batches += 1;
        }
        // No state, fanout or successful acknowledgement precedes sync_data.
        self.last_commit = Some(tokio::time::Instant::now());
        self.view = candidate;
        self.control = manifest.control.clone();
        self.manifest = Some(manifest);
        let mut committed = rows.into_iter();
        prepared
            .into_iter()
            .map(|result| {
                let mut prepared = result?;
                if prepared.row.is_none() {
                    return Ok(Value::Null);
                }
                let row = committed.next().expect("preflighted row");
                prepared.payload["seq"] = json!(row.seq);
                prepared.payload["epoch"] = json!(self.epoch);
                if let Err(error) = self.retain(row) {
                    self.loaded = false;
                    return Err(error);
                }
                let wire = reply("agent_stream", prepared.payload);
                self.fanout(&wire);
                Ok(wire)
            })
            .collect()
    }
}

fn admit(storage: &Storage, id: &str) -> Result<()> {
    let record = storage
        .agents
        .get(id)
        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
    if record.archived_at.is_some() {
        return Err(DispatchError::conflict("Agent is archived"));
    }
    Ok(())
}

fn errors(count: usize, error: DispatchError) -> Vec<Result<Value>> {
    let startup = error.startup.clone();
    (0..count)
        .map(|_| {
            Err(DispatchError {
                code: error.code,
                message: error.message.clone(),
                startup: startup.clone(),
            })
        })
        .collect()
}

fn prepare(
    candidate: &mut Arc<crate::timeline_projection::Projection>,
    id: &str,
    event: Value,
    fingerprint: Option<String>,
) -> Result<Prepared> {
    if candidate.head() >= crate::timeline::MAX_SAFE_SEQUENCE {
        return Err(DispatchError::internal("Timeline sequence exhausted"));
    }
    let timestamp = now();
    let mut extra = BTreeMap::from([("provider".into(), event["provider"].clone())]);
    if let Some(fingerprint) = fingerprint {
        extra.insert("messageFingerprint".into(), json!(fingerprint));
    }
    for field in [
        "turnId",
        "providerMessageId",
        "providerPromptText",
        "rejected",
        "turnMetrics",
    ] {
        if let Some(value) = event.get(field) {
            extra.insert(field.into(), value.clone());
        }
    }
    let row = TimelineRow {
        seq: candidate.head() + 1,
        entry: TimelineEntry {
            timestamp: timestamp.clone(),
            item: event["item"].clone(),
            extra,
        },
    };
    if candidate.is_retired(&row) {
        return Ok(Prepared {
            payload: Value::Null,
            row: None,
        });
    }
    // Projection::append can mutate before reporting a budget error. Each
    // candidate isolates that failure, so valid neighbouring commands survive.
    let mut next = (**candidate).clone();
    next.append(&row)
        .map_err(crate::timeline_projection::error)?;
    *candidate = Arc::new(next);
    Ok(Prepared {
        payload: json!({"agentId":id,"event":event,"timestamp":timestamp}),
        row: Some(row),
    })
}
