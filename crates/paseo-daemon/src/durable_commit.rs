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
        if let Some(updates) = &self.permission_updates
            && updates.receiver_count() != 0
            && matches!(
                event["type"].as_str(),
                Some("permission_requested" | "permission_resolved")
            )
            && storage.agents.get(id).is_some_and(|r| {
                r.archived_at.is_none() && r.extra.get("internal") != Some(&Value::Bool(true))
            })
        {
            let message = if event["type"] == "permission_requested" {
                reply(
                    "agent_permission_request",
                    json!({"agentId":id,"request":event["request"]}),
                )
            } else {
                reply(
                    "agent_permission_resolved",
                    json!({"agentId":id,"requestId":event["requestId"],"resolution":event["resolution"]}),
                )
            };
            let _ = updates.send(Arc::new(message));
        }
        Ok(wire)
    }

    pub(super) async fn publish_batch(
        &mut self,
        storage: &Storage,
        id: &str,
        events: Vec<(Value, Option<String>)>,
    ) -> Vec<Result<Value>> {
        self.commit_events(storage, id, events, false).await
    }

    // A single producer must not publish later rows after a rejected delta.
    // Independent mailbox requests still get their individual outcomes.
    pub(super) async fn commit_events(
        &mut self,
        storage: &Storage,
        id: &str,
        events: Vec<(Value, Option<String>)>,
        same_run: bool,
    ) -> Vec<Result<Value>> {
        let count = events.len();
        if let Err(error) = admit(storage, id) {
            return errors(count, error);
        }
        // Only this writer can see the candidate. Lend it to the blocking
        // worker so an uncontended batch can reuse the projection allocation.
        // A pinned reader forces COW. Any early exit invalidates the writer;
        // its next command must recover from the durable manifest.
        let mut candidate = std::mem::take(&mut self.view);
        self.loaded = false;
        let snapshot = self.manifest.clone().expect("loaded timeline manifest");
        let agent_id = id.to_owned();
        let writer = self.writer.clone();
        let gauge = self.gauge.clone();
        let head = self.head;
        let generation = self.control.generation;
        let prepared = tokio::task::spawn_blocking(move || {
            let mut prepared: Vec<Result<Prepared>> = Vec::with_capacity(events.len());
            let mut isolate = false;
            for (event, fingerprint) in events {
                let checkpoint = isolate.then(|| candidate.clone());
                let result = prepare(&mut candidate, &agent_id, event, fingerprint);
                if same_run && let Err(error) = &result {
                    return Err(error.clone());
                }
                if result.is_err() {
                    // A failed spill or budget check can partially mutate a
                    // projection. Restore the pinned prefix plus valid neighbours
                    // once; isolate any further failures in this batch by COW.
                    if let Some(previous) = checkpoint {
                        candidate = previous;
                    } else {
                        let mut restored = snapshot
                            .replay(candidate.provider().to_owned())
                            .map_err(crate::timeline_projection::error)?;
                        for row in prepared.iter().flatten().filter_map(|p| p.row.as_ref()) {
                            restored
                                .append(row)
                                .map_err(crate::timeline_projection::error)?;
                        }
                        candidate = Arc::new(restored);
                        isolate = true;
                    }
                }
                prepared.push(result);
            }
            if let Some(view) = Arc::get_mut(&mut candidate) {
                view.trim_live_assistant_tail(HISTORY);
            }
            // A hot, uncontended writer can finish here. Never park a worker
            // waiting for a Tokio mutex held by a different storage operation.
            let mut entries = prepared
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
            let append = if entries.is_empty() {
                None
            } else {
                gauge.as_ref().map(|gauge| gauge.durable_append())
            };
            let committed = if entries.is_empty() {
                None
            } else {
                writer.and_then(|writer| {
                    writer.try_append_batch_if_version_blocking(&mut entries, head, generation)
                })
            };
            Ok::<_, DispatchError>((candidate, prepared, entries, append, committed))
        })
        .await;
        let (candidate, prepared, entries, mut append, committed) = match prepared {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(error)) => return errors(count, error),
            Err(_) => return errors(count, DispatchError::internal("Timeline reduction failed")),
        };
        if committed.is_none() && entries.is_empty() {
            self.view = candidate;
            self.loaded = true;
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
        let committed = match committed {
            Some(result) => result,
            None => {
                self.writer
                    .as_ref()
                    .expect("active writer")
                    .append_batch_if_version(entries, head, generation)
                    .await
            }
        };
        if committed.is_ok()
            && let Some(guard) = &mut append
        {
            guard.commit();
        }
        drop(append);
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
        self.loaded = true;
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
    Arc::make_mut(candidate)
        .append(&row)
        .map_err(crate::timeline_projection::error)?;
    Ok(Prepared {
        payload: json!({"agentId":id,"event":event,"timestamp":timestamp}),
        row: Some(row),
    })
}

#[cfg(test)]
#[path = "commit_boundary_tests.rs"]
mod commit_boundary_tests;
