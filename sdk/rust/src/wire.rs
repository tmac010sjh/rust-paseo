use crate::{Error, Result, protocol};
use serde_json::{Value, json};
use uuid::Uuid;

pub(crate) struct Request {
    pub id: String,
    pub expected: String,
    pub frame: String,
}

impl Request {
    pub fn new(mut request: Value) -> Result<Self> {
        let kind = request["type"].as_str().ok_or(Error::InvalidRequest)?;
        let expected = if let Some(base) = kind.strip_suffix(".request") {
            format!("{base}.response")
        } else if let Some(base) = kind.strip_suffix("_request") {
            format!("{base}_response")
        } else {
            return Err(Error::InvalidRequest);
        };
        let id = Uuid::new_v4().to_string();
        request["requestId"] = json!(id);
        // Validate the schema but retain extension fields, as the Rust CLI does.
        serde_json::from_value::<protocol::ClientSessionMessage>(request.clone())
            .map_err(|_| Error::InvalidRequest)?;
        let frame = json!({"type":"session","message":request}).to_string();
        Ok(Self {
            id,
            expected,
            frame,
        })
    }
}

pub(crate) fn is_reply(message: &Value) -> bool {
    let kind = message["type"].as_str().unwrap_or_default();
    kind == "rpc_error" || kind.ends_with("_response") || kind.ends_with(".response")
}

pub(crate) fn reply(mut message: Value, expected: &str) -> Result<Value> {
    let payload = message["payload"].take();
    let kind = message["type"].as_str().ok_or(Error::Protocol)?;
    if kind != expected && kind != "rpc_error" {
        return Err(Error::Protocol);
    }
    if kind == "rpc_error"
        || payload["accepted"] == false
        || payload["error"].is_object()
        || (kind != "wait_for_finish_response" && payload["error"].is_string())
    {
        let code = [
            &payload["code"],
            &payload["errorCode"],
            &payload["error"]["code"],
        ]
        .into_iter()
        .find_map(Value::as_str)
        .filter(|code| {
            !code.is_empty()
                && code.len() <= 80
                && code
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
        })
        .unwrap_or("request_failed")
        .to_owned();
        return Err(Error::Remote { code });
    }
    Ok(payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_checked_and_never_reuse_caller_ids() {
        assert_eq!(protocol::PROTOCOL_BASELINE_VERSION, "0.21.0");
        for input in [
            json!(null),
            json!({"type":"bogus.request"}),
            json!({"type":"project.add.request"}),
        ] {
            assert!(matches!(Request::new(input), Err(Error::InvalidRequest)));
        }
        let input =
            json!({"type":"fetch_workspace_request","workspaceId":"w","requestId":"caller"});
        let a = Request::new(input.clone()).unwrap();
        let b = Request::new(input).unwrap();
        assert_ne!(a.id, b.id);
        assert_ne!(a.id, "caller");
        assert_eq!(a.expected, "fetch_workspace_response");
        assert!(protocol::decode_client(a.frame.as_bytes()).is_ok());
    }

    #[test]
    fn remote_errors_do_not_echo_payloads() {
        let failure =
            json!({"type":"rpc_error","payload":{"code":"NOT_FOUND","error":"private data"}});
        assert_eq!(
            reply(failure, "project.list.response"),
            Err(Error::Remote {
                code: "NOT_FOUND".into()
            })
        );
        let wrong = json!({"type":"project.add.response","payload":{}});
        assert_eq!(reply(wrong, "project.list.response"), Err(Error::Protocol));
    }
}
