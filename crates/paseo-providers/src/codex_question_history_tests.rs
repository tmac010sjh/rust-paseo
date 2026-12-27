use super::*;

#[test]
fn secret_only_history_never_materializes_answers_and_dismissal_is_distinct_from_cancel() {
    let question = json!({"id":"id","header":"Choose","question":"Choose","isSecret":true,"multiSelect":true,
        "options":[{"label":" default ","description":"first"},{"label":"other"},{"label":" "}]});
    for invalid in [
        json!([]),
        json!([question, question]),
        json!([{"id":"bad"}]),
    ] {
        assert!(question_request(&json!({"itemId":"item","questions":invalid})).is_none());
    }
    let (rpc, view) = question_request(&json!({"itemId":"item","questions":[question]})).unwrap();
    assert_eq!(
        view["input"]["questions"][0]["options"],
        json!([{"label":"default","description":"first"},{"label":"other"}])
    );
    assert_eq!(
        rpc.result(&PermissionDecision::Allow {
            updated_input: None
        })
        .unwrap(),
        json!({"answers":{"id":{"answers":["default"]}}})
    );
    let active = question_timeline_item(&view, None).unwrap();
    assert_eq!(active["status"], "running");
    for selection in [json!(" alpha , beta ,"), json!([" alpha ", "beta"])] {
        let input = json!({"answers":{"Choose":selection}});
        let result = rpc
            .result(&PermissionDecision::Allow {
                updated_input: Some(input.clone()),
            })
            .unwrap();
        assert_eq!(
            result,
            json!({"answers":{"id":{"answers":["alpha","beta"]}}})
        );
        let log = question_timeline_item(
            &view,
            Some(&json!({"behavior":"allow","updatedInput":input})),
        )
        .unwrap();
        assert_eq!(log["status"], "completed");
        assert_eq!(log["detail"], active["detail"]);
        assert_eq!(log["metadata"], active["metadata"]);
        assert!(!log.to_string().contains("alpha"));
    }
    for selection in [json!(" , "), json!([]), json!(["a", false])] {
        let input = json!({"answers":{"Choose":selection}});
        let result = rpc.result(&PermissionDecision::Allow {
            updated_input: Some(input),
        });
        assert!(
            matches!(result,Err(ProviderError::Protocol(msg)) if msg=="Missing question answer")
        );
    }
    for (interrupt, status, error) in [
        (true, "canceled", Value::Null),
        (false, "failed", json!({"message":"Question dismissed"})),
    ] {
        let log = question_timeline_item(
            &view,
            Some(&json!({"behavior":"deny","interrupt":interrupt})),
        )
        .unwrap();
        assert_eq!(log["status"], status);
        assert_eq!(log["error"], error);
    }
    assert_eq!(
        rpc.result(&PermissionDecision::Cancel).unwrap(),
        json!({"answers":{}})
    );
}

#[test]
fn approval_only_forms_do_not_accept_required_values_or_tool_input_rewrites() {
    let mut form = json!({"mode":"openai/form","requestedSchema":{"required":["field"]},"message":"confirm","serverName":"offline"});
    assert!(elicitation(&form).is_none());
    form["requestedSchema"]["required"] = json!([]);
    for meta in [
        Value::Null,
        json!({"codex_approval_kind":"mcp_tool_call","tool_name":" "}),
    ] {
        form["_meta"] = meta;
        let (request, view) = elicitation(&form).unwrap();
        assert_eq!(view["name"], "CodexMcpElicitation");
        assert!(view.get("mcp").is_none());
        let allow = PermissionDecision::Allow {
            updated_input: None,
        };
        assert_eq!(
            request.result(&allow).unwrap(),
            json!({"action":"accept","content":{},"_meta":null})
        );
        let change = PermissionDecision::Allow {
            updated_input: Some(json!({})),
        };
        assert!(
            matches!(request.result(&change),Err(ProviderError::Protocol(msg)) if msg=="Codex approvals cannot rewrite tool input")
        );
    }
    let async_card = async_request(&json!({"id":"i","questions":[{"title":"Any?"}]})).unwrap();
    assert_eq!(async_card["input"]["questions"][0]["options"], json!([]));
    assert!(async_request(&json!({"id":"i","questions":[]})).is_none());
}
