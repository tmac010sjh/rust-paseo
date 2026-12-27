use super::*;
use paseo_protocol::Optional;
use std::fs;

fn probe(provider: ProviderKind) -> (CatalogCodec, oneshot::Receiver<Vec<Model>>) {
    let (tx, rx) = oneshot::channel();
    (
        CatalogCodec {
            provider,
            codex_home: None,
            result: Some(tx),
            pending: 1,
            phase: Phase::Initialize,
            models: Vec::new(),
            cursors: BTreeSet::new(),
            bytes: 0,
            frames: 0,
            limit: 1 << 20,
            saved: Value::Null,
        },
        rx,
    )
}

fn rejected(result: CodecResult<Vec<Action>>) {
    assert!(
        matches!(result,Err(CodecError::Protocol(ref s)) if s=="Invalid native catalog response"),
        "{result:?}"
    );
}

#[tokio::test]
async fn probe_rejects_launch_options_and_early_stop_before_spawning() {
    let dir = tempfile::tempdir().unwrap();
    let spec = SessionSpec::new(ProviderKind::Codex, dir.path().join("missing"), dir.path());
    let (_tx, stop) = watch::channel(false);
    for case in 0..5 {
        let mut s = spec.clone();
        let mut limits = ProviderLimits::default();
        match case {
            0 => s.provider = ProviderKind::Antigravity,
            1 => s.args.push("extra".into()),
            2 => limits.max_frame_bytes = 0,
            3 => limits.request_timeout = std::time::Duration::ZERO,
            _ => {
                s.resume = Some(crate::ResumeHandle {
                    provider: s.provider,
                    native_id: "old".into(),
                    cwd: s.cwd.clone(),
                })
            }
        }
        assert!(matches!(
            discover_native_catalog(s, limits, stop.clone()).await,
            Err(ProviderError::Config(_))
        ));
    }
    let (_tx, stopped) = watch::channel(true);
    assert!(matches!(
        discover_native_catalog(spec, ProviderLimits::default(), stopped).await,
        Err(ProviderError::TaskStopped)
    ));
}

#[test]
fn profile_reader_ignores_non_files_oversize_invalid_and_nested_keys() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    assert!(discover_codex_profile_models(&p.join("missing")).is_empty());
    let write = |name: &str, body: &str| fs::write(p.join(name), body).unwrap();
    write("config.toml", "model_provider=\"p\"\nmodel=\"excluded\"");
    write(
        "a--extra.config.toml",
        "model_provider=\"p\"\nmodel=\"extra\"",
    );
    for name in ["b.config.toml", "c.config.toml"] {
        write(
            name,
            "\n# note\nbroken\nmodel_provider=\" p \"\nmodel=\"main\"",
        );
    }
    write(
        "nested.config.toml",
        "model_provider=\"p\"\n[other]\nmodel=\"nested\"",
    );
    write("bad.config.toml", "model_provider=0\nmodel=\"bad\"");
    write(
        "huge.config.toml",
        &format!(
            "model_provider=\"p\"\nmodel=\"huge\"\n{}",
            " ".repeat(32769)
        ),
    );
    fs::write(p.join("bytes.config.toml"), [0xff]).unwrap();
    std::os::unix::fs::symlink("config.toml", p.join("link.config.toml")).unwrap();
    for value in [" ".to_owned(), "a\nb".into(), "x".repeat(513)] {
        assert_eq!(
            parse_toml_string_field(&format!("model={}", json!(value)), "model"),
            None
        );
    }
    assert_eq!(
        discover_codex_profile_models(p),
        BTreeMap::from([("p".into(), vec!["main".into(), "extra".into()])])
    );
}

#[test]
fn claude_catalog_is_correlated_bounded_and_single_use() {
    let (mut c, mut rx) = probe(ProviderKind::Claude);
    assert!(c.on_frame(json!({"type":"system"})).unwrap().is_empty());
    rejected(c.on_frame(json!({"type":"user"})));
    let item = json!({"value":"m","displayName":"M"});
    let rows = |models: Value| json!({"type":"control_response","response":{"request_id":"catalog-init","subtype":"success","response":{"models":models}}});
    for (field, value) in [("request_id", "other"), ("subtype", "error")] {
        let mut bad = rows(json!([]));
        bad["response"][field] = json!(value);
        rejected(c.on_frame(bad));
    }
    for (field, value) in [
        ("value", json!(" ")),
        ("value", json!("a".repeat(1025))),
        ("displayName", json!("a\nb")),
        ("description", json!(1)),
        ("description", json!("a".repeat(16385))),
    ] {
        let mut bad = item.clone();
        bad[field] = value;
        rejected(c.on_frame(rows(json!([bad]))));
    }
    rejected(c.on_frame(rows(json!([item, item]))));
    assert!(rx.try_recv().is_err());
    assert_eq!(
        c.on_frame(rows(json!([item]))).unwrap(),
        [Action::Emit(CodecEvent::Ready)]
    );
    assert_eq!(rx.try_recv().unwrap()[0].id, "m");
    rejected(c.on_frame(rows(json!([]))));
    rejected(c.on_command(Command::Interrupt));
    assert_eq!(c.on_command(Command::Close).unwrap(), [Action::Close]);
    for byte_limit in [true, false] {
        let (mut c, _rx) = probe(ProviderKind::Claude);
        let frame = br#"{"type":"system"}"#;
        let count = if byte_limit { 2 } else { 256 };
        if byte_limit {
            c.limit = count * frame.len();
        }
        for _ in 0..count {
            assert!(c.on_line(frame).unwrap().is_empty());
        }
        rejected(c.on_line(frame));
    }
}

fn page(c: &mut CatalogCodec, rows: Value, cursor: Value) -> CodecResult<Vec<Action>> {
    c.on_frame(json!({"id":c.pending,"result":{"data":rows,"nextCursor":cursor}}))
}

#[test]
fn codex_pages_require_progress_and_unique_bounded_cursors() {
    for case in 0..6 {
        let (mut c, _rx) = probe(ProviderKind::Codex);
        c.on_frame(json!({"id":1,"result":{}})).unwrap();
        let first = json!([{"id":"first"}]);
        page(&mut c, first.clone(), json!("c")).unwrap();
        let second = json!([{"id":"second"}]);
        let result = match case {
            0 => page(&mut c, second, json!("c")),
            1 => page(&mut c, first, json!("different")),
            2 => page(&mut c, second, json!("x".repeat(4097))),
            3 => page(&mut c, second, json!(1)),
            4 => page(&mut c, json!(vec![Value::Null; 4096]), Value::Null),
            _ => {
                for i in 1..32 {
                    page(&mut c, json!([{"id":i.to_string()}]), json!(i.to_string())).unwrap();
                }
                page(&mut c, second, json!("33"))
            }
        };
        rejected(result);
        assert!(c.result.is_some());
    }
}

#[test]
fn codex_config_errors_are_only_optional_after_listing() {
    for fallback in [false, true] {
        let (mut c, mut rx) = probe(ProviderKind::Codex);
        for frame in [
            json!({"id":2}),
            json!({"id":1,"error":0}),
            json!({"id":1,"error":{"code":"1"}}),
            json!({"id":1,"error":{"code":1}}),
            json!({"id":1,"result":null}),
        ] {
            rejected(c.on_frame(frame));
        }
        c.on_frame(json!({"id":1,"result":{}})).unwrap();
        page(
            &mut c,
            json!([{"id":"x","isDefault":true,"description":"desc"},{"id":"y"},{"id":"x"}]),
            json!(""),
        )
        .unwrap();
        rejected(c.on_frame(json!({"id":3,"result":{}})));
        if fallback {
            c.on_frame(json!({"id":3,"error":{"code":-1}})).unwrap();
            rejected(c.on_frame(json!({"id":4,"result":{"config":null}})));
            c.on_frame(json!({"id":4,"error":{"code":-1}})).unwrap();
        } else {
            c.on_frame(
                json!({"id":3,"result":{"config":{"model":"y","modelReasoningEffort":"high"}}}),
            )
            .unwrap();
        }
        let models = rx.try_recv().unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].is_default, Optional::Present(fallback));
        assert_eq!(models[0].label, "x");
        assert_eq!(models[1].id, "y");
        rejected(c.on_frame(json!({"id":c.pending,"result":{}})));
    }
}

#[test]
fn custom_models_filter_unsafe_keys_and_choose_a_single_fallback() {
    for with_models in [true, false] {
        let (mut c, mut rx) = probe(ProviderKind::Codex);
        if with_models {
            c.models.push(json!({"id":"builtin"}));
        }
        let mut providers = json!({" ":{},"a\nb":{},"p":{}});
        providers["x".repeat(201)] = json!({});
        c.finish_codex(json!({"model_providers":providers,"model_provider":"p","model_reasoning_effort":"unknown"})).unwrap();
        let list = rx.try_recv().unwrap();
        if with_models {
            assert_eq!(list.len(), 1);
            assert_eq!(list[0].id, "p/builtin");
            assert_eq!(list[0].is_default, Optional::Present(true));
        } else {
            assert!(list.is_empty());
        }
    }
}
