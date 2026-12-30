use super::*;

fn invalid<T>(result: Result<T>, code: &str, message: &str) {
    let Err(e) = result else {
        panic!("unexpectedly admitted input")
    };
    assert_eq!((e.code, e.message.as_ref()), (code, message));
}

#[tokio::test]
async fn invalid_launch_limits_do_not_change_the_live_admission_budget() {
    let f = Fixture::new("").await;
    let before = f.runs.admission_snapshot();
    for config in [
        ProviderLaunchConfig {
            max_processes: 0,
            ..Default::default()
        },
        ProviderLaunchConfig {
            max_starting_processes: 0,
            ..Default::default()
        },
        ProviderLaunchConfig {
            max_starting_processes: 257,
            ..Default::default()
        },
        ProviderLaunchConfig {
            startup_timeout: Duration::ZERO,
            ..Default::default()
        },
        ProviderLaunchConfig {
            shutdown_timeout: Duration::ZERO,
            ..Default::default()
        },
        ProviderLaunchConfig {
            worker_idle_timeout: Duration::ZERO,
            ..Default::default()
        },
    ] {
        invalid(
            ProviderRuns::new(
                f.dispatcher.storage().snapshot(),
                f.dispatcher.timeline_for_test(),
                Arc::new(ResourceLocks::default()),
                config,
                None,
            ),
            "INVALID_REQUEST",
            "Invalid provider process limits",
        );
    }
    assert_eq!(f.runs.admission_snapshot(), before);
    assert_eq!(f.runs.inner.processes.available_permits(), 64);
    assert!(!f.home.path().join("peer.jsonl").exists());
    f.dispatcher.shutdown().await;
}

#[test]
fn inline_image_metadata_and_bad_payloads_are_handled_before_file_creation() {
    assert!(validate_images(Some(&Value::Null)).unwrap().is_empty());
    let inline = json!({"mimeType":"image/jpeg","data":"data:image/webp;base64,Y W\nI="});
    let valid = validate_images(Some(&json!([inline]))).unwrap();
    assert_eq!(valid.len(), 1);
    assert_eq!(valid[0].mime_type, "image/webp");
    assert_eq!(valid[0].ext, "webp");
    assert_eq!(valid[0].bytes, b"ab");
    let invalid_image =
        |image: Value, reason| invalid(validate_images(Some(&image)), "INVALID_REQUEST", reason);
    invalid_image(json!({}), "Invalid images list");
    invalid_image(
        Value::Array(vec![inline.clone(); MAX_IMAGES_PER_MESSAGE + 1]),
        "Too many images attached",
    );
    invalid_image(json!([inline, {}]), "Invalid image payload");
    invalid_image(json!([{"data":"YQ=="}]), "Invalid image mimeType");
    for data in [
        "YQ=A",
        "A",
        "data:a",
        &format!("data:{};base64,YQ==", "x".repeat(128)),
    ] {
        invalid_image(
            json!([{"mimeType":"image/gif","data":data}]),
            "Invalid base64 image data",
        );
    }
    invalid_image(
        json!([{"mimeType":"image/png","data":"data:text/plain;base64,YQ=="}]),
        "Unsupported image mimeType",
    );
    invalid_image(
        json!([{"mimeType":"image/png","data":"=="}]),
        "Image exceeds maximum size",
    );
    assert_eq!(
        format_provider_prompt("hello", &[json!({}), json!({"path":"local"})]),
        "hello\n\n[Attached image: local (image/png)]"
    );
}

#[test]
fn base64_image_decoder_covers_urlsafe_padding_remainders_and_size_rejection() {
    assert_eq!(decode_base64("+/8="), Some(vec![251, 255]));
    assert_eq!(decode_base64("-_8"), Some(vec![251, 255]));
    assert_eq!(decode_base64("YQ=="), Some(b"a".to_vec()));
    assert_eq!(decode_base64("YWI="), Some(b"ab".to_vec()));
    assert_eq!(decode_base64("YWJj"), Some(b"abc".to_vec()));
    assert_eq!(decode_base64("YQ=A"), None);
    assert_eq!(decode_base64("YQ?="), None);
    assert_eq!(decode_base64("A"), None);

    let over_wire_limit = "A".repeat(MAX_IMAGE_BYTES.div_ceil(3) * 4 + 257);
    invalid(
        validate_images(Some(&json!([{
            "mimeType":"image/png",
            "data":over_wire_limit
        }]))),
        "INVALID_REQUEST",
        "Image exceeds maximum size",
    );
}

#[tokio::test]
async fn rejected_delivery_never_takes_a_process_or_admits_a_partial_prompt() {
    let f = Fixture::new("").await;
    let runs = f.dispatcher.provider_runs();
    let before = runs.admission_snapshot();
    let agent = f.dispatcher.manager().get(&f.agent).await.unwrap();
    let mut changes = runs.queue().subscribe(&f.agent).await.unwrap();
    for (key, value, code, reason) in [
        (
            "activeTurnBehavior",
            json!("unknown"),
            "INVALID_REQUEST",
            "Invalid active turn behavior",
        ),
        (
            "attachments",
            json!([{}]),
            "UNSUPPORTED_REQUEST",
            "This message delivery option is not integrated yet",
        ),
        (
            "messageId",
            json!(""),
            "INVALID_REQUEST",
            "Invalid message ID",
        ),
        (
            "messageId",
            json!("x".repeat(513)),
            "INVALID_REQUEST",
            "Invalid message ID",
        ),
    ] {
        let mut request = json!({"agentId":f.agent,"text":"local","messageId":"initial"});
        request[key] = value;
        invalid(runs.send_initial(&request).await, code, reason);
    }
    assert!(runs.dispatch_batch(&f.agent, &[]).await.unwrap().is_empty());
    assert_eq!(runs.admission_snapshot(), before);
    assert_eq!(f.dispatcher.manager().get(&f.agent).await.unwrap(), agent);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert!(matches!(
        changes.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(!f.home.path().join("peer.jsonl").exists());
    assert!(
        f.dispatcher
            .storage()
            .timelines
            .tail(&f.agent, 1)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    f.dispatcher.shutdown().await;
}
#[tokio::test]
async fn decoded_image_overflow_and_attachment_directory_failure_leave_the_same_id_retryable() {
    let f = Fixture::with_limit(1, "").await;
    let runs = f.dispatcher.provider_runs();
    let state = runs.admission_snapshot();
    // This is inside the encoded length guard but decodes to more than 16 MiB.
    let input = "A".repeat(MAX_IMAGE_BYTES.div_ceil(3) * 4);
    invalid(
        validate_images(Some(&json!([{"mimeType":"image/jpeg","data":input}]))),
        "INVALID_REQUEST",
        "Image exceeds maximum size",
    );
    let path = f.home.path().join("attachments");
    std::fs::write(&path, b"blocked").unwrap();
    let req = json!({"agentId":f.agent,"text":"offline","messageId":"same","images":[{"mimeType":"image/jpeg","data":"YWJj"}]});
    invalid(
        runs.send(&req).await,
        "INTERNAL_ERROR",
        "Image storage initialization failed",
    );
    assert_eq!(std::fs::read(&path).unwrap(), b"blocked");
    assert_eq!(runs.admission_snapshot(), state);
    assert!(runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert!(f.logs("spawn").await.is_empty());
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        runs.send(&req).await.unwrap(),
        SendOutcome::Started { behavior: None }
    );
    assert_eq!(runs.send(&req).await.unwrap(), SendOutcome::Replayed);
    let files = std::fs::read_dir(path.join(&f.agent))
        .unwrap()
        .collect::<std::io::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path().extension().unwrap(), "jpg");
    assert_eq!(std::fs::read(files[0].path()).unwrap(), b"abc");
    f.dispatcher.shutdown().await;
    f.reaped().await;
    assert_eq!(runs.admission_snapshot()["total_admitted"], 1);
    assert_eq!(runs.admission_snapshot()["inflight"], 0);
}
