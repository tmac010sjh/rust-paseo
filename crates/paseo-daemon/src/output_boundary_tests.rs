use super::*;
use serde_json::json;
use tokio::sync::mpsc::error::{SendError, TryRecvError, TrySendError};

#[tokio::test]
async fn refused_frames_preserve_the_exact_byte_budget_and_realtime_quota() {
    for realtime in [false, true] {
        let (output, mut receiver) = SessionOutput::channel(3);
        let overload = receiver.overload_signal();
        let kind = if realtime {
            "agent.queue.update"
        } else {
            "agent.queue.sync.response"
        };
        let message = json!({"type":kind, "data":"中\n\""});
        let len = serde_json::to_vec(&message).unwrap().len();
        let limit = byte_limit(realtime);
        // Hold a real charge one byte beyond what would admit this exact message.
        let held = QueueCharge::reserve(&output.queued_bytes, limit - len + 1, limit).unwrap();
        let Err(TrySendError::Full(SessionFrame::Json(returned))) =
            output.try_send(message.clone())
        else {
            panic!("expected full queue with intact message")
        };
        assert_eq!(returned, message);
        let Err(SendError(SessionFrame::Json(returned))) = output.send(message.clone()).await
        else {
            panic!("expected failed async send")
        };
        assert_eq!(returned, message);
        assert!(
            !output
                .reserve()
                .await
                .unwrap()
                .send(SessionFrame::Json(message.clone()))
        );
        assert_eq!(*overload.borrow(), realtime);
        assert_eq!(output.queued_bytes(), limit - len + 1);
        assert_eq!(output.queued_stream_frames(), 0);
        assert_eq!(output.capacity(), 3);
        assert!(matches!(receiver.try_recv(), Err(TryRecvError::Empty)));
        drop(held);
        let held = QueueCharge::reserve(&output.queued_bytes, limit - len, limit).unwrap();
        output.try_send(message.clone()).unwrap();
        assert_eq!(output.queued_bytes(), limit);
        assert_eq!(output.queued_stream_frames(), usize::from(realtime));
        if realtime {
            output.try_send(json!({"type":"ack"})).unwrap();
        }
        drop(held);
        let SessionFrame::Json(delivered) = receiver.try_recv().unwrap() else {
            panic!("expected JSON")
        };
        assert_eq!(delivered, message);
        if realtime {
            assert!(
                matches!(receiver.try_recv(),Ok(SessionFrame::Json(v)) if v==json!({"type":"ack"}))
            );
        }
        assert_eq!(
            (output.queued_bytes(), output.queued_stream_frames()),
            (0, 0)
        );
        drop(receiver);
        output.closed().await;
        assert!(output.is_closed());
        assert!(
            matches!(output.send(message.clone()).await,Err(SendError(SessionFrame::Json(v))) if v==message)
        );
        assert_eq!(output.queued_bytes(), 0);
    }
}

#[tokio::test]
async fn control_reservation_cannot_admit_streams_or_leak_a_channel_slot() {
    let (output, mut receiver) = SessionOutput::channel(1);
    let permit = output.reserve_lane(false).await.unwrap();
    assert!(!permit.send(SessionFrame::Binary(vec![1, 2])));
    assert!(*receiver.overload_signal().borrow());
    assert_eq!(
        (
            output.capacity(),
            output.queued_bytes(),
            output.queued_stream_frames()
        ),
        (1, 0, 0)
    );
    output.try_send(json!({"type":"ack"})).unwrap();
    let charged = output.queued_bytes();
    assert!(
        matches!(output.try_send_binary(vec![4]),Err(TrySendError::Full(SessionFrame::Binary(bytes))) if bytes==[4])
    );
    assert_eq!(output.queued_bytes(), charged);
    assert_eq!(output.queued_stream_frames(), 0);
    assert!(matches!(receiver.try_recv(),Ok(SessionFrame::Json(v)) if v==json!({"type":"ack"})));
    assert_eq!(output.queued_bytes(), 0);
}
