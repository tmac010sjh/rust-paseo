//! This test transport forwards actual frames byte-for-byte. Gates only delay,
//! reorder two replies, or drop a connection after a real mutation completed.
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::net::SocketAddr;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_tungstenite::{accept_async, client_async, tungstenite::Message};

enum Action {
    Reverse,
    Hold {
        arrived: oneshot::Sender<()>,
        resume: oneshot::Receiver<bool>,
    },
}

pub struct Gate {
    pub address: SocketAddr,
    actions: mpsc::Sender<Action>,
    task: JoinHandle<()>,
}

impl Gate {
    pub async fn start(daemon: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (actions, mut next) = mpsc::channel(1);
        let task = tokio::spawn(async move {
            let mut uncertain_writes = 0;
            let mut subscriptions = 0;
            let mut reversals = 0;
            for attempt in 0..2 {
                let mut client = accept_async(listener.accept().await.unwrap().0)
                    .await
                    .unwrap();
                let tcp = TcpStream::connect(daemon).await.unwrap();
                let (mut server, _) = client_async(format!("ws://{daemon}/ws"), tcp)
                    .await
                    .unwrap();
                let mut held: Option<(Message, String)> = None;
                loop {
                    tokio::select! {
                        frame=client.next()=>{
                            let frame=frame.unwrap().unwrap();
                            if frame.is_close() {
                                assert_eq!(attempt,1);
                                server.close(None).await.unwrap();
                                break;
                            }
                            if let Some(request)=session(&frame) {
                                if request["type"]=="workspace.title.set.request" && request["title"]=="uncertain" {uncertain_writes+=1;}
                                if request["type"]=="fetch_workspaces_request" && request["subscribe"].is_object() {
                                    assert!(request.get("sync").is_none());
                                    subscriptions+=1;
                                }
                            }
                            server.send(frame).await.unwrap();
                        }
                        frame=server.next()=>{
                            let frame=frame.unwrap().unwrap();
                            if let Some(reply)=session(&frame)
                                && matches!(reply["type"].as_str(),Some("fetch_workspace_response"|"workspace.title.set.response")) {
                                // Two concurrent reads may target the same workspace.
                                // Always reverse across *different* workspaces so a FIFO
                                // implementation is guaranteed to fail the association test.
                                let id = &reply["payload"]["workspace"]["id"];
                                if let Some((_, first_id)) = &held {
                                    client.send(frame).await.unwrap();
                                    if id.as_str() != Some(first_id.as_str()) {
                                        let (previous, _) = held.take().unwrap();
                                        client.send(previous).await.unwrap();
                                        reversals += 1;
                                    }
                                    continue;
                                }
                                match next.try_recv() {
                                    Ok(Action::Reverse) => {
                                        held = Some((frame, id.as_str().unwrap().to_owned()));
                                        continue;
                                    }
                                    Ok(Action::Hold{arrived,resume})=>{
                                        arrived.send(()).unwrap();
                                        if !resume.await.unwrap() {assert_eq!(attempt,0); break;}
                                    }
                                    Err(_) => {}
                                }
                            }
                            client.send(frame).await.unwrap();
                        }
                    }
                }
            }
            assert_eq!((subscriptions, uncertain_writes, reversals), (2, 1, 1));
        });
        Self {
            address,
            actions,
            task,
        }
    }

    pub async fn reverse_pair(&self) {
        self.actions.send(Action::Reverse).await.unwrap();
    }

    pub async fn hold(&self) -> (oneshot::Receiver<()>, oneshot::Sender<bool>) {
        let (arrived, rx) = oneshot::channel();
        let (tx, resume) = oneshot::channel();
        self.actions
            .send(Action::Hold { arrived, resume })
            .await
            .unwrap();
        (rx, tx)
    }

    pub async fn finish(self) {
        self.task.await.unwrap();
    }
}

fn session(frame: &Message) -> Option<Value> {
    if !frame.is_text() {
        return None;
    }
    let mut value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    (value["type"] == "session").then(|| value["message"].take())
}
