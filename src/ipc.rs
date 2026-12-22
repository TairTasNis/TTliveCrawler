use std::collections::VecDeque;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::broadcast;

use crate::models::{FeedEvent, FeedHeader, IpcMessage};

const BACKLOG_LIMIT: usize = 300;
const BROADCAST_CAP: usize = 1024;

#[derive(Clone)]
pub struct IpcBroadcaster {
    pub addr: String,
    tx: broadcast::Sender<String>,
    backlog: Arc<Mutex<VecDeque<FeedEvent>>>,
    last_header: Arc<Mutex<Option<FeedHeader>>>,
    clients: Arc<AtomicUsize>,
}

impl IpcBroadcaster {
    pub async fn bind() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let (tx, _) = broadcast::channel::<String>(BROADCAST_CAP);
        let backlog = Arc::new(Mutex::new(VecDeque::with_capacity(BACKLOG_LIMIT)));
        let last_header = Arc::new(Mutex::new(None));
        let clients = Arc::new(AtomicUsize::new(0));

        let tx_clone = tx.clone();
        let backlog_clone = backlog.clone();
        let header_clone = last_header.clone();
        let clients_clone = clients.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let _ = socket.set_nodelay(true);
                let mut rx = tx_clone.subscribe();
                let backlog_c = backlog_clone.clone();
                let header_c = header_clone.clone();
                let clients_c = clients_clone.clone();

                clients_c.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let init_header = header_c.lock().ok().and_then(|g| g.clone());
                    if let Some(h) = init_header {
                        if let Ok(line) = serde_json::to_string(&IpcMessage::Header(h)) {
                            let _ = socket.write_all(line.as_bytes()).await;
                            let _ = socket.write_all(b"\n").await;
                        }
                    }

                    let init_events: Vec<FeedEvent> = backlog_c
                        .lock()
                        .map(|g| g.iter().cloned().collect())
                        .unwrap_or_default();
                    if !init_events.is_empty() {
                        if let Ok(line) = serde_json::to_string(&IpcMessage::Backlog(init_events)) {
                            let _ = socket.write_all(line.as_bytes()).await;
                            let _ = socket.write_all(b"\n").await;
                        }
                    }

                    loop {
                        match rx.recv().await {
                            Ok(line) => {
                                if socket.write_all(line.as_bytes()).await.is_err()
                                    || socket.write_all(b"\n").await.is_err()
                                {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    clients_c.fetch_sub(1, Ordering::Relaxed);
                });
            }
        });

        Ok(Self {
            addr,
            tx,
            backlog,
            last_header,
            clients,
        })
    }

    pub fn send_event(&self, event: FeedEvent) {
        if let Ok(mut b) = self.backlog.lock() {
            if b.len() >= BACKLOG_LIMIT {
                b.pop_front();
            }
            b.push_back(event.clone());
        }
        if let Ok(line) = serde_json::to_string(&IpcMessage::Event(event)) {
            let _ = self.tx.send(line);
        }
    }

    pub fn send_header(&self, header: FeedHeader) {
        if let Ok(mut h) = self.last_header.lock() {
            *h = Some(header.clone());
        }
        if let Ok(line) = serde_json::to_string(&IpcMessage::Header(header)) {
            let _ = self.tx.send(line);
        }
    }

    pub fn send_shutdown(&self) {
        if let Ok(line) = serde_json::to_string(&IpcMessage::Shutdown) {
            let _ = self.tx.send(line);
        }
    }

    pub fn client_count(&self) -> usize {
        self.clients.load(Ordering::Relaxed)
    }

    pub fn clear_backlog(&self) {
        if let Ok(mut b) = self.backlog.lock() {
            b.clear();
        }
    }
}

pub fn spawn_feed_console(ipc_addr: &str, streamer: &str) -> Result<()> {
    let exe = std::env::current_exe()?;
    let mut cmd = Command::new(exe);
    cmd.arg("--feed")
        .arg("--ipc")
        .arg(ipc_addr)
        .arg("--streamer")
        .arg(streamer);

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;
        cmd.creation_flags(CREATE_NEW_CONSOLE);
    }

    cmd.spawn()?;
    Ok(())
}
