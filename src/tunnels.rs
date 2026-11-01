use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use futures::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_yamux::{Config, Control, Session, StreamHandle};

#[derive(Default)]
pub struct Tunnels {
    next: AtomicU64,
    open: Mutex<HashMap<String, (u64, Control)>>,
}

impl Tunnels {
    pub async fn hold<S>(&self, node: &str, socket: S)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let mut session = Session::new_client(socket, Config::default());
        let which = self.next.fetch_add(1, Ordering::Relaxed);
        let control = session.control();
        self.open.lock().unwrap().insert(node.to_string(), (which, control));
        while let Some(inbound) = session.next().await {
            if inbound.is_err() {
                break;
            }
        }
        let mut open = self.open.lock().unwrap();
        if open.get(node).is_some_and(|(held, _)| *held == which) {
            open.remove(node);
        }
    }

    pub async fn stream_to(&self, node: &str) -> Option<StreamHandle> {
        let mut control = self.open.lock().unwrap().get(node).map(|(_, c)| c.clone())?;
        control.open_stream().await.ok()
    }
}
