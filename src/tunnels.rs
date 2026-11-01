use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use futures::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::sync::CancellationToken;
use tokio_yamux::{Config, Control, Session, StreamHandle};

struct Held {
    which: u64,
    control: Control,
    replaced: CancellationToken,
}

#[derive(Default)]
pub struct Tunnels {
    next: AtomicU64,
    open: Mutex<HashMap<String, Held>>,
}

impl Tunnels {
    pub async fn hold<S, E>(&self, node: &str, socket: S, ended: E)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
        E: Future<Output = ()>,
    {
        let mut session = Session::new_client(socket, Config::default());
        let which = self.next.fetch_add(1, Ordering::Relaxed);
        let replaced = CancellationToken::new();
        let held = Held {
            which,
            control: session.control(),
            replaced: replaced.clone(),
        };
        if let Some(old) = self.open.lock().unwrap().insert(node.to_string(), held) {
            old.replaced.cancel();
        }
        tokio::pin!(ended);
        loop {
            tokio::select! {
                inbound = session.next() => match inbound {
                    Some(Ok(_)) => {}
                    _ => break,
                },
                () = &mut ended => break,
                () = replaced.cancelled() => break,
            }
        }
        let mut open = self.open.lock().unwrap();
        if open.get(node).is_some_and(|held| held.which == which) {
            open.remove(node);
        }
    }

    pub async fn stream_to(&self, node: &str) -> Option<StreamHandle> {
        let mut control = self.open.lock().unwrap().get(node).map(|held| held.control.clone())?;
        control.open_stream().await.ok()
    }
}
