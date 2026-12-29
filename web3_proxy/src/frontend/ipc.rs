//! Native JSON-RPC over a Unix stream. A read can split a request or contain
//! several requests. Newlines are optional, including between adjacent values.

use super::{
    request_body::MAX_HTTP_REQUEST_BODY_SIZE,
    rpc_proxy_http,
    rpc_proxy_ws::{handle_socket_payload, ProxyMode},
    unix,
};
use crate::{app::App, errors::Web3ProxyError, jsonrpc::JsonRpcRequestEnum};
use alloy::primitives::U64;
use axum::{body::to_bytes, extract::ws::Message};
use bytes::{Buf, Bytes, BytesMut};
use futures::future::AbortHandle;
use hashbrown::HashMap;
use serde_json::value::RawValue;
use std::{
    io,
    sync::{atomic::AtomicU64, Arc},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::{mpsc, RwLock, Semaphore},
    task::JoinSet,
};
use ulid::Ulid;

const MAX_CONNECTIONS: usize = 64;
const MAX_IN_FLIGHT: usize = 32;

pub(super) async fn serve(app: &Arc<App>) -> io::Result<()> {
    let Some(path) = &app.config.frontend_ipc_socket else {
        return Ok(());
    };
    let mut shutdown = app.frontend_shutdown.subscribe();
    let Some((listener, _socket_path)) = unix::bind_when_available(path, shutdown.clone()).await?
    else {
        return Ok(());
    };
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                let Ok(permit) = slots.clone().try_acquire_owned() else {
                    continue;
                };
                let app = app.clone();
                app.frontend_tasks.clone().spawn(async move {
                    let _permit = permit;
                    if let Err(error) = connection(&app, stream).await {
                        tracing::debug!(%error, "IPC client disconnected");
                    }
                });
            }
        }
    }
}

async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
    buffer: &mut BytesMut,
) -> io::Result<Option<Bytes>> {
    loop {
        let mut values = serde_json::Deserializer::from_slice(buffer).into_iter::<&RawValue>();
        match values.next() {
            Some(Ok(_)) => return Ok(Some(buffer.split_to(values.byte_offset()).freeze())),
            Some(Err(error)) if !error.is_eof() => {
                return Err(io::Error::new(io::ErrorKind::InvalidData, error))
            }
            _ => {}
        }
        buffer.advance(values.byte_offset());
        if buffer.len() == MAX_HTTP_REQUEST_BODY_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "IPC request too large",
            ));
        }
        let mut limited = (&mut *reader).take((MAX_HTTP_REQUEST_BODY_SIZE - buffer.len()) as u64);
        if limited.read_buf(buffer).await? == 0 {
            return if buffer.is_empty() {
                Ok(None)
            } else {
                Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "partial IPC request",
                ))
            };
        }
    }
}

#[derive(Clone)]
struct Session {
    notifications: mpsc::Sender<Message>,
    subscription_count: Arc<AtomicU64>,
    subscriptions: Arc<RwLock<HashMap<U64, AbortHandle>>>,
}

impl Session {
    async fn respond(self, app: Arc<App>, frame: Bytes) -> io::Result<()> {
        let request =
            sonic_rs::from_slice::<JsonRpcRequestEnum>(&frame).map_err(Web3ProxyError::JsonRequest);
        if matches!(&request, Ok(JsonRpcRequestEnum::Single(req)) if matches!(req.method.as_ref(), "eth_subscribe" | "eth_unsubscribe"))
        {
            let text = std::str::from_utf8(&frame).map_err(io::Error::other)?;
            let response = handle_socket_payload(
                &app,
                ProxyMode::Best,
                text,
                &self.notifications,
                &self.subscription_count,
                self.subscriptions,
            )
            .await
            .map_err(io::Error::other)?;
            self.notifications
                .send(response.message)
                .await
                .map_err(io::Error::other)?;
            // Allow notifications only after the subscription ID has been queued.
            if let Some(start) = response.subscription_start {
                let _ = start.send(());
            }
        } else {
            // Use the HTTP handler's envelope validation, batch routing and error IDs.
            let response =
                rpc_proxy_http::proxy(app, request, ProxyMode::Best, Ulid::generate().to_string())
                    .await
                    .unwrap_or_else(|response| *response);
            let bytes = to_bytes(response.into_body(), usize::MAX)
                .await
                .map_err(io::Error::other)?;
            self.notifications
                .send(Message::Binary(bytes))
                .await
                .map_err(io::Error::other)?;
        }
        Ok(())
    }
}

async fn connection(app: &Arc<App>, stream: UnixStream) -> io::Result<()> {
    let (mut reader, mut writer) = stream.into_split();
    let (notifications, mut responses) = mpsc::channel(MAX_IN_FLIGHT);
    let session = Session {
        notifications,
        subscription_count: Arc::new(AtomicU64::new(1)),
        subscriptions: Arc::new(RwLock::new(HashMap::new())),
    };
    let mut shutdown = app.frontend_shutdown.subscribe();
    let mut requests = JoinSet::new();
    let mut buffer = BytesMut::with_capacity(4096);
    let result = async {
        loop {
            tokio::select! {
                _ = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => return Ok(()),
                joined = requests.join_next(), if !requests.is_empty() => {
                    if let Some(result) = joined {
                        result.map_err(io::Error::other)??;
                    }
                }
                frame = read_frame(&mut reader, &mut buffer), if requests.len() < MAX_IN_FLIGHT => {
                    let Some(frame) = frame? else { return Ok(()); };
                    requests.spawn(session.clone().respond(app.clone(), frame));
                }
                Some(message) = responses.recv() => {
                    let payload = match &message {
                        Message::Text(text) => text.as_bytes(),
                        Message::Binary(bytes) => bytes.as_ref(),
                        _ => continue,
                    };
                    tokio::select! {
                        _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
                        result = async {
                            writer.write_all(payload).await?;
                            writer.write_all(b"\n").await
                        } => result?,
                    }
                }
            }
        }
    }.await;
    requests.shutdown().await;
    for (_, subscription) in session.subscriptions.write().await.drain() {
        subscription.abort();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn frames_preserve_fragmentation_batches_and_adjacent_values() {
        let (mut input, mut output) = tokio::io::duplex(8);
        let batch = br#"[{"id":"\u03b1","method":"test","params":["[{}]\""]},{"id":2}]"#;
        let sender = tokio::spawn(async move {
            input.write_all(b" \n").await.unwrap();
            input.write_all(batch).await.unwrap();
            input.write_all(br#"{"id":3}{"id":4}"#).await.unwrap();
            input.write_all(b"\n").await.unwrap();
        });
        let mut buffer = BytesMut::with_capacity(8);
        for expected in [
            batch.as_slice(),
            br#"{"id":3}"#.as_slice(),
            br#"{"id":4}"#.as_slice(),
        ] {
            let value = read_frame(&mut output, &mut buffer).await.unwrap().unwrap();
            assert_eq!(value.as_ref().trim_ascii(), expected);
        }
        assert!(read_frame(&mut output, &mut buffer)
            .await
            .unwrap()
            .is_none());
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn incomplete_and_oversized_frames_are_rejected() {
        let mut buffer = BytesMut::new();
        let mut reader = b"{\"id\":1".as_slice();
        assert_eq!(
            read_frame(&mut reader, &mut buffer)
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::UnexpectedEof
        );
        buffer.clear();
        buffer.resize(MAX_HTTP_REQUEST_BODY_SIZE, b'a');
        buffer[0] = b'{';
        buffer[1] = b'"';
        let error = read_frame(&mut reader, &mut buffer).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "IPC request too large");
    }
}
