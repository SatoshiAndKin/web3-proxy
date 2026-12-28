//! Take a user's WebSocket JSON-RPC requests and either respond from local data or proxy the request to a backend rpc server.
//!
//! WebSockets are the preferred method of receiving requests, but not all clients have good support.

use crate::errors::{RequestForError, Web3ProxyError, Web3ProxyResponse};
use crate::jsonrpc::{self, ParsedResponse, ValidatedRequest};
use crate::{app::App, errors::Web3ProxyResult, jsonrpc::SingleRequest};
use alloy::primitives::U64;
use axum::{
    extract::ws::{rejection::WebSocketUpgradeRejection, Message, WebSocket, WebSocketUpgrade},
    extract::State,
    response::{IntoResponse, Redirect},
};
use axum_macros::debug_handler;
use futures::SinkExt;
use futures::{
    future::AbortHandle,
    stream::{SplitSink, SplitStream, StreamExt},
};
use hashbrown::HashMap;
use sonic_rs::{json, JsonValueTrait};
use std::str::from_utf8;
use std::sync::atomic::AtomicU64;
use std::{sync::Arc, time::Duration};
use tokio::select;
use tokio::sync::{broadcast, mpsc, oneshot, RwLock as AsyncRwLock};
use tracing::trace;

/// How to select backend servers for a request
#[derive(Copy, Clone, Debug, Default)]
pub enum ProxyMode {
    /// send to the "best" synced server. on error, try the next
    #[default]
    Best,
    /// Race up to N synced eligible servers, using latency tiers. Zero means all.
    /// Return the first complete success or execution revert.
    Fastest(usize),
    /// Return the first complete success or execution revert from consensus nodes.
    /// Keep the selected attempts alive until completion or the request deadline.
    Versus,
}

struct WebsocketRpcResponse {
    response: jsonrpc::Response,
    subscription_start: Option<oneshot::Sender<()>>,
}

pub(super) struct SocketResponse {
    pub(super) message: Message,
    pub(super) subscription_start: Option<oneshot::Sender<()>>,
}

impl From<Message> for SocketResponse {
    fn from(message: Message) -> Self {
        Self {
            message,
            subscription_start: None,
        }
    }
}

/// Public entrypoint for WebSocket JSON-RPC requests.
/// Queries a single server at a time
#[debug_handler]
pub async fn websocket_handler(
    State(app): State<Arc<App>>,
    ws_upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Web3ProxyResponse {
    _websocket_handler(ProxyMode::Best, app, ws_upgrade).await
}

/// Race the configured number of synced eligible servers. This can increase RPC costs.
#[debug_handler]
pub async fn fastest_websocket_handler(
    State(app): State<Arc<App>>,
    ws_upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Web3ProxyResponse {
    let mode = ProxyMode::Fastest(*app.fastest_rpcs.borrow());
    _websocket_handler(mode, app, ws_upgrade).await
}

/// Public entrypoint for WebSocket JSON-RPC requests that uses all synced servers.
/// Queries **all** backends with every request! This might get expensive!
#[debug_handler]
pub async fn versus_websocket_handler(
    State(app): State<Arc<App>>,
    ws_upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Web3ProxyResponse {
    // TODO: config to disable this
    _websocket_handler(ProxyMode::Versus, app, ws_upgrade).await
}

async fn _websocket_handler(
    proxy_mode: ProxyMode,
    app: Arc<App>,
    ws_upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Web3ProxyResponse {
    if *app.frontend_shutdown.borrow() {
        return Ok(axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response());
    }
    match ws_upgrade {
        Ok(ws) => {
            // Register before the upgrade, so shutdown also waits for pending handshakes.
            let token = app.frontend_tasks.token();
            Ok(ws
                .on_upgrade(move |socket| async move {
                    let _token = token;
                    proxy_web3_socket(app, proxy_mode, socket).await;
                })
                .into_response())
        }
        Err(_) => {
            if let Some(redirect) = &app.config.redirect_public_url {
                // this is not a websocket. redirect to a friendly page
                Ok(Redirect::permanent(redirect).into_response())
            } else {
                Err(Web3ProxyError::WebsocketOnly)
            }
        }
    }
}

async fn proxy_web3_socket(app: Arc<App>, proxy_mode: ProxyMode, socket: WebSocket) {
    // split the websocket so we can read and write concurrently
    let (ws_tx, ws_rx) = socket.split();

    let buffer = 2048;

    // create a channel for our reader and writer can communicate. todo: benchmark different channels
    // TODO: this should be bounded. async blocking on too many messages would be fine
    let (response_sender, response_receiver) = mpsc::channel::<Message>(buffer);

    let mut shutdown = app.frontend_shutdown.subscribe();
    let (close_sender, close_receiver) = broadcast::channel(1);
    let connection = async {
        tokio::join!(
            write_web3_socket(response_receiver, ws_tx, close_sender.clone()),
            read_web3_socket(
                app,
                proxy_mode,
                ws_rx,
                response_sender,
                close_sender,
                close_receiver
            ),
        );
    };
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => {},
        _ = async { let _ = shutdown.wait_for(|stopping| *stopping).await; } => {
            // Leave room for the process's 25-second drain and runtime cleanup.
            let _ = tokio::time::timeout(Duration::from_secs(23), &mut connection).await;
        }
    }
}

async fn websocket_proxy_web3_rpc(
    app: &Arc<App>,
    proxy_mode: ProxyMode,
    json_request: SingleRequest,
    response_sender: &mpsc::Sender<Message>,
    subscription_count: &AtomicU64,
    subscriptions: &AsyncRwLock<HashMap<U64, AbortHandle>>,
) -> Web3ProxyResult<WebsocketRpcResponse> {
    match &json_request.method[..] {
        "eth_subscribe" => {
            let web3_request = ValidatedRequest::new_with_app(
                app,
                proxy_mode,
                None,
                json_request.into(),
                None,
                None,
            )
            .await?;

            // TODO: how can we subscribe with proxy_mode?
            match app
                .eth_subscribe(web3_request, subscription_count, response_sender.clone())
                .await
            {
                Ok(subscription) => {
                    subscriptions
                        .write()
                        .await
                        .insert(subscription.id, subscription.abort_handle);

                    Ok(WebsocketRpcResponse {
                        response: subscription.response.into(),
                        subscription_start: Some(subscription.start_sender),
                    })
                }
                Err(err) => Err(err),
            }
        }
        "eth_unsubscribe" => {
            let web3_request = ValidatedRequest::new_with_app(
                app,
                proxy_mode,
                None,
                json_request.into(),
                None,
                None,
            )
            .await?;

            // sometimes we get a list, sometimes we get the id directly
            // check for the list first, then just use the whole thing
            let maybe_id = web3_request
                .inner
                .params()
                .get(0)
                .unwrap_or_else(|| web3_request.inner.params())
                .clone();

            let subscription_id: U64 = match sonic_rs::from_value::<U64>(&maybe_id) {
                Ok(x) => x,
                Err(err) => {
                    return Err(Web3ProxyError::BadRequest(
                        format!("unexpected params given for eth_unsubscribe: {:?}", err).into(),
                    ));
                }
            };

            // TODO: is this the right response?
            let partial_response = {
                let mut x = subscriptions.write().await;
                match x.remove(&subscription_id) {
                    None => false,
                    Some(handle) => {
                        handle.abort();
                        true
                    }
                }
            };

            let response =
                jsonrpc::ParsedResponse::from_value(json!(partial_response), web3_request.id());

            let response = jsonrpc::SingleResponse::Parsed(response);

            web3_request.set_response(&response);
            let response = response.parsed().await.expect("Response already parsed");

            Ok(WebsocketRpcResponse {
                response: response.into(),
                subscription_start: None,
            })
        }
        _ => app
            .proxy_web3_rpc(proxy_mode, json_request.into(), None)
            .await
            .map(|(_, response, _)| WebsocketRpcResponse {
                response,
                subscription_start: None,
            }),
    }
}

/// websockets support a few more methods than http clients
pub(super) async fn handle_socket_payload(
    app: &Arc<App>,
    proxy_mode: ProxyMode,
    payload: &str,
    response_sender: &mpsc::Sender<Message>,
    subscription_count: &AtomicU64,
    subscriptions: Arc<AsyncRwLock<HashMap<U64, AbortHandle>>>,
) -> Web3ProxyResult<SocketResponse> {
    // Snapshot the current policy per message, including on existing sockets.
    let proxy_mode = match proxy_mode {
        ProxyMode::Fastest(_) => ProxyMode::Fastest(*app.fastest_rpcs.borrow()),
        mode => mode,
    };
    // TODO: handle batched requests
    let (response_id, response) = match sonic_rs::from_str::<SingleRequest>(payload) {
        Ok(json_request) => {
            let request_id = json_request.id.clone();

            // TODO: move this to a seperate function so we can use the try operator
            let x = websocket_proxy_web3_rpc(
                app,
                proxy_mode,
                json_request,
                response_sender,
                subscription_count,
                &subscriptions,
            )
            .await;

            (request_id, x)
        }
        Err(err) => (Default::default(), Err(err.into())),
    };

    let (response_str, subscription_start) = match response {
        Ok(x) => (x.response.to_json_string().await?, x.subscription_start),
        Err(err) => {
            let (_, response_data) = err.as_response_parts(None::<RequestForError>);

            let response = ParsedResponse::from_response_data(response_data, response_id);

            (
                sonic_rs::to_string(&response).expect("to_string should always work here"),
                None,
            )
        }
    };

    Ok(SocketResponse {
        message: Message::Text(response_str.into()),
        subscription_start,
    })
}

async fn read_web3_socket(
    app: Arc<App>,
    proxy_mode: ProxyMode,
    mut ws_rx: SplitStream<WebSocket>,
    response_sender: mpsc::Sender<Message>,
    close_sender: broadcast::Sender<bool>,
    mut close_receiver: broadcast::Receiver<bool>,
) {
    let subscriptions = Arc::new(AsyncRwLock::new(HashMap::new()));
    let subscription_count = Arc::new(AtomicU64::new(1));

    let mut shutdown = app.frontend_shutdown.subscribe();
    let mut requests = tokio::task::JoinSet::new();

    loop {
        select! {
            _ = shutdown.wait_for(|stopping| *stopping) => break,
            _ = requests.join_next(), if !requests.is_empty() => {},
            msg = ws_rx.next() => {
                if let Some(Ok(msg)) = msg {
                    // clone things so we can handle multiple messages in parallel
                    let close_sender = close_sender.clone();
                    let app = app.clone();
                    let response_sender = response_sender.clone();
                    let subscriptions = subscriptions.clone();
                    let subscription_count = subscription_count.clone();

                    let f = async move {
                        // new message from our client. forward to a backend and then send it through response_sender
                        let response_msg = match msg {
                            Message::Text(payload) => {
                                match handle_socket_payload(
                                    &app,
                                    proxy_mode,
                                    &payload,
                                    &response_sender,
                                    &subscription_count,
                                    subscriptions,
                                )
                                .await {
                                    Ok(response) => response,
                                    Err(err) => {
                                        // TODO: how can we get the id out of the payload?
                                        err.into_message(None, None::<RequestForError>).into()
                                    }
                                }
                            }
                            Message::Ping(x) => {
                                trace!("ping: {:?}", x);
                                Message::Pong(x).into()
                            }
                            Message::Pong(x) => {
                                trace!("pong: {:?}", x);
                                return;
                            }
                            Message::Close(_) => {
                                trace!("closing websocket connection");
                                // TODO: do something to close subscriptions?
                                let _ = close_sender.send(true);
                                return;
                            }
                            Message::Binary(payload) => {
                                let payload = from_utf8(&payload).unwrap();

                                let mut response = match handle_socket_payload(
                                    &app,
                                    proxy_mode,
                                    payload,
                                    &response_sender,
                                    &subscription_count,
                                    subscriptions,
                                )
                                .await {
                                    Ok(response) => response,
                                    Err(err) => {
                                        // TODO: how can we get the id out of the payload?
                                        err.into_message(None, None::<RequestForError>).into()
                                    }
                                };

                                // TODO: is this an okay way to convert from text to binary?
                                response.message = if let Message::Text(m) = response.message {
                                    Message::Binary(m.as_bytes().to_vec().into())
                                } else {
                                    unimplemented!();
                                };

                                response
                            }
                        };

                        let SocketResponse {
                            message,
                            subscription_start,
                        } = response_msg;

                        if response_sender.send(message).await.is_err() {
                            let _ = close_sender.send(true);
                        } else if let Some(subscription_start) = subscription_start {
                            let _ = subscription_start.send(());
                        };
                    };

                    requests.spawn(f);
                } else {
                    break;
                }
            }
            _ = close_receiver.recv() => {
                break;
            }
        }
    }
    if *shutdown.borrow() {
        let _ = tokio::time::timeout(Duration::from_secs(20), async {
            while requests.join_next().await.is_some() {}
        })
        .await;
    }
    requests.abort_all();
    while requests.join_next().await.is_some() {}
    for (_, subscription) in subscriptions.write().await.drain() {
        subscription.abort();
    }
    if *shutdown.borrow() {
        use axum::extract::ws::{close_code, CloseFrame};
        let close = Message::Close(Some(CloseFrame {
            code: close_code::AWAY,
            reason: "server shutdown".into(),
        }));
        let _ = tokio::time::timeout(Duration::from_secs(1), response_sender.send(close)).await;
    }
}

async fn write_web3_socket(
    mut response_rx: mpsc::Receiver<Message>,
    mut ws_tx: SplitSink<WebSocket, Message>,
    close_sender: broadcast::Sender<bool>,
) {
    // TODO: increment counter for open websockets

    while let Some(msg) = response_rx.recv().await {
        // a response is ready

        // forward the response to through the websocket
        if let Err(err) = ws_tx.send(msg).await {
            // this is common. it happens whenever a client disconnects
            trace!("unable to write to websocket: {:?}", err);
            break;
        };
    }
    let _ = close_sender.send(true);
    // The reader can exit with Tungstenite's close reply still buffered.
    let _ = tokio::time::timeout(Duration::from_secs(1), ws_tx.flush()).await;

    // TODO: decrement counter for open websockets
}

#[cfg(test)]
mod test {
    use super::write_web3_socket;
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
        Router,
    };
    use futures::{SinkExt, StreamExt};
    use sonic_rs::{OwnedLazyValue, Value};
    use std::time::Duration;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::{broadcast, mpsc},
    };
    use tokio_tungstenite::{client_async, tungstenite};

    #[tokio::test]
    async fn socket_writer_flushes_the_peer_close_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let router = Router::new().route(
            "/",
            get(|upgrade: WebSocketUpgrade| async {
                upgrade.on_upgrade(|socket| async {
                    let (writer, mut reader) = socket.split();
                    let (responses, response_rx) = mpsc::channel(1);
                    let (close, _) = broadcast::channel(1);
                    assert_eq!(reader.next().await.unwrap().unwrap(), Message::Close(None));
                    drop(responses);
                    write_web3_socket(response_rx, writer, close).await;
                })
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let reply = tokio::time::timeout(Duration::from_secs(2), async {
            let stream = TcpStream::connect(address).await.unwrap();
            let (mut socket, _) = client_async(format!("ws://{address}/"), stream)
                .await
                .unwrap();
            socket
                .send(tungstenite::Message::Close(None))
                .await
                .unwrap();
            socket.next().await
        })
        .await;
        server.abort();
        assert_eq!(
            reply.unwrap().unwrap().unwrap(),
            tungstenite::Message::Close(None)
        );
    }

    #[test]
    fn nulls_and_defaults() {
        let x = Value::default();
        let x = sonic_rs::to_string(&x).unwrap();

        let y = OwnedLazyValue::default();
        let y = sonic_rs::to_string(&y).unwrap();

        assert_eq!(x, y);
    }
}
