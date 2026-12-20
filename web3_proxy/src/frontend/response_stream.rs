//! Stream an already validated reply without allocating its complete wire body.
use std::io::{self, Write};

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::{Bytes, BytesMut};
use tokio::sync::{mpsc, Semaphore};

use crate::jsonrpc::response::{encoded_size, Response as RpcResponse, SingleResponse};

const CHUNK_BYTES: usize = 64 * 1024;
const QUEUED_CHUNKS: usize = 2;
static ENCODERS: Semaphore = Semaphore::const_new(8);

pub(super) fn into_http_response(
    status: StatusCode,
    response: RpcResponse,
    enabled: bool,
) -> Response {
    encode_response(status, response, enabled, &ENCODERS)
}

fn encode_response(
    status: StatusCode,
    response: RpcResponse,
    enabled: bool,
    encoders: &'static Semaphore,
) -> Response {
    let size = match &response {
        RpcResponse::Single(SingleResponse::Parsed(parsed))
            if enabled && status == StatusCode::OK && parsed.result().is_some() =>
        {
            encoded_size(parsed)
        }
        RpcResponse::Batch(parsed)
            if enabled
                && status == StatusCode::OK
                && parsed.iter().all(|reply| reply.result().is_some()) =>
        {
            encoded_size(parsed)
        }
        _ => return (status, response).into_response(),
    };
    if size <= CHUNK_BYTES as u64 {
        return (status, response).into_response();
    }
    let Ok(slot) = encoders.try_acquire() else {
        return (status, response).into_response();
    };

    let (sender, mut receiver) = mpsc::channel(QUEUED_CHUNKS);
    let encode = tokio::task::spawn_blocking(move || {
        let _slot = slot;
        let mut writer = BodyWriter {
            sender,
            chunk: BytesMut::with_capacity(CHUNK_BYTES),
        };
        let output = sonic_rs::writer::BufferedWriter::new(&mut writer);
        match &response {
            RpcResponse::Single(SingleResponse::Parsed(parsed)) => {
                sonic_rs::to_writer(output, parsed)
            }
            RpcResponse::Batch(parsed) => sonic_rs::to_writer(output, parsed),
        }
        .map_err(io::Error::other)?;
        writer.flush()
    });
    let body = Body::from_stream(async_stream::stream! {
        while let Some(chunk) = receiver.recv().await {
            yield Ok::<_, io::Error>(chunk);
        }
        if let Err(error) = encode.await.map_err(io::Error::other).and_then(|result| result) {
            yield Err(error);
        }
    });
    (
        status,
        [
            (header::CONTENT_TYPE, "application/json".to_owned()),
            (header::CONTENT_LENGTH, size.to_string()),
        ],
        body,
    )
        .into_response()
}

struct BodyWriter {
    sender: mpsc::Sender<Bytes>,
    chunk: BytesMut,
}

impl Write for BodyWriter {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let written = bytes.len();
        while !bytes.is_empty() {
            let take = bytes.len().min(CHUNK_BYTES - self.chunk.len());
            self.chunk.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.chunk.len() == CHUNK_BYTES {
                self.flush()?;
            }
        }

        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }

        let chunk = std::mem::replace(&mut self.chunk, BytesMut::with_capacity(CHUNK_BYTES));
        self.sender
            .blocking_send(chunk.freeze())
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "HTTP response body dropped"))
    }
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use futures_util::StreamExt;
    use sonic_rs::{json, to_lazyvalue};

    use super::*;
    use crate::jsonrpc::{JsonRpcErrorData, ParsedResponse};

    fn large_result() -> ParsedResponse {
        let value = to_lazyvalue(&json!({"result_text": "🧪\n\"".repeat(CHUNK_BYTES)})).unwrap();
        ParsedResponse::from_result(value.into(), to_lazyvalue(&"client-id").unwrap())
    }

    #[tokio::test]
    async fn large_success_is_streamed_with_exact_wire_size_and_bytes() {
        let answer = large_result();
        let expected = sonic_rs::to_vec(&answer).unwrap();
        let response = into_http_response(StatusCode::OK, answer.into(), true);
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            response.headers()[header::CONTENT_LENGTH],
            expected.len().to_string()
        );

        let mut chunks = response.into_body().into_data_stream();
        let mut received = Vec::new();
        while let Some(data) = chunks.next().await {
            let data = data.unwrap();
            assert!(data.len() <= CHUNK_BYTES);
            received.extend_from_slice(&data);
        }
        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn large_successful_batch_preserves_order_and_ids() {
        let replies = vec![
            large_result(),
            ParsedResponse::from_result(
                to_lazyvalue(&()).unwrap().into(),
                to_lazyvalue(&2).unwrap(),
            ),
        ];
        let expected = sonic_rs::to_vec(&replies).unwrap();
        let answer = into_http_response(StatusCode::OK, RpcResponse::Batch(replies), true);
        assert_eq!(
            answer.headers()[header::CONTENT_LENGTH],
            expected.len().to_string()
        );
        assert_eq!(
            to_bytes(answer.into_body(), expected.len())
                .await
                .unwrap()
                .as_ref(),
            expected
        );
    }

    #[tokio::test]
    async fn dropping_an_unconsumed_body_releases_the_encoder() {
        static TEST_ENCODER: Semaphore = Semaphore::const_new(1);
        let response = encode_response(StatusCode::OK, large_result().into(), true, &TEST_ENCODER);
        assert_eq!(TEST_ENCODER.available_permits(), 0);
        drop(response);

        let slot = tokio::time::timeout(std::time::Duration::from_secs(2), TEST_ENCODER.acquire())
            .await
            .expect("dropping the response wakes the encoder")
            .unwrap();
        drop(slot);
    }

    #[tokio::test]
    async fn preserves_buffered_response_for_large_errors_and_when_disabled() {
        let large_error: JsonRpcErrorData = sonic_rs::from_value(
            &json!({"code": -32005, "message": "rate limit exceeded", "data": "x".repeat(CHUNK_BYTES)}),
        )
        .unwrap();
        let error = ParsedResponse::from_error(large_error, to_lazyvalue(&1).unwrap());

        for (answer, enabled) in [(error, true), (large_result(), false)] {
            let expected = sonic_rs::to_vec(&answer).unwrap();
            let response = into_http_response(StatusCode::OK, answer.into(), enabled);
            assert!(!response.headers().contains_key(header::CONTENT_LENGTH));
            let bytes = to_bytes(response.into_body(), expected.len())
                .await
                .unwrap();
            assert_eq!(bytes.as_ref(), expected);
        }
    }
}
