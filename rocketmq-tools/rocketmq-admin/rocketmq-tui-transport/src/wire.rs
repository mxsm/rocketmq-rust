// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io;
use std::time::Duration;

use rocketmq_tui_protocol::{frame, Call, Hello, Response, SessionId};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadHalf, WriteHalf};
use tokio::time::timeout;

use crate::platform;

pub(super) const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

fn invalid_data(error: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

async fn read<T: DeserializeOwned>(stream: &mut (impl AsyncRead + Unpin)) -> io::Result<T> {
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).await?;
    let size = frame::payload_len(prefix).map_err(invalid_data)?;
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await?;
    frame::decode_payload(&bytes).map_err(invalid_data)
}

async fn write(stream: &mut (impl AsyncWrite + Unpin), message: &impl Serialize) -> io::Result<()> {
    let bytes = frame::encode(message).map_err(invalid_data)?;
    stream.write_all(&bytes).await?;
    stream.flush().await
}

async fn verify(stream: &mut (impl AsyncRead + Unpin), id: &SessionId) -> io::Result<()> {
    read::<Hello>(stream).await?.verify(id).map_err(invalid_data)
}

/// An accepted stream has no call API until its first frame has been verified.
pub struct Incoming<S = platform::ServerStream> {
    stream: S,
    expected: SessionId,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Incoming<S> {
    pub(super) fn new(stream: S, expected: SessionId) -> Self {
        Self { stream, expected }
    }

    /// Validate the client's hello and echo the verified version and instance.
    ///
    /// # Errors
    /// Closes on a malformed, stale, incompatible or stalled handshake.
    ///
    /// # Panics
    /// Requires an active Tokio timer.
    pub async fn handshake(mut self) -> io::Result<Server<S>> {
        timeout(HANDSHAKE_TIMEOUT, async {
            verify(&mut self.stream, &self.expected).await?;
            write(&mut self.stream, &Hello::new(self.expected)).await?;
            Ok(Server(self.stream))
        })
        .await?
    }
}

/// Window end of a verified transport. Drop on any I/O error or cancellation
/// of a partial read or write. A verified stream is still unpaired.
pub struct Server<S = platform::ServerStream>(S);

impl<S: AsyncRead + AsyncWrite + Unpin> Server<S> {
    /// Read pipelined calls while delivering receipts for earlier ones.
    /// Keep a partial frame's future alive until completion or discard both
    /// halves on cancellation. Splitting never repeats the handshake.
    pub fn split(self) -> (Server<ReadHalf<S>>, Server<WriteHalf<S>>) {
        let (reader, writer) = tokio::io::split(self.0);
        (Server(reader), Server(writer))
    }
}

impl<S: AsyncRead + Unpin> Server<S> {
    /// # Errors
    /// Fails on disconnect, invalid framing or an invalid typed call.
    pub async fn receive(&mut self) -> io::Result<Call> {
        read(&mut self.0).await
    }
}

impl<S: AsyncWrite + Unpin> Server<S> {
    /// # Errors
    /// Fails if the response exceeds the frame limit or the write fails.
    pub async fn send(&mut self, response: &Response) -> io::Result<()> {
        write(&mut self.0, response).await
    }
}

/// Adapter end of a verified transport. Discard the stream after a failed or
/// cancelled frame operation. Responses carry the originating call ID.
pub struct Client<S = platform::ClientStream>(S);

impl<S: AsyncRead + AsyncWrite + Unpin> Client<S> {
    pub(super) async fn handshake(mut stream: S, id: &SessionId) -> io::Result<Self> {
        write(&mut stream, &Hello::new(id.clone())).await?;
        verify(&mut stream, id).await?;
        Ok(Self(stream))
    }

    /// Pipeline calls while reading earlier receipts on the same verified
    /// connection. Keep each partial frame's future alive until completion
    /// or discard both halves on cancellation.
    pub fn split(self) -> (Client<ReadHalf<S>>, Client<WriteHalf<S>>) {
        let (reader, writer) = tokio::io::split(self.0);
        (Client(reader), Client(writer))
    }
}

impl<S: AsyncWrite + Unpin> Client<S> {
    /// # Errors
    /// Fails if the call exceeds the frame limit or the write fails.
    pub async fn send(&mut self, call: &Call) -> io::Result<()> {
        write(&mut self.0, call).await
    }
}

impl<S: AsyncRead + Unpin> Client<S> {
    /// # Errors
    /// Fails on disconnect, invalid framing or an invalid typed response.
    pub async fn receive(&mut self) -> io::Result<Response> {
        read(&mut self.0).await
    }
}

/// Exercise both halves of the real handshake and framing without publishing
/// a window or opening an OS endpoint.
///
/// # Errors
/// Returns the same handshake errors as the platform transport.
///
/// # Panics
/// Requires an active Tokio timer.
pub async fn in_memory(id: &SessionId) -> io::Result<(Server<DuplexStream>, Client<DuplexStream>)> {
    let (window, adapter) = tokio::io::duplex(4096);
    tokio::try_join!(
        Incoming::new(window, id.clone()).handshake(),
        Client::handshake(adapter, id)
    )
}
