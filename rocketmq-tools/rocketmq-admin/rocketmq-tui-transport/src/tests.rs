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

use rocketmq_tui_protocol::{frame, Call, ErrorCode, Failure, Hello, ListSessions, Reply, Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

fn call() -> Call {
    Call {
        call_id: 27,
        request: Request::TuiListSessions(ListSessions {}),
    }
}

fn reply() -> Response {
    Response {
        call_id: 27,
        reply: Reply::Error(Failure {
            code: ErrorCode::NotPaired,
            retry_after_ms: None,
        }),
    }
}

#[tokio::test]
async fn split_server_keeps_a_partial_call_while_sending_a_receipt() -> io::Result<()> {
    let id = SessionId::from_bytes([42; 16]);
    let (server, mut client) = tokio::io::duplex(4096);
    let hello = frame::encode(&Hello::new(id.clone())).unwrap();
    client.write_all(&hello).await?;
    let (mut reader, mut writer) = Incoming::new(server, id).handshake().await?.split();
    let mut echoed = vec![0; hello.len()];
    client.read_exact(&mut echoed).await?;
    assert_eq!(echoed, hello);
    let encoded = frame::encode(&call()).unwrap();
    client.write_all(&encoded[..2]).await?;
    let receive = reader.receive();
    let response = reply();
    tokio::pin!(receive);
    tokio::select! {
        biased;
        _ = &mut receive => panic!("a partial prefix cannot complete a call"),
        sent = writer.send(&response) => sent?,
    }
    let expected = frame::encode(&response).unwrap();
    let mut received = vec![0; expected.len()];
    client.read_exact(&mut received).await?;
    assert_eq!(received, expected);
    client.write_all(&encoded[2..]).await?;
    assert_eq!(receive.await?, call());
    Ok(())
}

#[tokio::test]
async fn split_client_keeps_a_partial_receipt_while_pipelining_a_call() -> io::Result<()> {
    let id = SessionId::from_bytes([43; 16]);
    let (mut server, client) = tokio::io::duplex(4096);
    let hello = frame::encode(&Hello::new(id.clone())).unwrap();
    server.write_all(&hello).await?;
    let (mut reader, mut writer) = Client::handshake(client, &id).await?.split();
    let mut received = vec![0; hello.len()];
    server.read_exact(&mut received).await?;
    assert_eq!(received, hello);
    let encoded = frame::encode(&reply()).unwrap();
    server.write_all(&encoded[..6]).await?;
    let receive = reader.receive();
    let next = Call { call_id: 28, ..call() };
    tokio::pin!(receive);
    tokio::select! {
        biased;
        _ = &mut receive => panic!("a partial payload cannot complete a receipt"),
        sent = writer.send(&next) => sent?,
    }
    let expected = frame::encode(&next).unwrap();
    let mut received = vec![0; expected.len()];
    server.read_exact(&mut received).await?;
    assert_eq!(received, expected);
    server.write_all(&encoded[6..]).await?;
    assert_eq!(receive.await?, reply());
    Ok(())
}

#[tokio::test]
async fn real_windows_with_the_same_alias_are_independent() -> io::Result<()> {
    let first = Listener::bind("transport-test")?;
    let second = Listener::bind("transport-test")?;
    let old = first.info().clone();
    let live = second.info().clone();
    assert_ne!(old.session_id, live.session_id);
    let listed = discover()?;
    assert!(listed.contains(&old) && listed.contains(&live));
    assert!(!old.pairable);
    for listener in [&first, &second] {
        let target = Target::select(&listener.info().session_id)?;
        let (mut server, mut client) =
            tokio::try_join!(async { listener.accept().await?.handshake().await }, target.connect())?;
        client.send(&call()).await?;
        assert_eq!(server.receive().await?, call());
        server.send(&reply()).await?;
        assert_eq!(client.receive().await?, reply());
    }
    let stale = Target::select(&old.session_id)?;
    drop(first);
    assert!(stale.connect().await.is_err());
    assert!(Target::select(&old.session_id).is_err());
    let remaining = discover()?;
    assert!(!remaining.contains(&old));
    assert!(remaining.contains(&live));
    drop(second);
    assert!(!discover()?.contains(&live));
    Ok(())
}

#[tokio::test]
async fn version_one_records_are_visible_but_rejected_before_pairing_on_both_ends() -> io::Result<()> {
    let listener = Listener::bind("legacy-window")?;
    let legacy = SessionInfo {
        protocol_version: 1,
        ..listener.info().clone()
    };
    discovery::update(&mut listener.record.lock().unwrap(), &legacy)?;
    assert!(discover()?.contains(&legacy));
    let id = &legacy.session_id;
    let mismatch = |error: io::Error| {
        assert_eq!(
            error.get_ref().and_then(|e| e.downcast_ref::<ErrorCode>()),
            Some(&ErrorCode::VersionMismatch)
        );
    };
    mismatch(Target::select(id).err().unwrap());

    let old_hello = frame::encode(&Hello {
        protocol_version: 1,
        session_id: id.clone(),
    })
    .unwrap();
    let (server, mut old_client) = tokio::io::duplex(4096);
    old_client.write_all(&old_hello).await?;
    mismatch(Incoming::new(server, id.clone()).handshake().await.err().unwrap());
    let (mut old_server, client) = tokio::io::duplex(4096);
    old_server.write_all(&old_hello).await?;
    mismatch(Client::handshake(client, id).await.err().unwrap());
    Ok(())
}

#[tokio::test]
async fn pairing_availability_tracks_each_instance_without_changing_its_record_length() -> io::Result<()> {
    let first = Listener::bind("same-alias")?;
    let second = Listener::bind("same-alias")?;
    let initial = first.info();
    let path = platform::directory(false)?.join(format!("{}.json", initial.session_id.as_str()));
    let length = platform::open_record(&path)?.metadata()?.len();
    for pairable in [true, false, true, true, false] {
        first.set_pairable(pairable)?;
        let expected = SessionInfo {
            pairable,
            ..initial.clone()
        };
        assert_eq!(first.info(), &expected);
        assert_eq!(platform::open_record(&path)?.metadata()?.len(), length);
        let listed = discover()?;
        assert!(listed.contains(&expected));
        assert!(listed.contains(second.info()));
        assert!(!second.info().pairable);
    }
    assert!(!initial.pairable);
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn pairing_update_does_not_overwrite_a_replaced_record() -> io::Result<()> {
    let listener = Listener::bind("replaced")?;
    let path = platform::directory(false)?.join(format!("{}.json", listener.info().session_id.as_str()));
    std::fs::remove_file(&path)?;
    let _replacement = platform::publish(&path, b"replacement")?;
    listener.set_pairable(true)?;
    drop(listener);
    assert_eq!(std::fs::read(&path)?, b"replacement");
    Ok(())
}

#[tokio::test]
async fn memory_transport_uses_the_same_typed_frames() -> io::Result<()> {
    let (mut server, mut client) = in_memory(&SessionId::from_bytes([1; 16])).await?;
    client.send(&call()).await?;
    assert_eq!(server.receive().await?, call());
    server.send(&reply()).await?;
    assert_eq!(client.receive().await?, reply());
    Ok(())
}

#[tokio::test]
async fn rejects_bad_prefix_before_waiting_for_a_body_and_never_accepts_a_call_as_hello() {
    let id = SessionId::from_bytes([2; 16]);
    let mut incompatible = Hello::new(id.clone());
    incompatible.protocol_version += 1;
    let stale = Hello::new(SessionId::from_bytes([3; 16]));
    let duplicate = format!(
        r#"{{"protocol_version":{PROTOCOL_VERSION},"protocol_version":{PROTOCOL_VERSION},"session_id":"{}"}}"#,
        id.as_str()
    );
    let mut duplicate_frame = (duplicate.len() as u32).to_be_bytes().to_vec();
    duplicate_frame.extend_from_slice(duplicate.as_bytes());
    for bytes in [
        0_u32.to_be_bytes().to_vec(),
        65_537_u32.to_be_bytes().to_vec(),
        u32::MAX.to_be_bytes().to_vec(),
        duplicate_frame,
        frame::encode(&call()).unwrap(),
        frame::encode(&incompatible).unwrap(),
        frame::encode(&stale).unwrap(),
    ] {
        let (window, mut peer) = tokio::io::duplex(4096);
        peer.write_all(&bytes).await.unwrap();
        let error = Incoming::new(window, id.clone()).handshake().await.err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}

#[tokio::test]
async fn malformed_calls_fail_after_a_valid_hello() {
    let id = SessionId::from_bytes([5; 16]);
    let duplicate = br#"{"call_id":1,"request":{"name":"tui_list_sessions","arguments":{},"arguments":{}}}"#;
    let mut frame = (duplicate.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(duplicate);
    for bytes in [frame, u32::MAX.to_be_bytes().to_vec()] {
        let (window, mut peer) = tokio::io::duplex(4096);
        peer.write_all(&frame::encode(&Hello::new(id.clone())).unwrap())
            .await
            .unwrap();
        let mut server = Incoming::new(window, id.clone()).handshake().await.unwrap();
        peer.write_all(&bytes).await.unwrap();
        // Do not close the writer. Oversized prefixes must fail before a body read.
        let error = tokio::time::timeout(std::time::Duration::from_secs(2), server.receive())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}

#[tokio::test]
async fn peer_cannot_substitute_another_window_in_the_hello_response() {
    let (mut window, peer) = tokio::io::duplex(4096);
    let wrong = Hello::new(SessionId::from_bytes([8; 16]));
    window.write_all(&frame::encode(&wrong).unwrap()).await.unwrap();
    let error = Client::handshake(peer, &SessionId::from_bytes([9; 16]))
        .await
        .err()
        .unwrap();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn aliases_are_plain_labels() {
    for invalid in [
        "",
        " ",
        ".",
        "..",
        "../demo",
        "hello world",
        "-test",
        "a\\b",
        "a\x1b",
        &"a".repeat(65),
    ] {
        assert!(!valid_alias(invalid));
    }
    assert!(valid_alias("east_1.a-b"));
    assert!(valid_alias(&"a".repeat(64)));
}
