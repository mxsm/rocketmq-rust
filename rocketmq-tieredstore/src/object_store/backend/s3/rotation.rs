// Copyright 2023 The RocketMQ Rust Authors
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

//! A loopback ECS identity service and S3 endpoint. Use the real OpenDAL signer,
//! without changing process environment or accepting credentials from the host.

use std::time::Duration;

use opendal::raw::Timestamp;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use super::{Bytes, Operator, S3Config, S3Encryption};

async fn request(stream: &mut TcpStream) -> String {
    let mut reader = BufReader::new(stream);
    let mut headers = String::new();
    while !headers.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut headers).await.unwrap() > 0);
        assert!(headers.len() < 16 * 1024);
    }
    headers.make_ascii_lowercase();
    let body_length = headers
        .lines()
        .find_map(|s| s.strip_prefix("content-length: "))
        .map(|s| s.parse::<u64>().unwrap())
        .unwrap_or_default();
    let consumed = tokio::io::copy(&mut reader.take(body_length), &mut tokio::io::sink())
        .await
        .unwrap();
    assert_eq!(consumed, body_length);
    headers
}

async fn serve(listener: TcpListener) {
    let mut refreshes = 0;
    let mut parts = 0;
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let headers = request(&mut stream).await;
        let done = headers.starts_with("post ") && headers.contains("?uploadid=");
        let body = if headers.starts_with("get /credentials ") {
            refreshes += 1;
            assert!(refreshes <= 2);
            // The first token is usable once, but inside the signer's two-minute
            // refresh window. No real-time sleep or polling is necessary.
            let ttl = if refreshes == 1 { 90 } else { 3600 };
            let expiration = Timestamp::now() + Duration::from_secs(ttl);
            serde_json::json!({
                "AccessKeyId": "fixture", "SecretAccessKey": "fixture",
                "Token": format!("temporary-{refreshes}"), "Expiration": expiration.to_string(),
            })
            .to_string()
        } else if headers.starts_with("post ") && headers.contains("?uploads") {
            assert!(headers.contains("x-amz-security-token: temporary-1"));
            assert!(headers.contains("x-amz-server-side-encryption: aws:kms"));
            assert!(headers.contains("x-amz-server-side-encryption-aws-kms-key-id: alias/fixture"));
            "<InitiateMultipartUploadResult><UploadId>test</UploadId></InitiateMultipartUploadResult>".to_owned()
        } else if headers.starts_with("put ") && headers.contains("partnumber=") {
            assert!(headers.contains("x-amz-security-token: temporary-2"));
            parts += 1;
            String::new()
        } else {
            assert!(done);
            assert!(headers.contains("x-amz-security-token: temporary-2"));
            assert!(headers.contains("if-none-match: *"));
            "<CompleteMultipartUploadResult><ETag>done</ETag></CompleteMultipartUploadResult>".to_owned()
        };
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"part\"\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        if done {
            assert_eq!((refreshes, parts), (2, 2));
            return;
        }
    }
}

#[tokio::test]
async fn role_credentials_refresh_during_multipart_and_kms_headers_survive_signing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let mut config = S3Config::new("bucket".to_owned(), "us-east-1".to_owned());
    config.encryption = S3Encryption::SseKms;
    config.kms_key_id = Some("alias/fixture".to_owned());
    config.endpoint = Some(endpoint.clone());
    let builder = config
        .builder()
        .unwrap()
        .disable_config_load()
        .disable_ec2_metadata()
        .container_authorization_token("fixture")
        .container_credentials_endpoint(&format!("{endpoint}/credentials"));
    opendal::install_default();
    let operator = Operator::new(builder).map_err(|e| e.kind()).unwrap();
    let upload = async {
        let mut writer = operator
            .writer_with("object")
            .if_not_exists(true)
            .await
            .map_err(|e| e.kind())
            .unwrap();
        writer
            .write(Bytes::from(vec![0u8; 5 * 1024 * 1024]))
            .await
            .map_err(|e| e.kind())
            .unwrap();
        writer.write("tail").await.map_err(|e| e.kind()).unwrap();
        writer.close().await.map_err(|e| e.kind()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(upload, serve(listener));
    })
    .await
    .unwrap();
}
