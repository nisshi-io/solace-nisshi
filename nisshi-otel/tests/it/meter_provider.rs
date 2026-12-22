// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

use opentelemetry::global;
use temp_env::with_vars;
use url::Url;

/// Each request that the collector received, as its method and path.
type Requests = Arc<Mutex<Vec<String>>>;

/// Answers every OTLP/HTTP request with 200 on a port of its own, and records it before
/// it answers, so the exporter's flush returns only after the record.
fn collector() -> (Url, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let requests = Requests::default();

    let recorded = Arc::clone(&requests);
    _ = thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let recorded = Arc::clone(&recorded);
            _ = thread::spawn(move || answer(stream, &recorded));
        }
    });

    (url, requests)
}

fn answer(stream: TcpStream, requests: &Requests) {
    let mut reader = BufReader::new(stream);

    loop {
        let mut request_line = String::new();
        if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
            return;
        }

        let mut content_length = 0;
        loop {
            let mut header = String::new();
            _ = reader.read_line(&mut header).unwrap();
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap();
            }
        }

        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).unwrap();

        let mut parts = request_line.split_whitespace();
        requests.lock().unwrap().push(format!(
            "{} {}",
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default()
        ));

        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n")
            .unwrap();
    }
}

// A plain test, because the OTLP exporter uses reqwest's blocking client, which panics
// when it is dropped inside an async runtime.
#[test]
fn meter_provider_pushes_to_otlp_through_the_global_provider() {
    let (url, requests) = collector();

    // A developer's HTTP proxy would otherwise receive the export to 127.0.0.1.
    let provider = with_vars(
        [
            ("NO_PROXY", Some("127.0.0.1")),
            ("no_proxy", Some("127.0.0.1")),
        ],
        || nisshi_otel::meter_provider(url, "svc-a").unwrap(),
    );

    global::meter("nisshi-test")
        .u64_counter("records")
        .build()
        .add(1, &[]);

    provider.force_flush().unwrap();

    assert_eq!(
        vec!["POST /v1/metrics".to_owned()],
        *requests.lock().unwrap()
    );
}
