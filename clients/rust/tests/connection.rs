//! What a broker does that a running one does not do on demand.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{BufMut, BytesMut};
use surgewave::{Acks, Client, Config, Error, ErrorCode, FetchOptions, RecordToSend};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const METADATA: u16 = 0x0004;
const PRODUCE: u16 = 0x0100;
const FETCH: u16 = 0x0200;

type Seen = Arc<Mutex<HashMap<u16, u32>>>;

/// What the broker answers: a code and a payload, or nothing and hangs up.
type Answer = Option<(u16, u16, Vec<u8>)>;

/// A broker that is told how often it has been asked for each operation, this time included.
async fn broker(answer: impl Fn(u16, u16, &HashMap<u16, u32>) -> Answer + Send + Sync + 'static) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let seen = Seen::default();
    let (answer, asked) = (Arc::new(answer), seen.clone());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let (answer, asked) = (answer.clone(), asked.clone());
            tokio::spawn(async move {
                let answer = |operation| {
                    let mut asked = asked.lock().unwrap();
                    *asked.entry(operation).or_default() += 1;
                    answer(address.port(), operation, &asked)
                };
                let _ = serve(stream, answer).await;
            });
        }
    });
    (address.to_string(), seen)
}

async fn serve(mut stream: TcpStream, answer: impl Fn(u16) -> Answer) -> std::io::Result<()> {
    stream.read_exact(&mut [0; 5]).await?;
    stream.write_all(&frame(0, 1, 0, &[1, 0, 1, 0, 0])).await?;
    loop {
        stream.read_u16().await?;
        let (id, operation, length) = (stream.read_u32().await?, stream.read_u16().await?, stream.read_u32().await?);
        stream.read_exact(&mut vec![0; length as usize]).await?;
        let Some((operation, code, payload)) = answer(operation) else { return Ok(()) };
        stream.write_all(&frame(id, operation, code, &payload)).await?;
    }
}

fn frame(id: u32, operation: u16, code: u16, payload: &[u8]) -> BytesMut {
    let mut frame = BytesMut::new();
    frame.put_u16(0);
    frame.put_u32(id);
    frame.put_u16(operation);
    frame.put_u16(code);
    frame.put_u32(payload.len() as u32);
    frame.put_slice(payload);
    frame
}

/// The metadata of one broker and a topic "t" with one partition.
fn led_by(port: u16, leader: i32) -> Answer {
    let mut payload = Vec::new();
    payload.put_i16(1);
    payload.put_i32(0);
    payload.put_i16(9);
    payload.put_slice(b"127.0.0.1");
    payload.put_i32(port.into());
    payload.put_slice(b"\0\x01\0\0\0\x01t\0\0\0\x01\0\0\0\0\0\0");
    payload.put_i32(leader);
    Some((METADATA, 0, payload))
}

fn numbers(numbers: &[i64]) -> Vec<u8> {
    numbers.iter().flat_map(|number| number.to_be_bytes()).collect()
}

fn one_record() -> [RecordToSend; 1] {
    [RecordToSend::default()]
}

#[tokio::test]
async fn a_record_a_broker_may_have_is_not_sent_again() {
    let answer = |port, operation, _: &_| if operation == METADATA { led_by(port, 0) } else { None };
    let (address, seen) = broker(answer).await;
    let client = Client::connect(&address, Config::default()).await.unwrap();
    let failure = client.produce("t", 0, &one_record(), Acks::All).await.unwrap_err();
    assert!(matches!(failure, Error::ConnectionLost(_)), "{failure}");
    assert_eq!(seen.lock().unwrap()[&PRODUCE], 1);
}

#[tokio::test]
async fn a_read_goes_on_with_a_new_connection() {
    let (address, seen) = broker(|port, operation, seen| match operation {
        METADATA => led_by(port, 0),
        _ if seen[&FETCH] == 1 => None,
        _ => Some((FETCH, 0, [numbers(&[5]), vec![0; 4], numbers(&[5])].concat())),
    })
    .await;
    let client = Client::connect(&address, Config::default()).await.unwrap();
    assert_eq!(client.fetch("t", 0, 5, FetchOptions::default()).await.unwrap().next_offset, 5);
    assert_eq!(seen.lock().unwrap()[&FETCH], 2);
}

#[tokio::test]
async fn a_partition_without_a_leader_is_waited_for() {
    let (address, seen) = broker(|port, operation, seen| match (operation, seen[&METADATA]) {
        (METADATA, 1) => led_by(port, -1),
        (METADATA, _) => led_by(port, 0),
        (_, 2) => Some((operation, ErrorCode::NOT_LEADER.0, Vec::new())), // it has just stopped being the leader
        (_, 3) => Some((operation, ErrorCode::TOPIC_NOT_FOUND.0, Vec::new())), // it has not heard of the topic yet
        _ => Some((operation, 0, [numbers(&[7]), vec![0, 0, 0, 1]].concat())),
    })
    .await;
    let client = Client::connect(&address, Config::default()).await.unwrap();
    assert_eq!(client.produce("t", 0, &one_record(), Acks::All).await.unwrap(), 7);
    assert_eq!(seen.lock().unwrap()[&METADATA], 4);
}

#[tokio::test]
async fn an_error_carries_the_brokers_words() {
    let (address, _) = broker(|_, _, _| Some((0xFF00, 50, b"\0\x0dno such thing".to_vec()))).await;
    let client = Client::connect(&address, Config::default()).await.unwrap();
    let failure = client.create_topic("t", 1, 1, &[]).await.unwrap_err();
    assert_eq!(failure.code(), Some(ErrorCode::INVALID_CONFIG));
    assert_eq!(failure.to_string(), "invalid config: no such thing");
}

#[tokio::test]
async fn a_silent_broker_is_not_waited_for_for_ever() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(&frame(0, 1, 0, &[1, 0, 1, 0, 0])).await.unwrap();
        std::future::pending::<()>().await;
    });
    let mut config = Config::default();
    config.request_timeout = Duration::from_millis(100);
    let client = Client::connect(&address, config).await.unwrap();
    let failure = client.metadata(&[]).await.unwrap_err();
    assert!(matches!(failure, Error::Timeout(_)), "{failure}");

    client.close();
    assert_eq!(client.metadata(&[]).await.unwrap_err(), Error::Closed);
}

#[tokio::test]
async fn something_else_that_listens_is_no_broker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await.unwrap();
    });
    for what in ["something else listens", "nobody listens"] {
        let failure = Client::connect(&address, Config::default()).await.unwrap_err();
        assert!(matches!(failure, Error::ConnectionLost(_)), "{what}: {failure}");
    }
}
