//! One connection to one broker, which carries many requests at a time.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

use crate::client::Config;
use crate::error::{Error, ErrorCode, Result};
use crate::wire::{
    COMPRESSED, MAGIC, MAX_PAYLOAD, OpCode, REQUEST_HEADER, RESPONSE_HEADER, Reader, VERSION, decompress,
};

trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

type Waiting = HashMap<u32, oneshot::Sender<Result<Bytes>>>;

pub(crate) struct Connection {
    shared: std::sync::Arc<Shared>,
    frames: mpsc::Sender<([u8; REQUEST_HEADER], Bytes)>,
    next_id: AtomicU32,
    tasks: [AbortHandle; 2],
}

struct Shared {
    address: String,
    /// The requests that wait, or why nothing does any more.
    pending: Mutex<std::result::Result<Waiting, Error>>,
}

impl Shared {
    /// Fails what waits. The first reason is the one that counts.
    fn end(&self, reason: impl std::fmt::Display) {
        let mut pending = self.pending.lock().unwrap();
        if let Ok(waiting) = &mut *pending {
            let error = Error::ConnectionLost(format!("{}: {reason}", self.address));
            for (_, waiting) in waiting.drain() {
                let _ = waiting.send(Err(error.clone()));
            }
            *pending = Err(error);
        }
    }
}

/// Takes a request that is given up out of those that wait.
struct Place<'a>(&'a Shared, u32);

impl Drop for Place<'_> {
    fn drop(&mut self) {
        if let Ok(waiting) = &mut *self.0.pending.lock().unwrap() {
            waiting.remove(&self.1);
        }
    }
}

impl Connection {
    /// Connects and waits for the broker's greeting.
    pub async fn open(address: &str, config: &Config) -> Result<Connection> {
        let lost = |why: String| Error::ConnectionLost(format!("cannot connect to {address}: {why}"));
        let connecting = async {
            let mut stream = connect(address, config).await?;
            stream.write_all(&[&MAGIC[..], &[VERSION]].concat()).await?;
            stream.flush().await?;
            let mut stream = BufReader::with_capacity(64 * 1024, stream);
            let greeting = read_frame(&mut stream).await?;
            if greeting.operation != OpCode::Handshake as u16 || greeting.payload.first() != Some(&VERSION) {
                return Err(std::io::Error::other("it does not speak version 1 of the Surgewave native protocol"));
            }
            Ok(stream)
        };
        let stream = match tokio::time::timeout(config.connect_timeout, connecting).await {
            Ok(connected) => connected.map_err(|error| lost(error.to_string()))?,
            Err(_) => return Err(lost("it did not answer in time".into())),
        };

        let shared =
            std::sync::Arc::new(Shared { address: address.to_owned(), pending: Mutex::new(Ok(HashMap::new())) });
        let (read, write) = tokio::io::split(stream);
        let (frames, to_send) = mpsc::channel(64);
        let sending = tokio::spawn(send_frames(shared.clone(), write, to_send));
        let receiving = tokio::spawn(receive_frames(shared.clone(), read));
        let tasks = [sending.abort_handle(), receiving.abort_handle()];
        Ok(Connection { shared, frames, next_id: AtomicU32::new(0), tasks })
    }

    pub fn usable(&self) -> bool {
        self.shared.pending.lock().unwrap().is_ok()
    }

    /// Sends a request and returns the payload of its answer. `sent` is set once the broker may have it.
    pub async fn request(&self, operation: OpCode, payload: Bytes, sent: &mut bool) -> Result<Bytes> {
        let mut id = self.next_id.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
        if id == 0 {
            id = self.next_id.fetch_add(1, Ordering::Relaxed).wrapping_add(1); // 0 is the greeting's
        }
        let (answer, answered) = oneshot::channel();
        match &mut *self.shared.pending.lock().unwrap() {
            Ok(waiting) => waiting.insert(id, answer),
            Err(ended) => return Err(ended.clone()),
        };
        let _place = Place(&self.shared, id);

        let mut header = [0; REQUEST_HEADER];
        let mut fields = &mut header[2..];
        fields.put_u32(id);
        fields.put_u16(operation as u16);
        fields.put_u32(payload.len() as u32);
        // A task writes it, so that a request that is given up does not leave half a frame behind.
        *sent = true;
        let _ = self.frames.send((header, payload)).await; // where this fails, the answer says why
        answered.await.unwrap_or_else(|_| Err(Error::Closed))
    }

    pub fn close(&self) {
        for task in &self.tasks {
            task.abort();
        }
        self.shared.end("the client is closed");
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.close();
    }
}

async fn connect(address: &str, config: &Config) -> std::io::Result<Box<dyn Stream>> {
    let stream = TcpStream::connect(address).await?;
    stream.set_nodelay(true)?;
    #[cfg(feature = "tls")]
    if let Some(tls) = &config.tls {
        let host = address.rsplit_once(':').map_or(address, |(host, _)| host).trim_matches(['[', ']']);
        let name = tokio_rustls::rustls::pki_types::ServerName::try_from(host.to_owned())
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        return Ok(Box::new(tokio_rustls::TlsConnector::from(tls.clone()).connect(name, stream).await?));
    }
    #[cfg(not(feature = "tls"))]
    let _ = config;
    Ok(Box::new(stream))
}

async fn send_frames(
    shared: std::sync::Arc<Shared>,
    mut stream: impl AsyncWrite + Unpin,
    mut frames: mpsc::Receiver<([u8; REQUEST_HEADER], Bytes)>,
) {
    while let Some((header, payload)) = frames.recv().await {
        let writing = async {
            stream.write_all_buf(&mut Buf::chain(&header[..], payload)).await?;
            stream.flush().await
        };
        if let Err(error) = writing.await {
            shared.end(error);
            return;
        }
    }
}

struct Frame {
    id: u32,
    operation: u16,
    code: u16,
    payload: Bytes,
}

async fn read_frame(stream: &mut (impl AsyncRead + Unpin)) -> std::io::Result<Frame> {
    let mut header = [0; RESPONSE_HEADER];
    stream.read_exact(&mut header).await?;
    let mut fields = &header[..];
    let flags = fields.get_u8();
    fields.advance(1);
    let (id, operation, code, length) = (fields.get_u32(), fields.get_u16(), fields.get_u16(), fields.get_i32());
    let length = usize::try_from(length)
        .ok()
        .filter(|length| *length <= MAX_PAYLOAD)
        .ok_or_else(|| std::io::Error::other(format!("a frame claims {length} bytes")))?;
    let mut payload = BytesMut::zeroed(length);
    stream.read_exact(&mut payload).await?;
    let mut payload = payload.freeze();
    if flags & COMPRESSED != 0 {
        payload = decompress(payload).map_err(std::io::Error::other)?;
    }
    Ok(Frame { id, operation, code, payload })
}

async fn receive_frames(shared: std::sync::Arc<Shared>, mut stream: impl AsyncRead + Unpin) {
    loop {
        let frame = match read_frame(&mut stream).await {
            Ok(frame) => frame,
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                return shared.end("the broker closed it");
            }
            Err(error) => return shared.end(error),
        };
        let answer = match frame.code {
            0 => Ok(frame.payload),
            code => {
                // Only an error frame has words; another one repeats the code or has what the operation answers.
                let words = frame.operation == OpCode::Error as u16;
                let message = if words { Reader(frame.payload).string().unwrap_or_default() } else { String::new() };
                Err(Error::broker(ErrorCode(code), message))
            }
        };
        if let Ok(waiting) = &mut *shared.pending.lock().unwrap() {
            if let Some(waiting) = waiting.remove(&frame.id) {
                let _ = waiting.send(answer);
            }
        }
    }
}

pub(crate) const FIRST_BACKOFF: Duration = Duration::from_millis(50);
pub(crate) const LONGEST_BACKOFF: Duration = Duration::from_secs(1);
