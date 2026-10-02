//! Minimal client: one request per connection, responses as they arrive.

use std::path::Path;

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::protocol::{Request, Response};

pub struct Conn {
    lines: tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
    // Kept open: closing it signals abandonment to the daemon.
    _w: tokio::net::unix::OwnedWriteHalf,
}

impl Conn {
    pub async fn open(socket: &Path, req: &Request) -> Result<Conn> {
        let s = UnixStream::connect(socket)
            .await
            .with_context(|| format!("connecting to browserq daemon at {}", socket.display()))?;
        let (r, mut w) = s.into_split();
        let mut line = serde_json::to_vec(req)?;
        line.push(b'\n');
        w.write_all(&line).await?;
        Ok(Conn {
            lines: BufReader::new(r).lines(),
            _w: w,
        })
    }

    pub async fn next(&mut self) -> Result<Option<Response>> {
        match self.lines.next_line().await? {
            Some(l) => Ok(Some(serde_json::from_str(&l)?)),
            None => Ok(None),
        }
    }
}

/// Send a request and return its single (or final) response.
pub async fn call(socket: &Path, req: &Request) -> Result<Response> {
    let mut c = Conn::open(socket, req).await?;
    let mut last = None;
    while let Some(r) = c.next().await? {
        last = Some(r);
    }
    last.context("daemon closed the connection without a response")
}
