//! Unix-socket transport. Identity is the peer's kernel-reported uid
//! (SO_PEERCRED); the request only names an agent namespace inside that uid.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};

use crate::protocol::*;
use crate::scheduler::{ConnId, ExecReq, ExecTicket, Msg, Owner};
use crate::supervisor::Supervisor;

const MAX_REQUEST_BYTES: u64 = 256 * 1024;

pub async fn serve(
    listener: UnixListener,
    tx: mpsc::UnboundedSender<Msg>,
    sup: Arc<dyn Supervisor>,
    allowed_uid: u32,
    mut stop: watch::Receiver<bool>,
) {
    let next = Arc::new(AtomicU64::new(1));
    loop {
        tokio::select! {
            r = listener.accept() => match r {
                Ok((stream, _)) => {
                    let conn = next.fetch_add(1, Ordering::Relaxed);
                    let (tx, sup) = (tx.clone(), sup.clone());
                    tokio::spawn(async move {
                        if let Err(e) = handle_conn(stream, conn, tx, sup, allowed_uid).await {
                            tracing::debug!(conn, error = %e, "connection ended with error");
                        }
                    });
                }
                Err(e) => {
                    tracing::warn!(error = %e, "accept failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            },
            _ = stop.changed() => break,
        }
    }
}

async fn write(w: &mut (impl AsyncWriteExt + Unpin), r: &Response) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(r).expect("serializable");
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

fn bad(msg: impl Into<String>) -> Response {
    Response::Error(ApiError::new(ErrorCode::BadRequest, msg))
}

async fn handle_conn(
    stream: UnixStream,
    conn: ConnId,
    tx: mpsc::UnboundedSender<Msg>,
    sup: Arc<dyn Supervisor>,
    allowed_uid: u32,
) -> std::io::Result<()> {
    let cred = stream.peer_cred()?;
    let (r, mut w) = stream.into_split();
    if cred.uid() != allowed_uid {
        // The socket is 0600 in a 0700 directory; this is defence in depth.
        tracing::warn!(peer_uid = cred.uid(), "rejected peer with foreign uid");
        return write(
            &mut w,
            &Response::Error(ApiError::new(
                ErrorCode::Rejected,
                "peer uid is not allowed on this daemon",
            )),
        )
        .await;
    }
    let mut reader = BufReader::new(r);
    let mut line = Vec::new();
    (&mut reader)
        .take(MAX_REQUEST_BYTES)
        .read_until(b'\n', &mut line)
        .await?;
    let req: Request = match serde_json::from_slice(&line) {
        Ok(r) => r,
        Err(_) => return write(&mut w, &bad("malformed request")).await,
    };
    let agent = match &req {
        Request::Start { agent, .. }
        | Request::Wait { agent, .. }
        | Request::Exec { agent, .. }
        | Request::ImportCookies { agent, .. }
        | Request::Close { agent, .. }
        | Request::Fallback { agent, .. }
        | Request::Status { agent, .. } => agent.clone(),
    };
    if !valid_agent(&agent) {
        return write(&mut w, &bad("agent must match [A-Za-z0-9._-]{1,64}")).await;
    }
    let owner = Owner {
        uid: cred.uid(),
        agent,
    };
    let ms = |v: Option<u64>| v.map(Duration::from_millis);

    match req {
        Request::Start {
            engine,
            label,
            wait_ms,
            detach,
            ..
        } => {
            if label.as_deref().is_some_and(|l| !valid_label(l)) {
                return write(&mut w, &bad("label must match [A-Za-z0-9._-]{1,64}")).await;
            }
            let (etx, erx) = mpsc::unbounded_channel();
            let _ = tx.send(Msg::Start {
                owner,
                engine,
                label,
                wait: ms(wait_ms),
                detach,
                conn,
                events: etx,
            });
            stream_events(&mut reader, &mut w, erx, detach, conn, &tx).await
        }
        Request::Wait {
            job_id, wait_ms, ..
        } => {
            if !valid_job_id(&job_id) {
                return write(&mut w, &bad("malformed job id")).await;
            }
            let (etx, erx) = mpsc::unbounded_channel();
            let _ = tx.send(Msg::Wait {
                owner,
                job: job_id,
                wait: ms(wait_ms),
                conn,
                events: etx,
            });
            stream_events(&mut reader, &mut w, erx, false, conn, &tx).await
        }
        Request::Fallback {
            job_id,
            wait_ms,
            detach,
            ..
        } => {
            if !valid_job_id(&job_id) {
                return write(&mut w, &bad("malformed job id")).await;
            }
            let (etx, erx) = mpsc::unbounded_channel();
            let _ = tx.send(Msg::Fallback {
                owner,
                job: job_id,
                wait: ms(wait_ms),
                detach,
                conn,
                events: etx,
            });
            stream_events(&mut reader, &mut w, erx, detach, conn, &tx).await
        }
        Request::Exec {
            job_id,
            args,
            timeout_ms,
            ..
        } => {
            if !valid_job_id(&job_id) {
                return write(&mut w, &bad("malformed job id")).await;
            }
            let req = ExecReq::Passthrough(args);
            let resp = exec(&tx, &sup, owner, job_id, req, ms(timeout_ms)).await;
            write(&mut w, &resp).await
        }
        Request::ImportCookies {
            job_id,
            content,
            url,
            domain,
            timeout_ms,
            ..
        } => {
            if !valid_job_id(&job_id) {
                return write(&mut w, &bad("malformed job id")).await;
            }
            let req = ExecReq::CookieImport {
                content,
                url,
                domain,
            };
            let resp = exec(&tx, &sup, owner, job_id, req, ms(timeout_ms)).await;
            write(&mut w, &resp).await
        }
        Request::Close { job_id, .. } => {
            if !valid_job_id(&job_id) {
                return write(&mut w, &bad("malformed job id")).await;
            }
            let (rtx, rrx) = oneshot::channel();
            let _ = tx.send(Msg::Close {
                owner,
                job: job_id.clone(),
                reply: rtx,
            });
            let resp = match rrx.await {
                Ok(Ok(reason)) => Response::Closed { job_id, reason },
                Ok(Err(e)) => Response::Error(e),
                Err(_) => shutting_down(),
            };
            write(&mut w, &resp).await
        }
        Request::Status { all, .. } => {
            let (rtx, rrx) = oneshot::channel();
            let _ = tx.send(Msg::Status {
                owner,
                all,
                reply: rtx,
            });
            match rrx.await {
                Ok(v) => write(&mut w, &Response::Status(v)).await,
                Err(_) => write(&mut w, &shutting_down()).await,
            }
        }
    }
}

async fn exec(
    tx: &mpsc::UnboundedSender<Msg>,
    sup: &Arc<dyn Supervisor>,
    owner: Owner,
    job_id: String,
    req: ExecReq,
    timeout: Option<Duration>,
) -> Response {
    let (rtx, rrx) = oneshot::channel();
    let _ = tx.send(Msg::ExecBegin {
        owner,
        job: job_id.clone(),
        req,
        timeout,
        reply: rtx,
    });
    let ticket: ExecTicket = match rrx.await {
        Ok(Ok(t)) => t,
        Ok(Err(e)) => return Response::Error(e),
        Err(_) => return shutting_down(),
    };
    // The command runs to completion or deadline even if this client
    // disconnects; its outcome is recorded either way.
    let res = sup.run(&ticket.handle, &ticket.args, ticket.timeout).await;
    if let Some(p) = &ticket.secret_file {
        sup.discard_secret(p);
    }
    let _ = tx.send(Msg::ExecEnd {
        job: job_id,
        cmd_id: ticket.cmd_id,
        outcome: res.outcome,
        exit_code: res.exit_code,
        duration: res.duration,
    });
    let artifacts = ticket
        .artifacts
        .iter()
        .filter(|p| p.exists())
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    Response::ExecResult {
        command_id: ticket.cmd_id,
        outcome: res.outcome,
        exit_code: res.exit_code,
        stdout: res.stdout,
        stderr: res.stderr,
        truncated: res.truncated,
        duration_ms: res.duration.as_millis() as u64,
        artifacts,
    }
}

fn shutting_down() -> Response {
    Response::Error(ApiError::new(
        ErrorCode::ShuttingDown,
        "daemon is shutting down",
    ))
}

/// Forward queue events until admission or failure. If the client goes away
/// first, the scheduler is told so it can cancel a non-detached entry.
async fn stream_events(
    reader: &mut BufReader<tokio::net::unix::OwnedReadHalf>,
    w: &mut tokio::net::unix::OwnedWriteHalf,
    mut events: mpsc::UnboundedReceiver<Response>,
    detach: bool,
    conn: ConnId,
    tx: &mpsc::UnboundedSender<Msg>,
) -> std::io::Result<()> {
    let mut sink = [0u8; 64];
    let result = loop {
        tokio::select! {
            ev = events.recv() => {
                let Some(ev) = ev else { break write(w, &shutting_down()).await };
                let done = matches!(ev, Response::Admitted { .. } | Response::Error(_))
                    || (detach && matches!(ev, Response::Queued { .. }));
                if let Err(e) = write(w, &ev).await {
                    break Err(e);
                }
                if done {
                    break Ok(());
                }
            }
            n = reader.read(&mut sink) => {
                if matches!(n, Ok(0) | Err(_)) {
                    break Ok(());
                }
            }
        }
    };
    let _ = tx.send(Msg::WaiterGone { conn });
    result
}
