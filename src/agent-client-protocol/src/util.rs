// Types re-exported from crate root

use futures::{
    future::BoxFuture,
    stream::{Stream, StreamExt},
};

mod typed;
pub use typed::{MatchDispatch, MatchDispatchFrom, TypeNotification};

/// Initial backoff delay before the first retry in [`write_all_retrying`].
///
/// This is intentionally not sub-millisecond: a `WouldBlock` here already
/// signals an abnormal condition (a stalled peer, a full pipe buffer), so
/// retrying immediately buys little — the peer is unlikely to have drained
/// the buffer within microseconds, and doing so just burns CPU on futile
/// attempts.
const WRITE_RETRY_INITIAL_BACKOFF: std::time::Duration = std::time::Duration::from_millis(32);

/// Upper bound on the backoff delay in [`write_all_retrying`]. Once the
/// exponential backoff reaches this value, only
/// [`WRITE_RETRY_MAX_ATTEMPTS_AT_CAP`] further retries are made at this
/// delay before giving up — retrying indefinitely at a fixed interval
/// risks silently masking a genuinely broken connection for a long time
/// instead of surfacing the error.
const WRITE_RETRY_MAX_BACKOFF: std::time::Duration = std::time::Duration::from_millis(512);

/// Once the backoff has reached [`WRITE_RETRY_MAX_BACKOFF`], how many more
/// times to retry at that capped delay before giving up. Combined with the
/// exponential ramp-up (32ms, 64ms, 128ms, 256ms, then up to this many
/// retries at 512ms), the total retry budget is bounded to roughly two
/// seconds.
const WRITE_RETRY_MAX_ATTEMPTS_AT_CAP: u32 = 3;

/// Writes an entire buffer to an [`futures::AsyncWrite`], transparently
/// retrying transient `WouldBlock` (`EAGAIN`/`EWOULDBLOCK`) errors instead of
/// propagating them as a fatal transport failure.
///
/// Non-blocking file descriptors — such as a pipe whose peer has stopped
/// reading momentarily, or stdio wrapped for readiness-based polling — can
/// return `WouldBlock` from a write even though the writer is healthy and
/// will happily accept the same bytes moments later once the peer drains
/// its buffer. Previously this error was propagated straight out of the
/// transport task, which then bubbled all the way up through
/// `Connection::spawn` and terminated the entire JSON-RPC connection (and
/// often the hosting process) even though nothing was actually wrong with
/// the connection.
///
/// This function retries with a short, capped exponential backoff. Once
/// the backoff reaches its cap, only [`WRITE_RETRY_MAX_ATTEMPTS_AT_CAP`]
/// further retries are attempted at that capped delay before giving up —
/// retrying forever at a fixed interval would risk masking a genuinely
/// broken connection instead of surfacing the error. If the error
/// persists beyond that (i.e. the pipe is genuinely broken, not just
/// momentarily full), the error is returned so callers still fail loudly
/// on real transport failures.
pub(crate) async fn write_all_retrying<W>(writer: &mut W, bytes: &[u8]) -> std::io::Result<()>
where
    W: futures::AsyncWrite + Unpin + ?Sized,
{
    use futures::AsyncWriteExt;

    let mut backoff = WRITE_RETRY_INITIAL_BACKOFF;
    let mut attempts_at_cap = 0u32;

    loop {
        match writer.write_all(bytes).await {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if backoff >= WRITE_RETRY_MAX_BACKOFF {
                    attempts_at_cap += 1;
                    if attempts_at_cap >= WRITE_RETRY_MAX_ATTEMPTS_AT_CAP {
                        return Err(err);
                    }
                }
                tracing::debug!(
                    backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                    attempts_at_cap,
                    "Transient WouldBlock writing to transport, retrying"
                );
                async_io::Timer::after(backoff).await;
                backoff = (backoff * 2).min(WRITE_RETRY_MAX_BACKOFF);
            }
            Err(err) => return Err(err),
        }
    }
}

/// Flushes an [`futures::AsyncWrite`], transparently retrying transient
/// `WouldBlock` errors. See [`write_all_retrying`] for why this is
/// necessary.
pub(crate) async fn flush_retrying<W>(writer: &mut W) -> std::io::Result<()>
where
    W: futures::AsyncWrite + Unpin + ?Sized,
{
    use futures::AsyncWriteExt;

    let mut backoff = WRITE_RETRY_INITIAL_BACKOFF;
    let mut attempts_at_cap = 0u32;

    loop {
        match writer.flush().await {
            Ok(()) => return Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if backoff >= WRITE_RETRY_MAX_BACKOFF {
                    attempts_at_cap += 1;
                    if attempts_at_cap >= WRITE_RETRY_MAX_ATTEMPTS_AT_CAP {
                        return Err(err);
                    }
                }
                tracing::debug!(
                    backoff_ms = u64::try_from(backoff.as_millis()).unwrap_or(u64::MAX),
                    attempts_at_cap,
                    "Transient WouldBlock flushing transport, retrying"
                );
                async_io::Timer::after(backoff).await;
                backoff = (backoff * 2).min(WRITE_RETRY_MAX_BACKOFF);
            }
            Err(err) => return Err(err),
        }
    }
}

/// Cast from `N` to `M` by serializing/deserialization to/from JSON.
pub fn json_cast<N, M>(params: N) -> Result<M, crate::Error>
where
    N: serde::Serialize,
    M: serde::de::DeserializeOwned,
{
    let json = serde_json::to_value(params).map_err(|e| {
        crate::Error::parse_error().data(serde_json::json!({
            "error": e.to_string(),
            "phase": "serialization"
        }))
    })?;
    let m = serde_json::from_value(json.clone()).map_err(|e| {
        crate::Error::parse_error().data(serde_json::json!({
            "error": e.to_string(),
            "json": json,
            "phase": "deserialization"
        }))
    })?;
    Ok(m)
}

/// Cast incoming request/notification params into a typed payload.
///
/// Like [`json_cast`], but deserialization failures become
/// [`Error::invalid_params`](`crate::Error::invalid_params`) (`-32602`)
/// instead of a parse error, which is the correct JSON-RPC error code for
/// malformed method parameters.
pub fn json_cast_params<N, M>(params: N) -> Result<M, crate::Error>
where
    N: serde::Serialize,
    M: serde::de::DeserializeOwned,
{
    let json = serde_json::to_value(params).map_err(|e| {
        crate::Error::internal_error().data(serde_json::json!({
            "error": e.to_string(),
            "phase": "serialization"
        }))
    })?;
    let m = serde_json::from_value(json.clone()).map_err(|e| {
        crate::Error::invalid_params().data(serde_json::json!({
            "error": e.to_string(),
            "json": json,
            "phase": "deserialization"
        }))
    })?;
    Ok(m)
}

/// Creates an internal error with the given message
pub fn internal_error(message: impl ToString) -> crate::Error {
    crate::Error::internal_error().data(message.to_string())
}

/// Creates a parse error with the given message
pub fn parse_error(message: impl ToString) -> crate::Error {
    crate::Error::parse_error().data(message.to_string())
}

pub(crate) fn instrumented_with_connection_name<F>(
    name: String,
    task: F,
) -> tracing::instrument::Instrumented<F> {
    use tracing::Instrument;

    task.instrument(tracing::info_span!("connection", name = name))
}

pub(crate) async fn instrument_with_connection_name<R>(
    name: Option<String>,
    task: impl Future<Output = R>,
) -> R {
    if let Some(name) = name {
        instrumented_with_connection_name(name.clone(), task).await
    } else {
        task.await
    }
}

/// Run `background` until `foreground` completes.
///
/// Returns the result of `foreground`. If `background` errors before
/// `foreground` completes, the error is propagated. If `background`
/// completes with `Ok(())`, we continue waiting for `foreground`.
pub fn run_until<T, E>(
    background: impl Future<Output = Result<(), E>>,
    foreground: impl Future<Output = Result<T, E>>,
) -> impl Future<Output = Result<T, E>> {
    use futures::future::{Either, select};
    use std::pin::pin;

    Box::pin(async move {
        match select(pin!(background), pin!(foreground)).await {
            Either::Left((bg_result, fg_future)) => {
                // Background finished first
                bg_result?; // propagate error, or if Ok(()), keep waiting
                fg_future.await
            }
            Either::Right((fg_result, _bg_future)) => {
                // Foreground finished first, drop background
                fg_result
            }
        }
    })
}

/// Process items from a stream concurrently.
///
/// For each item received from `stream`, calls `process_fn` to create a future,
/// then runs all futures concurrently. If any future returns an error,
/// stops processing and returns that error.
///
/// This is useful for patterns where you receive work items from a channel
/// and want to process them concurrently while respecting backpressure.
pub(crate) async fn process_stream_concurrently<T, F>(
    stream: impl Stream<Item = T>,
    process_fn: F,
    process_fn_hack: impl for<'a> Fn(&'a F, T) -> BoxFuture<'a, Result<(), crate::Error>>,
) -> Result<(), crate::Error>
where
    F: AsyncFn(T) -> Result<(), crate::Error>,
{
    use std::pin::pin;

    use futures::stream::{FusedStream, FuturesUnordered};
    use futures_concurrency::future::Race;

    enum Event<T> {
        NewItem(Option<T>),
        FutureCompleted(Option<Result<(), crate::Error>>),
    }

    let mut stream = pin!(stream.fuse());
    let mut futures: FuturesUnordered<_> = FuturesUnordered::new();

    loop {
        // If we have no futures to run, wait until we do.
        if futures.is_empty() {
            match stream.next().await {
                Some(item) => futures.push(process_fn_hack(&process_fn, item)),
                None => return Ok(()),
            }
            continue;
        }

        // If there are no more items coming in, just drain our queue and return.
        if stream.is_terminated() {
            while let Some(result) = futures.next().await {
                result?;
            }
            return Ok(());
        }

        // Otherwise, race between getting a new item and completing a future.
        let event = (async { Event::NewItem(stream.next().await) }, async {
            Event::FutureCompleted(futures.next().await)
        })
            .race()
            .await;

        match event {
            Event::NewItem(Some(item)) => {
                futures.push(process_fn_hack(&process_fn, item));
            }
            Event::FutureCompleted(Some(result)) => {
                result?;
            }
            Event::NewItem(None) | Event::FutureCompleted(None) => {
                // Stream closed, loop will catch is_terminated
                // No futures were pending, shouldn't happen since we checked is_empty
            }
        }
    }
}

#[cfg(test)]
mod write_all_retrying_tests {
    use super::{WRITE_RETRY_MAX_ATTEMPTS_AT_CAP, write_all_retrying};
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    /// A fake `AsyncWrite` that fails with `WouldBlock` for a fixed number of
    /// attempts before succeeding (or fails forever if `fail_forever` is set),
    /// simulating a non-blocking pipe whose buffer is temporarily full.
    struct FlakyWriter {
        remaining_would_block: usize,
        fail_forever: bool,
        written: Arc<Mutex<Vec<u8>>>,
        attempts: Arc<Mutex<u32>>,
    }

    impl futures::AsyncWrite for FlakyWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            *self.attempts.lock().unwrap() += 1;
            if self.fail_forever || self.remaining_would_block > 0 {
                if !self.fail_forever {
                    self.remaining_would_block -= 1;
                }
                return Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::WouldBlock)));
            }
            self.written.lock().unwrap().extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn succeeds_immediately_when_writer_is_healthy() {
        let written = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(0));
        let mut writer = FlakyWriter {
            remaining_would_block: 0,
            fail_forever: false,
            written: written.clone(),
            attempts: attempts.clone(),
        };

        write_all_retrying(&mut writer, b"hello\n").await.unwrap();

        assert_eq!(&*written.lock().unwrap(), b"hello\n");
        assert_eq!(*attempts.lock().unwrap(), 1);
    }

    /// This is the regression test for the bug: a transient `WouldBlock`
    /// (the `os error 11` / EAGAIN condition seen in production when a pipe
    /// buffer fills up) must be retried rather than propagated as a fatal
    /// transport error.
    #[tokio::test]
    async fn recovers_from_transient_would_block() {
        let written = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(0));
        let mut writer = FlakyWriter {
            remaining_would_block: 3,
            fail_forever: false,
            written: written.clone(),
            attempts: attempts.clone(),
        };

        write_all_retrying(&mut writer, b"hello\n").await.unwrap();

        assert_eq!(&*written.lock().unwrap(), b"hello\n");
        assert_eq!(*attempts.lock().unwrap(), 4);
    }

    /// A write that never stops returning `WouldBlock` (a genuinely broken
    /// pipe/fd, not just momentary backpressure) must still surface as an
    /// error instead of retrying forever.
    #[tokio::test]
    async fn gives_up_and_returns_error_when_persistently_blocked() {
        let written = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(0));
        let mut writer = FlakyWriter {
            remaining_would_block: 0,
            fail_forever: true,
            written: written.clone(),
            attempts: attempts.clone(),
        };

        let result = write_all_retrying(&mut writer, b"hello\n").await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
        assert!(written.lock().unwrap().is_empty());
        // 4 ramp-up attempts (32ms, 64ms, 128ms, 256ms) reach the 512ms cap,
        // then exactly WRITE_RETRY_MAX_ATTEMPTS_AT_CAP attempts are made at
        // the cap before giving up.
        assert_eq!(
            *attempts.lock().unwrap(),
            4 + WRITE_RETRY_MAX_ATTEMPTS_AT_CAP
        );
    }

    /// Non-`WouldBlock` errors (e.g. a genuinely broken pipe) must not be
    /// retried at all and should propagate on the first attempt.
    #[tokio::test]
    async fn does_not_retry_non_would_block_errors() {
        struct BrokenPipeWriter {
            attempts: Arc<Mutex<u32>>,
        }

        impl futures::AsyncWrite for BrokenPipeWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                *self.attempts.lock().unwrap() += 1;
                Poll::Ready(Err(std::io::Error::from(std::io::ErrorKind::BrokenPipe)))
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_close(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let attempts = Arc::new(Mutex::new(0));
        let mut writer = BrokenPipeWriter {
            attempts: attempts.clone(),
        };

        let result = write_all_retrying(&mut writer, b"hello\n").await;

        assert!(result.is_err());
        assert_eq!(result.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        assert_eq!(*attempts.lock().unwrap(), 1);
    }
}
