//! Loopback HTTP and ledger fixtures shared by workspace tests.

use crate::meter::{Admission, Budget, Reservation};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

#[must_use]
pub fn mock_http(responses: Vec<(u16, String)>) -> (String, mpsc::Receiver<String>) {
    mock_http_with_hook(responses, |_| {})
}

/// Changes test state after a request arrives but before its response is sent.
pub fn mock_http_with_hook(
    responses: Vec<(u16, String)>,
    mut before_response: impl FnMut(usize) + Send + 'static,
) -> (String, mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();

    thread::spawn(move || {
        for (index, (status, body)) in responses.into_iter().enumerate() {
            let (mut stream, _) = listener.accept().unwrap();
            let request = read_request(&stream);
            let _ = sender.send(request);
            before_response(index);

            let reason = if status == 200 { "OK" } else { "Error" };
            write!(
                stream,
                "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    (format!("http://{address}"), receiver)
}

#[must_use]
pub fn read_request(stream: &TcpStream) -> String {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request = Vec::new();
    let mut content_length = 0;

    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(
            !line.is_empty(),
            "client closed before sending HTTP headers"
        );
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            content_length = value.trim().parse().unwrap();
        }
        request.extend_from_slice(line.as_bytes());
        if line == "\r\n" {
            break;
        }
    }

    let mut body = vec![0; content_length];
    reader.read_exact(&mut body).unwrap();
    request.extend_from_slice(&body);
    String::from_utf8(request).unwrap()
}

/// An independent writer that can pause its first durable write.
#[derive(Default)]
pub struct Ledger {
    recorded: tokio::sync::Notify,
    resume: Option<Mutex<mpsc::Receiver<()>>>,
    charges: AtomicU64,
    reversals: AtomicU64,
}

impl Ledger {
    #[must_use]
    pub fn paused() -> (Arc<Self>, mpsc::Sender<()>) {
        let (resume, wait) = mpsc::channel();
        (
            Arc::new(Self {
                resume: Some(Mutex::new(wait)),
                ..Self::default()
            }),
            resume,
        )
    }

    pub async fn recorded(&self) {
        self.recorded.notified().await;
    }

    #[must_use]
    pub fn budget(self: &Arc<Self>) -> Budget {
        Budget::new(Arc::clone(self) as Arc<dyn Admission>)
    }

    pub fn assert_counts(&self, charges: u64, reversals: u64) {
        assert_eq!(self.charges.load(Ordering::SeqCst), charges);
        assert_eq!(self.reversals.load(Ordering::SeqCst), reversals);
    }
}

impl Admission for Ledger {
    fn admit(&self, _: &str, _: &str, _: &str) -> bool {
        if self.charges.fetch_add(1, Ordering::SeqCst) == 0 {
            self.recorded.notify_one();
            if let Some(resume) = &self.resume {
                resume
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
        }
        true
    }

    fn prepare(
        self: Arc<Self>,
        market: &'static str,
        account: Box<str>,
        endpoint: &'static str,
    ) -> Option<Reservation> {
        self.admit(market, &account, endpoint).then(|| {
            Reservation::reversible(move || {
                self.reversals.fetch_add(1, Ordering::SeqCst);
                true
            })
        })
    }
}
