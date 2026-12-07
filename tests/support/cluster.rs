use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use reqwest::cookie::{CookieStore, Jar};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message as Frame};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const WAIT: Duration = Duration::from_secs(5);
const APP_KEY: &str = "base64:cm9vbXMtY2x1c3Rlci10ZXN0LWtleS0zMi1ieXRlcyE=";

/// Real app nodes served on random ports, driven the way browsers drive them.
pub struct Cluster {
    nodes: Vec<Node>,
}

pub struct Node {
    address: SocketAddr,
    server: JoinHandle<()>,
}

pub struct Guest {
    base: String,
    http: reqwest::Client,
    cookies: Arc<Jar>,
}

pub struct Member {
    pub room: String,
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl Cluster {
    pub async fn start(nodes: usize) -> Self {
        Self::start_with(nodes, &[]).await
    }

    /// A cluster's nodes share one key prefix, and one `APP_KEY` so any node reads any session.
    pub async fn start_with(nodes: usize, envs: &[(&str, &str)]) -> Self {
        let prefix = format!("test:{}:", laravel::str::ulid());
        let mut shared = vec![
            ("ROOMS_REDIS_PREFIX", prefix.as_str()),
            ("APP_KEY", APP_KEY),
            ("SESSION_DRIVER", "cookie"),
        ];
        shared.extend_from_slice(envs);

        let mut started = Vec::with_capacity(nodes);
        for _ in 0..nodes {
            started.push(Node::start(&shared).await);
        }

        Self { nodes: started }
    }

    pub fn node(&self, index: usize) -> &Node {
        &self.nodes[index]
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &self.nodes {
            node.server.abort();
        }
    }
}

impl Node {
    async fn start(envs: &[(&str, &str)]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();

        let mut builder = app::testing::configure().with_env("APP_URL", format!("http://{address}"));
        for (key, value) in envs {
            builder = builder.with_env(*key, *value);
        }
        let app = builder.create();
        app.boot().await.expect("the node boots");

        let router = app.into_router();
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });

        Self { address, server }
    }

    pub async fn guest(&self, name: &str) -> Guest {
        let guest = self.browser();
        guest.post("/guest", &[("name", name)]).await;

        guest
    }

    /// A browser that hasn't chosen a display name yet.
    pub fn browser(&self) -> Guest {
        let cookies = Arc::new(Jar::default());
        let http = reqwest::Client::builder()
            .cookie_provider(cookies.clone())
            .build()
            .unwrap();

        Guest {
            base: format!("http://{}", self.address),
            http,
            cookies,
        }
    }
}

impl Guest {
    /// The same browser, sending its requests to another node.
    pub fn via(&self, node: &Node) -> Guest {
        Guest {
            base: format!("http://{}", node.address),
            http: self.http.clone(),
            cookies: self.cookies.clone(),
        }
    }

    pub async fn join(&self) -> Member {
        let response = self.post("/joins", &[]).await;
        let room = response
            .url()
            .path()
            .strip_prefix("/rooms/")
            .unwrap_or_else(|| panic!("Join should land on a Room, landed on {}", response.url()))
            .to_owned();

        self.open(&room).await
    }

    /// Opens another socket to a Room, as a second browser tab would.
    pub async fn open(&self, room: &str) -> Member {
        let socket = self.connect(&socket_path(room)).await.expect("the socket opens");

        Member {
            room: room.to_owned(),
            socket,
        }
    }

    /// Opens a socket to a Room, or returns the HTTP status the handshake was refused with.
    pub async fn connect_to(&self, room: &str) -> Result<(), u16> {
        match self.connect(&socket_path(room)).await {
            Ok(_) => Ok(()),
            Err(Error::Http(response)) => Err(response.status().as_u16()),
            Err(error) => panic!("the handshake failed unexpectedly: {error}"),
        }
    }

    async fn connect(&self, path: &str) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, Error> {
        let url = format!("{}{path}", self.base.replacen("http", "ws", 1));
        let mut request = url.into_client_request()?;
        if let Some(cookie) = self.cookies.cookies(&self.base.parse().unwrap()) {
            request.headers_mut().insert("cookie", cookie);
        }

        tokio_tungstenite::connect_async(request)
            .await
            .map(|(socket, _)| socket)
    }

    async fn post(&self, path: &str, form: &[(&str, &str)]) -> reqwest::Response {
        if self.xsrf_token().is_none() {
            self.http.get(&self.base).send().await.unwrap();
        }

        let response = self
            .http
            .post(format!("{}{path}", self.base))
            .header(
                "x-xsrf-token",
                self.xsrf_token().expect("the app sets an XSRF-TOKEN cookie"),
            )
            .form(form)
            .send()
            .await
            .unwrap();
        assert!(
            response.status().is_success(),
            "POST {path} failed with {}",
            response.status()
        );

        response
    }

    fn xsrf_token(&self) -> Option<String> {
        let cookies = self.cookies.cookies(&self.base.parse().unwrap())?;
        cookies.to_str().ok()?.split("; ").find_map(|cookie| {
            let value = cookie.strip_prefix("XSRF-TOKEN=")?;
            Some(urlencoding_decode(value))
        })
    }
}

impl Member {
    pub async fn send(&mut self, body: &str) {
        let frame = json!({ "type": "message", "body": body }).to_string();
        self.socket.send(Frame::text(frame)).await.expect("the Message is sent");
    }

    /// Waits for the next frame of the given type, skipping frames of other types.
    pub async fn expect(&mut self, kind: &str) -> Value {
        tokio::time::timeout(WAIT, async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Frame::Text(text))) => {
                        let frame: Value = serde_json::from_str(&text).expect("frames are JSON");
                        if frame["type"] == kind {
                            return frame;
                        }
                    }
                    Some(Ok(_)) => {}
                    other => panic!("the socket ended while waiting for `{kind}`: {other:?}"),
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no `{kind}` frame arrived"))
    }

    pub async fn expect_message(&mut self, from: &str, body: &str) {
        let frame = self.expect("message").await;
        assert_eq!(frame["from"]["name"], from, "unexpected sender in {frame}");
        assert_eq!(frame["body"], body, "unexpected body in {frame}");
    }

    /// The display names in the presence list this Member was given when their socket opened.
    pub async fn expect_members(&mut self) -> Vec<String> {
        let frame = self.expect_presence("members").await;
        let mut names: Vec<String> = frame["members"]
            .as_array()
            .unwrap_or_else(|| panic!("no members in {frame}"))
            .iter()
            .map(|member| member["name"].as_str().unwrap().to_owned())
            .collect();
        names.sort();

        names
    }

    /// Waits for a `presence` frame with the given change about the named Member, skipping others.
    pub async fn expect_presence_of(&mut self, change: &str, name: &str) {
        loop {
            let frame = self.expect_presence(change).await;
            if frame["member"]["name"] == name {
                return;
            }
        }
    }

    async fn expect_presence(&mut self, change: &str) -> Value {
        loop {
            let frame = self.expect("presence").await;
            if frame["change"] == change {
                return frame;
            }
        }
    }

    pub async fn expect_no_message(&mut self) {
        self.expect_none("message").await;
    }

    /// Asserts no frame of the given type arrives for a short while, skipping frames of other types.
    pub async fn expect_none(&mut self, kind: &str) {
        let arrived = tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                match self.socket.next().await {
                    Some(Ok(Frame::Text(text))) => {
                        let frame: Value = serde_json::from_str(&text).expect("frames are JSON");
                        if frame["type"] == kind {
                            return frame;
                        }
                    }
                    Some(Ok(_)) => {}
                    other => panic!("the socket ended while expecting no `{kind}`: {other:?}"),
                }
            }
        })
        .await;
        assert!(arrived.is_err(), "expected no `{kind}`, got {arrived:?}");
    }

    /// Waits for the server to close the socket, returning the types of the frames that came first.
    pub async fn expect_closed(&mut self) -> Vec<String> {
        tokio::time::timeout(WAIT, async {
            let mut kinds = Vec::new();
            while let Some(Ok(frame)) = self.socket.next().await {
                match frame {
                    Frame::Text(text) => {
                        let frame: Value = serde_json::from_str(&text).expect("frames are JSON");
                        kinds.push(frame["type"].as_str().unwrap_or_default().to_owned());
                    }
                    Frame::Close(_) => return kinds,
                    _ => {}
                }
            }
            kinds
        })
        .await
        .expect("the server closes the socket")
    }

    /// Closes the socket and waits for the server to finish with it.
    pub async fn leave(mut self) {
        self.socket.close(None).await.ok();
        while let Some(Ok(_)) = self.socket.next().await {}
    }
}

fn socket_path(room: &str) -> String {
    format!("/rooms/{room}/socket")
}

fn urlencoding_decode(value: &str) -> String {
    let mut decoded = Vec::with_capacity(value.len());
    let mut bytes = value.bytes();
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            decoded.push(byte);
            continue;
        }
        let hex: String = bytes.by_ref().take(2).map(char::from).collect();
        decoded.push(u8::from_str_radix(&hex, 16).expect("cookies are percent-encoded"));
    }

    String::from_utf8(decoded).expect("cookies are UTF-8")
}
