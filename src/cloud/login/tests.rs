use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

const LINE: &str = "2026/12/28 18:09:55 NOTICE: If your browser doesn't open automatically go to the following link: http://127.0.0.1:53682/auth?state=uESl-9_g";

fn sign_in() -> SignIn {
    SignIn::in_log(LINE).unwrap()
}

/// Answers one request to a sign-in with `response`, and returns the request.
async fn answering<T>(response: &str, ask: impl AsyncFnOnce(SignIn) -> T) -> (T, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sign_in = SignIn {
        server: listener.local_addr().unwrap().to_string(),
        state: "s1".to_owned(),
    };
    tokio::join!(ask(sign_in), async {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        stream.write_all(response.as_bytes()).await.unwrap();
        String::from_utf8(request).unwrap()
    })
}

#[test]
fn finds_rclones_link_in_its_log() {
    assert_eq!(
        sign_in(),
        SignIn {
            server: "127.0.0.1:53682".to_owned(),
            state: "uESl-9_g".to_owned(),
        }
    );
    for line in [
        r#"NOTICE: Make sure your Redirect URL is set to "http://127.0.0.1:53682/" in your custom config."#,
        "NOTICE: Waiting for code...",
    ] {
        assert_eq!(SignIn::in_log(line), None);
    }
}

#[tokio::test]
async fn links_to_the_services_page() {
    let page = "https://accounts.example/auth?client_id=a&state=s1";
    let response =
        format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {page}\r\nContent-Length: 0\r\n\r\n");
    let (link, request) = answering(&response, async |sign_in| sign_in.link().await).await;
    assert_eq!(link.unwrap(), page);
    assert!(request.starts_with("GET /auth?state=s1 HTTP/1.1\r\n"));

    let refused = "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n";
    let (link, _) = answering(refused, async |sign_in| sign_in.link().await).await;
    assert!(link.is_err());
}

#[tokio::test]
async fn passes_the_pasted_address_to_rclone() {
    let (finished, request) = answering(
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
        async |sign_in| {
            let address = format!(
                " http://{}/?state=s1&code=4/0A&scope=a%20b\n",
                sign_in.server
            );
            sign_in.finish(&address).await
        },
    )
    .await;
    assert_eq!(finished, Ok(()));
    assert!(request.starts_with("GET /?state=s1&code=4/0A&scope=a%20b HTTP/1.1\r\n"));
}

#[test]
fn takes_only_this_logins_answer() {
    let sign_in = sign_in();
    for answer in [
        "state=uESl-9_g&code=4/0A&scope=x",
        // The user declined, which rclone reports.
        "error=access_denied&state=uESl-9_g",
    ] {
        // Browsers may copy the address without its scheme.
        for scheme in ["http://", ""] {
            let address = format!("{scheme}127.0.0.1:53682/?{answer}");
            assert_eq!(sign_in.answer(&address), Ok(answer));
        }
    }
    for address in [
        "y",
        "https://accounts.example/auth?state=uESl-9_g",
        "http://127.0.0.1:53682/auth?state=uESl-9_g",
        "http://127.0.0.1:53682/?state=uESl-9_g",
        "http://127.0.0.1:53682/?state=uESl-9_g&code=",
        "http://127.0.0.1:53682/?state=another&code=4/0A",
        "http://127.0.0.1:53682/?code=4/0A",
    ] {
        assert!(sign_in.answer(address).is_err(), "{address}");
    }
}
