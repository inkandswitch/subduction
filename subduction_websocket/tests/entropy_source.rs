//! A WebSocket server's node draws from the source it was set up with.

use std::time::Duration;

use futures::StreamExt;
use sedimentree_core::depth::CountLeadingZeroBytes;
use subduction_core::{
    handshake::HandshakeMessage, nonce_cache::NonceCache, peer::id::PeerId,
    policy::open::OpenPolicy, storage::memory::MemoryStorage,
};
use subduction_crypto::{
    entropy::DeterministicEntropySource, nonce::Nonce, signer::memory::MemorySigner,
};
use subduction_websocket::{
    DEFAULT_MAX_MESSAGE_SIZE,
    tokio::{TimeoutTokio, server::TokioWebSocketServer},
    websocket::KeepAlive,
};
use testresult::TestResult;
use tokio::net::TcpListener;

/// The nonce of the challenge a server seeded with `seed` sends when it dials
/// a peer, as that peer sees it.
async fn dialed_nonce(seed: u8) -> TestResult<Nonce> {
    let mut server = TokioWebSocketServer::setup_with_entropy_source(
        ([127, 0, 0, 1], 0).into(),
        TimeoutTokio,
        Duration::from_secs(60),
        DEFAULT_MAX_MESSAGE_SIZE,
        KeepAlive::balanced(),
        DeterministicEntropySource::new([seed; 32]),
        MemorySigner::from_bytes(&[1; 32]),
        None,
        MemoryStorage::default(),
        OpenPolicy,
        NonceCache::default(),
        CountLeadingZeroBytes,
    )
    .await?;

    // A bare WebSocket peer that reads the challenge and never answers.
    let peer = TcpListener::bind("127.0.0.1:0").await?;
    let uri = format!("ws://{}", peer.local_addr()?).parse()?;
    let dial = tokio::spawn({
        let server = server.clone();
        async move { server.try_connect(uri, PeerId::new([2; 32])).await }
    });
    let (tcp, _) = peer.accept().await?;
    let mut socket = async_tungstenite::tokio::accept_async(tcp).await?;
    let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await?
        .ok_or("the server closed before sending a challenge")??;
    dial.abort();
    server.stop_and_drain().await;

    let HandshakeMessage::SignedChallenge(challenge) =
        HandshakeMessage::try_decode(&message.into_data())?
    else {
        return Err("expected a challenge".into());
    };
    Ok(challenge.try_decode_trusted_payload()?.nonce)
}

/// The nonce a server sends when it dials comes from the source given to
/// `setup_with_entropy_source`: the same seed sends the same nonce, another
/// seed a different one.
#[tokio::test]
async fn a_seeded_server_dials_with_nonces_from_its_source() -> TestResult {
    let nonce = dialed_nonce(3).await?;
    assert_eq!(nonce, dialed_nonce(3).await?);
    assert_ne!(nonce, dialed_nonce(4).await?);
    Ok(())
}
