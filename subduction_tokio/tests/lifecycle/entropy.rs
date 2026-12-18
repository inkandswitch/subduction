use subduction_crypto::{
    entropy::{DeterministicEntropySource, FromEntropy},
    nonce::Nonce,
};

use super::*;

/// Serves one pipe, then fails; records the nonce each attempt draws from
/// the node's entropy, as a connector running a handshake would.
struct Recording {
    peer: PeerId,
    pipe: Mutex<Option<Channel<0>>>,
    nonces: Mutex<Vec<Nonce>>,
}
impl Connector for Recording {
    fn establish(
        &self,
        attempt: AttemptScope,
        authentication: AuthenticationContext,
    ) -> BoxFuture<'_, Result<EstablishedConnection, Error>> {
        Box::pin(async move {
            self.nonces
                .lock()
                .unwrap()
                .push(Nonce::from_entropy(authentication.entropy_source()));
            let pipe = self
                .pipe
                .lock()
                .unwrap()
                .take()
                .ok_or_else(|| Error::new(ErrorKind::Transport, "peer unreachable"))?;
            attempt.established(Authenticated::new_for_test(
                pipe,
                self.peer,
                Direction::Dialed,
            ))
        })
    }
}

/// The random values a node seeded with `seed` uses for one connection: the
/// nonce its connector draws, and the backoff scheduled once the link drops.
async fn seeded_draws(seed: u8) -> (Vec<Nonce>, Duration) {
    let owner = Node::builder()
        .storage(MemoryStorage::default())
        .policy(OpenPolicy)
        .signer(signer(1))
        .entropy_source(DeterministicEntropySource::new([seed; 32]))
        .start()
        .unwrap();
    let (pipe, remote) = pair::<0, 0>();
    let connector = Arc::new(Recording {
        peer: peer(2),
        pipe: Mutex::new(Some(pipe)),
        nonces: Mutex::new(Vec::new()),
    });
    let connection = owner
        .handle()
        .connect(connector.clone(), ExpectedPeer::Known(peer(2)))
        .reconnect(retry())
        .await
        .unwrap();
    remote.disconnect().await.unwrap();

    let mut states = connection.watch();
    let delay = timeout(BUDGET, async {
        loop {
            if let ConnectionStatus::Backoff { delay, .. } = &*states.borrow_and_update() {
                break *delay;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();

    connection.close().await.ok();
    owner.close().await;
    let nonces = connector.nonces.lock().unwrap().clone();
    (nonces, delay)
}

/// A Tokio node's connectors and reconnect loop draw from the source given to
/// `NodeBuilder::entropy`: the same seed reproduces the handshake nonces and
/// the backoff, and another seed changes them.
#[tokio::test]
async fn a_seeded_node_draws_nonces_and_backoff_from_its_source() {
    let (nonces, delay) = seeded_draws(3).await;
    assert_eq!(nonces.len(), 1, "one attempt before the backoff");
    assert_eq!((nonces.clone(), delay), seeded_draws(3).await);

    let (other_nonces, other_delay) = seeded_draws(4).await;
    assert_ne!(other_nonces, nonces, "handshake nonces");
    assert_ne!(other_delay, delay, "backoff jitter");
}
