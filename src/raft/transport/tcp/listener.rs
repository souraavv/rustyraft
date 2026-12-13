//! TCP listener for incoming Raft peer connections.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::{TcpStream, TcpListener};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{timeout, sleep};

use crate::raft::state::ServerId;

use super::connection::TcpConnection;
use super::error::TcpTransportError;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);
const ACCEPT_BACKOFF_INITIAL: Duration = Duration::from_millis(100);
const ACCEPT_BACKOFF_MAX: Duration = Duration::from_secs(5);

trait AcceptConnection: Send + 'static {
    fn accept(
        &mut self
    ) -> Pin<Box<dyn Future<Output = io::Result<(TcpStream, SocketAddr)>,>
            + Send + '_,>,>;
}


impl AcceptConnection for TcpListener {
    fn accept(
        &mut self
    ) -> Pin<Box<dyn Future<Output = io::Result<(TcpStream, SocketAddr)>,>
            + Send + '_,>,>
    {
        Box::pin(TcpListener::accept(self))
    }
}

pub struct TcpListenerService {
    /// Identity of the local Raft server.
    local_server_id: ServerId,

    /// The TCP listener.
    listener: TcpListener,
}

impl TcpListenerService {
    /// Creates a TCP listener bound to the given address.
    pub async fn bind(
        local_server_id: ServerId,
        address: SocketAddr,
    ) -> Result<Self, TcpTransportError> {
        let listener = TcpListener::bind(address).await?;

        Ok(Self {
            local_server_id,
            listener,
        })
    }

    pub fn local_addr(
        &self,
    ) -> Result<SocketAddr, TcpTransportError> {
        Ok(self.listener.local_addr()?)
    }

    /// Accepts TCP connections independently of the transport.
    ///
    /// Each connection completes its handshake in a separate task.
    /// Established connections are published through a bounded channel.
    /// The connection manager remains responsible for registration.
    pub fn spawn(
        self,
        established_sender: mpsc::Sender<TcpConnection>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                // Step 1. Ask listener to accept the incoming
                // client connection
                let (stream, address) =
                    match self.listener.accept().await {
                        Ok(accepted) => accepted,
                        Err(error) => {
                            tracing::warn!(
                                ?error,
                                "Failed to accept TCP connection"
                            );
                            continue;
                        }
                    };

                let local_server_id = self.local_server_id;
                let sender = established_sender.clone();

                // Step2. Create the TcpConnection based on the stream
                // Notice we again spawned here.. because we just want our
                // listener to be block free. As soon as listener got a client
                // connection and  have the stream, we will let to the 
                // handshake part again in the non blocking way
                tokio::spawn(async move {

                    // Attempt the handshake in a give timeout
                    let result = timeout(
                        HANDSHAKE_TIMEOUT,
                        TcpConnection::accept(
                            stream,
                            local_server_id,
                        ),
                    )
                    .await;

                    // Post handshake the result is either an error in 
                    // hanshake or Ok.
                    // If it is Ok
                    match result {
                        Ok(Ok(connection)) => {
                            if sender.send(connection).await.is_err() {
                                tracing::debug!(
                                    %address,
                                    "Closed before connection registration"
                                );
                            }
                        }
                        Ok(Err(error)) => {
                            tracing::warn!(
                                %address,
                                ?error,
                                "TCP handshake failed"
                            );
                        }
                        Err(_) => {
                            tracing::warn!(
                                %address,
                                "TCP handshake timed out"
                            );
                        }
                    }
                });
            }
        })
    }
}