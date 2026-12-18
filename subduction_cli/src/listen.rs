//! TCP listeners that serve IPv4 and IPv6 from one wildcard address.
//!
//! Container port forwarders (rootless Podman's `pasta`, Docker's proxy)
//! forward each connection in the address family it arrived in, so
//! `curl localhost:8080` reaches the container over IPv6. An IPv4-only
//! listener resets it. Binding `[::]` as a dual-stack socket accepts both.
//!
//! Hosts booted without IPv6 can't create an IPv6 socket at all; there `[::]`
//! falls back to `0.0.0.0` so the same default works everywhere.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::TcpListener;

/// Pending-connection backlog; matches `tokio::net::TcpListener::bind`.
const BACKLOG: i32 = 1024;

/// Bind a TCP listener on `addr`.
///
/// `[::]` binds a dual-stack socket that also accepts IPv4, whatever the
/// host's `net.ipv6.bindv6only` default. If the host has no IPv6, `[::]`
/// binds `0.0.0.0` on the same port instead. Every other address binds as
/// given.
///
/// # Errors
///
/// Returns the OS error if the socket can't be created, bound, or listened on.
pub(crate) fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
    let SocketAddr::V6(v6) = addr else {
        return listen(
            Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?,
            addr,
        );
    };

    let socket = match Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP)) {
        Ok(socket) => socket,
        Err(e) if v6.ip().is_unspecified() => {
            let fallback = SocketAddr::from((Ipv4Addr::UNSPECIFIED, v6.port()));
            tracing::warn!(
                requested = %addr,
                %fallback,
                error = %e,
                "IPv6 unavailable; listening on IPv4 only"
            );
            return listen(
                Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?,
                fallback,
            );
        }
        Err(e) => return Err(e),
    };

    if v6.ip().is_unspecified() {
        socket.set_only_v6(false)?;
    }

    listen(socket, addr)
}

fn listen(socket: Socket, addr: SocketAddr) -> io::Result<TcpListener> {
    // Same as std and tokio: lets a restarted server rebind while old
    // connections sit in TIME_WAIT. Windows' SO_REUSEADDR means something
    // else (port stealing), so std skips it there too.
    #[cfg(unix)]
    socket.set_reuse_address(true)?;

    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(BACKLOG)?;
    TcpListener::from_std(socket.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn wildcard_v6_accepts_both_families() -> testresult::TestResult {
        let listener = bind((Ipv6Addr::UNSPECIFIED, 0).into())?;
        let bound = listener.local_addr()?;

        // Without IPv6 the listener is the IPv4 fallback; only v4 applies.
        if bound.is_ipv6() {
            TcpStream::connect((Ipv6Addr::LOCALHOST, bound.port())).await?;
            listener.accept().await?;
        }

        TcpStream::connect((Ipv4Addr::LOCALHOST, bound.port())).await?;
        listener.accept().await?;
        Ok(())
    }

    #[tokio::test]
    async fn specific_address_binds_as_given() -> testresult::TestResult {
        let listener = bind((Ipv4Addr::LOCALHOST, 0).into())?;
        assert_eq!(listener.local_addr()?.ip(), Ipv4Addr::LOCALHOST);
        Ok(())
    }
}
