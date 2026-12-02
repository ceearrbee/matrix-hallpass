// SPDX-License-Identifier: AGPL-3.0-or-later
//! systemd notifications (`Type=notify`, `WatchdogSec=`) without a crate.

use std::ffi::OsStr;
use std::os::unix::net::UnixDatagram;
use std::path::Path;

/// Send `state` to `socket`. Supports abstract sockets on Linux when prefixed with `@`.
pub fn notify_to(socket: &OsStr, state: &str) -> std::io::Result<()> {
    let s = UnixDatagram::unbound()?;
    #[cfg(target_os = "linux")]
    {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::ffi::OsStrExt;

        if let Some(name) = socket.as_bytes().strip_prefix(b"@") {
            let addr = std::os::unix::net::SocketAddr::from_abstract_name(name)?;
            s.send_to_addr(state.as_bytes(), &addr)?;
            return Ok(());
        }
    }
    s.send_to(state.as_bytes(), Path::new(socket))?;
    Ok(())
}

/// Send `state` to `$NOTIFY_SOCKET`, if set. Errors are ignored: notification is
/// advisory, and outside systemd there is no socket.
pub fn notify(state: &str) {
    let Some(path) = std::env::var_os("NOTIFY_SOCKET") else { return };
    if let Err(e) = notify_to(&path, state) {
        tracing::debug!(error = %e, "sd_notify failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(target_os = "linux")]
    fn sdnotify_abstract_socket() {
        use std::os::linux::net::SocketAddrExt;
        use std::os::unix::net::SocketAddr;

        let nonce = getrandom::u32().unwrap_or(0);
        let name = format!("hallpass-test-sdnotify-{}-{nonce:08x}", std::process::id());
        let addr = SocketAddr::from_abstract_name(name.as_bytes()).expect("abstract socket address");
        let listener = UnixDatagram::bind_addr(&addr).expect("bind abstract socket");
        let sock_path = format!("@{name}");
        notify_to(OsStr::new(&sock_path), "READY=1").expect("notify_to");
        let mut buf = [0u8; 32];
        let len = listener.recv(&mut buf).expect("recv");
        assert_eq!(&buf[..len], b"READY=1");
    }
}
