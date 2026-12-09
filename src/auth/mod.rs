//! Client authentication primitives (step 25): SCRAM-SHA-256 verifiers
//! and the server side of the exchange. Used by `sql` (CREATE/ALTER ROLE
//! hash passwords) and `server` (the startup handshake).

pub mod base64;
pub mod scram;

use std::io::Read;

/// Fills `buf` with random bytes from the kernel.
pub fn random_bytes(buf: &mut [u8]) -> std::io::Result<()> {
    std::fs::File::open("/dev/urandom")?.read_exact(buf)
}
