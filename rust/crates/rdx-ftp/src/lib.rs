#![forbid(unsafe_code)]
//! Pure-Rust RFC 959 FTP client and Addax `ftpreader` / `ftpwriter` plugins.
//!
//! Uses `std::net::TcpStream` directly with zero C/OpenSSL/libssh2 dependencies, delegating
//! compression and delimited/SQL record serialization to `rdx-compress-gen` and `rdx-storage`.

pub mod ftp_client;
pub mod ftp_reader;
pub mod ftp_writer;

pub use ftp_client::{
    DEFAULT_FTP_PORT, DEFAULT_TIMEOUT_MS, FtpClient, FtpReply, parse_epsv_port, parse_pasv_addr,
};
pub use ftp_reader::{FtpReaderJob, FtpReaderTask};
pub use ftp_writer::{FtpWriterJob, FtpWriterTask};
