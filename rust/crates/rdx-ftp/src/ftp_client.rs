//! Pure-Rust RFC 959 blocking FTP client over `std::net::TcpStream` with passive (`PASV`)
//! and extended passive (`EPSV`) data-channel support, multi-line reply parsing, timeouts,
//! and fail-closed Addax error mapping.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpStream, ToSocketAddrs};
use std::time::Duration;

use rdx_core_types::{AddaxException, ErrorCode};

/// Default FTP control port (RFC 959).
pub const DEFAULT_FTP_PORT: u16 = 21;

/// Default FTP socket/connect timeout in milliseconds (matching Addax `FtpConstant`).
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

/// Parsed RFC 959 server reply consisting of a 3-digit status code and message body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FtpReply {
    /// Three-digit RFC 959 reply code (e.g. `220`, `226`, `227`, `230`, `530`).
    pub code: u16,
    /// Full reply message text (for multi-line replies, lines are joined by `'\n'`).
    pub message: String,
}

impl FtpReply {
    /// Returns `true` if `code` is in `200..=299` (Positive Completion).
    #[must_use]
    pub const fn is_positive_completion(&self) -> bool {
        matches!(self.code, 200..=299)
    }

    /// Returns `true` if `code` is in `100..=199` (Positive Preliminary, e.g. `125`, `150`).
    #[must_use]
    pub const fn is_positive_preliminary(&self) -> bool {
        matches!(self.code, 100..=199)
    }
}

/// Parses an RFC 959 `227 Entering Passive Mode (h1,h2,h3,h4,p1,p2)` reply message into a
/// [`SocketAddr`].
///
/// Accepts both parenthesized `(h1,h2,h3,h4,p1,p2)` and bare `h1,h2,h3,h4,p1,p2` forms.
///
/// # Errors
///
/// Returns [`ErrorCode::IoError`] if the message does not contain 6 valid comma-separated octets.
pub fn parse_pasv_addr(reply_msg: &str) -> Result<SocketAddr, AddaxException> {
    let candidate = if let Some(start) = reply_msg.find('(')
        && let Some(rel_end) = reply_msg[start + 1..].find(')')
    {
        &reply_msg[start + 1..start + 1 + rel_end]
    } else {
        // Fallback: locate the first run of digits/commas in the reply text.
        reply_msg
            .split_whitespace()
            .find(|tok| tok.chars().filter(|&c| c == ',').count() == 5)
            .unwrap_or(reply_msg)
            .trim_matches(|c: char| !c.is_ascii_digit())
    };

    let parts: Vec<&str> = candidate.split(',').map(str::trim).collect();
    if parts.len() != 6 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Invalid PASV response: [{reply_msg}]"),
        ));
    }

    let mut octets = [0u8; 6];
    for (idx, part) in parts.iter().enumerate() {
        octets[idx] = part.parse::<u8>().map_err(|_| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Invalid PASV octet [{part}] in response: [{reply_msg}]"),
            )
        })?;
    }

    let ip = Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3]);
    let port = (u16::from(octets[4]) << 8) | u16::from(octets[5]);
    if port == 0 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("PASV response returned port 0: [{reply_msg}]"),
        ));
    }

    Ok(SocketAddr::V4(SocketAddrV4::new(ip, port)))
}

/// Parses an RFC 2428 `229 Entering Extended Passive Mode (|||port|)` reply message into a TCP port.
///
/// Supports any RFC 2428 delimiter character `d` inside `(ddd<port>d)`.
///
/// # Errors
///
/// Returns [`ErrorCode::IoError`] if the message does not contain a valid non-zero EPSV port.
pub fn parse_epsv_port(reply_msg: &str) -> Result<u16, AddaxException> {
    let start = reply_msg.find('(').ok_or_else(|| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("Invalid EPSV response (missing '('): [{reply_msg}]"),
        )
    })?;
    let rel_end = reply_msg[start + 1..].find(')').ok_or_else(|| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("Invalid EPSV response (missing ')'): [{reply_msg}]"),
        )
    })?;
    let inner = &reply_msg[start + 1..start + 1 + rel_end];
    let mut chars = inner.chars();
    let delim = chars.next().ok_or_else(|| {
        AddaxException::new(
            ErrorCode::IoError,
            format!("Empty EPSV payload in response: [{reply_msg}]"),
        )
    })?;

    let fields: Vec<&str> = inner.split(delim).collect();
    // Standard "(|||port|)" splits into ["", "", "", "port", ""] (5 segments).
    if fields.len() != 5 || !fields[0].is_empty() || !fields[4].is_empty() {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("Malformed EPSV response: [{reply_msg}]"),
        ));
    }

    let port = fields[3].trim().parse::<u16>().map_err(|_| {
        AddaxException::new(
            ErrorCode::IoError,
            format!(
                "Invalid EPSV port [{}] in response: [{reply_msg}]",
                fields[3]
            ),
        )
    })?;
    if port == 0 {
        return Err(AddaxException::new(
            ErrorCode::IoError,
            format!("EPSV response returned port 0: [{reply_msg}]"),
        ));
    }

    Ok(port)
}

/// Pure-Rust blocking RFC 959 FTP client.
pub struct FtpClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    peer_ip: IpAddr,
    timeout: Duration,
}

impl FtpClient {
    /// Connects to an FTP server at `host:port` with the specified `timeout`, reading and
    /// verifying the initial `2xx` server greeting.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] on DNS, TCP connection, timeout, or bad greeting errors.
    pub fn connect(host: &str, port: u16, timeout: Duration) -> Result<Self, AddaxException> {
        let addrs: Vec<SocketAddr> = (host, port)
            .to_socket_addrs()
            .map_err(|err| {
                AddaxException::with_cause(
                    ErrorCode::ConnectError,
                    format!("Failed to resolve FTP host [{host}:{port}]: {err}"),
                    err,
                )
            })?
            .collect();

        if addrs.is_empty() {
            return Err(AddaxException::new(
                ErrorCode::ConnectError,
                format!("No socket addresses resolved for FTP host [{host}:{port}]"),
            ));
        }

        let mut last_err = None;
        let mut connected = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, timeout) {
                Ok(stream) => {
                    connected = Some((stream, addr.ip()));
                    break;
                }
                Err(err) => last_err = Some(err),
            }
        }

        let (stream, peer_ip) = match connected {
            Some(pair) => pair,
            None => {
                let detail =
                    last_err.map_or_else(|| "connection refused".to_owned(), |e| e.to_string());
                return Err(AddaxException::new(
                    ErrorCode::ConnectError,
                    format!("Failed to connect to FTP server [{host}:{port}]: {detail}"),
                ));
            }
        };

        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));

        let read_stream = stream.try_clone().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConnectError,
                format!("Failed to clone FTP control socket [{host}:{port}]: {err}"),
                err,
            )
        })?;

        let mut client = Self {
            reader: BufReader::new(read_stream),
            writer: stream,
            peer_ip,
            timeout,
        };

        let greeting = client.read_reply().map_err(|err| {
            AddaxException::new(
                ErrorCode::ConnectError,
                format!("Failed to read FTP greeting from [{host}:{port}]: {err}"),
            )
        })?;

        if !greeting.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::ConnectError,
                format!(
                    "FTP server [{host}:{port}] rejected connection with code {}: {}",
                    greeting.code, greeting.message
                ),
            ));
        }

        Ok(client)
    }

    /// Reads a single-line or multi-line RFC 959 reply from the control connection.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] on EOF, malformed status code, or socket I/O failure.
    pub fn read_reply(&mut self) -> Result<FtpReply, AddaxException> {
        let first_line = self.read_control_line()?;
        let code = parse_reply_code(&first_line).ok_or_else(|| {
            AddaxException::new(
                ErrorCode::IoError,
                format!("Malformed FTP reply line: [{first_line}]"),
            )
        })?;

        let is_multiline = first_line.as_bytes().get(3) == Some(&b'-');
        if !is_multiline {
            let msg = first_line.get(4..).unwrap_or("").to_owned();
            return Ok(FtpReply { code, message: msg });
        }

        let mut lines = Vec::new();
        lines.push(first_line.get(4..).unwrap_or("").to_owned());

        loop {
            let next_line = self.read_control_line()?;
            if let Some(next_code) = parse_reply_code(&next_line)
                && next_code == code
                && next_line.as_bytes().get(3) != Some(&b'-')
            {
                lines.push(next_line.get(4..).unwrap_or("").to_owned());
                break;
            }
            lines.push(next_line);
        }

        Ok(FtpReply {
            code,
            message: lines.join("\n"),
        })
    }

    /// Sends a raw FTP command line (appending `\r\n`) and returns the server's [`FtpReply`].
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] on socket write/flush/read failure.
    pub fn send_command(&mut self, command: &str) -> Result<FtpReply, AddaxException> {
        write!(self.writer, "{command}\r\n").map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write FTP command: {err}"),
                err,
            )
        })?;
        self.writer.flush().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to flush FTP command: {err}"),
                err,
            )
        })?;
        self.read_reply()
    }

    /// Authenticates using `USER` and `PASS`.
    ///
    /// Fails closed with [`ErrorCode::LoginError`] on `530` or any non-2xx authentication reply.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::LoginError`] on rejected credentials or [`ErrorCode::IoError`] on
    /// transport error.
    pub fn login(&mut self, username: &str, password: &str) -> Result<(), AddaxException> {
        let user_reply = self.send_command(&format!("USER {username}"))?;
        if user_reply.is_positive_completion() {
            return Ok(());
        }
        if user_reply.code == 331 || user_reply.code == 332 {
            let pass_reply = self.send_command(&format!("PASS {password}"))?;
            if pass_reply.is_positive_completion() {
                return Ok(());
            }
            return Err(AddaxException::new(
                ErrorCode::LoginError,
                format!(
                    "FTP login failed for user [{username}] with code {}: {}",
                    pass_reply.code, pass_reply.message
                ),
            ));
        }

        Err(AddaxException::new(
            ErrorCode::LoginError,
            format!(
                "FTP USER [{username}] rejected with code {}: {}",
                user_reply.code, user_reply.message
            ),
        ))
    }

    /// Switches transfer representation to binary (`TYPE I`).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if the server rejects `TYPE I`.
    pub fn set_binary(&mut self) -> Result<(), AddaxException> {
        let reply = self.send_command("TYPE I")?;
        if !reply.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP TYPE I failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }
        Ok(())
    }

    /// Opens a passive data connection via `PASV`, falling back to `EPSV` if `PASV` is
    /// unavailable or rejected.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] if opening the data TCP connection fails, or
    /// [`ErrorCode::IoError`] if both `PASV` and `EPSV` fail protocol negotiation.
    pub fn enter_pasv(&mut self) -> Result<TcpStream, AddaxException> {
        let pasv_reply = self.send_command("PASV")?;
        let data_addr = if pasv_reply.code == 227 {
            let parsed = parse_pasv_addr(&pasv_reply.message)?;
            match parsed {
                SocketAddr::V4(v4) if v4.ip().is_unspecified() => {
                    SocketAddr::new(self.peer_ip, v4.port())
                }
                other => other,
            }
        } else {
            let epsv_reply = self.send_command("EPSV")?;
            if epsv_reply.code != 229 {
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "Both PASV (code {}) and EPSV (code {}) failed: {}",
                        pasv_reply.code, epsv_reply.code, epsv_reply.message
                    ),
                ));
            }
            let port = parse_epsv_port(&epsv_reply.message)?;
            SocketAddr::new(self.peer_ip, port)
        };

        let data_stream = TcpStream::connect_timeout(&data_addr, self.timeout).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::ConnectError,
                format!("Failed to open FTP passive data connection to [{data_addr}]: {err}"),
                err,
            )
        })?;
        let _ = data_stream.set_read_timeout(Some(self.timeout));
        let _ = data_stream.set_write_timeout(Some(self.timeout));
        Ok(data_stream)
    }

    /// Returns the server's current working directory via `PWD`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if `PWD` fails.
    pub fn pwd(&mut self) -> Result<String, AddaxException> {
        let reply = self.send_command("PWD")?;
        if reply.code != 257 && !reply.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!("FTP PWD failed with code {}: {}", reply.code, reply.message),
            ));
        }
        Ok(extract_pwd_path(&reply.message))
    }

    /// Changes the server's current working directory via `CWD`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if `CWD` is rejected.
    pub fn cwd(&mut self, dir: &str) -> Result<(), AddaxException> {
        let reply = self.send_command(&format!("CWD {dir}"))?;
        if !reply.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP CWD [{dir}] failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }
        Ok(())
    }

    /// Probes whether `dir` is an accessible directory via `CWD`, returning `Ok(true)` if
    /// accepted and `Ok(false)` if rejected with a 5xx response.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] on transport errors.
    pub fn try_cwd(&mut self, dir: &str) -> Result<bool, AddaxException> {
        let reply = self.send_command(&format!("CWD {dir}"))?;
        Ok(reply.is_positive_completion())
    }

    /// Recursively ensures `dir` exists on the FTP server via `MKD`, preserving the previous
    /// working directory afterward.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if directory creation fails.
    pub fn mkdir_all(&mut self, dir: &str) -> Result<(), AddaxException> {
        let trimmed = dir.trim();
        if trimmed.is_empty() || trimmed == "/" {
            return Ok(());
        }

        let orig_pwd = self.pwd().ok();
        let is_abs = trimmed.starts_with('/');
        let mut current = if is_abs {
            String::new()
        } else {
            String::from(".")
        };

        for segment in trimmed.split('/').filter(|s| !s.is_empty()) {
            if !is_abs && current == "." {
                current = segment.to_owned();
            } else {
                current.push('/');
                current.push_str(segment);
            }

            if self.try_cwd(&current)? {
                continue;
            }

            let mkd_reply = self.send_command(&format!("MKD {current}"))?;
            if !mkd_reply.is_positive_completion() && !self.try_cwd(&current)? {
                if let Some(prev) = orig_pwd {
                    let _ = self.try_cwd(&prev);
                }
                return Err(AddaxException::new(
                    ErrorCode::IoError,
                    format!(
                        "FTP MKD [{current}] failed with code {}: {}",
                        mkd_reply.code, mkd_reply.message
                    ),
                ));
            }
        }

        if let Some(prev) = orig_pwd {
            let _ = self.try_cwd(&prev);
        }
        Ok(())
    }

    /// Lists entry names in `path` via `NLST` over a passive data channel.
    ///
    /// Returns `Ok(Vec::new())` when the server responds with `450`/`550` indicating no matching
    /// entries.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::IoError`] on transfer failures.
    pub fn nlst(&mut self, path: &str) -> Result<Vec<String>, AddaxException> {
        let mut data_stream = self.enter_pasv()?;
        let cmd = if path.trim().is_empty() {
            "NLST".to_owned()
        } else {
            format!("NLST {path}")
        };
        let reply = self.send_command(&cmd)?;

        if reply.code == 450 || reply.code == 550 || reply.is_positive_completion() {
            drop(data_stream);
            return Ok(Vec::new());
        }
        if !reply.is_positive_preliminary() {
            drop(data_stream);
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP NLST [{path}] failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }

        let mut buf = Vec::new();
        data_stream.read_to_end(&mut buf).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to read NLST data for [{path}]: {err}"),
                err,
            )
        })?;
        drop(data_stream);

        let complete = self.read_reply()?;
        if !complete.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP NLST [{path}] completion failed with code {}: {}",
                    complete.code, complete.message
                ),
            ));
        }

        let text = String::from_utf8_lossy(&buf);
        let entries = text
            .lines()
            .map(|line| line.trim_end_matches('\r').trim())
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect();
        Ok(entries)
    }

    /// Downloads the complete contents of `remote_path` via `RETR`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::IoError`] on transfer failures.
    pub fn retr(&mut self, remote_path: &str) -> Result<Vec<u8>, AddaxException> {
        let mut data_stream = self.enter_pasv()?;
        let reply = self.send_command(&format!("RETR {remote_path}"))?;
        if !reply.is_positive_preliminary() {
            drop(data_stream);
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP RETR [{remote_path}] failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }

        let mut data = Vec::new();
        data_stream.read_to_end(&mut data).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to read RETR stream for [{remote_path}]: {err}"),
                err,
            )
        })?;
        drop(data_stream);

        let complete = self.read_reply()?;
        if !complete.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP RETR [{remote_path}] completion failed with code {}: {}",
                    complete.code, complete.message
                ),
            ));
        }

        Ok(data)
    }

    /// Uploads `data` to `remote_path` via `STOR` (creating or replacing the file).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::IoError`] on transfer failures.
    pub fn stor(&mut self, remote_path: &str, data: &[u8]) -> Result<(), AddaxException> {
        self.upload_with_command("STOR", remote_path, data)
    }

    /// Appends `data` to `remote_path` via `APPE` (creating the file if absent).
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::ConnectError`] or [`ErrorCode::IoError`] on transfer failures.
    pub fn appe(&mut self, remote_path: &str, data: &[u8]) -> Result<(), AddaxException> {
        self.upload_with_command("APPE", remote_path, data)
    }

    fn upload_with_command(
        &mut self,
        verb: &str,
        remote_path: &str,
        data: &[u8],
    ) -> Result<(), AddaxException> {
        let mut data_stream = self.enter_pasv()?;
        let reply = self.send_command(&format!("{verb} {remote_path}"))?;
        if !reply.is_positive_preliminary() {
            drop(data_stream);
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP {verb} [{remote_path}] failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }

        data_stream.write_all(data).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to write {verb} payload for [{remote_path}]: {err}"),
                err,
            )
        })?;
        data_stream.flush().map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to flush {verb} payload for [{remote_path}]: {err}"),
                err,
            )
        })?;
        let _ = data_stream.shutdown(Shutdown::Write);
        drop(data_stream);

        let complete = self.read_reply()?;
        if !complete.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP {verb} [{remote_path}] completion failed with code {}: {}",
                    complete.code, complete.message
                ),
            ));
        }

        Ok(())
    }

    /// Deletes `remote_path` on the server via `DELE`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if `DELE` is rejected.
    pub fn delete(&mut self, remote_path: &str) -> Result<(), AddaxException> {
        let reply = self.send_command(&format!("DELE {remote_path}"))?;
        if !reply.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP DELE [{remote_path}] failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }
        Ok(())
    }

    /// Gracefully terminates the FTP session via `QUIT`.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorCode::IoError`] if sending `QUIT` or reading the reply fails.
    pub fn quit(&mut self) -> Result<(), AddaxException> {
        let reply = self.send_command("QUIT")?;
        if !reply.is_positive_completion() {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                format!(
                    "FTP QUIT failed with code {}: {}",
                    reply.code, reply.message
                ),
            ));
        }
        Ok(())
    }

    fn read_control_line(&mut self) -> Result<String, AddaxException> {
        let mut raw = Vec::new();
        let n = self.reader.read_until(b'\n', &mut raw).map_err(|err| {
            AddaxException::with_cause(
                ErrorCode::IoError,
                format!("Failed to read FTP control reply: {err}"),
                err,
            )
        })?;
        if n == 0 {
            return Err(AddaxException::new(
                ErrorCode::IoError,
                "Unexpected EOF while reading FTP control reply",
            ));
        }
        while raw.last().is_some_and(|&b| b == b'\n' || b == b'\r') {
            raw.pop();
        }
        Ok(String::from_utf8_lossy(&raw).into_owned())
    }
}

fn parse_reply_code(line: &str) -> Option<u16> {
    let bytes = line.as_bytes();
    if bytes.len() < 3
        || !bytes[0].is_ascii_digit()
        || !bytes[1].is_ascii_digit()
        || !bytes[2].is_ascii_digit()
    {
        return None;
    }
    line.get(..3)?.parse::<u16>().ok()
}

fn extract_pwd_path(reply_msg: &str) -> String {
    if let Some(first_quote) = reply_msg.find('"') {
        let rest = &reply_msg[first_quote + 1..];
        let mut out = String::new();
        let mut chars = rest.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    let _ = chars.next();
                    out.push('"');
                } else {
                    return out;
                }
            } else {
                out.push(ch);
            }
        }
        return out;
    }
    reply_msg
        .split_whitespace()
        .next()
        .unwrap_or("/")
        .to_owned()
}
