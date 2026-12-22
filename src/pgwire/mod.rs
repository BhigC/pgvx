use crate::error::PgvxError;

pub mod proxy;

/// Maximum permitted length in bytes for an initial Postgres startup/control packet.
pub const MAX_STARTUP_BYTES: usize = 10_000;

/// Postgres frontend/backend protocol version 3.0 (`3 << 16`).
pub const PROTOCOL_VERSION_3: u32 = 196_608;

/// Postgres SSLRequest code (`80877103`).
pub const SSL_REQUEST_CODE: u32 = 80_877_103;

/// Postgres CancelRequest code (`80877102`).
pub const CANCEL_REQUEST_CODE: u32 = 80_877_102;

/// Parsed Postgres v3 `StartupMessage` containing the protocol version and key/value parameters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupMessage {
    pub protocol_version: u32,
    pub params: Vec<(String, String)>,
}

/// First packet sent by a Postgres client on a new TCP connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InitialPacket {
    SslRequest,
    CancelRequest { pid: i32, secret: i32 },
    Startup(StartupMessage),
}

fn read_be_u32(slice: &[u8]) -> Result<u32, PgvxError> {
    let bytes: [u8; 4] = slice
        .try_into()
        .map_err(|_| PgvxError::WireProtocol("expected 4-byte unsigned integer".to_string()))?;
    Ok(u32::from_be_bytes(bytes))
}

fn read_be_i32(slice: &[u8]) -> Result<i32, PgvxError> {
    let bytes: [u8; 4] = slice
        .try_into()
        .map_err(|_| PgvxError::WireProtocol("expected 4-byte signed integer".to_string()))?;
    Ok(i32::from_be_bytes(bytes))
}

fn read_c_string(slice: &[u8], label: &str) -> Result<(String, usize), PgvxError> {
    let nul_pos = slice.iter().position(|&b| b == 0).ok_or_else(|| {
        PgvxError::WireProtocol(format!("missing null terminator in startup {label}"))
    })?;
    let raw = slice
        .get(..nul_pos)
        .ok_or_else(|| PgvxError::WireProtocol(format!("invalid slice for startup {label}")))?;
    let s = std::str::from_utf8(raw)
        .map_err(|e| PgvxError::WireProtocol(format!("invalid UTF-8 in startup {label}: {e}")))?
        .to_owned();
    Ok((s, nul_pos + 1))
}

fn parse_startup_params(body: &[u8]) -> Result<Vec<(String, String)>, PgvxError> {
    let mut pos = 0usize;
    let mut params = Vec::new();

    loop {
        let rest = body
            .get(pos..)
            .ok_or_else(|| PgvxError::WireProtocol("unexpected end of startup message".into()))?;
        let (key, key_consumed) = read_c_string(rest, "parameter key")?;
        pos += key_consumed;

        if key.is_empty() {
            if pos != body.len() {
                return Err(PgvxError::WireProtocol(
                    "trailing bytes after startup message terminator".to_string(),
                ));
            }
            break;
        }

        let rest_val = body.get(pos..).ok_or_else(|| {
            PgvxError::WireProtocol("missing value for startup parameter".to_string())
        })?;
        let (val, val_consumed) = read_c_string(rest_val, "parameter value")?;
        pos += val_consumed;

        params.push((key, val));
    }

    Ok(params)
}

/// Parses a complete, bounds-checked initial Postgres wire protocol packet (`SSLRequest`,
/// `CancelRequest`, or `StartupMessage`).
pub fn parse_initial_packet(buf: &[u8]) -> Result<InitialPacket, PgvxError> {
    if buf.len() < 8 {
        return Err(PgvxError::WireProtocol(format!(
            "initial packet too short: {} bytes (minimum 8)",
            buf.len()
        )));
    }
    if buf.len() > MAX_STARTUP_BYTES {
        return Err(PgvxError::WireProtocol(format!(
            "initial packet exceeds maximum of {MAX_STARTUP_BYTES} bytes: {} bytes",
            buf.len()
        )));
    }

    let len_slice = buf
        .get(0..4)
        .ok_or_else(|| PgvxError::WireProtocol("missing packet length".to_string()))?;
    let declared_len = read_be_u32(len_slice)? as usize;

    if !(8..=MAX_STARTUP_BYTES).contains(&declared_len) {
        return Err(PgvxError::WireProtocol(format!(
            "declared packet length {declared_len} out of bounds [8, {MAX_STARTUP_BYTES}]"
        )));
    }
    if declared_len != buf.len() {
        return Err(PgvxError::WireProtocol(format!(
            "declared packet length {declared_len} does not match buffer length {}",
            buf.len()
        )));
    }

    let code_slice = buf
        .get(4..8)
        .ok_or_else(|| PgvxError::WireProtocol("missing protocol code".to_string()))?;
    let code = read_be_u32(code_slice)?;

    match code {
        SSL_REQUEST_CODE => {
            if declared_len != 8 {
                return Err(PgvxError::WireProtocol(format!(
                    "SSLRequest must be 8 bytes, got {declared_len}"
                )));
            }
            Ok(InitialPacket::SslRequest)
        }
        CANCEL_REQUEST_CODE => {
            if declared_len != 16 {
                return Err(PgvxError::WireProtocol(format!(
                    "CancelRequest must be 16 bytes, got {declared_len}"
                )));
            }
            let pid_slice = buf
                .get(8..12)
                .ok_or_else(|| PgvxError::WireProtocol("missing CancelRequest pid".to_string()))?;
            let secret_slice = buf.get(12..16).ok_or_else(|| {
                PgvxError::WireProtocol("missing CancelRequest secret".to_string())
            })?;
            Ok(InitialPacket::CancelRequest {
                pid: read_be_i32(pid_slice)?,
                secret: read_be_i32(secret_slice)?,
            })
        }
        PROTOCOL_VERSION_3 => {
            let body = buf
                .get(8..)
                .ok_or_else(|| PgvxError::WireProtocol("missing startup body".to_string()))?;
            let params = parse_startup_params(body)?;
            Ok(InitialPacket::Startup(StartupMessage {
                protocol_version: PROTOCOL_VERSION_3,
                params,
            }))
        }
        _ => Err(PgvxError::WireProtocol(format!(
            "unknown initial packet code: {code}"
        ))),
    }
}

fn strip_branch_from_options(options: &str) -> (Option<String>, String) {
    let mut found_branch: Option<String> = None;
    let mut remaining: Vec<&str> = Vec::new();
    let mut tokens = options.split_whitespace().peekable();

    while let Some(token) = tokens.next() {
        if token == "-c" {
            if let Some(&next) = tokens.peek()
                && let Some(branch) = next.strip_prefix("branch=")
            {
                if found_branch.is_none() {
                    found_branch = Some(branch.to_string());
                }
                tokens.next();
                continue;
            }
            remaining.push(token);
        } else if let Some(branch) = token
            .strip_prefix("--branch=")
            .or_else(|| token.strip_prefix("-cbranch="))
        {
            if found_branch.is_none() {
                found_branch = Some(branch.to_string());
            }
        } else {
            remaining.push(token);
        }
    }

    (found_branch, remaining.join(" "))
}

/// Extracts the target branch name from a `StartupMessage` and returns a rewritten copy
/// with the branch token stripped so upstream Postgres receives valid role and option values.
///
/// Precedence:
/// 1. `user.<branch>` in the `user` parameter
/// 2. `-c branch=<name>` or `--branch=<name>` in the `options` parameter
/// 3. Defaults to `"main"`
pub fn extract_and_strip_branch(msg: &StartupMessage) -> (String, StartupMessage) {
    let mut branch_from_user: Option<String> = None;
    let mut branch_from_options: Option<String> = None;
    let mut new_params = Vec::with_capacity(msg.params.len());

    for (key, val) in &msg.params {
        if key == "user" {
            if let Some((role, branch)) = val.rsplit_once('.') {
                if branch_from_user.is_none() {
                    branch_from_user = Some(branch.to_string());
                }
                new_params.push((key.clone(), role.to_string()));
            } else {
                new_params.push((key.clone(), val.clone()));
            }
        } else if key == "options" {
            let (extracted, cleaned) = strip_branch_from_options(val);
            if let Some(branch) = extracted {
                if branch_from_options.is_none() {
                    branch_from_options = Some(branch);
                }
                if !cleaned.is_empty() {
                    new_params.push((key.clone(), cleaned));
                }
            } else {
                new_params.push((key.clone(), val.clone()));
            }
        } else {
            new_params.push((key.clone(), val.clone()));
        }
    }

    let branch = branch_from_user
        .or(branch_from_options)
        .unwrap_or_else(|| "main".to_string());

    (
        branch,
        StartupMessage {
            protocol_version: msg.protocol_version,
            params: new_params,
        },
    )
}

/// Encodes a `StartupMessage` into Postgres v3 wire format (`length || version || kv...\0 || \0`).
pub fn encode_startup_message(msg: &StartupMessage) -> Vec<u8> {
    let params_bytes: usize = msg
        .params
        .iter()
        .map(|(k, v)| k.len() + 1 + v.len() + 1)
        .sum();
    let total_len = 8 + params_bytes + 1;

    let mut buf = Vec::with_capacity(total_len);
    buf.extend_from_slice(&(total_len as u32).to_be_bytes());
    buf.extend_from_slice(&msg.protocol_version.to_be_bytes());
    for (k, v) in &msg.params {
        buf.extend_from_slice(k.as_bytes());
        buf.push(0);
        buf.extend_from_slice(v.as_bytes());
        buf.push(0);
    }
    buf.push(0);
    buf
}
