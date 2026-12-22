use pgvx::error::PgvxError;
use pgvx::pgwire::{
    CANCEL_REQUEST_CODE, InitialPacket, MAX_STARTUP_BYTES, PROTOCOL_VERSION_3, SSL_REQUEST_CODE,
    StartupMessage, encode_startup_message, extract_and_strip_branch, parse_initial_packet,
};

fn build_raw_startup(version: u32, body: &[u8]) -> Vec<u8> {
    let total_len = (8 + body.len()) as u32;
    let mut buf = Vec::with_capacity(total_len as usize);
    buf.extend_from_slice(&total_len.to_be_bytes());
    buf.extend_from_slice(&version.to_be_bytes());
    buf.extend_from_slice(body);
    buf
}

#[test]
fn test_parse_ssl_request() {
    let mut buf = Vec::new();
    buf.extend_from_slice(&8u32.to_be_bytes());
    buf.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());

    let pkt = parse_initial_packet(&buf).expect("valid SSLRequest should parse");
    assert_eq!(pkt, InitialPacket::SslRequest);
}

#[test]
fn test_parse_cancel_request() {
    let mut buf = Vec::new();
    buf.extend_from_slice(&16u32.to_be_bytes());
    buf.extend_from_slice(&CANCEL_REQUEST_CODE.to_be_bytes());
    buf.extend_from_slice(&42i32.to_be_bytes());
    buf.extend_from_slice(&99i32.to_be_bytes());

    let pkt = parse_initial_packet(&buf).expect("valid CancelRequest should parse");
    assert_eq!(
        pkt,
        InitialPacket::CancelRequest {
            pid: 42,
            secret: 99,
        }
    );
}

#[test]
fn test_extract_branch_from_user_dot_notation() {
    let msg = StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![
            ("user".to_string(), "postgres.feat-idx".to_string()),
            ("database".to_string(), "app".to_string()),
        ],
    };

    let (branch, stripped) = extract_and_strip_branch(&msg);
    assert_eq!(branch, "feat-idx");
    assert_eq!(stripped.protocol_version, PROTOCOL_VERSION_3);
    assert_eq!(
        stripped.params,
        vec![
            ("user".to_string(), "postgres".to_string()),
            ("database".to_string(), "app".to_string()),
        ]
    );
}

#[test]
fn test_extract_branch_from_options_and_default_main() {
    let with_options = StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![
            ("user".to_string(), "postgres".to_string()),
            (
                "options".to_string(),
                "-c branch=exp1 -c work_mem=64MB".to_string(),
            ),
        ],
    };
    let (branch, stripped) = extract_and_strip_branch(&with_options);
    assert_eq!(branch, "exp1");
    assert_eq!(
        stripped.params,
        vec![
            ("user".to_string(), "postgres".to_string()),
            ("options".to_string(), "-c work_mem=64MB".to_string()),
        ]
    );

    let with_long_flag = StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![
            ("user".to_string(), "postgres".to_string()),
            ("options".to_string(), "--branch=exp2".to_string()),
        ],
    };
    let (branch2, stripped2) = extract_and_strip_branch(&with_long_flag);
    assert_eq!(branch2, "exp2");
    assert_eq!(
        stripped2.params,
        vec![("user".to_string(), "postgres".to_string())]
    );

    let plain = StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![("user".to_string(), "postgres".to_string())],
    };
    let (default_branch, unchanged) = extract_and_strip_branch(&plain);
    assert_eq!(default_branch, "main");
    assert_eq!(unchanged, plain);
}

#[test]
fn test_encode_roundtrip_startup_message() {
    let msg = StartupMessage {
        protocol_version: PROTOCOL_VERSION_3,
        params: vec![
            ("user".to_string(), "postgres".to_string()),
            ("database".to_string(), "virtax".to_string()),
            ("application_name".to_string(), "psql".to_string()),
        ],
    };

    let encoded = encode_startup_message(&msg);
    let declared_len = u32::from_be_bytes(encoded[0..4].try_into().unwrap()) as usize;
    assert_eq!(declared_len, encoded.len());

    let parsed = parse_initial_packet(&encoded).expect("roundtrip startup packet should parse");
    assert_eq!(parsed, InitialPacket::Startup(msg));
}

#[test]
fn test_malformed_and_oversized_startup_packets_rejected() {
    // Empty slice
    assert!(matches!(
        parse_initial_packet(&[]),
        Err(PgvxError::WireProtocol(_))
    ));

    // Length < 8 (4 bytes header, or declared length = 7)
    assert!(matches!(
        parse_initial_packet(&[0, 0, 0, 7, 0, 3, 0, 0]),
        Err(PgvxError::WireProtocol(_))
    ));
    assert!(matches!(
        parse_initial_packet(&[0, 0, 0, 4, 0, 3, 0]),
        Err(PgvxError::WireProtocol(_))
    ));

    // Length > MAX_STARTUP_BYTES
    let oversized_len = (MAX_STARTUP_BYTES as u32) + 1;
    let mut oversized_buf = vec![0u8; MAX_STARTUP_BYTES + 1];
    oversized_buf[0..4].copy_from_slice(&oversized_len.to_be_bytes());
    oversized_buf[4..8].copy_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
    assert!(matches!(
        parse_initial_packet(&oversized_buf),
        Err(PgvxError::WireProtocol(_))
    ));

    // Declared length != buf.len()
    let mut mismatch = build_raw_startup(PROTOCOL_VERSION_3, b"user\0postgres\0\0");
    mismatch[3] -= 1;
    assert!(matches!(
        parse_initial_packet(&mismatch),
        Err(PgvxError::WireProtocol(_))
    ));

    // Missing trailing null terminator (only value's NUL, missing packet-terminating NUL)
    let missing_trailing_nul = build_raw_startup(PROTOCOL_VERSION_3, b"user\0postgres\0");
    assert!(matches!(
        parse_initial_packet(&missing_trailing_nul),
        Err(PgvxError::WireProtocol(_))
    ));

    // Missing any null terminator at all
    let missing_all_nul = build_raw_startup(PROTOCOL_VERSION_3, b"user\0postgres");
    assert!(matches!(
        parse_initial_packet(&missing_all_nul),
        Err(PgvxError::WireProtocol(_))
    ));

    // Odd number of key/value strings (key "database" with no value before terminating NUL)
    let odd_kv = build_raw_startup(PROTOCOL_VERSION_3, b"user\0postgres\0database\0\0");
    assert!(matches!(
        parse_initial_packet(&odd_kv),
        Err(PgvxError::WireProtocol(_))
    ));

    // Wrong CancelRequest length (12 bytes instead of 16)
    let mut bad_cancel = Vec::new();
    bad_cancel.extend_from_slice(&12u32.to_be_bytes());
    bad_cancel.extend_from_slice(&CANCEL_REQUEST_CODE.to_be_bytes());
    bad_cancel.extend_from_slice(&42i32.to_be_bytes());
    assert!(matches!(
        parse_initial_packet(&bad_cancel),
        Err(PgvxError::WireProtocol(_))
    ));

    // Wrong SSLRequest length (12 bytes instead of 8)
    let mut bad_ssl = Vec::new();
    bad_ssl.extend_from_slice(&12u32.to_be_bytes());
    bad_ssl.extend_from_slice(&SSL_REQUEST_CODE.to_be_bytes());
    bad_ssl.extend_from_slice(&0u32.to_be_bytes());
    assert!(matches!(
        parse_initial_packet(&bad_ssl),
        Err(PgvxError::WireProtocol(_))
    ));

    // Unknown protocol code
    let unknown_proto = build_raw_startup(0xDEAD_BEEF, b"\0");
    assert!(matches!(
        parse_initial_packet(&unknown_proto),
        Err(PgvxError::WireProtocol(_))
    ));

    // Trailing bytes after startup terminator
    let trailing = build_raw_startup(PROTOCOL_VERSION_3, b"user\0postgres\0\0extra\0");
    assert!(matches!(
        parse_initial_packet(&trailing),
        Err(PgvxError::WireProtocol(_))
    ));
}
