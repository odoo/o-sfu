//! Throwaway: a TURN listener that only answers Allocate, to see whether a browser gathers
//! the invented relay candidate. Run by hand, see `turn_probe_listener`.

use std::{
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

use is::stun::StunMessage;
use o_sfu_rfc::turn_framing::{TurnFrame, TurnFrameDecoder};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};

use crate::engine::media_transport::rtc::turn_allocation::{TurnAction, TurnAllocation};

const STUN_HEADER_LEN: usize = 20;
const MAGIC_COOKIE: u32 = 0x2112_A442;

fn read_u16(bytes: &[u8]) -> Option<u16> {
    Some(u16::from_be_bytes(bytes.get(..2)?.try_into().ok()?))
}

fn read_u32(bytes: &[u8]) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(..4)?.try_into().ok()?))
}

fn decode_xor_address(value: &[u8], transaction_id: &[u8]) -> Option<String> {
    let family = *value.get(1)?;
    let port = read_u16(value.get(2..)?)? ^ ((MAGIC_COOKIE >> 16) as u16);

    match family {
        0x01 => {
            let address = value.get(4..8)?;
            let cookie = MAGIC_COOKIE.to_be_bytes();
            let decoded = [
                address[0] ^ cookie[0],
                address[1] ^ cookie[1],
                address[2] ^ cookie[2],
                address[3] ^ cookie[3],
            ];

            Some(format!("{}:{port}", Ipv4Addr::from(decoded)))
        }
        0x02 => {
            let address = value.get(4..20)?;
            let cookie = MAGIC_COOKIE.to_be_bytes();
            let mut mask = [0u8; 16];
            mask[..4].copy_from_slice(&cookie);
            mask[4..].copy_from_slice(transaction_id.get(..12)?);

            let decoded: [u8; 16] = std::array::from_fn(|i| address[i] ^ mask[i]);

            Some(format!("[{}]:{port}", Ipv6Addr::from(decoded)))
        }
        _ => None,
    }
}

fn log_attributes(client: SocketAddr, direction: &str, bytes: &[u8]) {
    let Some(header) = bytes.get(..STUN_HEADER_LEN) else {
        eprintln!("[{client}] {direction} malformed STUN: header too short");
        return;
    };

    let Some(message_len) = read_u16(&header[2..]) else {
        return;
    };

    let Some(transaction_id) = header.get(8..20) else {
        return;
    };

    let Some(body) = bytes.get(STUN_HEADER_LEN..STUN_HEADER_LEN + message_len as usize) else {
        eprintln!("[{client}] {direction} malformed STUN: incomplete message body");
        return;
    };

    let mut offset = 0;

    while offset + 4 <= body.len() {
        let Some(attr_type) = read_u16(&body[offset..]) else {
            break;
        };
        let Some(attr_len) = read_u16(&body[offset + 2..]) else {
            break;
        };

        let value_start = offset + 4;
        let value_end = value_start + attr_len as usize;
        let Some(value) = body.get(value_start..value_end) else {
            eprintln!("[{client}] {direction} malformed STUN attribute");
            return;
        };

        let text = || String::from_utf8_lossy(value);

        match attr_type {
            0x0006 => eprintln!("[{client}] {direction}   USERNAME = {:?}", text()),
            0x0014 => eprintln!("[{client}] {direction}   REALM = {:?}", text()),
            0x0015 => eprintln!("[{client}] {direction}   NONCE = {:?}", text()),
            0x000D => {
                if let Some(lifetime) = read_u32(value) {
                    eprintln!("[{client}] {direction}   LIFETIME = {lifetime}s");
                }
            }
            0x0019 => {
                if let Some(protocol) = value.first() {
                    let name = match protocol {
                        6 => "TCP",
                        17 => "UDP",
                        _ => "unknown",
                    };
                    eprintln!("[{client}] {direction}   REQUESTED-TRANSPORT = {name} ({protocol})");
                }
            }
            0x0020 | 0x0016 => {
                let name = if attr_type == 0x0020 {
                    "XOR-MAPPED-ADDRESS"
                } else {
                    "XOR-RELAYED-ADDRESS"
                };

                match decode_xor_address(value, transaction_id) {
                    Some(address) => {
                        eprintln!("[{client}] {direction}   {name} = {address}");
                    }
                    None => {
                        eprintln!("[{client}] {direction}   {name} = <invalid address>");
                    }
                }
            }
            0x0009 => {
                if value.len() >= 4 {
                    let class = value[2] & 0x07;
                    let number = value[3];
                    let code = u16::from(class) * 100 + u16::from(number);
                    let reason = String::from_utf8_lossy(&value[4..]);

                    eprintln!("[{client}] {direction}   ERROR-CODE = {code} {reason}");
                }
            }
            0x0008 => eprintln!(
                "[{client}] {direction}   MESSAGE-INTEGRITY = present ({} bytes)",
                value.len()
            ),
            0x001C => eprintln!(
                "[{client}] {direction}   MESSAGE-INTEGRITY-SHA256 = present ({} bytes)",
                value.len()
            ),
            0x8028 => eprintln!("[{client}] {direction}   FINGERPRINT = present"),
            0x000C => eprintln!(
                "[{client}] {direction}   CHANNEL-NUMBER = {:?}",
                read_u16(value)
            ),
            0x0012 => eprintln!(
                "[{client}] {direction}   XOR-PEER-ADDRESS = {}",
                decode_xor_address(value, transaction_id)
                    .unwrap_or_else(|| "<invalid address>".to_owned())
            ),
            _ => eprintln!(
                "[{client}] {direction}   ATTRIBUTE 0x{attr_type:04x} ({} bytes)",
                value.len()
            ),
        }

        // STUN attributes are padded to a 32-bit boundary.
        offset = value_start + (attr_len as usize).div_ceil(4) * 4;
    }
}

fn log_stun(direction: &str, client: SocketAddr, bytes: &[u8]) {
    match StunMessage::parse(bytes) {
        Ok(message) => {
            eprintln!(
                "[{client}] {direction} STUN {:?} / {:?}, transaction={}, len={}",
                message.method(),
                message.class(),
                bytes
                    .get(8..20)
                    .unwrap_or_default()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
                bytes.len(),
            );
            log_attributes(client, direction, bytes);
        }
        Err(error) => {
            eprintln!(
                "[{client}] {direction} invalid STUN ({} bytes): {error}",
                bytes.len()
            );
        }
    }
}

async fn serve(stream: TcpStream, client_addr: SocketAddr, relayed_addr: SocketAddr) {
    let mut allocation = TurnAllocation::new(relayed_addr, client_addr, "r", "u", "p");
    let mut decoder = TurnFrameDecoder::new();
    let (reader, mut writer) = stream.into_split();

    loop {
        if reader.readable().await.is_err() {
            return;
        }

        match decoder.feed_with(|buf| reader.try_read(buf)) {
            Ok(0) => {
                eprintln!("[{client_addr}] closed by peer");
                return;
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => {
                eprintln!("[{client_addr}] read error: {e}");
                return;
            }
        }

        while let Some(frame) = decoder.next() {
            match frame {
                Ok(TurnFrame::Stun(bytes)) => {
                    log_stun("<-", client_addr, &bytes);

                    match allocation.handle_stun_request(&bytes) {
                        Ok(TurnAction::Reply {
                            bytes,
                            new_lifetime,
                            should_close,
                        }) => {
                            log_stun("->", client_addr, &bytes);

                            if let Err(e) = writer.write_all(&bytes).await {
                                eprintln!("[{client_addr}] reply write error: {e}");
                                return;
                            }

                            if let Some(lifetime) = new_lifetime {
                                eprintln!(
                                    "[{client_addr}] allocation lifetime updated: {lifetime}s"
                                );
                            }

                            if should_close {
                                eprintln!("[{client_addr}] closing connection");
                                return;
                            }
                        }

                        Ok(TurnAction::ForwardPacket(packet)) => {
                            eprintln!("[{client_addr}] forwarding packet ({} bytes)", packet.len());

                            // The probe has no SFU packet loop, so it only logs this action.
                        }

                        Ok(TurnAction::Ignore) => {
                            eprintln!("[{client_addr}] STUN message ignored");
                        }

                        Err(e) => {
                            eprintln!("[{client_addr}] TURN request error: {e}");
                            return;
                        }
                    }
                }

                Ok(TurnFrame::ChannelData(bytes)) => {
                    eprintln!(
                        "[{client_addr}] received ChannelData ({} bytes)",
                        bytes.len()
                    );

                    // ChannelData handling can be added when ChannelBind is implemented.
                }

                Err(e) => {
                    eprintln!("[{client_addr}] framing error: {e}");
                    return;
                }
            }
        }
    }
}

#[tokio::test]
#[ignore = "manual: needs a browser, see TURN_PROBE_PORT and TURN_PROBE_SECS"]
async fn turn_probe_listener() {
    let port: u16 = std::env::var("TURN_PROBE_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(3479);

    let secs: u64 = std::env::var("TURN_PROBE_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))
        .await
        .expect("bind");

    eprintln!("listening on 127.0.0.1:{port} for {secs}s");

    let accept = async {
        let mut n: u16 = 0;

        loop {
            let Ok((stream, peer)) = listener.accept().await else {
                continue;
            };

            n += 1;

            let relayed_addr =
                SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 50_000 + n));

            eprintln!("[{peer}] accepted, relayed addr {relayed_addr}");
            tokio::spawn(serve(stream, peer, relayed_addr));
        }
    };

    let _ = tokio::time::timeout(Duration::from_secs(secs), accept).await;
}
