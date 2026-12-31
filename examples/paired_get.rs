// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Compare warm whole-object HTTP GET latency with one outstanding request.
//!
//! Run `cargo run --release --example paired_get -- /bucket/key FILE A B [C]`.
//! Supply two or three distinct numeric loopback socket addresses. Seed each
//! service with the same publicly readable object beforehand. FILE contains
//! its expected payload. The client only reads. It expects HTTP/1.1 with a
//! content length and keep-alive. Redirect stdout to save the per-block CSV.
//!
//! Every endpoint appears in each position equally often. Each visit uses a
//! fresh socket with ten warmups and 200 timed requests. Durations include
//! writing the GET and reading the full body. Validation precedes the next
//! request and is outside the timed interval. Compare matching block numbers.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};

const HEADER_LIMIT: u64 = 32 * 1024;
const TIMEOUT: Duration = Duration::from_secs(15);

fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

fn read_head(reader: &mut impl BufRead, line: &mut String, expected: usize) -> io::Result<()> {
    let mut bounded = reader.take(HEADER_LIMIT);
    let mut length = None;
    let mut status = true;
    loop {
        line.clear();
        bounded.read_line(line)?;
        let value = line
            .strip_suffix("\r\n")
            .ok_or_else(|| invalid("missing or oversized response header"))?;
        if status {
            if !value.starts_with("HTTP/1.1 200 ") {
                return Err(invalid("expected HTTP/1.1 200"));
            }
            status = false;
        } else if value.is_empty() {
            return if length == Some(expected) {
                Ok(())
            } else {
                Err(invalid("unexpected content length"))
            };
        } else {
            let (key, field) = value
                .split_once(':')
                .ok_or_else(|| invalid("malformed header"))?;
            if key.eq_ignore_ascii_case("transfer-encoding") {
                return Err(invalid("expected a fixed-length response"));
            }
            if key.eq_ignore_ascii_case("content-length") {
                if length.is_some() {
                    return Err(invalid("duplicate content length"));
                }
                length = Some(
                    field
                        .trim()
                        .parse::<usize>()
                        .map_err(|_| invalid("invalid length"))?,
                );
            }
        }
    }
}

fn visit(address: SocketAddr, path: &str, expected: &[u8]) -> io::Result<(u128, u128)> {
    let socket = TcpStream::connect_timeout(&address, TIMEOUT)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    socket.set_nodelay(true)?;
    let mut reader = BufReader::new(socket);
    let request =
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n");
    let mut body = vec![0; expected.len()];
    let mut line = String::new();
    let mut samples = Vec::with_capacity(200);
    for iteration in 0..210 {
        let start = Instant::now();
        reader.get_mut().write_all(request.as_bytes())?;
        read_head(&mut reader, &mut line, body.len())?;
        reader.read_exact(&mut body)?;
        let elapsed = start.elapsed().as_nanos();
        if body != expected {
            return Err(invalid("GET payload mismatch"));
        }
        if iteration >= 10 {
            samples.push(elapsed);
        }
    }
    samples.sort_unstable();
    Ok((samples[99], samples[189]))
}

fn orders(count: usize) -> &'static [&'static [usize]] {
    match count {
        2 => &[&[0, 1], &[1, 0]],
        3 => &[
            &[0, 1, 2],
            &[1, 2, 0],
            &[2, 0, 1],
            &[1, 0, 2],
            &[0, 2, 1],
            &[2, 1, 0],
        ],
        _ => &[],
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if !(4..=5).contains(&args.len()) {
        return Err("usage: paired_get /bucket/key FILE ADDRESS ADDRESS [ADDRESS]".into());
    }
    let path = &args[0];
    if !path.starts_with('/') || !path.bytes().all(|c| c.is_ascii_graphic()) {
        return Err("expected an encoded HTTP path".into());
    }
    let mut endpoints = Vec::new();
    for value in &args[2..] {
        let address: SocketAddr = value.parse()?;
        if !address.ip().is_loopback() || endpoints.contains(&address) {
            return Err("expected distinct loopback addresses".into());
        }
        endpoints.push(address);
    }
    let expected = std::fs::read(&args[1])?;
    println!("block,position,address,p50_ns,p95_ns");
    for (block, order) in orders(endpoints.len()).iter().cycle().take(60).enumerate() {
        for (position, &index) in order.iter().enumerate() {
            let address = endpoints[index];
            let (p50, p95) = visit(address, path, &expected)
                .map_err(|e| io::Error::new(e.kind(), format!("{address} block {block}: {e}")))?;
            println!("{block},{position},{address},{p50},{p95}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_length_only_and_body_stays_unread() {
        let mut input = &b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc"[..];
        read_head(&mut input, &mut String::new(), 3).unwrap();
        assert_eq!(input, b"abc");
        for head in [
            "HTTP/1.1 206 Partial Content\r\nContent-Length: 3\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\ncontent-length: 3\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 3\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n",
        ] {
            assert!(read_head(&mut head.as_bytes(), &mut String::new(), 3).is_err());
        }
    }

    #[test]
    fn each_block_visits_every_endpoint_and_balances_positions() {
        for n in [2, 3] {
            let mut counts = vec![vec![0; n]; n];
            for order in orders(n).iter().cycle().take(60) {
                let mut sorted = order.to_vec();
                sorted.sort_unstable();
                assert_eq!(sorted, (0..n).collect::<Vec<_>>());
                for (position, &index) in order.iter().enumerate() {
                    counts[position][index] += 1;
                }
            }
            assert_eq!(counts, vec![vec![60 / n; n]; n]);
        }
    }
}
