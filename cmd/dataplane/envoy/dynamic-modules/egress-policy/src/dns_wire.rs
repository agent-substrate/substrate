// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! DNS wire format and RFC 8484 request helpers for the DoH filter.
//!
//! Only what the filter needs: recognise a DoH GET, decode the query, read
//! its single question, and build the two responses the filter synthesises
//! (NXDOMAIN for a blocked name, SERVFAIL for a failed lookup). Answers to
//! allowed names are the upstream resolver's bytes and are never rebuilt here.

/// Path of a DoH request (RFC 8484).
pub const DOH_PATH: &[u8] = b"/dns-query";

/// Media type of a DNS message carried over HTTP (RFC 8484 section 6).
pub const DOH_MEDIA_TYPE: &[u8] = b"application/dns-message";

/// Size of the fixed DNS header.
pub const HEADER_LEN: usize = 12;

/// Longest encoded name (RFC 1035 section 2.3.4).
const MAX_NAME_LEN: usize = 255;

const TYPE_SOA: u16 = 6;
const TYPE_OPT: u16 = 41;
const CLASS_IN: u16 = 1;

const RCODE_SERVFAIL: u8 = 2;
const RCODE_NXDOMAIN: u8 = 3;

/// UDP payload size advertised in the OPT record of a synthesised response.
const EDNS_UDP_SIZE: u16 = 1232;

/// Extended DNS Error "Blocked" (RFC 8914 section 4.16).
const EDE_BLOCKED: u16 = 15;

/// The question of a DNS query, and what the filter needs to answer it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
  /// The queried name as dot-separated labels with no trailing dot, in the
  /// case the client sent. `None` when the name cannot be written that way
  /// without ambiguity (a label contains a dot or a non-ASCII byte); such a
  /// name never matches a policy.
  pub name: Option<String>,
  /// Offset one past the question section.
  pub question_end: usize,
  /// Whether the query carries an EDNS OPT record.
  pub has_opt: bool,
}

/// Reports whether `path` (the `:path` header) addresses the DoH endpoint.
pub fn is_doh_path(path: &[u8]) -> bool {
  match path.strip_prefix(DOH_PATH) {
    Some(rest) => rest.is_empty() || rest[0] == b'?',
    None => false,
  }
}

/// Returns the value of the first `dns` query parameter in `path`.
pub fn dns_param(path: &[u8]) -> Option<&[u8]> {
  let at = path.iter().position(|&b| b == b'?')?;
  path[at + 1 ..]
    .split(|&b| b == b'&')
    .find_map(|pair| pair.strip_prefix(b"dns="))
}

/// Decodes base64url (RFC 4648 section 5). RFC 8484 sends it unpadded;
/// trailing padding is accepted.
pub fn decode_base64url(input: &[u8]) -> Option<Vec<u8>> {
  let mut input = input;
  for _ in 0 .. 2 {
    if let Some(rest) = input.strip_suffix(b"=") {
      input = rest;
    }
  }
  if input.len() % 4 == 1 {
    return None;
  }
  let mut out = Vec::with_capacity(input.len() * 3 / 4);
  let mut acc: u32 = 0;
  let mut bits = 0;
  for &b in input {
    let v = match b {
      b'A' ..= b'Z' => b - b'A',
      b'a' ..= b'z' => b - b'a' + 26,
      b'0' ..= b'9' => b - b'0' + 52,
      b'-' => 62,
      b'_' => 63,
      _ => return None,
    };
    acc = (acc << 6) | u32::from(v);
    bits += 6;
    if bits >= 8 {
      bits -= 8;
      out.push((acc >> bits) as u8);
      acc &= (1 << bits) - 1;
    }
  }
  // Leftover bits must be zero, or two inputs would decode to one message.
  (acc == 0).then_some(out)
}

/// Decodes the DNS message of a DoH GET from its `:path`.
pub fn message_from_path(path: &[u8]) -> Option<Vec<u8>> {
  decode_base64url(dns_param(path)?)
}

fn u16_at(msg: &[u8], at: usize) -> Option<u16> {
  let b = msg.get(at .. at + 2)?;
  Some(u16::from_be_bytes([b[0], b[1]]))
}

/// Reads an uncompressed name at `at`. Returns the offset past it and the
/// dotted form (`None` if a label cannot be written unambiguously).
fn read_name(msg: &[u8], mut at: usize) -> Option<(usize, Option<String>)> {
  let start = at;
  let mut name = Some(String::new());
  loop {
    let len = usize::from(*msg.get(at)?);
    at += 1;
    if len == 0 {
      break;
    }
    // The top two bits mark a compression pointer or a reserved label type.
    // A query has nothing to point back to.
    if len > 63 {
      return None;
    }
    let label = msg.get(at .. at + len)?;
    at += len;
    if at - start > MAX_NAME_LEN {
      return None;
    }
    if label.iter().any(|&b| b == b'.' || !b.is_ascii()) {
      name = None;
    } else if let Some(n) = name.as_mut() {
      if !n.is_empty() {
        n.push('.');
      }
      // ASCII was checked above.
      n.push_str(std::str::from_utf8(label).ok()?);
    }
  }
  Some((at, name))
}

/// Parses a DNS query: a standard query with exactly one question in class
/// IN, no answer or authority records, and no name compression. Anything
/// else is `None`, which the filter answers with HTTP 400.
pub fn parse_query(msg: &[u8]) -> Option<Query> {
  if msg.len() < HEADER_LEN {
    return None;
  }
  let qr_opcode = msg[2] & 0xf8;
  if qr_opcode != 0 {
    return None; // A response, or an opcode other than QUERY.
  }
  if u16_at(msg, 4)? != 1 || u16_at(msg, 6)? != 0 || u16_at(msg, 8)? != 0 {
    return None;
  }
  let arcount = u16_at(msg, 10)?;
  let (at, name) = read_name(msg, HEADER_LEN)?;
  u16_at(msg, at)?; // QTYPE: any type is forwarded.
  if u16_at(msg, at + 2)? != CLASS_IN {
    return None;
  }
  let question_end = at + 4;

  let mut has_opt = false;
  let mut at = question_end;
  for _ in 0 .. arcount {
    let (after_name, _) = read_name(msg, at)?;
    let rtype = u16_at(msg, after_name)?;
    let rdlen = usize::from(u16_at(msg, after_name + 8)?);
    at = after_name + 10 + rdlen;
    if at > msg.len() {
      return None;
    }
    has_opt |= rtype == TYPE_OPT;
  }
  Some(Query {
    name,
    question_end,
    has_opt,
  })
}

/// Header and question of a response to `query` with `rcode`: QR and RA set,
/// RD and the ID copied from the query.
fn response_start(query: &[u8], q: &Query, rcode: u8, nscount: u16, arcount: u16) -> Vec<u8> {
  let mut out = Vec::with_capacity(q.question_end + 40);
  out.extend_from_slice(&query[0 .. 2]);
  out.push(0x80 | (query[2] & 0x01));
  out.push(0x80 | rcode);
  out.extend_from_slice(&1u16.to_be_bytes());
  out.extend_from_slice(&0u16.to_be_bytes());
  out.extend_from_slice(&nscount.to_be_bytes());
  out.extend_from_slice(&arcount.to_be_bytes());
  out.extend_from_slice(&query[HEADER_LEN .. q.question_end]);
  out
}

/// Builds the response for a name the policy does not allow.
///
/// NXDOMAIN, with an SOA record for the root zone whose TTL and MINIMUM are
/// 0 so resolvers do not cache the denial (RFC 2308 section 5). Up to the SOA
/// record the bytes equal atunnel's `NXDomainPacket`. A query that carries
/// EDNS also gets an OPT record with Extended DNS Error 15 (Blocked).
pub fn nxdomain(query: &[u8], q: &Query) -> Vec<u8> {
  let mut out = response_start(query, q, RCODE_NXDOMAIN, 1, u16::from(q.has_opt));
  // SOA: owner ".", type, class, TTL 0, RDLENGTH 22.
  out.push(0);
  out.extend_from_slice(&TYPE_SOA.to_be_bytes());
  out.extend_from_slice(&CLASS_IN.to_be_bytes());
  out.extend_from_slice(&0u32.to_be_bytes());
  out.extend_from_slice(&22u16.to_be_bytes());
  // RDATA: MNAME ".", RNAME ".", then SERIAL, REFRESH, RETRY, EXPIRE, MINIMUM.
  out.extend_from_slice(&[0, 0]);
  out.extend_from_slice(&[0u8; 20]);
  if q.has_opt {
    // OPT: owner ".", type, UDP size as class, extended RCODE and flags 0.
    out.push(0);
    out.extend_from_slice(&TYPE_OPT.to_be_bytes());
    out.extend_from_slice(&EDNS_UDP_SIZE.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
    out.extend_from_slice(&6u16.to_be_bytes());
    // Option 15 (EDE), length 2, INFO-CODE.
    out.extend_from_slice(&15u16.to_be_bytes());
    out.extend_from_slice(&2u16.to_be_bytes());
    out.extend_from_slice(&EDE_BLOCKED.to_be_bytes());
  }
  out
}

/// Builds the response for an allowed name that could not be resolved.
pub fn servfail(query: &[u8], q: &Query) -> Vec<u8> {
  response_start(query, q, RCODE_SERVFAIL, 0, 0)
}

/// Reports whether `response` is a DNS response whose question section is
/// the one in `query` (names compared without regard to ASCII case).
pub fn answers_question(query: &[u8], q: &Query, response: &[u8]) -> bool {
  if response.len() < q.question_end || response[2] & 0x80 == 0 {
    return false;
  }
  if u16_at(response, 4) != Some(1) {
    return false;
  }
  response[HEADER_LEN .. q.question_end].eq_ignore_ascii_case(&query[HEADER_LEN .. q.question_end])
}

/// The transaction ID of a message of at least [`HEADER_LEN`] bytes.
pub fn id(msg: &[u8]) -> u16 {
  u16::from_be_bytes([msg[0], msg[1]])
}

/// Sets the transaction ID of a message of at least [`HEADER_LEN`] bytes.
pub fn set_id(msg: &mut [u8], id: u16) {
  msg[0 .. 2].copy_from_slice(&id.to_be_bytes());
}

/// Whether the TC bit is set: the answer did not fit in a datagram.
pub fn is_truncated(msg: &[u8]) -> bool {
  msg[2] & 0x02 != 0
}

/// The response code of a message of at least [`HEADER_LEN`] bytes.
pub fn rcode(msg: &[u8]) -> u8 {
  msg[3] & 0x0f
}

// ==========================================
// Tests
// ==========================================

#[cfg(test)]
pub mod testutil {
  /// Builds a query for `name` (dotted) with `qtype`, optionally with an
  /// empty OPT record.
  pub fn query(id: u16, name: &str, qtype: u16, with_opt: bool) -> Vec<u8> {
    let mut m = Vec::new();
    m.extend_from_slice(&id.to_be_bytes());
    m.extend_from_slice(&[0x01, 0x00]); // RD
    m.extend_from_slice(&1u16.to_be_bytes());
    m.extend_from_slice(&[0, 0, 0, 0]);
    m.extend_from_slice(&u16::from(with_opt).to_be_bytes());
    for label in name.split('.').filter(|l| !l.is_empty()) {
      m.push(label.len() as u8);
      m.extend_from_slice(label.as_bytes());
    }
    m.push(0);
    m.extend_from_slice(&qtype.to_be_bytes());
    m.extend_from_slice(&1u16.to_be_bytes());
    if with_opt {
      m.push(0);
      m.extend_from_slice(&41u16.to_be_bytes());
      m.extend_from_slice(&1232u16.to_be_bytes());
      m.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
    }
    m
  }

  /// Encodes `data` as unpadded base64url.
  pub fn base64url(data: &[u8]) -> String {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for chunk in data.chunks(3) {
      let n = chunk.len();
      let v = (u32::from(chunk[0]) << 16)
        | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
        | u32::from(*chunk.get(2).unwrap_or(&0));
      for i in 0 ..= n {
        out.push(ALPHABET[((v >> (18 - 6 * i)) & 63) as usize] as char);
      }
    }
    out
  }

  /// The `:path` of a DoH GET carrying `msg`.
  pub fn doh_path(msg: &[u8]) -> String {
    format!("/dns-query?dns={}", base64url(msg))
  }
}

#[cfg(test)]
mod tests {
  use super::testutil::*;
  use super::*;

  #[test]
  fn test_is_doh_path() {
    assert!(is_doh_path(b"/dns-query"));
    assert!(is_doh_path(b"/dns-query?dns=AAAA"));
    assert!(!is_doh_path(b"/dns-queryx"));
    assert!(!is_doh_path(b"/dns-query/x"));
    assert!(!is_doh_path(b"/"));
    assert!(!is_doh_path(b""));
  }

  #[test]
  fn test_dns_param() {
    assert_eq!(dns_param(b"/dns-query?dns=abc"), Some(&b"abc"[..]));
    assert_eq!(dns_param(b"/dns-query?x=1&dns=abc&dns=def"), Some(&b"abc"[..]));
    assert_eq!(dns_param(b"/dns-query?xdns=abc"), None);
    assert_eq!(dns_param(b"/dns-query"), None);
  }

  #[test]
  fn test_decode_base64url() {
    // RFC 8484 section 4.1.1 example: a query for www.example.com.
    let msg = decode_base64url(b"AAABAAABAAAAAAAAA3d3dwdleGFtcGxlA2NvbQAAAQAB").unwrap();
    assert_eq!(msg, query(0, "www.example.com", 1, false));

    for len in 0 .. 40usize {
      let data: Vec<u8> = (0 .. len).map(|i| (i * 37 + 250) as u8).collect();
      let enc = base64url(&data);
      assert_eq!(decode_base64url(enc.as_bytes()).unwrap(), data, "len {len}");
    }
    assert_eq!(decode_base64url(b"_-8=").unwrap(), vec![0xff, 0xef]);
    assert_eq!(decode_base64url(b"").unwrap(), Vec::<u8>::new());

    assert!(decode_base64url(b"A").is_none(), "impossible length");
    assert!(decode_base64url(b"AB+/").is_none(), "standard alphabet");
    assert!(decode_base64url(b"AB").is_none(), "non-zero leftover bits");
    assert!(decode_base64url(b"A B").is_none());
  }

  #[test]
  fn test_parse_query() {
    let msg = query(7, "API.Example.com", 28, false);
    let q = parse_query(&msg).unwrap();
    assert_eq!(q.name.as_deref(), Some("API.Example.com"));
    assert_eq!(q.question_end, msg.len());
    assert!(!q.has_opt);

    let msg = query(0, "example.com", 1, true);
    let q = parse_query(&msg).unwrap();
    assert!(q.has_opt);
    assert_eq!(q.question_end, msg.len() - 11);

    // The root name parses, and matches no policy later.
    let q = parse_query(&query(0, "", 2, false)).unwrap();
    assert_eq!(q.name.as_deref(), Some(""));
  }

  #[test]
  fn test_parse_query_ambiguous_name() {
    // One label "a.b" under "com" is not the name a.b.com.
    let mut msg = query(0, "x", 1, false);
    msg.truncate(HEADER_LEN);
    msg.extend_from_slice(&[3, b'a', b'.', b'b', 3, b'c', b'o', b'm', 0, 0, 1, 0, 1]);
    let q = parse_query(&msg).unwrap();
    assert_eq!(q.name, None);
  }

  #[test]
  fn test_parse_query_rejects() {
    let good = query(0, "example.com", 1, true);
    assert!(parse_query(&good).is_some());

    let mut cases: Vec<(&str, Vec<u8>)> = Vec::new();
    cases.push(("empty", Vec::new()));
    cases.push(("short header", good[.. 11].to_vec()));
    let mut m = good.clone();
    m[2] |= 0x80;
    cases.push(("response", m));
    let mut m = good.clone();
    m[2] |= 0x28;
    cases.push(("opcode update", m));
    let mut m = good.clone();
    m[5] = 2;
    cases.push(("two questions", m));
    let mut m = good.clone();
    m[5] = 0;
    cases.push(("no question", m));
    let mut m = good.clone();
    m[7] = 1;
    cases.push(("answer record", m));
    let mut m = good.clone();
    m[9] = 1;
    cases.push(("authority record", m));
    let mut m = query(0, "example.com", 1, false);
    let n = m.len();
    m[n - 1] = 3;
    cases.push(("class CH", m));
    let mut m = query(0, "example.com", 1, false);
    m[HEADER_LEN] = 0xc0;
    cases.push(("compression pointer", m));
    cases.push(("truncated question", good[.. 20].to_vec()));
    cases.push(("truncated OPT", good[.. good.len() - 3].to_vec()));
    let long = vec!["a".repeat(63); 4].join(".");
    cases.push(("name over 255 bytes", query(0, &long, 1, false)));

    for (what, msg) in cases {
      assert!(parse_query(&msg).is_none(), "{what}");
    }
  }

  #[test]
  fn test_nxdomain_bytes() {
    let msg = query(0x1234, "blocked.example", 1, false);
    let q = parse_query(&msg).unwrap();
    let mut want = vec![
      0x12, 0x34, 0x81, 0x83, // ID, QR RD, RA NXDOMAIN
      0, 1, 0, 0, 0, 1, 0, 0, // QD 1, AN 0, NS 1, AR 0
    ];
    want.extend_from_slice(&msg[HEADER_LEN ..]);
    want.extend_from_slice(&[0, 0, 6, 0, 1, 0, 0, 0, 0, 0, 22, 0, 0]);
    want.extend_from_slice(&[0u8; 20]);
    assert_eq!(nxdomain(&msg, &q), want);
  }

  #[test]
  fn test_nxdomain_with_edns() {
    let msg = query(0, "blocked.example", 28, true);
    let q = parse_query(&msg).unwrap();
    let out = nxdomain(&msg, &q);
    assert_eq!(&out[.. 4], &[0, 0, 0x81, 0x83]);
    assert_eq!(&out[4 .. 12], &[0, 1, 0, 0, 0, 1, 0, 1]);
    assert_eq!(
      &out[out.len() - 17 ..],
      &[0, 0, 41, 0x04, 0xd0, 0, 0, 0, 0, 0, 6, 0, 15, 0, 2, 0, 15]
    );
    assert!(answers_question(&msg, &q, &out));
    assert_eq!(rcode(&out), 3);
  }

  #[test]
  fn test_servfail() {
    let mut msg = query(9, "example.com", 1, true);
    msg[2] = 0; // RD clear
    let q = parse_query(&msg).unwrap();
    let out = servfail(&msg, &q);
    assert_eq!(&out[.. 12], &[0, 9, 0x80, 0x82, 0, 1, 0, 0, 0, 0, 0, 0]);
    assert_eq!(out.len(), q.question_end);
    assert!(answers_question(&msg, &q, &out));
  }

  #[test]
  fn test_answers_question() {
    let msg = query(0, "Example.com", 1, false);
    let q = parse_query(&msg).unwrap();
    let mut resp = query(0, "eXAMPLE.COM", 1, false);
    assert!(!answers_question(&msg, &q, &resp), "not a response");
    resp[2] |= 0x80;
    assert!(answers_question(&msg, &q, &resp));

    let mut other = query(0, "example.org", 1, false);
    other[2] |= 0x80;
    assert!(!answers_question(&msg, &q, &other));
    let mut other_type = query(0, "example.com", 28, false);
    other_type[2] |= 0x80;
    assert!(!answers_question(&msg, &q, &other_type));
    assert!(!answers_question(&msg, &q, &resp[.. 14]));
  }
}
