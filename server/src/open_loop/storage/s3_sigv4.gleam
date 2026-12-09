//// AWS SigV4 for the S3 service. Paths and queries are encoded from UTF-8
//// bytes once, then used verbatim in both the request target and signature.

import gleam/bit_array
import gleam/crypto
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/order
import gleam/string

pub type Credentials {
  Credentials(
    access_key_id: String,
    secret_access_key: String,
    session_token: Option(String),
  )
}

pub type Request {
  Request(
    method: String,
    host: String,
    path: String,
    query: List(#(String, String)),
    headers: List(#(String, String)),
    payload_hash: String,
  )
}

pub fn sign(
  request: Request,
  credentials: Credentials,
  region: String,
  timestamp: String,
) -> List(#(String, String)) {
  let headers = [
    #("host", request.host),
    #("x-amz-content-sha256", request.payload_hash),
    #("x-amz-date", timestamp),
    ..request.headers
  ]
  let headers = case credentials.session_token {
    Some(token) -> [#("x-amz-security-token", token), ..headers]
    None -> headers
  }
  let headers =
    headers
    |> list.map(fn(header) {
      #(string.lowercase(header.0), normalise(header.1))
    })
    |> list.sort(fn(a, b) { string.compare(a.0, b.0) })
  let signed = list.map(headers, fn(header) { header.0 }) |> string.join(";")
  let canonical_headers =
    list.map(headers, fn(header) { header.0 <> ":" <> header.1 <> "\n" })
    |> string.concat
  let canonical =
    string.join(
      [
        request.method,
        encode_path(request.path),
        canonical_query(request.query),
        canonical_headers,
        signed,
        request.payload_hash,
      ],
      "\n",
    )
  let date = string.slice(timestamp, 0, 8)
  let scope = date <> "/" <> region <> "/s3/aws4_request"
  let to_sign =
    string.join(
      ["AWS4-HMAC-SHA256", timestamp, scope, hash(<<canonical:utf8>>)],
      "\n",
    )
  let key =
    <<"AWS4":utf8, credentials.secret_access_key:utf8>>
    |> hmac(date)
    |> hmac(region)
    |> hmac("s3")
    |> hmac("aws4_request")
  let signature = hmac(key, to_sign) |> hex
  let authorization =
    "AWS4-HMAC-SHA256 Credential="
    <> credentials.access_key_id
    <> "/"
    <> scope
    <> ", SignedHeaders="
    <> signed
    <> ", Signature="
    <> signature
  [#("authorization", authorization), ..headers]
}

fn hmac(key: BitArray, text: String) -> BitArray {
  crypto.hmac(<<text:utf8>>, crypto.Sha256, key)
}

pub fn hash(bytes: BitArray) -> String {
  crypto.hash(crypto.Sha256, bytes) |> hex
}

fn hex(bytes: BitArray) -> String {
  bit_array.base16_encode(bytes) |> string.lowercase
}

fn normalise(value: String) -> String {
  value
  |> string.replace("\t", " ")
  |> string.split(" ")
  |> list.filter(fn(part) { part != "" })
  |> string.join(" ")
}

pub fn canonical_query(query: List(#(String, String))) -> String {
  query
  |> list.map(fn(pair) { #(encode(pair.0, False), encode(pair.1, False)) })
  |> list.sort(fn(a, b) {
    case string.compare(a.0, b.0) {
      order.Eq -> string.compare(a.1, b.1)
      order -> order
    }
  })
  |> list.map(fn(pair) { pair.0 <> "=" <> pair.1 })
  |> string.join("&")
}

pub fn encode_path(path: String) -> String {
  encode(path, True)
}

fn encode(value: String, keep_slash: Bool) -> String {
  encode_bytes(<<value:utf8>>, keep_slash, [])
}

fn encode_bytes(
  bytes: BitArray,
  keep_slash: Bool,
  parts: List(String),
) -> String {
  case bytes {
    <<byte, rest:bytes>> -> {
      let encoded = case byte {
        47 if keep_slash -> "/"
        _
          if byte >= 65
          && byte <= 90
          || byte >= 97
          && byte <= 122
          || byte >= 48
          && byte <= 57
          || byte == 45
          || byte == 46
          || byte == 95
          || byte == 126
        -> {
          let assert Ok(character) = bit_array.to_string(<<byte>>)
          character
        }
        _ -> "%" <> string.uppercase(bit_array.base16_encode(<<byte>>))
      }
      encode_bytes(rest, keep_slash, [encoded, ..parts])
    }
    _ -> parts |> list.reverse |> string.concat
  }
}
