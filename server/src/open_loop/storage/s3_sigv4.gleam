//// Open Loop's S3 request types, signed by the shared SigV4 implementation.

import crypto_kit
import gleam/option.{type Option}
import s3_sigv4 as sigv4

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
  sigv4.sign(
    sigv4.Request(
      request.method,
      request.host,
      request.path,
      request.query,
      request.headers,
      request.payload_hash,
    ),
    sigv4.Credentials(
      credentials.access_key_id,
      credentials.secret_access_key,
      credentials.session_token,
    ),
    region,
    timestamp,
  )
}

pub fn hash(bytes: BitArray) -> String {
  crypto_kit.sha256_hex(bytes)
}

pub fn canonical_query(query: List(#(String, String))) -> String {
  sigv4.canonical_query(query)
}

pub fn encode_path(path: String) -> String {
  sigv4.encode_path(path)
}
