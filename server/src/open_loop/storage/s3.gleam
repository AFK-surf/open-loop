//// S3-compatible storage for JSON records, using signed OTP HTTP requests.

import envoy
import gleam/bit_array
import gleam/erlang/process
import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import gleam/uri
import open_loop/storage/port.{
  type Storage, type StorageError, Entry, StoredObject,
}
import open_loop/storage/s3_sigv4.{type Credentials, Credentials, Request}
import open_loop/storage/s3_xml
import utc_time

pub fn transport_supervised() -> supervision.ChildSpecification(Nil) {
  supervision.worker(start_transport)
}

pub fn start_transport() -> actor.StartResult(Nil) {
  start_transport_pool(port.read_concurrency)
}

@external(erlang, "open_loop_s3_ffi", "start")
fn start_transport_pool(concurrency: Int) -> actor.StartResult(Nil)

pub type Config {
  Config(
    endpoint: String,
    region: String,
    bucket: String,
    prefix: String,
    path_style: Bool,
    credentials: Credentials,
  )
}

pub fn from_env(spec: String) -> Result(Storage, String) {
  let #(bucket, prefix) = case string.split_once(spec, "/") {
    Ok(parts) -> parts
    Error(_) -> #(spec, "")
  }
  use _ <- result.try(case valid_bucket(bucket) {
    True -> Ok(Nil)
    False -> Error("invalid storage bucket name")
  })
  use _ <- result.try(case prefix {
    "" -> Ok(Nil)
    _ -> port.validate(prefix) |> result.replace_error("invalid storage prefix")
  })
  let custom_endpoint =
    env(["OPEN_LOOP_S3_ENDPOINT", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"])
  let region =
    env(["OPEN_LOOP_S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"])
    |> option.unwrap(case custom_endpoint {
      Some(_) -> "auto"
      None -> "us-east-1"
    })
  let endpoint =
    option.unwrap(custom_endpoint, "https://s3." <> region <> ".amazonaws.com")
  let default_path_style =
    option.is_some(custom_endpoint) || string.contains(bucket, ".")
  use path_style <- result.try(
    case env(["OPEN_LOOP_S3_PATH_STYLE"]) |> option.map(string.lowercase) {
      None -> Ok(default_path_style)
      Some("true") | Some("1") -> Ok(True)
      Some("false") | Some("0") -> Ok(False)
      _ -> Error("invalid OPEN_LOOP_S3_PATH_STYLE (use true or false)")
    },
  )
  use access_key_id <- result.try(
    env(["OPEN_LOOP_S3_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"])
    |> option.to_result("missing S3 access key ID"),
  )
  use secret_access_key <- result.try(
    env(["OPEN_LOOP_S3_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"])
    |> option.to_result("missing S3 secret access key"),
  )
  let session_token = env(["OPEN_LOOP_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN"])
  new(Config(
    endpoint:,
    region:,
    bucket:,
    prefix:,
    path_style:,
    credentials: Credentials(access_key_id:, secret_access_key:, session_token:),
  ))
}

fn env(names: List(String)) -> Option(String) {
  list.find_map(names, fn(name) {
    case envoy.get(name) {
      Ok(value) if value != "" -> Ok(value)
      _ -> Error(Nil)
    }
  })
  |> option.from_result
}

fn valid_bucket(bucket: String) -> Bool {
  bucket != ""
  && list.all(string.to_utf_codepoints(bucket), fn(cp) {
    let n = string.utf_codepoint_to_int(cp)
    n >= 97 && n <= 122 || n >= 48 && n <= 57 || n == 45 || n == 46
  })
}

type Client {
  Client(
    origin: String,
    authority: String,
    bucket_path: String,
    prefix: String,
    region: String,
    credentials: Credentials,
  )
}

pub fn new(config: Config) -> Result(Storage, String) {
  use endpoint <- result.try(
    uri.parse(config.endpoint) |> result.replace_error("invalid S3 endpoint"),
  )
  use #(scheme, host) <- result.try(
    case
      endpoint.scheme,
      endpoint.host,
      endpoint.userinfo,
      endpoint.query,
      endpoint.fragment,
      endpoint.path
    {
      Some(scheme), Some(host), None, None, None, path
        if host != ""
        && { scheme == "http" || scheme == "https" }
        && { path == "" || path == "/" }
      -> Ok(#(scheme, string.lowercase(host)))
      _, _, _, _, _, _ -> Error("S3 endpoint must be an HTTP(S) origin")
    },
  )
  let host = case config.path_style {
    True -> host
    False -> config.bucket <> "." <> host
  }
  let authority = case scheme, endpoint.port {
    "http", Some(80) | "https", Some(443) | _, None -> host
    _, Some(port) -> host <> ":" <> int.to_string(port)
  }
  let bucket_path = case config.path_style {
    True -> "/" <> config.bucket
    False -> ""
  }
  let client =
    Client(
      origin: scheme <> "://" <> authority,
      authority:,
      bucket_path:,
      prefix: config.prefix,
      region: config.region,
      credentials: config.credentials,
    )
  Ok(port.new(
    mode: "s3",
    list: fn(path) { list_directory(client, path) },
    read: fn(path, previous) {
      let conditions = case previous {
        None -> []
        Some(previous) -> [#("if-none-match", previous)]
      }
      use response <- result.try(
        send(client, Get, Some(key(client, path)), [], conditions, <<>>),
      )
      case response.status {
        304 -> Ok(None)
        _ -> {
          use etag <- result.map(etag(response))
          Some(StoredObject(bytes: response.body, etag:))
        }
      }
    },
    write: fn(path, condition, bytes) {
      let conditions = case condition {
        port.Overwrite -> []
        port.Match(etag) -> [#("if-match", etag)]
        port.Absent -> [#("if-none-match", "*")]
      }
      put(client, path, conditions, bytes)
    },
    delete: fn(path) {
      let object = Some(key(client, path))
      // DeleteObject is idempotent and by itself reports success for missing keys.
      use _ <- result.try(send(client, Head, object, [], [], <<>>))
      send(client, Delete, object, [], [], <<>>) |> result.map(fn(_) { Nil })
    },
    mkdir_p: port.validate,
    test_connection: fn() {
      let prefix = case client.prefix {
        "" -> ""
        prefix -> prefix <> "/"
      }
      use _ <- result.map(
        list_page(client, [#("prefix", prefix), #("max-keys", "1")]),
      )
      "s3"
    },
  ))
}

fn key(client: Client, path: String) -> String {
  case client.prefix {
    "" -> path
    prefix -> prefix <> "/" <> path
  }
}

fn put(
  client: Client,
  path: String,
  conditions: List(#(String, String)),
  bytes: BitArray,
) -> Result(String, StorageError) {
  use response <- result.try(send(
    client,
    Put,
    Some(key(client, path)),
    [],
    conditions,
    bytes,
  ))
  etag(response)
}

fn etag(response: Response) -> Result(String, StorageError) {
  case list.key_find(response.headers, "etag") {
    Ok(value) if value != "" -> Ok(value)
    _ -> Error(port.IoError("S3 response has no ETag"))
  }
}

fn list_directory(
  client: Client,
  path: String,
) -> Result(List(port.Entry), StorageError) {
  use _ <- result.try(port.validate(path))
  let prefix = key(client, path) <> "/"
  let query = [
    #("prefix", prefix),
    #("delimiter", "/"),
    #("encoding-type", "url"),
  ]
  use entries <- result.map(list_all(client, query, prefix, path, None, [], []))
  list.sort(entries, fn(a, b) { string.compare(a.path, b.path) })
}

fn list_all(
  client: Client,
  query: List(#(String, String)),
  prefix: String,
  path: String,
  token: Option(String),
  seen: List(String),
  entries: List(port.Entry),
) -> Result(List(port.Entry), StorageError) {
  let page_query = case token {
    None -> query
    Some(token) -> [#("continuation-token", token), ..query]
  }
  use page <- result.try(list_page(client, page_query))
  let files =
    list.filter_map(page.objects, fn(object) {
      use child <- result.map(child_name(
        object.key,
        prefix,
        False,
        page.url_encoded,
      ))
      Entry(
        path: path <> "/" <> child,
        is_dir: False,
        size: object.size,
        mtime_ms: object.mtime_ms,
        etag: object.etag,
      )
    })
  let directories =
    list.filter_map(page.prefixes, fn(raw) {
      use child <- result.map(child_name(raw, prefix, True, page.url_encoded))
      Entry(
        path: path <> "/" <> child,
        is_dir: True,
        size: 0,
        mtime_ms: 0,
        etag: None,
      )
    })
  let entries = list.append(files, list.append(directories, entries))
  case page.next {
    None -> Ok(entries)
    Some(next) ->
      case list.contains(seen, next) {
        True -> Error(port.IoError("repeated S3 continuation token"))
        False ->
          list_all(
            client,
            query,
            prefix,
            path,
            Some(next),
            [next, ..seen],
            entries,
          )
      }
  }
}

fn child_name(
  raw: String,
  prefix: String,
  directory: Bool,
  encoded: Bool,
) -> Result(String, Nil) {
  use key <- result.try(case encoded {
    True -> string.replace(raw, "+", "%20") |> uri.percent_decode
    False -> Ok(raw)
  })
  use _ <- result.try(case string.starts_with(key, prefix) {
    True -> Ok(Nil)
    False -> Error(Nil)
  })
  let name = string.remove_prefix(key, prefix)
  let name = case directory {
    True -> string.drop_end(name, 1)
    False -> name
  }
  case
    !string.contains(name, "/")
    && !port.temporary(name)
    && port.validate(name) == Ok(Nil)
  {
    True -> Ok(name)
    False -> Error(Nil)
  }
}

fn list_page(
  client: Client,
  query: List(#(String, String)),
) -> Result(s3_xml.Page, StorageError) {
  use response <- result.try(
    send(client, Get, None, [#("list-type", "2"), ..query], [], <<>>),
  )
  use xml <- result.try(
    bit_array.to_string(response.body)
    |> result.replace_error(port.IoError("non-UTF-8 S3 list response")),
  )
  s3_xml.parse_list(xml) |> result.map_error(port.IoError)
}

type Method {
  Get
  Head
  Put
  Delete
}

type Response {
  Response(status: Int, headers: List(#(String, String)), body: BitArray)
}

const connect_timeout_ms = 10_000

const request_timeout_ms = 15_000

const retry_count = 3

const initial_backoff_ms = 50

fn send(
  client: Client,
  method: Method,
  object: Option(String),
  query: List(#(String, String)),
  conditions: List(#(String, String)),
  body: BitArray,
) -> Result(Response, StorageError) {
  let path = case object, client.bucket_path {
    Some(key), base -> base <> "/" <> key
    None, "" -> "/"
    None, base -> base
  }
  let url =
    client.origin
    <> s3_sigv4.encode_path(path)
    <> case query {
      [] -> ""
      _ -> "?" <> s3_sigv4.canonical_query(query)
    }
  let method_name = case method {
    Get -> "GET"
    Head -> "HEAD"
    Put -> "PUT"
    Delete -> "DELETE"
  }
  let request =
    Request(
      method: method_name,
      host: client.authority,
      path:,
      query:,
      headers: conditions,
      payload_hash: s3_sigv4.hash(body),
    )
  let conditional_write = method == Put && conditions != []
  use response <- result.try(
    attempt(!conditional_write, retry_count, initial_backoff_ms, fn() {
      let headers =
        s3_sigv4.sign(
          request,
          client.credentials,
          client.region,
          utc_time.amz_date_now(),
        )
      http_request(
        method,
        url,
        headers,
        body,
        connect_timeout_ms,
        request_timeout_ms,
      )
    }),
  )
  case response.status {
    status if status >= 200 && status < 300 -> Ok(response)
    304 if method == Get && conditions != [] -> Ok(response)
    _ -> Error(http_error(response, conditional_write))
  }
}

fn attempt(
  retryable: Bool,
  remaining: Int,
  delay: Int,
  send: fn() -> Result(#(Int, List(#(String, String)), BitArray), Nil),
) -> Result(Response, StorageError) {
  let outcome = send()
  let transient = case outcome {
    Ok(#(status, _, _)) -> status == 429 || status >= 500
    Error(_) -> True
  }
  case retryable && transient && remaining > 0 {
    True -> {
      process.sleep(delay)
      attempt(retryable, remaining - 1, delay * 2, send)
    }
    False ->
      case outcome {
        Ok(#(status, headers, body)) -> Ok(Response(status:, headers:, body:))
        Error(_) if !retryable ->
          Error(port.ConnectionFailed("S3 conditional write outcome unknown"))
        Error(_) -> Error(port.ConnectionFailed("S3 transport error"))
      }
  }
}

fn http_error(response: Response, conditional: Bool) -> StorageError {
  let #(code, _) =
    bit_array.to_string(response.body)
    |> result.map(s3_xml.parse_error)
    |> result.unwrap(#("", ""))
  let status = "S3 HTTP " <> int.to_string(response.status)
  // An upstream message can echo secrets, so only emit fixed diagnostics.
  case response.status, code {
    412, _ | 409, "ConditionalRequestConflict" -> port.PreconditionFailed
    404, "NoSuchBucket" -> port.ConnectionFailed("S3 bucket not found")
    404, _ if conditional -> port.PreconditionFailed
    404, _ -> port.NotFound
    401, _ | 403, _ -> port.PermissionDenied
    301, _ | 307, _ ->
      port.ConnectionFailed(status <> " (check S3 region and endpoint)")
    n, _ if n >= 500 -> port.ConnectionFailed(status)
    _, _ -> port.IoError(status)
  }
}

@external(erlang, "open_loop_s3_ffi", "request")
fn http_request(
  method: Method,
  url: String,
  headers: List(#(String, String)),
  body: BitArray,
  connect_ms: Int,
  request_ms: Int,
) -> Result(#(Int, List(#(String, String)), BitArray), Nil)
