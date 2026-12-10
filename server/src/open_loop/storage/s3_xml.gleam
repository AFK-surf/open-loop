//// Text fields from S3's ListBucketResult and Error documents.

import gleam/int
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/result
import gleam/string

pub type Object {
  Object(key: String, size: Int, mtime_ms: Int, etag: Option(String))
}

pub type Page {
  Page(
    objects: List(Object),
    prefixes: List(String),
    next: Option(String),
    url_encoded: Bool,
  )
}

pub fn parse_list(xml: String) -> Result(Page, String) {
  use _ <- result.try(
    case
      string.contains(xml, "<ListBucketResult")
      && string.contains(xml, "</ListBucketResult>")
    {
      True -> Ok(Nil)
      False -> Error("invalid S3 list response")
    },
  )
  use objects <- result.try(
    elements(xml, "Contents")
    |> list.try_map(fn(block) {
      use key <- result.try(field(block, "Key"))
      use size <- result.try(
        field(block, "Size")
        |> result.try(fn(raw) {
          int.parse(raw) |> result.replace_error("invalid S3 object size")
        }),
      )
      let mtime_ms =
        field(block, "LastModified")
        |> result.try(fn(raw) {
          parse_date(raw) |> result.replace_error("invalid S3 timestamp")
        })
        |> result.unwrap(0)
      let etag = case field(block, "ETag") {
        Ok(tag) if tag != "" -> Some(tag)
        _ -> None
      }
      Ok(Object(key:, size:, mtime_ms:, etag:))
    }),
  )
  use prefixes <- result.try(
    elements(xml, "CommonPrefixes")
    |> list.try_map(field(_, "Prefix")),
  )
  use next <- result.try(case field(xml, "IsTruncated") {
    Ok("false") -> Ok(None)
    Ok("true") ->
      case field(xml, "NextContinuationToken") {
        Ok(token) if token != "" -> Ok(Some(token))
        _ -> Error("missing S3 continuation token")
      }
    _ -> Error("missing S3 pagination state")
  })
  Ok(Page(
    objects:,
    prefixes:,
    next:,
    url_encoded: field(xml, "EncodingType") == Ok("url"),
  ))
}

pub fn parse_error(xml: String) -> #(String, String) {
  #(
    field(xml, "Code") |> result.unwrap(""),
    field(xml, "Message") |> result.unwrap(""),
  )
}

fn field(xml: String, tag: String) -> Result(String, String) {
  case elements(xml, tag) {
    [first, ..] -> Ok(decode_entities(first))
    [] -> Error("missing S3 XML field " <> tag)
  }
}

fn elements(xml: String, tag: String) -> List(String) {
  case string.split(xml, "<" <> tag <> ">") {
    [_, ..rest] ->
      list.filter_map(rest, fn(piece) {
        string.split_once(piece, "</" <> tag <> ">")
        |> result.map(fn(pair) { pair.0 })
      })
    [] -> []
  }
}

pub fn decode_entities(text: String) -> String {
  case string.split(text, "&") {
    [] -> ""
    [head, ..rest] ->
      head
      <> string.concat(
        list.map(rest, fn(piece) {
          case string.split_once(piece, ";") {
            Ok(#(name, tail)) ->
              case reference(name) {
                Ok(decoded) -> decoded <> tail
                Error(_) -> "&" <> piece
              }
            Error(_) -> "&" <> piece
          }
        }),
      )
  }
}

fn reference(name: String) -> Result(String, Nil) {
  case name {
    "amp" -> Ok("&")
    "lt" -> Ok("<")
    "gt" -> Ok(">")
    "quot" -> Ok("\"")
    "apos" -> Ok("'")
    "#x" <> hex -> int.base_parse(hex, 16) |> result.try(codepoint)
    "#" <> decimal -> int.parse(decimal) |> result.try(codepoint)
    _ -> Error(Nil)
  }
}

fn codepoint(value: Int) -> Result(String, Nil) {
  string.utf_codepoint(value)
  |> result.map(fn(cp) { string.from_utf_codepoints([cp]) })
}

@external(erlang, "open_loop_ffi", "parse_rfc3339_ms")
fn parse_date(value: String) -> Result(Int, Nil)
