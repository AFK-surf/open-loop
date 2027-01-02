//// Text fields from S3's ListBucketResult and Error documents.

import gleam/list
import gleam/option.{type Option, None}
import gleam/result
import gleam/string
import s3_xml as xml_codec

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
  use _ <- result.try(case string.contains(xml, "</ListBucketResult>") {
    True -> Ok(Nil)
    False -> Error("invalid S3 list response")
  })
  // Never mistake a malformed or partial listing for the last page.
  use truncated <- result.try(case xml_codec.first_tag(xml, "IsTruncated") {
    Ok("true") -> Ok(True)
    Ok("false") -> Ok(False)
    _ -> Error("missing S3 pagination state")
  })
  use page <- result.try(
    xml_codec.parse_list_v2(xml)
    |> result.replace_error("invalid S3 list response"),
  )
  case
    list.length(page.prefixes)
    == list.length(string.split(xml, "<CommonPrefixes>")) - 1
  {
    False -> Error("missing S3 XML field Prefix")
    True ->
      Ok(Page(
        objects: list.map(page.contents, fn(obj) {
          Object(obj.key, obj.size, obj.last_modified_ms, obj.etag)
        }),
        prefixes: page.prefixes,
        next: case truncated {
          True -> page.next_token
          False -> None
        },
        url_encoded: xml_codec.first_tag(xml, "EncodingType") == Ok("url"),
      ))
  }
}

pub fn parse_error(xml: String) -> #(String, String) {
  xml_codec.parse_error(xml)
}

pub fn decode_entities(text: String) -> String {
  xml_codec.decode_entities(text)
}
