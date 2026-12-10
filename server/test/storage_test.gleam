import gleam/bit_array
import gleam/dict
import gleam/erlang/process
import gleam/int
import gleam/json
import gleam/list
import gleam/option.{None, Some}
import gleam/result
import gleam/string
import open_loop/model
import open_loop/storage/local_fs
import open_loop/storage/loop_fence
import open_loop/storage/port
import open_loop/storage/reclaimer
import open_loop/storage/s3.{Config}
import open_loop/storage/s3_sigv4.{Credentials, Request}
import open_loop/storage/s3_xml
import open_loop/store
import open_loop/workspace
import s3_loopback

pub fn s3_sigv4_aws_examples_test() {
  // https://docs.aws.amazon.com/AmazonS3/latest/developerguide/sig-v4-header-based-auth.html
  let credentials =
    Credentials(
      "AKIAIOSFODNN7EXAMPLE",
      "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
      None,
    )
  let empty = s3_sigv4.hash(<<>>)
  let headers =
    s3_sigv4.sign(
      Request(
        "GET",
        "examplebucket.s3.amazonaws.com",
        "/test.txt",
        [],
        [#("Range", "bytes=0-9")],
        empty,
      ),
      credentials,
      "us-east-1",
      "20130524T000000Z",
    )
  assert signature(headers)
    == "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
  let headers =
    s3_sigv4.sign(
      Request(
        "GET",
        "examplebucket.s3.amazonaws.com",
        "/",
        [#("prefix", "J"), #("max-keys", "2")],
        [],
        empty,
      ),
      credentials,
      "us-east-1",
      "20130524T000000Z",
    )
  assert signature(headers)
    == "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
}

pub fn s3_sigv4_conditional_headers_and_encoding_test() {
  assert s3_sigv4.canonical_query([#("z", "a b"), #("é", "/+%"), #("z", "&")])
    == "%C3%A9=%2F%2B%25&z=%26&z=a%20b"
  assert s3_sigv4.encode_path("/a/é +%") == "/a/%C3%A9%20%2B%25"
  let request =
    Request(
      "PUT",
      "example.com",
      "/test",
      [],
      [#("X-Amz-Meta-Demo", "  one\t two "), #("If-Match", "\"expected\"")],
      s3_sigv4.hash(<<"data":utf8>>),
    )
  let creds = Credentials("access", "secret", Some("short-lived/+"))
  let headers = s3_sigv4.sign(request, creds, "auto", "20260102T030405Z")
  assert list.key_find(headers, "x-amz-security-token") == Ok("short-lived/+")
  let assert Ok(auth) = list.key_find(headers, "authorization")
  assert string.contains(
    auth,
    "SignedHeaders=host;if-match;x-amz-content-sha256;x-amz-date;x-amz-meta-demo;x-amz-security-token,",
  )
  let changed =
    Request(..request, headers: [
      #("if-match", "\"other\""),
      #("x-amz-meta-demo", "one two"),
    ])
  assert signature(headers)
    != signature(s3_sigv4.sign(changed, creds, "auto", "20260102T030405Z"))
  let reordered =
    Request(..request, headers: [
      #("if-match", "\"expected\""),
      #("x-amz-meta-demo", "one two"),
    ])
  assert signature(headers)
    == signature(s3_sigv4.sign(reordered, creds, "auto", "20260102T030405Z"))
}

fn signature(headers: List(#(String, String))) -> String {
  let assert Ok(auth) = list.key_find(headers, "authorization")
  let assert Ok(#(_, signature)) = string.split_once(auth, "Signature=")
  signature
}

pub fn s3_xml_list_and_error_test() {
  let data =
    "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
    <> "<IsTruncated>true</IsTruncated><NextContinuationToken>abc+/=&amp;&#x41;</NextContinuationToken>"
    <> "<Contents><Key>some/a&amp;b&lt;&#9731;</Key><Size>24</Size>"
    <> "<LastModified>1970-01-01T00:00:01.234Z</LastModified></Contents>"
    <> "<CommonPrefixes><Prefix>some/&#x3b2;/</Prefix></CommonPrefixes></ListBucketResult>"
  let assert Ok(page) = s3_xml.parse_list(data)
  assert page.objects == [s3_xml.Object("some/a&b<☃", 24, 1234, None)]
  assert page.prefixes == ["some/β/"]
  assert page.next == Some("abc+/=&A")
  assert !page.url_encoded
  assert s3_xml.parse_error(
      "<Error><Code>Denied</Code><Message>&quot;x&apos;&gt; &amp;amp;</Message></Error>",
    )
    == #("Denied", "\"x'> &amp;")
  assert result.is_error(s3_xml.parse_list(
    "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>",
  ))
}

pub fn s3_storage_cas_and_loopback_test() {
  let #(server, endpoint) = s3_loopback.start(1)
  let storage = s3_loopback.storage(endpoint, "namespace +%/β")
  assert storage.test_connection() == Ok("s3")
  assert storage.mkdir_p("records") == Ok(Nil)
  assert storage.list("records") == Ok([])
  let assert Ok(first) =
    storage.write_atomic("records/β +%&.json", <<"one":utf8>>)
  assert string.starts_with(first, "\"")
  assert storage.read_object("records/β +%&.json")
    == Ok(port.StoredObject(<<"one":utf8>>, first))
  let assert Ok(second) =
    storage.put_if_match("records/β +%&.json", first, <<"two":utf8>>)
  let before = s3_loopback.requests(server)
  assert storage.put_if_match("records/β +%&.json", first, <<"stale":utf8>>)
    == Error(port.PreconditionFailed)
  assert s3_loopback.requests(server) == before + 1
  assert storage.read_object("records/β +%&.json")
    == Ok(port.StoredObject(<<"two":utf8>>, second))
  assert storage.put_if_none_match("records/β +%&.json", <<>>)
    == Error(port.PreconditionFailed)
  let assert Ok(_) = storage.put_if_none_match("records/alpha", <<"a":utf8>>)
  let assert Ok(_) =
    storage.write_atomic("records/nested/child", <<"sub":utf8>>)
  let assert Ok(_) =
    storage.write_atomic("records/draft.tmp.0123456789ab", <<>>)
  let assert Ok(_) = storage.write_atomic("records-other/unrelated", <<>>)
  let assert Ok(entries) = storage.list("records")
  assert list.map(entries, fn(e) { #(e.path, e.is_dir, e.size) })
    == [
      #("records/alpha", False, 1),
      #("records/nested", True, 0),
      #("records/β +%&.json", False, 3),
    ]
  assert storage.delete("records/alpha") == Ok(Nil)
  assert storage.delete("records/alpha") == Error(port.NotFound)
  assert storage.read_object("records/alpha") == Error(port.NotFound)
  assert_invalid_paths(storage)
  s3_loopback.stop(server)
}

pub fn s3_signature_rejection_and_retry_test() {
  let #(server, endpoint) = s3_loopback.start(1)
  let storage = s3_loopback.storage(endpoint, "")
  let assert Ok(bad_key) =
    s3.new(Config(
      endpoint:,
      region: "auto",
      bucket: "test-bucket",
      prefix: "",
      path_style: True,
      credentials: Credentials(
        s3_loopback.access_key,
        "wrong-signing-key",
        Some(s3_loopback.session_token),
      ),
    ))
  assert bad_key.test_connection() == Error(port.PermissionDenied)
  let before = s3_loopback.requests(server)
  s3_loopback.fail_next(server, 3, 503)
  assert storage.test_connection() == Ok("s3")
  assert s3_loopback.requests(server) == before + 4
  s3_loopback.fail_next(server, 1, 429)
  let before = s3_loopback.requests(server)
  assert storage.put_if_none_match("new.json", <<>>)
    == Error(port.IoError("S3 HTTP 429"))
  assert s3_loopback.requests(server) == before + 1
  assert storage.read_object("new.json") == Error(port.NotFound)
  s3_loopback.stop(server)
}

pub fn s3_cached_reads_revalidate_and_reuse_list_etags_test() {
  let #(server, endpoint) = s3_loopback.start(1)
  let replica = s3_loopback.storage(endpoint, "cache")
  let other = s3_loopback.storage(endpoint, "cache")
  let assert Ok(st) = store.start_with_storage(replica, None)
  let loop = sample_loop("ws_local")
  let next = model.Loop(..loop, id: "loop_second")
  assert store.put_loop(st, loop) == Ok(loop)
  assert store.put_loop(st, next) == Ok(next)
  let before = s3_loopback.requests(server)
  let hits = s3_loopback.not_modified(server)
  assert store.get_loop(st, loop.id) == Ok(loop)
  assert s3_loopback.requests(server) == before + 1
  assert s3_loopback.not_modified(server) == hits + 1

  let before = s3_loopback.requests(server)
  assert store.list_loops(st) == Ok([loop, next])
  assert s3_loopback.requests(server) == before + 2

  let changed = model.Loop(..loop, current_value: 15)
  let path = "loops/" <> loop.id <> ".json"
  let assert Ok(original) = other.read_object(path)
  let raw = json.to_string(model.loop_to_json(changed))
  let assert Ok(_) = other.put_if_match(path, original.etag, <<raw:utf8>>)
  let before = s3_loopback.requests(server)
  assert store.list_loops(st) == Ok([changed, next])
  assert s3_loopback.requests(server) == before + 3
  let before = s3_loopback.requests(server)
  let hits = s3_loopback.not_modified(server)
  assert store.get_loop(st, loop.id) == Ok(changed)
  assert s3_loopback.requests(server) == before + 1
  assert s3_loopback.not_modified(server) == hits + 1

  let latest = model.Loop(..changed, current_value: 11)
  let raw = json.to_string(model.loop_to_json(latest))
  let assert Ok(_) = other.write_atomic(path, <<raw:utf8>>)
  assert store.get_loop(st, loop.id) == Ok(latest)
  s3_loopback.stop(server)
}

pub fn s3_distinct_loop_writes_keep_request_count_test() {
  let #(server, endpoint) = s3_loopback.start(1000)
  let storage = s3_loopback.storage(endpoint, "concurrent-writes")
  let assert Ok(st) = store.start_with_storage(storage, None)
  let loops =
    list.repeat(Nil, 16)
    |> list.index_map(fn(_, i) {
      let loop = sample_loop("ws_local")
      let loop = model.Loop(..loop, id: "loop_" <> int.to_string(i))
      assert store.put_loop(st, loop) == Ok(loop)
      loop.id
    })
  let write = fn(id, signal_id, value) {
    let assert Ok(previous) = store.get_loop(st, id)
    let next = model.Loop(..previous, current_value: value)
    let child =
      model.Signal(
        signal_id,
        id,
        "manual",
        "Observed",
        Some(value),
        dict.new(),
        "info",
        1,
      )
    store.replace_loop(st, previous, next, [store.signal_write(child)])
  }

  let before = s3_loopback.requests(server)
  list.each(loops, fn(id) {
    assert result.is_ok(write(id, "serial", 12))
  })
  let serial_requests = s3_loopback.requests(server) - before
  assert serial_requests == 4 * list.length(loops)

  let ready = process.new_subject()
  let results = process.new_subject()
  list.each(loops, fn(id) {
    let _ =
      process.spawn(fn() {
        let gate = process.new_subject()
        process.send(ready, gate)
        let assert Ok(Nil) = process.receive(gate, 5000)
        process.send(results, write(id, "parallel", 13))
      })
    Nil
  })
  let gates =
    list.map(loops, fn(_) {
      let assert Ok(gate) = process.receive(ready, 5000)
      gate
    })
  let before = s3_loopback.requests(server)
  list.each(gates, fn(gate) { process.send(gate, Nil) })
  list.each(loops, fn(_) {
    let assert Ok(Ok(_)) = process.receive(results, 5000)
  })
  assert s3_loopback.requests(server) - before == serial_requests
  s3_loopback.stop(server)
}

pub fn concurrent_replace_publishes_only_winning_children_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let assert Ok(st) = store.start(root)
  let loop = sample_loop("ws_local")
  assert store.put_loop(st, loop) == Ok(loop)
  let signal = fn(id, value) {
    model.Signal(
      id,
      loop.id,
      "manual",
      "Observed",
      Some(value),
      dict.new(),
      "info",
      1,
    )
  }
  let a = signal("signal_a", 15)
  let b = signal("signal_b", 11)
  let results = process.new_subject()
  let ready = process.new_subject()
  list.each([a, b], fn(child) {
    let _ =
      process.spawn(fn() {
        let assert Ok(previous) = store.get_loop(st, loop.id)
        let gate = process.new_subject()
        process.send(ready, gate)
        let assert Ok(Nil) = process.receive(gate, 2000)
        let assert Some(current_value) = child.metric_value
        let next = model.Loop(..previous, current_value:)
        let outcome =
          store.replace_loop(st, previous, next, [store.signal_write(child)])
        process.send(results, #(child, outcome))
      })
    Nil
  })
  let assert Ok(first_gate) = process.receive(ready, 2000)
  let assert Ok(second_gate) = process.receive(ready, 2000)
  process.send(first_gate, Nil)
  process.send(second_gate, Nil)
  let assert Ok(first) = process.receive(results, 2000)
  let assert Ok(second) = process.receive(results, 2000)
  assert exactly_one_success(
    first.1,
    second.1,
    store.Conflict("stored record has changed"),
  )
  let winner = case first.1 {
    Ok(_) -> first
    Error(_) -> second
  }
  assert store.get_loop(st, loop.id) == winner.1
  assert store.list_signals(st, loop.id) == Ok([winner.0])
  let _ = remove_root(root)
}

pub fn standalone_child_preserves_a_concurrent_root_update_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let disk = local_fs.new(root)
  let loop = sample_loop("ws_local")
  let edited = model.Loop(..loop, name: "Changed concurrently")
  let edit = process.new_subject()
  let storage =
    port.Storage(..disk, put_if_match: fn(path, etag, bytes) {
      case process.receive(edit, 0) {
        Ok(name) -> {
          let raw =
            json.to_string(model.loop_to_json(model.Loop(..loop, name:)))
          let assert Ok(_) = disk.put_if_match(path, etag, <<raw:utf8>>)
          Nil
        }
        Error(Nil) -> Nil
      }
      disk.put_if_match(path, etag, bytes)
    })
  let assert Ok(st) = store.start_with_storage(storage, None)
  assert store.put_loop(st, loop) == Ok(loop)
  let signal =
    model.Signal(
      "signal_fixture",
      loop.id,
      "manual",
      "Observed",
      Some(15),
      dict.new(),
      "info",
      1,
    )
  list.each(
    ["First", "Second", "Third", "Fourth", "Fifth", edited.name],
    fn(name) { process.send(edit, name) },
  )
  assert store.put_signal(st, signal) == Ok(signal)
  assert store.get_loop(st, loop.id) == Ok(edited)
  assert store.list_signals(st, loop.id) == Ok([signal])
  let _ = remove_root(root)
}

pub fn reclaims_old_versions_and_failed_cas_on_both_backends_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let #(server, endpoint) = s3_loopback.start(4)
  reclaim_history(local_fs.new(root), 36)
  reclaim_history(s3_loopback.storage(endpoint, "reclaim-history"), 4)
  s3_loopback.stop(server)
  let _ = remove_root(root)
}

fn reclaim_history(storage: port.Storage, writes: Int) {
  let loop = sample_loop("ws_local")
  let id = loop.id
  let assert Ok(st) = store.start_with_storage(storage, None)
  assert store.put_loop(st, loop) == Ok(loop)
  list.each(list.repeat(Nil, writes) |> list.index_map(fn(_, i) { i }), fn(i) {
    let assert Ok(_) = store.put_signal(st, gc_signal(id, i))
  })
  let failed =
    port.Storage(..storage, put_if_match: fn(_, _, _) {
      Error(port.PreconditionFailed)
    })
  let assert Ok(failing_store) = store.start_with_storage(failed, None)
  list.each([101, 102], fn(value) {
    assert store.replace_loop(failing_store, loop, loop, [
        store.signal_write(gc_signal(id, value)),
      ])
      == Error(store.Conflict("stored record has changed"))
  })

  let dir = loop_fence.version_directory(id)
  let assert Ok(versions) = storage.list(dir)
  assert list.length(versions) == writes + 2
  let before = gc_visible_bytes(st, id)
  let assert Ok(Some(plan)) =
    reclaimer.plan_loop(storage, id, gc_time(storage, id))
  let assert Ok(#(remaining, deleted)) = reclaimer.delete_batch(storage, plan)
  assert deleted == int.min(32, writes + 1)
  let assert Ok(#(_, deleted)) = reclaimer.delete_batch(storage, remaining)
  assert deleted == int.max(0, writes + 1 - 32)
  let assert Ok(#(root, _)) =
    loop_fence.read(storage, "loops/" <> id <> ".json")
  let assert Ok(retained) = storage.list(dir)
  assert list.length(retained) == dict.size(root.children)
  assert list.length(retained) == 1
  assert gc_visible_bytes(st, id) == before
}

pub fn reclaimer_interleaves_safely_with_root_publication_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let disk = local_fs.new(root)
  let loop = sample_loop("ws_local")
  let before_cas = process.new_subject()
  let storage =
    port.Storage(..disk, put_if_match: fn(path, etag, bytes) {
      // Enter the collector after Store stages a version but before its CAS.
      case process.receive(before_cas, 0) {
        Ok(#(version_count, offset, expected_deleted)) -> {
          let assert Ok(versions) =
            disk.list(loop_fence.version_directory(loop.id))
          assert list.length(versions) == version_count
          let now = gc_time(disk, loop.id) - offset
          let assert Ok(Some(plan)) = reclaimer.plan_loop(disk, loop.id, now)
          let assert Ok(#(_, count)) = reclaimer.delete_batch(disk, plan)
          assert count == expected_deleted
        }
        Error(Nil) -> Nil
      }
      disk.put_if_match(path, etag, bytes)
    })
  let assert Ok(st) = store.start_with_storage(storage, None)
  assert store.put_loop(st, loop) == Ok(loop)
  process.send(before_cas, #(1, 2, 0))
  let signal = gc_signal(loop.id, 10)
  assert store.put_signal(st, signal) == Ok(signal)
  // The collector fences and deletes the delayed version. The caller stages
  // a new one before retrying and publishes exactly one replacement signal.
  process.send(before_cas, #(2, 0, 1))
  let newest = gc_signal(loop.id, 20)
  assert store.put_signal(st, newest) == Ok(newest)
  let assert Ok(versions) = disk.list(loop_fence.version_directory(loop.id))
  assert list.length(versions) == 2
  assert store.list_signals(st, loop.id) == Ok([newest])
  let _ = remove_root(root)
}

pub fn replicas_can_reclaim_the_same_version_and_missing_roots_are_skipped_test() {
  let #(server, endpoint) = s3_loopback.start(4)
  let a = s3_loopback.storage(endpoint, "reclaim-replicas")
  let b = s3_loopback.storage(endpoint, "reclaim-replicas")
  let assert Ok(st) = store.start_with_storage(a, None)
  let loop = sample_loop("ws_local")
  assert store.put_loop(st, loop) == Ok(loop)
  let assert Ok(_) = store.put_signal(st, gc_signal(loop.id, 10))
  let retained = gc_signal(loop.id, 20)
  assert store.put_signal(st, retained) == Ok(retained)
  let now = gc_time(a, loop.id)
  // Both plans are made before either replica issues its delete.
  let assert Ok(Some(first)) = reclaimer.plan_loop(a, loop.id, now)
  let assert Ok(Some(second)) = reclaimer.plan_loop(b, loop.id, now)
  let reports = process.new_subject()
  list.each([#(a, first), #(b, second)], fn(pair) {
    let _ =
      process.spawn(fn() {
        process.send(reports, reclaimer.delete_batch(pair.0, pair.1))
      })
    Nil
  })
  let assert Ok(Ok(#(_, 1))) = process.receive(reports, 2000)
  let assert Ok(Ok(#(_, 1))) = process.receive(reports, 2000)
  let assert Ok([_]) = a.list(loop_fence.version_directory(loop.id))
  assert store.list_signals(st, loop.id) == Ok([retained])
  let path = "loop_versions/no_root/retained.json"
  let assert Ok(_) = a.put_if_none_match(path, <<>>)
  assert reclaimer.plan_loop(a, "no_root", gc_time(a, "no_root")) == Ok(None)
  let assert Ok(_) = a.read_object(path)
  s3_loopback.stop(server)
}

pub fn reclaimer_continues_after_corrupt_roots_and_failed_deletes_test() {
  let path = "/tmp/open-loop-storage-" <> random_hex(12)
  let disk = local_fs.new(path)
  let assert Ok(st) = store.start_with_storage(disk, None)
  let bad = "loop_a_corrupt"
  let blocked = "loop_b_blocked"
  let clean = "loop_c_clean"
  let loop = sample_loop("ws_local")
  list.each([blocked, clean], fn(id) {
    let assert Ok(_) = store.put_loop(st, model.Loop(..loop, id:))
    Nil
  })
  let assert Ok(_) = disk.write_atomic("loops/" <> bad <> ".json", <<255>>)
  let orphan = fn(id) { loop_fence.version_directory(id) <> "/orphan.json" }
  list.each([bad, blocked, clean], fn(id) {
    let assert Ok(_) = disk.put_if_none_match(orphan(id), <<>>)
    Nil
  })
  let attempts = process.new_subject()
  let storage =
    port.Storage(..disk, delete: fn(path) {
      process.send(attempts, path)
      case path == orphan(blocked) {
        True -> Error(port.PermissionDenied)
        False -> disk.delete(path)
      }
    })
  let cutoff = gc_time(disk, clean) + 1000
  let state =
    list.fold(list.repeat(Nil, 8), reclaimer.new_sweep(0), fn(state, _) {
      let assert #(next, Ok(_)) = reclaimer.step(storage, state, cutoff, 0)
      next
    })
  assert list.map(list.repeat(Nil, 4), fn(_) { process.receive(attempts, 0) })
    == [
      Ok(orphan(blocked)),
      Ok(orphan(blocked)),
      Ok(orphan(blocked)),
      Ok(orphan(clean)),
    ]
  assert disk.read_object(orphan(clean)) == Error(port.NotFound)
  let assert Ok(_) = disk.read_object(orphan(bad))
  let assert Ok(_) = disk.read_object(orphan(blocked))
  let assert #(_, Ok(_)) = reclaimer.step(storage, state, cutoff, 0)
  let _ = remove_root(path)
}

pub fn repeated_delete_failures_defer_new_fences_across_sweeps_test() {
  let path = "/tmp/open-loop-storage-" <> random_hex(12)
  let disk = local_fs.new(path)
  let assert Ok(st) = store.start_with_storage(disk, None)
  let loop = sample_loop("ws_local")
  assert store.put_loop(st, loop) == Ok(loop)
  let orphan = loop_fence.version_directory(loop.id) <> "/orphan.json"
  let assert Ok(_) = disk.put_if_none_match(orphan, <<>>)
  let root_puts = process.new_subject()
  let storage =
    port.Storage(
      ..disk,
      put_if_match: fn(path, etag, bytes) {
        process.send(root_puts, path)
        disk.put_if_match(path, etag, bytes)
      },
      delete: fn(_) { Error(port.PermissionDenied) },
    )
  let cutoff = gc_time(disk, loop.id)
  let tick = fn(state, monotonic_now) {
    let assert #(next, Ok(_)) =
      reclaimer.step(storage, state, cutoff, monotonic_now)
    next
  }
  let deferred =
    list.fold(list.repeat(Nil, 5), reclaimer.new_sweep(0), fn(state, _) {
      tick(state, 0)
    })
  let root_path = "loops/" <> loop.id <> ".json"
  assert process.receive(root_puts, 0) == Ok(root_path)
  assert process.receive(root_puts, 0) == Error(Nil)

  // Even a real root change must not cancel the delete cooldown.
  let assert Ok(_) =
    store.update_loop_cas(st, loop.id, fn(loop) {
      Ok(model.Loop(..loop, name: "A longer name recorded during the cooldown"))
    })
  let deferred =
    list.fold([60_000, 120_000, 180_000, 899_999], deferred, fn(state, at) {
      tick(state, at) |> tick(at)
    })
  assert process.receive(root_puts, 0) == Error(Nil)
  let assert Ok(_) = disk.read_object(orphan)

  // Once the cooldown and scan interval have elapsed the Loop can retry.
  let _ = tick(deferred, 960_000) |> tick(960_000)
  assert process.receive(root_puts, 0) == Ok(root_path)
  assert process.receive(root_puts, 0) == Error(Nil)
  let _ = remove_root(path)
}

pub fn reclaimer_uses_the_root_committed_after_the_version_listing_test() {
  let #(server, endpoint) = s3_loopback.start(4)
  let reader = s3_loopback.storage(endpoint, "reclaim-fresh")
  let writer = s3_loopback.storage(endpoint, "reclaim-fresh")
  let assert Ok(st) = store.start_with_storage(reader, None)
  let loop = sample_loop("ws_local")
  let path = "loops/" <> loop.id <> ".json"
  let dir = loop_fence.version_directory(loop.id)
  assert store.put_loop(st, loop) == Ok(loop)
  let assert Ok(_) = store.put_signal(st, gc_signal(loop.id, 1))
  let assert Ok(#(root, etag)) = loop_fence.read(reader, path)
  let newest = gc_signal(loop.id, 2)
  let assert Ok(staged) =
    loop_fence.stage_child(
      writer,
      root,
      "signals/" <> loop.id <> "/" <> newest.id <> ".json",
      json.to_string(model.signal_to_json(newest)),
      loop_fence.publication_deadline(),
    )
  let now = gc_time(reader, loop.id)
  let storage =
    port.Storage(..reader, list: fn(path_to_list) {
      let entries = reader.list(path_to_list)
      case path_to_list == dir {
        True -> {
          assert loop_fence.write(writer, path, etag, staged) == Ok(Nil)
        }
        False -> Nil
      }
      entries
    })
  let assert Ok(Some(plan)) = reclaimer.plan_loop(storage, loop.id, now)
  let assert Ok(#(_, 1)) = reclaimer.delete_batch(storage, plan)
  let assert Ok([_]) = reader.list(dir)
  assert store.list_signals(st, loop.id) == Ok([newest])
  s3_loopback.stop(server)
}

pub fn reclaimed_legacy_children_preserve_visible_records_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let storage = local_fs.new(root)
  let loop = sample_loop("ws_local")
  let loop_raw = json.to_string(model.loop_to_json(loop))
  let signal = gc_signal(loop.id, 15)
  let child_path = "signals/" <> loop.id <> "/" <> signal.id <> ".json"
  let raw = json.to_string(model.signal_to_json(signal))
  let assert Ok(_) =
    storage.write_atomic("loops/" <> loop.id <> ".json", <<loop_raw:utf8>>)
  let assert Ok(_) = storage.write_atomic(child_path, <<raw:utf8>>)
  let assert Ok(Some(plan)) = reclaimer.plan_loop(storage, loop.id, 0)
  let assert Ok(#(_, 0)) = reclaimer.delete_batch(storage, plan)
  let assert Ok(_) = storage.read_object(child_path)

  let assert Ok(st) = store.start_with_storage(storage, None)
  let before = gc_visible_bytes(st, loop.id)
  let stray = "signals/" <> loop.id <> "/not_imported.json"
  let assert Ok(_) = storage.write_atomic(stray, <<raw:utf8>>)
  let assert Ok(Some(plan)) =
    reclaimer.plan_loop(storage, loop.id, gc_time(storage, loop.id))
  let assert Ok(#(_, 1)) = reclaimer.delete_batch(storage, plan)
  assert storage.read_object(child_path) == Error(port.NotFound)
  let assert Ok(_) = storage.read_object(stray)
  assert gc_visible_bytes(st, loop.id) == before
  let _ = remove_root(root)
}

fn gc_time(storage: port.Storage, id: String) -> Int {
  let assert Ok(entries) = storage.list(loop_fence.version_directory(id))
  list.fold(entries, 0, fn(newest, entry) { int.max(newest, entry.mtime_ms) })
  + loop_fence.reclamation_grace_ms()
  + 1
}

fn gc_signal(loop_id: String, value: Int) -> model.Signal {
  model.Signal(
    "signal_gc",
    loop_id,
    "manual",
    "Observed",
    Some(value),
    dict.new(),
    "info",
    1,
  )
}

fn gc_visible_bytes(st: store.Store, id: String) -> String {
  let assert Ok(snapshot) = store.get_loop_snapshot(st, id)
  let assert Ok(#(_, children)) = store.snapshot_children(st, snapshot)
  let assert Ok(signals) = store.list_signals(st, id)
  let assert Ok(suggestions) = store.list_suggestions(st, id)
  let assert Ok(solutions) = store.list_solutions(st, id)
  let assert Ok(runs) = store.list_runs(st, id)
  let assert Ok(reflections) = store.list_reflections(st, id)
  assert children
    == store.LoopChildren(signals, suggestions, solutions, runs, reflections)
  json.object([
    #("loop", model.loop_to_json(store.snapshot_loop(snapshot))),
    #("signals", json.array(signals, model.signal_to_json)),
    #("suggestions", json.array(suggestions, model.suggestion_to_json)),
    #("solutions", json.array(solutions, model.solution_to_json)),
    #("runs", json.array(runs, model.build_run_to_json)),
    #("reflections", json.array(reflections, model.reflection_to_json)),
  ])
  |> json.to_string
}

pub fn migrated_and_new_loop_snapshots_skip_legacy_lists_test() {
  let #(server, endpoint) = s3_loopback.start(10)
  let storage = s3_loopback.storage(endpoint, "legacy-children")
  let legacy = sample_loop("ws_local")
  let raw = json.to_string(model.loop_to_json(legacy))
  let assert Ok(_) =
    storage.write_atomic("loops/" <> legacy.id <> ".json", <<raw:utf8>>)
  let signal = fn(id, loop_id) {
    model.Signal(
      id,
      loop_id,
      "manual",
      "Observed",
      Some(15),
      dict.new(),
      "info",
      1,
    )
  }
  let legacy_signal = signal("legacy_signal", legacy.id)
  let raw = json.to_string(model.signal_to_json(legacy_signal))
  let assert Ok(_) =
    storage.write_atomic("signals/" <> legacy.id <> "/legacy_signal.json", <<
      raw:utf8,
    >>)
  let assert Ok(st) = store.start_with_storage(storage, None)
  let new = model.Loop(..legacy, id: "loop_new")
  let new_signal = signal("new_signal", new.id)
  assert store.put_loop(st, new) == Ok(new)
  assert store.put_signal(st, new_signal) == Ok(new_signal)

  list.each([#(legacy, legacy_signal), #(new, new_signal)], fn(pair) {
    let #(loop, signal) = pair
    let before = s3_loopback.requests(server)
    let hits = s3_loopback.not_modified(server)
    let assert Ok(snapshot) = store.get_loop_snapshot(st, loop.id)
    let assert Ok(#(_, children)) = store.snapshot_children(st, snapshot)
    assert children.signals == [signal]
    assert s3_loopback.requests(server) == before + 1
    assert s3_loopback.not_modified(server) == hits + 1
  })
  s3_loopback.stop(server)
}

pub fn local_storage_path_etag_and_cas_test() {
  let root = "/tmp/open-loop-storage-" <> random_hex(12)
  let storage = local_fs.new("local://" <> root)
  assert storage.test_connection() == Ok("local")
  assert storage.mkdir_p("records") == Ok(Nil)
  assert storage.put_if_match("records/a.json", "missing", <<>>)
    == Error(port.PreconditionFailed)
  let assert Ok(old) =
    storage.put_if_none_match("records/a.json", <<"hello":utf8>>)
  assert old
    == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
  assert storage.put_if_none_match("records/a.json", <<>>)
    == Error(port.PreconditionFailed)
  let reply = process.new_subject()
  let lock = process.new_subject()
  let _ =
    process.spawn(fn() {
      let top = local_fs.new(root)
      process.send(
        reply,
        top.put_if_match("records/a.json", old, <<"replacement one":utf8>>),
      )
      process.send(lock, Nil)
    })
  process.send(
    reply,
    storage.put_if_match("records/a.json", old, <<"replacement two":utf8>>),
  )
  let assert Ok(a) = process.receive(reply, 1000)
  let assert Ok(b) = process.receive(reply, 1000)
  let assert Ok(_) = process.receive(lock, 1000)
  assert exactly_one_success(a, b, port.PreconditionFailed)
  let assert Ok(_) =
    storage.write_atomic("records/file.json.tmp.0123456789ab", <<>>)
  let assert Ok(entries) = storage.list("records")
  assert list.map(entries, fn(entry) { entry.path }) == ["records/a.json"]
  assert storage.read_object("records/file.json.tmp.0123456789ab")
    == Error(port.NotFound)
  assert_invalid_paths(storage)
  assert storage.delete("records/a.json") == Ok(Nil)
  assert storage.delete("records/a.json") == Error(port.NotFound)
  let _ = remove_root(root)
}

fn assert_invalid_paths(storage: port.Storage) -> Nil {
  list.each(
    ["", "/absolute", "a//b", "a/.", "a/../b", "a\\b", "a/\u{0000}", "a/"],
    fn(path) {
      assert storage.list(path) == Error(port.InvalidPath(path))
      assert storage.read_object(path) == Error(port.InvalidPath(path))
      assert storage.write_atomic(path, <<>>) == Error(port.InvalidPath(path))
      assert storage.put_if_match(path, "etag", <<>>)
        == Error(port.InvalidPath(path))
      assert storage.put_if_none_match(path, <<>>)
        == Error(port.InvalidPath(path))
      assert storage.delete(path) == Error(port.InvalidPath(path))
      assert storage.mkdir_p(path) == Error(port.InvalidPath(path))
    },
  )
}

pub fn dual_instance_s3_ssot_test() {
  let #(server, endpoint) = s3_loopback.start(1)
  let a = s3_loopback.storage(endpoint, "shared")
  let b = s3_loopback.storage(endpoint, "shared")
  let assert Ok(sa) = store.start_with_storage(a, None)
  let assert Ok(sb) = store.start_with_storage(b, None)
  let assert Ok(wa) = workspace.start_with_storage(a)
  let assert Ok(wb) = workspace.start_with_storage(b)
  let assert Ok(team) = workspace.create(wa.data, "Shared team", "gh:1", "ada")
  assert workspace.get(wb.data, team.id) == Ok(team)
  let assert Ok(#(invite, plaintext_invite)) =
    workspace.create_invite(wa.data, team.id, "gh:1")
  let assert Ok(preview) =
    workspace.preview_invite(wb.data, plaintext_invite, "gh:2")
  assert preview.workspace_id == team.id
  let assert Ok(_) =
    workspace.accept_invite(wb.data, plaintext_invite, "gh:2", "lin")
  assert workspace.is_member(wa.data, team.id, "gh:2")
  let assert Ok(#(token, plaintext)) =
    workspace.create_token(wa.data, team.id, workspace.McpToken, "api", "gh:1")
  let assert Ok(#(member_token, member_plaintext)) =
    workspace.create_token(
      wa.data,
      team.id,
      workspace.ConnectorToken,
      "station",
      "gh:2",
    )
  assert workspace.verify_token(wb.data, plaintext, workspace.McpToken)
    == Some(#(team.id, token.id))
  assert workspace.verify_token(
      wb.data,
      member_plaintext,
      workspace.ConnectorToken,
    )
    == Some(#(team.id, member_token.id))
  let assert Ok(_) =
    workspace.bind_github_installation(
      wa.data,
      team.id,
      123,
      "Acme",
      "Organization",
      "gh:1",
    )
  assert option_is_some(workspace.find_github_installation_for_repo(
    wb.data,
    team.id,
    "acme/demo",
  ))

  let loop = sample_loop(team.id)
  assert store.put_loop(sa, loop) == Ok(loop)
  let signal =
    model.Signal(
      "signal_fixture",
      loop.id,
      "manual",
      "Observed",
      Some(20),
      dict.new(),
      "info",
      1,
    )
  assert store.put_signal(sa, signal) == Ok(signal)
  assert store.list_signals(sb, loop.id) == Ok([signal])
  assert store.health(sb).storage_mode == "s3"
  let assert Ok(#(left, old)) = store.get_loop_with_etag(sa, loop.id)
  let assert Ok(#(right, same)) = store.get_loop_with_etag(sb, loop.id)
  assert old == same
  let results = process.new_subject()
  let _ =
    process.spawn(fn() {
      process.send(
        results,
        store.put_loop_if_match(sa, model.Loop(..left, current_value: 15), old),
      )
    })
  let _ =
    process.spawn(fn() {
      process.send(
        results,
        store.put_loop_if_match(
          sb,
          model.Loop(..right, current_value: 16),
          same,
        ),
      )
    })
  let assert Ok(first) = process.receive(results, 2000)
  let assert Ok(second) = process.receive(results, 2000)
  assert exactly_one_success(
    first,
    second,
    store.Conflict("stored record has changed"),
  )
  let winner = case first {
    Ok(w) -> Ok(w)
    Error(_) -> second
  }
  assert store.get_loop(sa, loop.id) == winner
  let assert Ok(next) =
    store.update_loop_cas(sb, loop.id, fn(w) {
      Ok(model.Loop(..w, current_value: 10))
    })
  assert next.current_value == 10

  assert workspace.revoke_token(wa.data, team.id, token.id)
    == Ok(workspace.McpToken)
  assert workspace.verify_token(wb.data, plaintext, workspace.McpToken) == None
  assert a.read_object("workspace_tokens/" <> token.token_hash <> ".json")
    == Error(port.NotFound)
  let assert Ok(#(_, disconnected)) =
    workspace.remove_member(wa.data, team.id, "gh:2")
  assert disconnected == [member_token.id]
  assert !workspace.is_member(wb.data, team.id, "gh:2")
  assert !workspace.is_token_active(wb.data, team.id, member_token.id)
  assert workspace.verify_token(
      wb.data,
      member_plaintext,
      workspace.ConnectorToken,
    )
    == None
  assert a.read_object("workspace_invites/" <> invite.token_hash <> ".json")
    == Error(port.NotFound)
  s3_loopback.stop(server)
}

pub fn s3_workspace_migration_resumes_without_overwriting_test() {
  let #(server, endpoint) = s3_loopback.start(1)
  let a = s3_loopback.storage(endpoint, "legacy")
  let b = s3_loopback.storage(endpoint, "legacy")
  let legacy = fn(id, name) {
    json.object([
      #("id", json.string(id)),
      #("name", json.string(name)),
      #("created_by", json.string("gh:1")),
      #("created_at_ms", json.int(1)),
      #("updated_at_ms", json.int(1)),
    ])
  }
  let partial = legacy("ws_already_copied", "Retained change") |> json.to_string
  let old =
    json.array(
      [
        legacy("ws_already_copied", "Older name"),
        legacy("ws_legacy", "Imported"),
      ],
      fn(v) { v },
    )
    |> json.to_string
  let assert Ok(_) =
    a.write_atomic("workspaces/ws_already_copied.json", <<partial:utf8>>)
  let assert Ok(_) = a.write_atomic("workspaces.json", <<old:utf8>>)
  let assert Ok(first) = workspace.start_with_storage(a)
  let assert Ok(second) = workspace.start_with_storage(b)
  let assert Ok(imported) = workspace.get(second.data, "ws_legacy")
  assert imported.name == "Imported"
  let assert Ok(existing) = workspace.get(first.data, "ws_already_copied")
  assert existing.name == "Retained change"
  let assert Ok(archive) = a.read_object("workspaces.json.migrated")
  assert bit_array.to_string(archive.bytes) == Ok(old)
  assert a.read_object("workspaces.json") == Error(port.NotFound)
  assert workspace.delete(second.data, imported.id) == Ok(Nil)
  let assert Ok(third) = workspace.start_with_storage(a)
  assert result.is_error(workspace.get(third.data, imported.id))
  s3_loopback.stop(server)
}

pub fn workspace_membership_lookup_is_scoped_and_prunes_old_grants_test() {
  let #(server, endpoint) = s3_loopback.start(2)
  let storage = s3_loopback.storage(endpoint, "member-index")
  let assert Ok(started) = workspace.start_with_storage(storage)
  let ws = started.data
  let assert Ok(team) = workspace.create(ws, "Team", "gh:1", "ada")
  list.each(list.repeat(Nil, 7), fn(_) {
    let assert Ok(_) = workspace.create(ws, "Unrelated", "gh:9", "unrelated")
    Nil
  })
  let before = s3_loopback.requests(server)
  assert workspace.is_known_member(ws, "gh:1") == Ok(True)
  assert s3_loopback.requests(server) == before + 2
  let before = s3_loopback.requests(server)
  assert workspace.list_for_user(ws, "gh:1") == Ok([team])
  assert s3_loopback.requests(server) == before + 2
  let before = s3_loopback.requests(server)
  assert workspace.is_known_member(ws, "gh:404") == Ok(False)
  assert s3_loopback.requests(server) == before + 1

  let assert Ok(#(_, invite)) = workspace.create_invite(ws, team.id, "gh:1")
  let assert Ok(_) = workspace.accept_invite(ws, invite, "gh:2", "lin")
  let dir = "workspace_members/" <> s3_sigv4.hash(<<"gh:2":utf8>>)
  let assert Ok([first]) = storage.list(dir)
  let assert Ok(_) = workspace.remove_member(ws, team.id, "gh:2")
  assert storage.read_object(first.path) == Error(port.NotFound)
  assert workspace.list_for_user(ws, "gh:2") == Ok([])
  // A different invite can grant the membership again even as a replica
  // cleans up an orphan for an older grant.
  let assert Ok(#(_, next_invite)) =
    workspace.create_invite(ws, team.id, "gh:1")
  let assert Ok(current) =
    workspace.accept_invite(ws, next_invite, "gh:2", "lin")
  let assert Ok([second]) = storage.list(dir)
  assert second.path != first.path
  let assert Ok(_) =
    storage.write_atomic(first.path, <<"{\"basis\":null}":utf8>>)
  assert workspace.list_for_user(ws, "gh:2") == Ok([current])
  assert storage.read_object(first.path) == Error(port.NotFound)
  let assert Ok(_) = workspace.delete(ws, team.id)
  assert storage.list(dir) == Ok([])
  s3_loopback.stop(server)
}

pub fn workspace_member_indexes_backfill_and_protect_an_inflight_grant_test() {
  let #(server, endpoint) = s3_loopback.start(5)
  let storage = s3_loopback.storage(endpoint, "backfill")
  let old =
    "{\"id\":\"ws_existing\",\"name\":\"Pre-index team\",\"created_by\":\"gh:1\","
    <> "\"created_at_ms\":1,\"updated_at_ms\":1,\"members\":[{\"user_id\":\"gh:1\",\"login\":\"ada\",\"added_at_ms\":1}]}"
  let assert Ok(_) =
    storage.write_atomic("workspaces/ws_existing.json", <<old:utf8>>)
  let assert Ok(started) = workspace.start_with_storage(storage)
  let ws = started.data
  assert workspace.is_known_member(ws, "gh:1") == Ok(True)
  let canonical =
    "workspace_members/"
    <> s3_sigv4.hash(<<"gh:1":utf8>>)
    <> "/ws_existing.json"
  let assert Ok(_) = storage.read_object(canonical)
  let assert Ok(object) = storage.read_object("workspaces/ws_existing.json")
  let pending =
    "workspace_members/"
    <> s3_sigv4.hash(<<"gh:2":utf8>>)
    <> "/ws_existing~pending.json"
  let raw =
    json.object([#("basis", json.string(object.etag))]) |> json.to_string
  let assert Ok(_) = storage.write_atomic(pending, <<raw:utf8>>)
  assert workspace.is_known_member(ws, "gh:2") == Ok(False)
  let assert Ok(_) = storage.read_object(pending)
  let assert Ok(_) = workspace.rename(ws, "ws_existing", "Changed")
  assert workspace.is_known_member(ws, "gh:2") == Ok(False)
  assert storage.read_object(pending) == Error(port.NotFound)
  s3_loopback.stop(server)
}

fn option_is_some(value) {
  case value {
    Some(_) -> True
    None -> False
  }
}

fn exactly_one_success(a: Result(_, e), b: Result(_, e), expected: e) -> Bool {
  case a, b {
    Ok(_), Error(e) | Error(e), Ok(_) -> e == expected
    _, _ -> False
  }
}

fn sample_loop(workspace_id: String) -> model.Loop {
  let raw =
    "{\"id\":\"loop_fixture\",\"name\":\"Fixture\",\"repo\":\"acme/demo\","
    <> "\"template\":\"custom\",\"stage\":\"observing\",\"metric_name\":\"ms\","
    <> "\"target_value\":10,\"baseline_value\":20,\"current_value\":20,"
    <> "\"cycle\":1,\"max_cycles\":5,\"active_pr_url\":null,\"created_at_ms\":1,\"updated_at_ms\":1}"
  let assert Ok(loop) = json.parse(raw, model.legacy_loop_decoder(workspace_id))
  model.Loop(..loop, schema_version: model.current_schema_version)
}

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_ffi", "remove_dir_recursive")
fn remove_root(root: String) -> Result(Nil, String)
