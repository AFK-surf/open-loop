//// Multi-tenant Workspace directory, equal-member access control, invites,
//// and per-workspace scoped tokens (connector + MCP).
////
//// Design rule: all members of a workspace are equal (zero owner/admin/member
//// role hierarchy). Every member can manage loops, invite/remove members
//// (except removing the last member), and mint/revoke per-workspace station
//// connector (`ol_conn_*`) and MCP (`ol_mcp_*`) tokens.

import gleam/bit_array
import gleam/crypto
import gleam/dynamic/decode.{type Decoder}
import gleam/erlang/process.{type Subject}
import gleam/int
import gleam/json.{type Json}
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/order
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string
import logging
import open_loop/storage/local_fs
import open_loop/storage/port.{type Storage, type StorageError}

pub const local_workspace_id = "ws_local"

pub const max_name_length = 120

pub const invite_ttl_ms = 604_800_000

pub type TokenKind {
  ConnectorToken
  McpToken
}

pub type Member {
  Member(
    user_id: String,
    login: String,
    added_at_ms: Int,
    index_generation: Option(String),
  )
}

pub type Invite {
  Invite(
    id: String,
    workspace_id: String,
    token_hash: String,
    created_by: String,
    created_at_ms: Int,
    expires_at_ms: Int,
    revoked_at_ms: Option(Int),
    used_by: List(String),
  )
}

pub type WorkspaceToken {
  WorkspaceToken(
    id: String,
    workspace_id: String,
    kind: TokenKind,
    label: String,
    token_hash: String,
    prefix: String,
    created_by: String,
    created_at_ms: Int,
    revoked_at_ms: Option(Int),
  )
}

pub type GitHubInstallation {
  GitHubInstallation(
    installation_id: Int,
    account_login: String,
    account_type: String,
    connected_by: String,
    connected_at_ms: Int,
  )
}

pub type Workspace {
  Workspace(
    id: String,
    name: String,
    created_by: String,
    created_at_ms: Int,
    updated_at_ms: Int,
    members: List(Member),
    invites: List(Invite),
    tokens: List(WorkspaceToken),
    github_installations: List(GitHubInstallation),
  )
}

pub type WorkspaceError {
  WsNotFound(String)
  WsForbidden(String)
  WsInvalid(String)
  WsConflict(String)
  WsIoError(String)
}

pub opaque type WorkspaceStore {
  WorkspaceStore(subject: Subject(Message))
}

pub type InvitePreview {
  InvitePreview(
    workspace_id: String,
    workspace_name: String,
    member_count: Int,
    already_member: Bool,
    expires_at_ms: Int,
  )
}

pub opaque type Message {
  GetStorage(reply: Subject(Storage))
}

pub fn from_name(name: process.Name(Message)) -> WorkspaceStore {
  WorkspaceStore(subject: process.named_subject(name))
}

pub fn start() -> Result(actor.Started(WorkspaceStore), actor.StartError) {
  start_with_options(None, None)
}

pub fn start_with_dir(
  data_dir: String,
) -> Result(actor.Started(WorkspaceStore), actor.StartError) {
  start_with_storage(local_fs.new(data_dir))
}

pub fn start_with_storage(
  storage: Storage,
) -> Result(actor.Started(WorkspaceStore), actor.StartError) {
  start_with_options(Some(storage), None)
}

pub fn supervised(
  data_dir: String,
  name: process.Name(Message),
) -> supervision.ChildSpecification(WorkspaceStore) {
  supervised_with_storage(local_fs.new(data_dir), name)
}

pub fn supervised_with_storage(
  storage: Storage,
  name: process.Name(Message),
) -> supervision.ChildSpecification(WorkspaceStore) {
  supervision.worker(fn() { start_with_options(Some(storage), Some(name)) })
}

fn start_with_options(
  configured: Option(Storage),
  name: Option(process.Name(Message)),
) -> Result(actor.Started(WorkspaceStore), actor.StartError) {
  let builder =
    actor.new_with_initialiser(port.operation_timeout_ms + 15_000, fn(self) {
      let storage = case configured {
        None -> local_fs.new(ephemeral_root())
        Some(storage) -> storage
      }
      case
        migrate(storage)
        |> result.try(fn(_) { backfill_member_indexes(storage) })
      {
        Error(error) -> Error(string.inspect(error))
        Ok(_) ->
          Ok(
            actor.initialised(storage) |> actor.returning(WorkspaceStore(self)),
          )
      }
    })
    |> actor.on_message(fn(storage, message) {
      let GetStorage(reply) = message
      process.send(reply, storage)
      actor.continue(storage)
    })
  case name {
    Some(n) -> builder |> actor.named(n) |> actor.start
    None -> builder |> actor.start
  }
}

fn backend(ws: WorkspaceStore) -> Result(Storage, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, GetStorage(reply))
  process.receive(reply, 3000)
  |> result.replace_error(WsIoError("workspace store timeout"))
}

pub fn list_all(ws: WorkspaceStore) -> List(Workspace) {
  backend(ws) |> result.try(read_all) |> result.unwrap([])
}

pub fn list_for_user(
  ws: WorkspaceStore,
  user_id: String,
) -> Result(List(Workspace), WorkspaceError) {
  use storage <- result.try(backend(ws))
  read_for_user(storage, user_id)
}

pub fn get(
  ws: WorkspaceStore,
  ws_id: String,
) -> Result(Workspace, WorkspaceError) {
  use storage <- result.try(backend(ws))
  read_workspace(storage, ws_id) |> result.map(fn(pair) { pair.0 })
}

pub fn is_member(ws: WorkspaceStore, ws_id: String, user_id: String) -> Bool {
  get(ws, ws_id) |> result.map(has_member(_, user_id)) |> result.unwrap(False)
}

pub fn is_known_member(
  ws: WorkspaceStore,
  user_id: String,
) -> Result(Bool, WorkspaceError) {
  use storage <- result.try(backend(ws))
  use paths <- result.try(membership_paths(storage, user_id))
  has_membership(storage, user_id, paths)
}

pub fn ensure_local(ws: WorkspaceStore) -> Result(Workspace, WorkspaceError) {
  use storage <- result.try(backend(ws))
  case read_workspace(storage, local_workspace_id) {
    Ok(#(local, _)) -> Ok(local)
    Error(WsNotFound(_)) -> {
      let local = new_workspace(local_workspace_id, "Local", "local", [])
      case create_workspace(storage, local) {
        Error(WsConflict(_)) -> get(ws, local_workspace_id)
        outcome -> outcome
      }
    }
    Error(error) -> Error(error)
  }
}

pub fn ensure_user(
  ws: WorkspaceStore,
  user_id: String,
  login: String,
) -> Result(List(Workspace), WorkspaceError) {
  backend(ws)
  |> result.try(fn(storage) { refresh_user(storage, user_id, login) })
}

fn refresh_user(
  storage: Storage,
  user_id: String,
  login: String,
) -> Result(List(Workspace), WorkspaceError) {
  use mine <- result.try(read_for_user(storage, user_id))
  case mine {
    [] -> {
      let name = case string.trim(login) {
        "" -> "Workspace"
        name -> string.slice(name, 0, max_name_length)
      }
      ensure_personal(storage, user_id, login, name, 0)
      |> result.map(fn(personal) { [personal] })
    }
    _ ->
      list.try_fold(mine, [], fn(refreshed, w) {
        case
          change(storage, w.id, fn(current) {
            use _ <- result.try(require_member(current, user_id))
            let members =
              list.map(current.members, fn(member) {
                case member.user_id == user_id {
                  True -> Member(..member, login:)
                  False -> member
                }
              })
            let updated = Workspace(..current, members:)
            Ok(#(Some(updated), updated))
          })
        {
          Ok(updated) -> Ok([updated, ..refreshed])
          Error(WsForbidden(_)) | Error(WsNotFound(_)) -> Ok(refreshed)
          Error(error) -> Error(error)
        }
      })
      |> result.map(list.reverse)
  }
}

fn ensure_personal(
  storage: Storage,
  user_id: String,
  login: String,
  name: String,
  generation: Int,
) -> Result(Workspace, WorkspaceError) {
  let id =
    "ws_"
    <> string.slice(
      sha256_hex(user_id <> ":" <> int.to_string(generation)),
      0,
      24,
    )
  let personal =
    new_workspace(id, name, user_id, [
      Member(user_id:, login:, added_at_ms: now_ms(), index_generation: None),
    ])
  case create_workspace(storage, personal) {
    Error(WsConflict(_)) ->
      case read_workspace(storage, id) {
        Ok(#(current, _)) ->
          case has_member(current, user_id) {
            True -> Ok(current)
            False ->
              ensure_personal(storage, user_id, login, name, generation + 1)
          }
        Error(WsNotFound(_)) ->
          ensure_personal(storage, user_id, login, name, generation + 1)
        Error(error) -> Error(error)
      }
    result -> result
  }
}

pub fn create(
  ws: WorkspaceStore,
  name: String,
  creator_id: String,
  creator_login: String,
) -> Result(Workspace, WorkspaceError) {
  use name <- result.try(workspace_name(name))
  use storage <- result.try(backend(ws))
  let members = case creator_id {
    "" -> []
    _ -> [
      Member(
        user_id: creator_id,
        login: creator_login,
        added_at_ms: now_ms(),
        index_generation: None,
      ),
    ]
  }
  new_workspace("ws_" <> random_hex(6), name, creator_id, members)
  |> create_workspace(storage, _)
}

pub fn rename(
  ws: WorkspaceStore,
  ws_id: String,
  name: String,
) -> Result(Workspace, WorkspaceError) {
  use name <- result.try(workspace_name(name))
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    let updated = Workspace(..w, name:, updated_at_ms: now_ms())
    Ok(#(Some(updated), updated))
  })
}

pub fn delete(
  ws: WorkspaceStore,
  ws_id: String,
) -> Result(Nil, WorkspaceError) {
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(_) { Ok(#(None, Nil)) })
}

pub fn remove_member(
  ws: WorkspaceStore,
  ws_id: String,
  target_user_id: String,
) -> Result(#(Workspace, List(String)), WorkspaceError) {
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    case has_member(w, target_user_id), w.members {
      False, _ -> Error(WsNotFound("member not found in workspace"))
      True, [_] ->
        Error(WsConflict("cannot remove the last member of a workspace"))
      True, _ -> {
        let now = now_ms()
        let revoked_conn_ids =
          list.filter_map(w.tokens, fn(token) {
            case
              token.created_by == target_user_id
              && token.kind == ConnectorToken
              && option.is_none(token.revoked_at_ms)
            {
              True -> Ok(token.id)
              False -> Error(Nil)
            }
          })
        let updated =
          Workspace(
            ..w,
            members: list.filter(w.members, fn(m) {
              m.user_id != target_user_id
            }),
            invites: list.map(w.invites, fn(invite) {
              case
                {
                  invite.created_by == target_user_id
                  || list.contains(invite.used_by, target_user_id)
                }
                && option.is_none(invite.revoked_at_ms)
              {
                True -> Invite(..invite, revoked_at_ms: Some(now))
                False -> invite
              }
            }),
            tokens: list.map(w.tokens, fn(token) {
              case
                token.created_by == target_user_id
                && option.is_none(token.revoked_at_ms)
              {
                True -> WorkspaceToken(..token, revoked_at_ms: Some(now))
                False -> token
              }
            }),
            github_installations: list.filter(
              w.github_installations,
              fn(installation) {
                installation.account_type != "User"
                || installation.connected_by != target_user_id
              },
            ),
            updated_at_ms: now,
          )
        Ok(#(Some(updated), #(updated, revoked_conn_ids)))
      }
    }
  })
}

pub fn create_invite(
  ws: WorkspaceStore,
  ws_id: String,
  created_by: String,
) -> Result(#(Invite, String), WorkspaceError) {
  use storage <- result.try(backend(ws))
  let plaintext = "ol_inv_" <> random_hex(20)
  let now = now_ms()
  let invite =
    Invite(
      id: "inv_" <> random_hex(6),
      workspace_id: ws_id,
      token_hash: sha256_hex(plaintext),
      created_by:,
      created_at_ms: now,
      expires_at_ms: now + invite_ttl_ms,
      revoked_at_ms: None,
      used_by: [],
    )
  change(storage, ws_id, fn(w) {
    use _ <- result.try(require_creator(w, created_by))
    use _ <- result.try(write_index(
      storage,
      invite_index(invite.token_hash),
      w.id,
      "invite_id",
      invite.id,
    ))
    let updated =
      Workspace(
        ..w,
        invites: list.append(w.invites, [invite]),
        updated_at_ms: now_ms(),
      )
    Ok(#(Some(updated), #(invite, plaintext)))
  })
}

pub fn preview_invite(
  ws: WorkspaceStore,
  plaintext: String,
  user_id: String,
) -> Result(InvitePreview, WorkspaceError) {
  use storage <- result.try(backend(ws))
  let hash = sha256_hex(string.trim(plaintext))
  use #(ws_id, invite_id) <- result.try(invite_lookup(storage, hash))
  use #(w, _) <- result.try(read_workspace(storage, ws_id))
  use invite <- result.map(valid_invite(storage, w, invite_id, hash))
  InvitePreview(
    workspace_id: w.id,
    workspace_name: w.name,
    member_count: list.length(w.members),
    already_member: has_member(w, user_id),
    expires_at_ms: invite.expires_at_ms,
  )
}

pub fn accept_invite(
  ws: WorkspaceStore,
  plaintext: String,
  user_id: String,
  login: String,
) -> Result(Workspace, WorkspaceError) {
  use storage <- result.try(backend(ws))
  let hash = sha256_hex(string.trim(plaintext))
  use #(ws_id, invite_id) <- result.try(invite_lookup(storage, hash))
  change(storage, ws_id, fn(w) {
    use invite <- result.try(valid_invite(storage, w, invite_id, hash))
    let now = now_ms()
    let #(members, invites) = case has_member(w, user_id) {
      True -> #(
        list.map(w.members, fn(m) {
          case m.user_id == user_id {
            True -> Member(..m, login:)
            False -> m
          }
        }),
        w.invites,
      )
      False -> #(
        list.append(w.members, [
          Member(
            user_id:,
            login:,
            added_at_ms: now,
            index_generation: Some(random_hex(12)),
          ),
        ]),
        list.map(w.invites, fn(i) {
          case i.id == invite.id && !list.contains(i.used_by, user_id) {
            True -> Invite(..i, used_by: list.append(i.used_by, [user_id]))
            False -> i
          }
        }),
      )
    }
    let updated = Workspace(..w, members:, invites:, updated_at_ms: now)
    Ok(#(Some(updated), updated))
  })
}

pub fn revoke_invite(
  ws: WorkspaceStore,
  ws_id: String,
  invite_id: String,
) -> Result(Nil, WorkspaceError) {
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    use _ <- result.try(
      list.find(w.invites, fn(invite) { invite.id == invite_id })
      |> result.replace_error(WsNotFound("invite not found")),
    )
    let now = now_ms()
    let invites =
      list.map(w.invites, fn(invite) {
        case invite.id == invite_id {
          True -> Invite(..invite, revoked_at_ms: Some(now))
          False -> invite
        }
      })
    Ok(#(Some(Workspace(..w, invites:, updated_at_ms: now)), Nil))
  })
}

pub fn create_token(
  ws: WorkspaceStore,
  ws_id: String,
  kind: TokenKind,
  label: String,
  created_by: String,
) -> Result(#(WorkspaceToken, String), WorkspaceError) {
  use storage <- result.try(backend(ws))
  let #(head, default_label) = case kind {
    ConnectorToken -> #("ol_conn_", "Station connector")
    McpToken -> #("ol_mcp_", "MCP client")
  }
  let label = case string.trim(label) {
    "" -> default_label
    name -> string.slice(name, 0, 80)
  }
  let plaintext = head <> random_hex(24)
  let token =
    WorkspaceToken(
      id: "tok_" <> random_hex(6),
      workspace_id: ws_id,
      kind:,
      label:,
      token_hash: sha256_hex(plaintext),
      prefix: string.slice(plaintext, 0, 14),
      created_by:,
      created_at_ms: now_ms(),
      revoked_at_ms: None,
    )
  change(storage, ws_id, fn(w) {
    use _ <- result.try(require_creator(w, created_by))
    use _ <- result.try(write_index(
      storage,
      token_index(token.token_hash),
      w.id,
      "token_id",
      token.id,
    ))
    let updated =
      Workspace(
        ..w,
        tokens: list.append(w.tokens, [token]),
        updated_at_ms: now_ms(),
      )
    Ok(#(Some(updated), #(token, plaintext)))
  })
}

pub fn revoke_token(
  ws: WorkspaceStore,
  ws_id: String,
  token_id: String,
) -> Result(TokenKind, WorkspaceError) {
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    use found <- result.try(
      list.find(w.tokens, fn(token) { token.id == token_id })
      |> result.replace_error(WsNotFound("token not found")),
    )
    let now = now_ms()
    let tokens =
      list.map(w.tokens, fn(token) {
        case token.id == token_id {
          True -> WorkspaceToken(..token, revoked_at_ms: Some(now))
          False -> token
        }
      })
    Ok(#(Some(Workspace(..w, tokens:, updated_at_ms: now)), found.kind))
  })
}

pub fn verify_token(
  ws: WorkspaceStore,
  plaintext: String,
  kind: TokenKind,
) -> Option(#(String, String)) {
  verify_token_result(ws, plaintext, kind) |> result.unwrap(None)
}

pub fn verify_token_result(
  ws: WorkspaceStore,
  plaintext: String,
  kind: TokenKind,
) -> Result(Option(#(String, String)), WorkspaceError) {
  let clean = string.trim(plaintext)
  case clean {
    "" -> Ok(None)
    _ ->
      case verify_token_from_storage(ws, sha256_hex(clean), kind) {
        Ok(hit) -> Ok(Some(hit))
        Error(WsNotFound(_)) -> Ok(None)
        Error(error) -> Error(error)
      }
  }
}

fn verify_token_from_storage(
  ws: WorkspaceStore,
  hash: String,
  kind: TokenKind,
) -> Result(#(String, String), WorkspaceError) {
  use storage <- result.try(backend(ws))
  use #(ws_id, token_id) <- result.try(read_index(
    storage,
    token_index(hash),
    "token_id",
  ))
  use #(w, _) <- result.try(read_workspace(storage, ws_id))
  use _ <- result.map(
    list.find(w.tokens, fn(token) {
      token.id == token_id
      && token.kind == kind
      && option.is_none(token.revoked_at_ms)
      && crypto.secure_compare(<<token.token_hash:utf8>>, <<hash:utf8>>)
    })
    |> result.replace_error(WsNotFound("token not found")),
  )
  #(ws_id, token_id)
}

pub fn is_token_active(
  ws: WorkspaceStore,
  ws_id: String,
  token_id: String,
) -> Bool {
  get(ws, ws_id)
  |> result.map(fn(w) {
    list.any(w.tokens, fn(token) {
      token.id == token_id && option.is_none(token.revoked_at_ms)
    })
  })
  |> result.unwrap(False)
}

pub fn bind_github_installation(
  ws: WorkspaceStore,
  ws_id: String,
  installation_id: Int,
  account_login: String,
  account_type: String,
  connected_by: String,
) -> Result(Workspace, WorkspaceError) {
  let account_login = string.trim(account_login)
  use _ <- result.try(case installation_id <= 0 || account_login == "" {
    True -> Error(WsInvalid("invalid GitHub App installation metadata"))
    False -> Ok(Nil)
  })
  let account_type = case string.trim(account_type) {
    "" -> "Organization"
    value -> value
  }
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    let now = now_ms()
    let kept =
      list.filter(w.github_installations, fn(installation) {
        installation.installation_id != installation_id
        && string.lowercase(installation.account_login)
        != string.lowercase(account_login)
      })
    let installation =
      GitHubInstallation(
        installation_id:,
        account_login:,
        account_type:,
        connected_by:,
        connected_at_ms: now,
      )
    let updated =
      Workspace(
        ..w,
        github_installations: list.append(kept, [installation]),
        updated_at_ms: now,
      )
    Ok(#(Some(updated), updated))
  })
}

pub fn unbind_github_installation(
  ws: WorkspaceStore,
  ws_id: String,
  installation_id: Int,
) -> Result(Workspace, WorkspaceError) {
  use storage <- result.try(backend(ws))
  change(storage, ws_id, fn(w) {
    let installations =
      list.filter(w.github_installations, fn(installation) {
        installation.installation_id != installation_id
      })
    case installations == w.github_installations {
      True ->
        Error(WsNotFound("GitHub installation not connected to this workspace"))
      False -> {
        let updated =
          Workspace(
            ..w,
            github_installations: installations,
            updated_at_ms: now_ms(),
          )
        Ok(#(Some(updated), updated))
      }
    }
  })
}

pub fn find_github_installation_for_repo(
  ws: WorkspaceStore,
  ws_id: String,
  repo: String,
) -> Option(GitHubInstallation) {
  let owner = case string.split(string.trim(repo), "/") {
    [owner, ..] -> string.lowercase(string.trim(owner))
    _ -> ""
  }
  case owner {
    "" -> None
    _ ->
      get(ws, ws_id)
      |> result.try(fn(w) {
        list.find(w.github_installations, fn(installation) {
          string.lowercase(installation.account_login) == owner
        })
        |> result.replace_error(WsNotFound("GitHub installation not found"))
      })
      |> option.from_result
  }
}

pub fn token_kind_to_string(kind: TokenKind) -> String {
  case kind {
    ConnectorToken -> "connector"
    McpToken -> "mcp"
  }
}

pub fn token_kind_from_string(raw: String) -> Result(TokenKind, String) {
  case string.lowercase(string.trim(raw)) {
    "connector" -> Ok(ConnectorToken)
    "mcp" -> Ok(McpToken)
    other -> Error("token kind must be connector or mcp, got: " <> other)
  }
}

pub fn summary_to_json(w: Workspace) -> Json {
  json.object([
    #("id", json.string(w.id)),
    #("name", json.string(w.name)),
    #("member_count", json.int(list.length(w.members))),
    #("created_at_ms", json.int(w.created_at_ms)),
    #("updated_at_ms", json.int(w.updated_at_ms)),
  ])
}

pub fn detail_to_json(w: Workspace) -> Json {
  let now = now_ms()
  let active_invites =
    list.filter(w.invites, fn(inv) {
      option.is_none(inv.revoked_at_ms) && inv.expires_at_ms > now
    })
  let active_tokens =
    list.filter(w.tokens, fn(tok) { option.is_none(tok.revoked_at_ms) })
  json.object([
    #("id", json.string(w.id)),
    #("name", json.string(w.name)),
    #("created_by", json.string(w.created_by)),
    #("created_at_ms", json.int(w.created_at_ms)),
    #("updated_at_ms", json.int(w.updated_at_ms)),
    #("members", json.array(w.members, member_to_json)),
    #("invites", json.array(active_invites, invite_to_json)),
    #("tokens", json.array(active_tokens, token_to_json)),
    #(
      "github_installations",
      json.array(w.github_installations, github_installation_to_json),
    ),
  ])
}

pub fn github_installation_to_json(inst: GitHubInstallation) -> Json {
  json.object([
    #("installation_id", json.int(inst.installation_id)),
    #("account_login", json.string(inst.account_login)),
    #("account_type", json.string(inst.account_type)),
    #("connected_by", json.string(inst.connected_by)),
    #("connected_at_ms", json.int(inst.connected_at_ms)),
  ])
}

pub fn member_to_json(m: Member) -> Json {
  json.object([
    #("user_id", json.string(m.user_id)),
    #("login", json.string(m.login)),
    #("added_at_ms", json.int(m.added_at_ms)),
  ])
}

pub fn invite_to_json(inv: Invite) -> Json {
  json.object([
    #("id", json.string(inv.id)),
    #("workspace_id", json.string(inv.workspace_id)),
    #("created_by", json.string(inv.created_by)),
    #("created_at_ms", json.int(inv.created_at_ms)),
    #("expires_at_ms", json.int(inv.expires_at_ms)),
    #("use_count", json.int(list.length(inv.used_by))),
    #("used_by", json.array(inv.used_by, json.string)),
  ])
}

pub fn token_to_json(tok: WorkspaceToken) -> Json {
  json.object([
    #("id", json.string(tok.id)),
    #("workspace_id", json.string(tok.workspace_id)),
    #("kind", json.string(token_kind_to_string(tok.kind))),
    #("label", json.string(tok.label)),
    #("prefix", json.string(tok.prefix)),
    #("created_by", json.string(tok.created_by)),
    #("created_at_ms", json.int(tok.created_at_ms)),
  ])
}

fn sha256_hex(raw: String) -> String {
  crypto.hash(crypto.Sha256, <<raw:utf8>>)
  |> bit_array.base16_encode
  |> string.lowercase
}

const workspace_dir = "workspaces"

const legacy_key = "workspaces.json"

const migrated_key = "workspaces.json.migrated"

const tombstone = <<"null":utf8>>

const max_cas_attempts = 4

fn workspace_key(id: String) -> String {
  workspace_dir <> "/" <> id <> ".json"
}

fn token_index(hash: String) -> String {
  "workspace_tokens/" <> hash <> ".json"
}

fn invite_index(hash: String) -> String {
  "workspace_invites/" <> hash <> ".json"
}

fn workspace_name(value: String) -> Result(String, WorkspaceError) {
  let name = string.trim(value)
  case name == "" || string.length(name) > max_name_length {
    True ->
      Error(WsInvalid(
        "workspace name must be 1.."
        <> int.to_string(max_name_length)
        <> " characters",
      ))
    False -> Ok(name)
  }
}

fn new_workspace(
  id: String,
  name: String,
  created_by: String,
  members: List(Member),
) -> Workspace {
  let now = now_ms()
  Workspace(
    id:,
    name:,
    created_by:,
    created_at_ms: now,
    updated_at_ms: now,
    members:,
    invites: [],
    tokens: [],
    github_installations: [],
  )
}

fn has_member(w: Workspace, user_id: String) -> Bool {
  list.any(w.members, fn(m) { m.user_id == user_id })
}

fn require_member(
  w: Workspace,
  user_id: String,
) -> Result(Nil, WorkspaceError) {
  case has_member(w, user_id) {
    True -> Ok(Nil)
    False -> Error(WsForbidden("workspace membership required"))
  }
}

fn require_creator(
  w: Workspace,
  user_id: String,
) -> Result(Nil, WorkspaceError) {
  case user_id {
    "local" | "token" -> Ok(Nil)
    _ -> require_member(w, user_id)
  }
}

fn read_workspace(
  storage: Storage,
  id: String,
) -> Result(#(Workspace, String), WorkspaceError) {
  use _ <- result.try(case id == "" || string.contains(id, "/") {
    True -> Error(WsNotFound("workspace not found"))
    False -> Ok(Nil)
  })
  use w <- result.try(read_workspace_key(storage, workspace_key(id)))
  case w.0.id == id {
    True -> Ok(w)
    False -> Error(WsIoError("workspace identifier does not match its key"))
  }
}

fn read_workspace_key(
  storage: Storage,
  key: String,
) -> Result(#(Workspace, String), WorkspaceError) {
  use object <- result.try(
    storage.read_object(key) |> result.map_error(ws_error),
  )
  decode_workspace(object)
}

fn decode_workspace(
  object: port.StoredObject,
) -> Result(#(Workspace, String), WorkspaceError) {
  case object.bytes {
    bytes if bytes == tombstone -> Error(WsNotFound("workspace not found"))
    bytes -> {
      use w <- result.map(read_json(bytes, workspace_decoder()))
      #(w, object.etag)
    }
  }
}

fn read_all(storage: Storage) -> Result(List(Workspace), WorkspaceError) {
  use entries <- result.try(
    storage.list(workspace_dir) |> result.map_error(ws_error),
  )
  let files =
    list.filter(entries, fn(entry) {
      !entry.is_dir && string.ends_with(entry.path, ".json")
    })
  use workspaces <- result.map(
    files
    |> port.map_reads(fn(entry) {
      storage.read_listed(entry)
      |> result.map_error(ws_error)
      |> result.try(decode_workspace)
    })
    |> list.try_fold([], fn(workspaces, decoded) {
      case decoded {
        Ok(#(w, _)) -> Ok([w, ..workspaces])
        Error(WsNotFound(_)) -> Ok(workspaces)
        Error(error) -> Error(error)
      }
    }),
  )
  sort_workspaces(workspaces)
}

fn sort_workspaces(workspaces: List(Workspace)) -> List(Workspace) {
  workspaces
  |> list.reverse
  |> list.sort(fn(a, b) {
    case a.id == local_workspace_id, b.id == local_workspace_id {
      True, False -> order.Lt
      False, True -> order.Gt
      _, _ -> int.compare(a.created_at_ms, b.created_at_ms)
    }
  })
}

fn encode_workspace(w: Workspace) -> BitArray {
  let raw = json.to_string(workspace_storage_json(w))
  <<raw:utf8>>
}

fn create_workspace(
  storage: Storage,
  w: Workspace,
) -> Result(Workspace, WorkspaceError) {
  use _ <- result.try(index_members(storage, w.id, w.members, Creating))
  use _ <- result.map(
    storage.put_if_none_match(workspace_key(w.id), encode_workspace(w))
    |> result.map_error(ws_error),
  )
  w
}

fn change(
  storage: Storage,
  id: String,
  update: fn(Workspace) -> Result(#(Option(Workspace), a), WorkspaceError),
) -> Result(a, WorkspaceError) {
  change_attempt(storage, id, update, max_cas_attempts)
}

fn change_attempt(
  storage: Storage,
  id: String,
  update: fn(Workspace) -> Result(#(Option(Workspace), a), WorkspaceError),
  attempts: Int,
) -> Result(a, WorkspaceError) {
  use #(before, etag) <- result.try(read_workspace(storage, id))
  use #(after, value) <- result.try(update(before))
  let additions = case after {
    Some(w) ->
      list.filter(w.members, fn(member) { !has_member(before, member.user_id) })
    None -> []
  }
  use _ <- result.try(index_members(storage, id, additions, Revising(etag)))
  let write = case after {
    Some(w) if w == before -> Ok(etag)
    Some(w) ->
      storage.put_if_match(workspace_key(id), etag, encode_workspace(w))
    // A tombstone makes deletion conditional even on backends with only
    // unconditional DELETE, and prevents an in-flight import from reviving it.
    None -> storage.put_if_match(workspace_key(id), etag, tombstone)
  }
  case write {
    Ok(_) -> {
      prune_indexes(storage, before, after)
      Ok(value)
    }
    Error(port.PreconditionFailed) if attempts > 1 ->
      change_attempt(storage, id, update, attempts - 1)
    Error(error) -> Error(ws_error(error))
  }
}

fn prune_indexes(
  storage: Storage,
  before: Workspace,
  after: Option(Workspace),
) -> Nil {
  let removed = case after {
    None -> list.append(index_keys(before), member_keys(before))
    Some(current) -> {
      let remaining =
        list.append(active_index_keys(current), member_keys(current))
      list.filter(
        list.append(active_index_keys(before), member_keys(before)),
        fn(key) { !list.contains(remaining, key) },
      )
    }
  }
  list.each(removed, remove_index(storage, _))
}

type MembershipWrite {
  Creating
  Revising(etag: String)
  Backfilling
}

fn member_prefix(user_id: String) -> String {
  "workspace_members/" <> sha256_hex(user_id)
}

fn member_key(ws_id: String, member: Member) -> String {
  let suffix = case member.index_generation {
    None -> ""
    Some(generation) -> "~" <> generation
  }
  member_prefix(member.user_id) <> "/" <> ws_id <> suffix <> ".json"
}

fn member_keys(w: Workspace) -> List(String) {
  list.map(w.members, member_key(w.id, _))
}

fn index_members(
  storage: Storage,
  id: String,
  members: List(Member),
  write: MembershipWrite,
) -> Result(Nil, WorkspaceError) {
  let basis = case write {
    Creating -> json.string("creating")
    Revising(etag) -> json.string(etag)
    Backfilling -> json.null()
  }
  let raw =
    json.to_string(
      json.object([#("workspace_id", json.string(id)), #("basis", basis)]),
    )
  list.try_each(members, fn(member) {
    case storage.put_if_none_match(member_key(id, member), <<raw:utf8>>) {
      Ok(_) | Error(port.PreconditionFailed) -> Ok(Nil)
      Error(error) -> Error(ws_error(error))
    }
  })
}

fn membership_paths(
  storage: Storage,
  user_id: String,
) -> Result(List(String), WorkspaceError) {
  use entries <- result.map(
    storage.list(member_prefix(user_id)) |> result.map_error(ws_error),
  )
  list.filter_map(entries, fn(entry) {
    case !entry.is_dir && string.ends_with(entry.path, ".json") {
      True -> Ok(entry.path)
      False -> Error(Nil)
    }
  })
}

fn read_for_user(
  storage: Storage,
  user_id: String,
) -> Result(List(Workspace), WorkspaceError) {
  use paths <- result.try(membership_paths(storage, user_id))
  use workspaces <- result.map(
    list.try_fold(paths, [], fn(found, path) {
      use item <- result.map(verify_membership(storage, user_id, path))
      case item {
        None -> found
        Some(w) -> [w, ..found]
      }
    }),
  )
  sort_workspaces(workspaces)
}

fn has_membership(
  storage: Storage,
  user_id: String,
  paths: List(String),
) -> Result(Bool, WorkspaceError) {
  case paths {
    [] -> Ok(False)
    [path, ..rest] ->
      case verify_membership(storage, user_id, path) {
        Ok(Some(_)) -> Ok(True)
        Ok(None) -> has_membership(storage, user_id, rest)
        Error(error) ->
          case has_membership(storage, user_id, rest) {
            Ok(False) -> Error(error)
            outcome -> outcome
          }
      }
  }
}

fn verify_membership(
  storage: Storage,
  user_id: String,
  path: String,
) -> Result(Option(Workspace), WorkspaceError) {
  let name =
    path
    |> string.remove_prefix(member_prefix(user_id) <> "/")
    |> string.drop_end(5)
  let id = case string.split_once(name, "~") {
    Ok(#(id, _generation)) -> id
    Error(_) -> name
  }
  case storage.read_object(workspace_key(id)) {
    Ok(object) if object.bytes == tombstone -> {
      remove_index(storage, path)
      Ok(None)
    }
    Ok(object) -> {
      use w <- result.try(read_json(object.bytes, workspace_decoder()))
      case
        w.id == id,
        list.any(w.members, fn(member) {
          member.user_id == user_id && member_key(id, member) == path
        })
      {
        False, _ ->
          Error(WsIoError("workspace identifier does not match its key"))
        True, True -> Ok(Some(w))
        True, False -> {
          prune_uncommitted_member_index(storage, path, Some(object.etag))
          Ok(None)
        }
      }
    }
    Error(port.NotFound) -> {
      prune_uncommitted_member_index(storage, path, None)
      Ok(None)
    }
    Error(error) -> Error(ws_error(error))
  }
}

fn prune_uncommitted_member_index(
  storage: Storage,
  path: String,
  current: Option(String),
) -> Nil {
  // An index is created before its workspace update. While the base version
  // still exists, the conditional write could commit and use that index.
  // Grants use fresh keys, so deletion can't remove a later grant's index.
  let basis_decoder =
    decode.optional_field(
      "basis",
      None,
      decode.optional(decode.string),
      decode.success,
    )
  case storage.read_object(path) {
    Ok(object) ->
      case read_json(object.bytes, basis_decoder) {
        Ok(Some("creating")) if current == None -> Nil
        Ok(Some(expected)) if current == Some(expected) -> Nil
        Ok(_) -> remove_index(storage, path)
        Error(_) ->
          logging.log(logging.Warning, "invalid workspace membership index")
      }
    Error(_) -> Nil
  }
}

fn backfill_member_indexes(storage: Storage) -> Result(Nil, WorkspaceError) {
  let marker = "workspace_members.version"
  case storage.read_object(marker) {
    Ok(_) -> Ok(Nil)
    Error(port.NotFound) -> {
      // Also cover data already split before membership indexes existed.
      use workspaces <- result.try(read_all(storage))
      use _ <- result.try(
        list.try_each(workspaces, fn(w) {
          index_members(storage, w.id, w.members, Backfilling)
        }),
      )
      case storage.put_if_none_match(marker, <<"1":utf8>>) {
        Ok(_) | Error(port.PreconditionFailed) -> Ok(Nil)
        Error(error) -> Error(ws_error(error))
      }
    }
    Error(error) -> Error(ws_error(error))
  }
}

fn index_keys(w: Workspace) -> List(String) {
  list.append(
    list.map(w.tokens, fn(t) { token_index(t.token_hash) }),
    list.map(w.invites, fn(i) { invite_index(i.token_hash) }),
  )
}

fn active_index_keys(w: Workspace) -> List(String) {
  let tokens = list.filter(w.tokens, fn(t) { option.is_none(t.revoked_at_ms) })
  let invites =
    list.filter(w.invites, fn(i) { option.is_none(i.revoked_at_ms) })
  index_keys(Workspace(..w, tokens:, invites:))
}

fn remove_index(storage: Storage, key: String) -> Nil {
  case storage.delete(key) {
    Ok(_) | Error(port.NotFound) -> Nil
    Error(_) ->
      logging.log(logging.Warning, "could not remove inactive workspace index")
  }
}

fn write_index(
  storage: Storage,
  path: String,
  ws_id: String,
  id_field: String,
  id: String,
) -> Result(Nil, WorkspaceError) {
  // A crash before committing the workspace can leave an index that points
  // to an absent credential. Every lookup still checks the workspace record.
  let raw =
    json.to_string(
      json.object([
        #("workspace_id", json.string(ws_id)),
        #(id_field, json.string(id)),
      ]),
    )
  case storage.put_if_none_match(path, <<raw:utf8>>) {
    Ok(_) -> Ok(Nil)
    Error(port.PreconditionFailed) ->
      case read_index(storage, path, id_field) {
        Ok(#(owner, existing)) if owner == ws_id && existing == id -> Ok(Nil)
        Ok(_) -> Error(WsConflict("workspace credential index collision"))
        Error(error) -> Error(error)
      }
    Error(error) -> Error(ws_error(error))
  }
}

fn read_index(
  storage: Storage,
  path: String,
  id_field: String,
) -> Result(#(String, String), WorkspaceError) {
  use object <- result.try(
    storage.read_object(path) |> result.map_error(ws_error),
  )
  let decoder = {
    use ws_id <- decode.field("workspace_id", decode.string)
    use id <- decode.field(id_field, decode.string)
    decode.success(#(ws_id, id))
  }
  read_json(object.bytes, decoder)
}

fn invite_lookup(
  storage: Storage,
  hash: String,
) -> Result(#(String, String), WorkspaceError) {
  case read_index(storage, invite_index(hash), "invite_id") {
    Error(WsNotFound(_)) -> Error(invalid_invite())
    result -> result
  }
}

fn invalid_invite() -> WorkspaceError {
  WsNotFound("invite token is invalid, expired, or revoked")
}

fn valid_invite(
  storage: Storage,
  w: Workspace,
  id: String,
  hash: String,
) -> Result(Invite, WorkspaceError) {
  use invite <- result.try(
    list.find(w.invites, fn(i) {
      i.id == id && crypto.secure_compare(<<i.token_hash:utf8>>, <<hash:utf8>>)
    })
    |> result.replace_error(invalid_invite()),
  )
  case option.is_none(invite.revoked_at_ms) && invite.expires_at_ms > now_ms() {
    True -> Ok(invite)
    False -> {
      remove_index(storage, invite_index(hash))
      Error(invalid_invite())
    }
  }
}

fn migrate(storage: Storage) -> Result(Nil, WorkspaceError) {
  case storage.read_object(migrated_key) {
    Ok(_) -> {
      case storage.read_object(legacy_key) {
        Ok(_) ->
          logging.log(
            logging.Warning,
            "workspaces.json exists after migration (possible rollback); using the split workspace records",
          )
        Error(port.NotFound) -> Nil
        Error(_) ->
          logging.log(
            logging.Warning,
            "could not check for legacy workspaces.json after migration",
          )
      }
      Ok(Nil)
    }
    Error(port.NotFound) ->
      case storage.read_object(legacy_key) {
        Error(port.NotFound) -> Ok(Nil)
        Error(error) -> Error(ws_error(error))
        Ok(legacy) -> {
          use workspaces <- result.try(read_json(
            legacy.bytes,
            decode.list(workspace_decoder()),
          ))
          use _ <- result.try(
            list.try_each(workspaces, import_workspace(storage, _)),
          )
          case storage.put_if_none_match(migrated_key, legacy.bytes) {
            Ok(_) | Error(port.PreconditionFailed) -> {
              case storage.delete(legacy_key) {
                Ok(_) | Error(port.NotFound) -> Nil
                Error(_) ->
                  logging.log(
                    logging.Warning,
                    "workspace migration archived the original document but could not remove its old key",
                  )
              }
              Ok(Nil)
            }
            Error(error) -> Error(ws_error(error))
          }
        }
      }
    Error(error) -> Error(ws_error(error))
  }
}

fn import_workspace(
  storage: Storage,
  w: Workspace,
) -> Result(Nil, WorkspaceError) {
  case storage.read_object(workspace_key(w.id)) {
    Ok(_) -> Ok(Nil)
    Error(port.NotFound) -> {
      let now = now_ms()
      let tokens =
        list.filter(w.tokens, fn(t) { option.is_none(t.revoked_at_ms) })
      let invites =
        list.filter(w.invites, fn(i) {
          option.is_none(i.revoked_at_ms) && i.expires_at_ms > now
        })
      use _ <- result.try(
        list.try_each(tokens, fn(t) {
          write_index(
            storage,
            token_index(t.token_hash),
            w.id,
            "token_id",
            t.id,
          )
        }),
      )
      use _ <- result.try(
        list.try_each(invites, fn(i) {
          write_index(
            storage,
            invite_index(i.token_hash),
            w.id,
            "invite_id",
            i.id,
          )
        }),
      )
      case create_workspace(storage, w) {
        Ok(_) | Error(WsConflict(_)) -> Ok(Nil)
        Error(error) -> Error(error)
      }
    }
    Error(error) -> Error(ws_error(error))
  }
}

fn read_json(
  bytes: BitArray,
  decoder: Decoder(a),
) -> Result(a, WorkspaceError) {
  use raw <- result.try(
    bit_array.to_string(bytes)
    |> result.replace_error(WsIoError("non-UTF-8 workspace record")),
  )
  json.parse(raw, decoder)
  |> result.replace_error(WsIoError("invalid workspace record"))
}

fn ws_error(error: StorageError) -> WorkspaceError {
  case error {
    port.NotFound -> WsNotFound("workspace record not found")
    port.PreconditionFailed -> WsConflict("workspace changed concurrently")
    port.InvalidPath(_) -> WsInvalid("invalid workspace storage path")
    port.PermissionDenied -> WsIoError("workspace storage permission denied")
    port.IoError(_) | port.ConnectionFailed(_) ->
      WsIoError("workspace storage unavailable")
  }
}

fn workspace_storage_json(w: Workspace) -> Json {
  json.object([
    #("id", json.string(w.id)),
    #("name", json.string(w.name)),
    #("created_by", json.string(w.created_by)),
    #("created_at_ms", json.int(w.created_at_ms)),
    #("updated_at_ms", json.int(w.updated_at_ms)),
    #("members", json.array(w.members, member_storage_json)),
    #("invites", json.array(w.invites, invite_storage_json)),
    #("tokens", json.array(w.tokens, token_storage_json)),
    #(
      "github_installations",
      json.array(w.github_installations, github_installation_to_json),
    ),
  ])
}

fn member_storage_json(member: Member) -> Json {
  json.object([
    #("user_id", json.string(member.user_id)),
    #("login", json.string(member.login)),
    #("added_at_ms", json.int(member.added_at_ms)),
    #("index_generation", json.nullable(member.index_generation, json.string)),
  ])
}

fn invite_storage_json(inv: Invite) -> Json {
  json.object([
    #("id", json.string(inv.id)),
    #("workspace_id", json.string(inv.workspace_id)),
    #("token_hash", json.string(inv.token_hash)),
    #("created_by", json.string(inv.created_by)),
    #("created_at_ms", json.int(inv.created_at_ms)),
    #("expires_at_ms", json.int(inv.expires_at_ms)),
    #("revoked_at_ms", json.nullable(inv.revoked_at_ms, json.int)),
    #("used_by", json.array(inv.used_by, json.string)),
  ])
}

fn token_storage_json(tok: WorkspaceToken) -> Json {
  json.object([
    #("id", json.string(tok.id)),
    #("workspace_id", json.string(tok.workspace_id)),
    #("kind", json.string(token_kind_to_string(tok.kind))),
    #("label", json.string(tok.label)),
    #("token_hash", json.string(tok.token_hash)),
    #("prefix", json.string(tok.prefix)),
    #("created_by", json.string(tok.created_by)),
    #("created_at_ms", json.int(tok.created_at_ms)),
    #("revoked_at_ms", json.nullable(tok.revoked_at_ms, json.int)),
  ])
}

fn member_decoder() -> Decoder(Member) {
  use user_id <- decode.field("user_id", decode.string)
  use login <- decode.field("login", decode.string)
  use added_at_ms <- decode.field("added_at_ms", decode.int)
  use index_generation <- decode.optional_field(
    "index_generation",
    None,
    decode.optional(decode.string),
  )
  decode.success(Member(user_id:, login:, added_at_ms:, index_generation:))
}

fn invite_decoder() -> Decoder(Invite) {
  use id <- decode.field("id", decode.string)
  use workspace_id <- decode.field("workspace_id", decode.string)
  use token_hash <- decode.field("token_hash", decode.string)
  use created_by <- decode.field("created_by", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  use expires_at_ms <- decode.field("expires_at_ms", decode.int)
  use revoked_at_ms <- decode.optional_field(
    "revoked_at_ms",
    None,
    decode.optional(decode.int),
  )
  use used_by_decoded <- decode.optional_field(
    "used_by",
    #(False, []),
    decode.one_of(
      decode.list(decode.string) |> decode.map(fn(xs) { #(False, xs) }),
      or: [
        decode.optional(decode.string)
        |> decode.map(fn(opt) {
          case opt {
            // Legacy single-use invite that was already consumed before upgrade:
            // keep it permanently revoked so it never resurrects as reusable.
            Some(uid) -> #(True, [uid])
            None -> #(False, [])
          }
        }),
      ],
    ),
  )
  let #(legacy_consumed, used_by) = used_by_decoded
  let eff_revoked = case legacy_consumed, revoked_at_ms {
    True, None -> Some(created_at_ms)
    _, existing -> existing
  }
  decode.success(Invite(
    id:,
    workspace_id:,
    token_hash:,
    created_by:,
    created_at_ms:,
    expires_at_ms:,
    revoked_at_ms: eff_revoked,
    used_by:,
  ))
}

fn token_decoder() -> Decoder(WorkspaceToken) {
  use id <- decode.field("id", decode.string)
  use workspace_id <- decode.field("workspace_id", decode.string)
  use kind_raw <- decode.field("kind", decode.string)
  use label <- decode.field("label", decode.string)
  use token_hash <- decode.field("token_hash", decode.string)
  use prefix <- decode.field("prefix", decode.string)
  use created_by <- decode.field("created_by", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  use revoked_at_ms <- decode.optional_field(
    "revoked_at_ms",
    None,
    decode.optional(decode.int),
  )
  case token_kind_from_string(kind_raw) {
    Ok(kind) ->
      decode.success(WorkspaceToken(
        id:,
        workspace_id:,
        kind:,
        label:,
        token_hash:,
        prefix:,
        created_by:,
        created_at_ms:,
        revoked_at_ms:,
      ))
    Error(msg) ->
      decode.failure(
        WorkspaceToken(
          id:,
          workspace_id:,
          kind: ConnectorToken,
          label:,
          token_hash:,
          prefix:,
          created_by:,
          created_at_ms:,
          revoked_at_ms:,
        ),
        msg,
      )
  }
}

fn github_installation_decoder() -> Decoder(GitHubInstallation) {
  use installation_id <- decode.field("installation_id", decode.int)
  use account_login <- decode.field("account_login", decode.string)
  use account_type <- decode.optional_field(
    "account_type",
    "Organization",
    decode.string,
  )
  use connected_by <- decode.optional_field("connected_by", "", decode.string)
  use connected_at_ms <- decode.optional_field("connected_at_ms", 0, decode.int)
  decode.success(GitHubInstallation(
    installation_id:,
    account_login:,
    account_type:,
    connected_by:,
    connected_at_ms:,
  ))
}

fn workspace_decoder() -> Decoder(Workspace) {
  use id <- decode.field("id", decode.string)
  use name <- decode.field("name", decode.string)
  use created_by <- decode.field("created_by", decode.string)
  use created_at_ms <- decode.field("created_at_ms", decode.int)
  use updated_at_ms <- decode.field("updated_at_ms", decode.int)
  use members <- decode.optional_field(
    "members",
    [],
    decode.list(member_decoder()),
  )
  use invites <- decode.optional_field(
    "invites",
    [],
    decode.list(invite_decoder()),
  )
  use tokens <- decode.optional_field(
    "tokens",
    [],
    decode.list(token_decoder()),
  )
  use github_installations <- decode.optional_field(
    "github_installations",
    [],
    decode.list(github_installation_decoder()),
  )
  decode.success(Workspace(
    id:,
    name:,
    created_by:,
    created_at_ms:,
    updated_at_ms:,
    members:,
    invites:,
    tokens:,
    github_installations:,
  ))
}

@external(erlang, "open_loop_ffi", "now_ms")
fn now_ms() -> Int

@external(erlang, "open_loop_ffi", "random_hex")
fn random_hex(bytes: Int) -> String

@external(erlang, "open_loop_local_fs", "ephemeral_root")
fn ephemeral_root() -> String
