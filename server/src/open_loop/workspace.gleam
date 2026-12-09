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
import gleam/otp/actor
import gleam/otp/supervision
import gleam/result
import gleam/string

pub const local_workspace_id = "ws_local"

pub const max_name_length = 120

pub const invite_ttl_ms = 604_800_000

type ReadError {
  NotFound
  IoError(String)
}

pub type TokenKind {
  ConnectorToken
  McpToken
}

pub type Member {
  Member(user_id: String, login: String, added_at_ms: Int)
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
  ListAll(reply: Subject(List(Workspace)))
  ListForUser(user_id: String, reply: Subject(List(Workspace)))
  Get(ws_id: String, reply: Subject(Result(Workspace, WorkspaceError)))
  IsMember(ws_id: String, user_id: String, reply: Subject(Bool))
  IsKnownMember(user_id: String, reply: Subject(Bool))
  EnsureLocal(reply: Subject(Result(Workspace, WorkspaceError)))
  EnsureUser(user_id: String, login: String, reply: Subject(List(Workspace)))
  Create(
    name: String,
    creator_id: String,
    creator_login: String,
    reply: Subject(Result(Workspace, WorkspaceError)),
  )
  Rename(
    ws_id: String,
    name: String,
    reply: Subject(Result(Workspace, WorkspaceError)),
  )
  Delete(ws_id: String, reply: Subject(Result(Nil, WorkspaceError)))
  RemoveMember(
    ws_id: String,
    target_user_id: String,
    reply: Subject(Result(#(Workspace, List(String)), WorkspaceError)),
  )
  CreateInvite(
    ws_id: String,
    created_by: String,
    reply: Subject(Result(#(Invite, String), WorkspaceError)),
  )
  PreviewInvite(
    plaintext: String,
    user_id: String,
    reply: Subject(Result(InvitePreview, WorkspaceError)),
  )
  AcceptInvite(
    plaintext: String,
    user_id: String,
    login: String,
    reply: Subject(Result(Workspace, WorkspaceError)),
  )
  RevokeInvite(
    ws_id: String,
    invite_id: String,
    reply: Subject(Result(Nil, WorkspaceError)),
  )
  CreateToken(
    ws_id: String,
    kind: TokenKind,
    label: String,
    created_by: String,
    reply: Subject(Result(#(WorkspaceToken, String), WorkspaceError)),
  )
  RevokeToken(
    ws_id: String,
    token_id: String,
    reply: Subject(Result(TokenKind, WorkspaceError)),
  )
  VerifyToken(
    plaintext: String,
    kind: TokenKind,
    reply: Subject(Option(#(String, String))),
  )
  IsTokenActive(ws_id: String, token_id: String, reply: Subject(Bool))
  BindGitHubInstallation(
    ws_id: String,
    installation_id: Int,
    account_login: String,
    account_type: String,
    connected_by: String,
    reply: Subject(Result(Workspace, WorkspaceError)),
  )
  UnbindGitHubInstallation(
    ws_id: String,
    installation_id: Int,
    reply: Subject(Result(Workspace, WorkspaceError)),
  )
  FindGitHubInstallationForRepo(
    ws_id: String,
    repo: String,
    reply: Subject(Option(GitHubInstallation)),
  )
}

type State {
  State(data_dir: Option(String), workspaces: List(Workspace))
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
  start_with_options(Some(data_dir), None)
}

pub fn supervised(
  data_dir: String,
  name: process.Name(Message),
) -> supervision.ChildSpecification(WorkspaceStore) {
  supervision.worker(fn() { start_with_options(Some(data_dir), Some(name)) })
}

fn start_with_options(
  data_dir: Option(String),
  name: Option(process.Name(Message)),
) -> Result(actor.Started(WorkspaceStore), actor.StartError) {
  let loaded_res = case data_dir {
    Some(dir) -> load_workspaces(dir)
    None -> Ok([])
  }
  case loaded_res {
    Error(msg) -> Error(actor.InitFailed(msg))
    Ok(loaded) -> {
      let builder =
        actor.new_with_initialiser(1000, fn(self) {
          let handle = case name {
            Some(n) -> from_name(n)
            None -> WorkspaceStore(self)
          }
          actor.initialised(State(data_dir:, workspaces: loaded))
          |> actor.returning(handle)
          |> Ok
        })
        |> actor.on_message(handle)
      case name {
        Some(n) -> builder |> actor.named(n) |> actor.start
        None -> builder |> actor.start
      }
    }
  }
}

pub fn list_all(ws: WorkspaceStore) -> List(Workspace) {
  let reply = process.new_subject()
  process.send(ws.subject, ListAll(reply))
  process.receive(reply, 3000) |> result.unwrap([])
}

pub fn list_for_user(ws: WorkspaceStore, user_id: String) -> List(Workspace) {
  let reply = process.new_subject()
  process.send(ws.subject, ListForUser(user_id, reply))
  process.receive(reply, 3000) |> result.unwrap([])
}

pub fn get(
  ws: WorkspaceStore,
  ws_id: String,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, Get(ws_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn is_member(ws: WorkspaceStore, ws_id: String, user_id: String) -> Bool {
  let reply = process.new_subject()
  process.send(ws.subject, IsMember(ws_id, user_id, reply))
  process.receive(reply, 3000) |> result.unwrap(False)
}

pub fn is_known_member(ws: WorkspaceStore, user_id: String) -> Bool {
  let reply = process.new_subject()
  process.send(ws.subject, IsKnownMember(user_id, reply))
  process.receive(reply, 3000) |> result.unwrap(False)
}

pub fn ensure_local(ws: WorkspaceStore) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, EnsureLocal(reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn ensure_user(
  ws: WorkspaceStore,
  user_id: String,
  login: String,
) -> List(Workspace) {
  let reply = process.new_subject()
  process.send(ws.subject, EnsureUser(user_id, login, reply))
  process.receive(reply, 3000) |> result.unwrap([])
}

pub fn create(
  ws: WorkspaceStore,
  name: String,
  creator_id: String,
  creator_login: String,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, Create(name, creator_id, creator_login, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn rename(
  ws: WorkspaceStore,
  ws_id: String,
  name: String,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, Rename(ws_id, name, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn delete(
  ws: WorkspaceStore,
  ws_id: String,
) -> Result(Nil, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, Delete(ws_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn remove_member(
  ws: WorkspaceStore,
  ws_id: String,
  target_user_id: String,
) -> Result(#(Workspace, List(String)), WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, RemoveMember(ws_id, target_user_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn create_invite(
  ws: WorkspaceStore,
  ws_id: String,
  created_by: String,
) -> Result(#(Invite, String), WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, CreateInvite(ws_id, created_by, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn preview_invite(
  ws: WorkspaceStore,
  plaintext: String,
  user_id: String,
) -> Result(InvitePreview, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, PreviewInvite(plaintext, user_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn accept_invite(
  ws: WorkspaceStore,
  plaintext: String,
  user_id: String,
  login: String,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, AcceptInvite(plaintext, user_id, login, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn revoke_invite(
  ws: WorkspaceStore,
  ws_id: String,
  invite_id: String,
) -> Result(Nil, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, RevokeInvite(ws_id, invite_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn create_token(
  ws: WorkspaceStore,
  ws_id: String,
  kind: TokenKind,
  label: String,
  created_by: String,
) -> Result(#(WorkspaceToken, String), WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, CreateToken(ws_id, kind, label, created_by, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn revoke_token(
  ws: WorkspaceStore,
  ws_id: String,
  token_id: String,
) -> Result(TokenKind, WorkspaceError) {
  let reply = process.new_subject()
  process.send(ws.subject, RevokeToken(ws_id, token_id, reply))
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn verify_token(
  ws: WorkspaceStore,
  plaintext: String,
  kind: TokenKind,
) -> Option(#(String, String)) {
  let reply = process.new_subject()
  process.send(ws.subject, VerifyToken(plaintext, kind, reply))
  process.receive(reply, 3000) |> result.unwrap(None)
}

pub fn is_token_active(
  ws: WorkspaceStore,
  ws_id: String,
  token_id: String,
) -> Bool {
  let reply = process.new_subject()
  process.send(ws.subject, IsTokenActive(ws_id, token_id, reply))
  process.receive(reply, 3000) |> result.unwrap(False)
}

pub fn bind_github_installation(
  ws: WorkspaceStore,
  ws_id: String,
  installation_id: Int,
  account_login: String,
  account_type: String,
  connected_by: String,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(
    ws.subject,
    BindGitHubInstallation(
      ws_id,
      installation_id,
      account_login,
      account_type,
      connected_by,
      reply,
    ),
  )
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn unbind_github_installation(
  ws: WorkspaceStore,
  ws_id: String,
  installation_id: Int,
) -> Result(Workspace, WorkspaceError) {
  let reply = process.new_subject()
  process.send(
    ws.subject,
    UnbindGitHubInstallation(ws_id, installation_id, reply),
  )
  case process.receive(reply, 3000) {
    Ok(res) -> res
    Error(_) -> Error(WsIoError("workspace store timeout"))
  }
}

pub fn find_github_installation_for_repo(
  ws: WorkspaceStore,
  ws_id: String,
  repo: String,
) -> Option(GitHubInstallation) {
  let reply = process.new_subject()
  process.send(ws.subject, FindGitHubInstallationForRepo(ws_id, repo, reply))
  process.receive(reply, 3000) |> result.unwrap(None)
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

fn handle(state: State, msg: Message) -> actor.Next(State, Message) {
  case msg {
    ListAll(reply) -> {
      process.send(reply, state.workspaces)
      actor.continue(state)
    }
    ListForUser(user_id, reply) -> {
      let mine = list.filter(state.workspaces, fn(w) { has_member(w, user_id) })
      process.send(reply, mine)
      actor.continue(state)
    }
    Get(ws_id, reply) -> {
      case find_ws(state.workspaces, ws_id) {
        Some(w) -> process.send(reply, Ok(w))
        None -> process.send(reply, Error(WsNotFound("workspace not found")))
      }
      actor.continue(state)
    }
    IsMember(ws_id, user_id, reply) -> {
      let ok = case find_ws(state.workspaces, ws_id) {
        Some(w) -> has_member(w, user_id)
        None -> False
      }
      process.send(reply, ok)
      actor.continue(state)
    }
    IsKnownMember(user_id, reply) -> {
      let ok = list.any(state.workspaces, fn(w) { has_member(w, user_id) })
      process.send(reply, ok)
      actor.continue(state)
    }
    EnsureLocal(reply) ->
      case find_ws(state.workspaces, local_workspace_id) {
        Some(w) -> {
          process.send(reply, Ok(w))
          actor.continue(state)
        }
        None -> {
          let now = now_ms()
          let local_ws =
            Workspace(
              id: local_workspace_id,
              name: "Local",
              created_by: "local",
              created_at_ms: now,
              updated_at_ms: now,
              members: [],
              invites: [],
              tokens: [],
              github_installations: [],
            )
          let next_ws = [local_ws, ..state.workspaces]
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(local_ws))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    EnsureUser(user_id, login, reply) -> {
      let now = now_ms()
      let updated_logins =
        list.map(state.workspaces, fn(w) {
          let next_members =
            list.map(w.members, fn(m) {
              case m.user_id == user_id {
                True -> Member(..m, login:)
                False -> m
              }
            })
          Workspace(..w, members: next_members)
        })
      let existing_mine =
        list.filter(updated_logins, fn(w) { has_member(w, user_id) })
      let next_ws = case existing_mine {
        [] -> {
          let ws_name = case string.trim(login) {
            "" -> "Workspace"
            s -> string.slice(s, 0, max_name_length)
          }
          let personal =
            Workspace(
              id: "ws_" <> random_hex(6),
              name: ws_name,
              created_by: user_id,
              created_at_ms: now,
              updated_at_ms: now,
              members: [Member(user_id:, login:, added_at_ms: now)],
              invites: [],
              tokens: [],
              github_installations: [],
            )
          list.append(updated_logins, [personal])
        }
        _ -> updated_logins
      }
      case next_ws == state.workspaces {
        True -> {
          let mine = list.filter(next_ws, fn(w) { has_member(w, user_id) })
          process.send(reply, mine)
          actor.continue(state)
        }
        False ->
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              let mine = list.filter(next_ws, fn(w) { has_member(w, user_id) })
              process.send(reply, mine)
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(_) -> {
              let mine =
                list.filter(state.workspaces, fn(w) { has_member(w, user_id) })
              process.send(reply, mine)
              actor.continue(state)
            }
          }
      }
    }
    Create(raw_name, creator_id, creator_login, reply) -> {
      let name = string.trim(raw_name)
      case name == "" || string.length(name) > max_name_length {
        True -> {
          process.send(
            reply,
            Error(WsInvalid(
              "workspace name must be 1.."
              <> int.to_string(max_name_length)
              <> " characters",
            )),
          )
          actor.continue(state)
        }
        False -> {
          let now = now_ms()
          let ws_id = "ws_" <> random_hex(6)
          let initial_members = case creator_id {
            "" -> []
            uid -> [
              Member(user_id: uid, login: creator_login, added_at_ms: now),
            ]
          }
          let created =
            Workspace(
              id: ws_id,
              name:,
              created_by: creator_id,
              created_at_ms: now,
              updated_at_ms: now,
              members: initial_members,
              invites: [],
              tokens: [],
              github_installations: [],
            )
          let next_ws = list.append(state.workspaces, [created])
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(created))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    }
    Rename(ws_id, raw_name, reply) -> {
      let name = string.trim(raw_name)
      case name == "" || string.length(name) > max_name_length {
        True -> {
          process.send(
            reply,
            Error(WsInvalid(
              "workspace name must be 1.."
              <> int.to_string(max_name_length)
              <> " characters",
            )),
          )
          actor.continue(state)
        }
        False ->
          case find_ws(state.workspaces, ws_id) {
            None -> {
              process.send(reply, Error(WsNotFound("workspace not found")))
              actor.continue(state)
            }
            Some(w) -> {
              let updated = Workspace(..w, name:, updated_at_ms: now_ms())
              let next_ws = replace_ws(state.workspaces, updated)
              case persist_workspaces(state.data_dir, next_ws) {
                Ok(_) -> {
                  process.send(reply, Ok(updated))
                  actor.continue(State(..state, workspaces: next_ws))
                }
                Error(err) -> {
                  process.send(reply, Error(err))
                  actor.continue(state)
                }
              }
            }
          }
      }
    }
    Delete(ws_id, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(_) -> {
          let next_ws = list.filter(state.workspaces, fn(w) { w.id != ws_id })
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(Nil))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    RemoveMember(ws_id, target_user_id, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) ->
          case has_member(w, target_user_id) {
            False -> {
              process.send(
                reply,
                Error(WsNotFound("member not found in workspace")),
              )
              actor.continue(state)
            }
            True ->
              case list.length(w.members) <= 1 {
                True -> {
                  process.send(
                    reply,
                    Error(WsConflict(
                      "cannot remove the last member of a workspace",
                    )),
                  )
                  actor.continue(state)
                }
                False -> {
                  let now = now_ms()
                  let kept =
                    list.filter(w.members, fn(m) { m.user_id != target_user_id })
                  let next_invites =
                    list.map(w.invites, fn(i) {
                      case
                        {
                          i.created_by == target_user_id
                          || list.contains(i.used_by, target_user_id)
                        }
                        && option.is_none(i.revoked_at_ms)
                      {
                        True -> Invite(..i, revoked_at_ms: Some(now))
                        False -> i
                      }
                    })
                  let revoked_conn_ids =
                    list.filter_map(w.tokens, fn(t) {
                      case
                        t.created_by == target_user_id
                        && t.kind == ConnectorToken
                        && option.is_none(t.revoked_at_ms)
                      {
                        True -> Ok(t.id)
                        False -> Error(Nil)
                      }
                    })
                  let next_tokens =
                    list.map(w.tokens, fn(t) {
                      case
                        t.created_by == target_user_id
                        && option.is_none(t.revoked_at_ms)
                      {
                        True -> WorkspaceToken(..t, revoked_at_ms: Some(now))
                        False -> t
                      }
                    })
                  let next_installations =
                    list.filter(w.github_installations, fn(inst) {
                      !{
                        inst.account_type == "User"
                        && inst.connected_by == target_user_id
                      }
                    })
                  let updated =
                    Workspace(
                      ..w,
                      members: kept,
                      invites: next_invites,
                      tokens: next_tokens,
                      github_installations: next_installations,
                      updated_at_ms: now,
                    )
                  let next_ws = replace_ws(state.workspaces, updated)
                  case persist_workspaces(state.data_dir, next_ws) {
                    Ok(_) -> {
                      process.send(reply, Ok(#(updated, revoked_conn_ids)))
                      actor.continue(State(..state, workspaces: next_ws))
                    }
                    Error(err) -> {
                      process.send(reply, Error(err))
                      actor.continue(state)
                    }
                  }
                }
              }
          }
      }
    CreateInvite(ws_id, created_by, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) -> {
          let now = now_ms()
          let plaintext = "ol_inv_" <> random_hex(20)
          let inv =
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
          let updated =
            Workspace(
              ..w,
              invites: list.append(w.invites, [inv]),
              updated_at_ms: now,
            )
          let next_ws = replace_ws(state.workspaces, updated)
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(#(inv, plaintext)))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    PreviewInvite(plaintext, user_id, reply) -> {
      let now = now_ms()
      let wanted_hash = sha256_hex(string.trim(plaintext))
      case find_valid_invite(state.workspaces, wanted_hash, now) {
        None -> {
          process.send(
            reply,
            Error(WsNotFound("invite token is invalid, expired, or revoked")),
          )
          actor.continue(state)
        }
        Some(#(w, inv)) -> {
          process.send(
            reply,
            Ok(InvitePreview(
              workspace_id: w.id,
              workspace_name: w.name,
              member_count: list.length(w.members),
              already_member: has_member(w, user_id),
              expires_at_ms: inv.expires_at_ms,
            )),
          )
          actor.continue(state)
        }
      }
    }
    AcceptInvite(plaintext, user_id, login, reply) -> {
      let now = now_ms()
      let wanted_hash = sha256_hex(string.trim(plaintext))
      case find_valid_invite(state.workspaces, wanted_hash, now) {
        None -> {
          process.send(
            reply,
            Error(WsNotFound("invite token is invalid, expired, or revoked")),
          )
          actor.continue(state)
        }
        Some(#(w, inv)) -> {
          let already_member = has_member(w, user_id)
          let next_invites = case already_member {
            True -> w.invites
            False ->
              list.map(w.invites, fn(i) {
                case i.id == inv.id {
                  True ->
                    case list.contains(i.used_by, user_id) {
                      True -> i
                      False ->
                        Invite(..i, used_by: list.append(i.used_by, [user_id]))
                    }
                  False -> i
                }
              })
          }
          let next_members = case already_member {
            True ->
              list.map(w.members, fn(m) {
                case m.user_id == user_id {
                  True -> Member(..m, login:)
                  False -> m
                }
              })
            False ->
              list.append(w.members, [
                Member(user_id:, login:, added_at_ms: now),
              ])
          }
          let updated =
            Workspace(
              ..w,
              members: next_members,
              invites: next_invites,
              updated_at_ms: now,
            )
          let next_ws = replace_ws(state.workspaces, updated)
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(updated))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    }
    RevokeInvite(ws_id, invite_id, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) ->
          case list.any(w.invites, fn(i) { i.id == invite_id }) {
            False -> {
              process.send(reply, Error(WsNotFound("invite not found")))
              actor.continue(state)
            }
            True -> {
              let now = now_ms()
              let next_invites =
                list.map(w.invites, fn(i) {
                  case i.id == invite_id {
                    True -> Invite(..i, revoked_at_ms: Some(now))
                    False -> i
                  }
                })
              let updated =
                Workspace(..w, invites: next_invites, updated_at_ms: now)
              let next_ws = replace_ws(state.workspaces, updated)
              case persist_workspaces(state.data_dir, next_ws) {
                Ok(_) -> {
                  process.send(reply, Ok(Nil))
                  actor.continue(State(..state, workspaces: next_ws))
                }
                Error(err) -> {
                  process.send(reply, Error(err))
                  actor.continue(state)
                }
              }
            }
          }
      }
    CreateToken(ws_id, kind, raw_label, created_by, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) -> {
          let label = case string.trim(raw_label) {
            "" ->
              case kind {
                ConnectorToken -> "Station connector"
                McpToken -> "MCP client"
              }
            s -> string.slice(s, 0, 80)
          }
          let now = now_ms()
          let head = case kind {
            ConnectorToken -> "ol_conn_"
            McpToken -> "ol_mcp_"
          }
          let plaintext = head <> random_hex(24)
          let prefix = string.slice(plaintext, 0, 14)
          let tok =
            WorkspaceToken(
              id: "tok_" <> random_hex(6),
              workspace_id: ws_id,
              kind:,
              label:,
              token_hash: sha256_hex(plaintext),
              prefix:,
              created_by:,
              created_at_ms: now,
              revoked_at_ms: None,
            )
          let updated =
            Workspace(
              ..w,
              tokens: list.append(w.tokens, [tok]),
              updated_at_ms: now,
            )
          let next_ws = replace_ws(state.workspaces, updated)
          case persist_workspaces(state.data_dir, next_ws) {
            Ok(_) -> {
              process.send(reply, Ok(#(tok, plaintext)))
              actor.continue(State(..state, workspaces: next_ws))
            }
            Error(err) -> {
              process.send(reply, Error(err))
              actor.continue(state)
            }
          }
        }
      }
    RevokeToken(ws_id, token_id, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) ->
          case list.find(w.tokens, fn(t) { t.id == token_id }) {
            Error(_) -> {
              process.send(reply, Error(WsNotFound("token not found")))
              actor.continue(state)
            }
            Ok(found_tok) -> {
              let now = now_ms()
              let next_tokens =
                list.map(w.tokens, fn(t) {
                  case t.id == token_id {
                    True -> WorkspaceToken(..t, revoked_at_ms: Some(now))
                    False -> t
                  }
                })
              let updated =
                Workspace(..w, tokens: next_tokens, updated_at_ms: now)
              let next_ws = replace_ws(state.workspaces, updated)
              case persist_workspaces(state.data_dir, next_ws) {
                Ok(_) -> {
                  process.send(reply, Ok(found_tok.kind))
                  actor.continue(State(..state, workspaces: next_ws))
                }
                Error(err) -> {
                  process.send(reply, Error(err))
                  actor.continue(state)
                }
              }
            }
          }
      }
    VerifyToken(plaintext, kind, reply) -> {
      let clean = string.trim(plaintext)
      let found = case clean {
        "" -> None
        _ -> {
          let wanted = sha256_hex(clean)
          list.find_map(state.workspaces, fn(w) {
            list.find_map(w.tokens, fn(t) {
              case
                t.kind == kind
                && option.is_none(t.revoked_at_ms)
                && crypto.secure_compare(<<t.token_hash:utf8>>, <<wanted:utf8>>)
              {
                True -> Ok(#(w.id, t.id))
                False -> Error(Nil)
              }
            })
          })
          |> option.from_result
        }
      }
      process.send(reply, found)
      actor.continue(state)
    }
    IsTokenActive(ws_id, token_id, reply) -> {
      let active = case find_ws(state.workspaces, ws_id) {
        None -> False
        Some(w) ->
          list.any(w.tokens, fn(t) {
            t.id == token_id && option.is_none(t.revoked_at_ms)
          })
      }
      process.send(reply, active)
      actor.continue(state)
    }
    BindGitHubInstallation(
      ws_id,
      installation_id,
      account_login,
      account_type,
      connected_by,
      reply,
    ) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) -> {
          let clean_login = string.trim(account_login)
          let clean_type = case string.trim(account_type) {
            "" -> "Organization"
            other -> other
          }
          case installation_id <= 0 || clean_login == "" {
            True -> {
              process.send(
                reply,
                Error(WsInvalid("invalid GitHub App installation metadata")),
              )
              actor.continue(state)
            }
            False -> {
              let now = now_ms()
              let clean_lc = string.lowercase(clean_login)
              let kept =
                list.filter(w.github_installations, fn(inst) {
                  inst.installation_id != installation_id
                  && string.lowercase(inst.account_login) != clean_lc
                })
              let bound =
                GitHubInstallation(
                  installation_id:,
                  account_login: clean_login,
                  account_type: clean_type,
                  connected_by:,
                  connected_at_ms: now,
                )
              let updated =
                Workspace(
                  ..w,
                  github_installations: list.append(kept, [bound]),
                  updated_at_ms: now,
                )
              let next_ws = replace_ws(state.workspaces, updated)
              case persist_workspaces(state.data_dir, next_ws) {
                Ok(_) -> {
                  process.send(reply, Ok(updated))
                  actor.continue(State(..state, workspaces: next_ws))
                }
                Error(err) -> {
                  process.send(reply, Error(err))
                  actor.continue(state)
                }
              }
            }
          }
        }
      }
    UnbindGitHubInstallation(ws_id, installation_id, reply) ->
      case find_ws(state.workspaces, ws_id) {
        None -> {
          process.send(reply, Error(WsNotFound("workspace not found")))
          actor.continue(state)
        }
        Some(w) -> {
          let exists =
            list.any(w.github_installations, fn(inst) {
              inst.installation_id == installation_id
            })
          case exists {
            False -> {
              process.send(
                reply,
                Error(WsNotFound(
                  "GitHub installation not connected to this workspace",
                )),
              )
              actor.continue(state)
            }
            True -> {
              let now = now_ms()
              let kept =
                list.filter(w.github_installations, fn(inst) {
                  inst.installation_id != installation_id
                })
              let updated =
                Workspace(..w, github_installations: kept, updated_at_ms: now)
              let next_ws = replace_ws(state.workspaces, updated)
              case persist_workspaces(state.data_dir, next_ws) {
                Ok(_) -> {
                  process.send(reply, Ok(updated))
                  actor.continue(State(..state, workspaces: next_ws))
                }
                Error(err) -> {
                  process.send(reply, Error(err))
                  actor.continue(state)
                }
              }
            }
          }
        }
      }
    FindGitHubInstallationForRepo(ws_id, repo, reply) -> {
      let owner_lc = case string.split(string.trim(repo), "/") {
        [owner, ..] -> string.lowercase(string.trim(owner))
        _ -> ""
      }
      let found = case owner_lc, find_ws(state.workspaces, ws_id) {
        "", _ -> None
        _, None -> None
        _, Some(w) ->
          list.find(w.github_installations, fn(inst) {
            string.lowercase(inst.account_login) == owner_lc
          })
          |> option.from_result
      }
      process.send(reply, found)
      actor.continue(state)
    }
  }
}

fn find_ws(list_ws: List(Workspace), ws_id: String) -> Option(Workspace) {
  list.find(list_ws, fn(w) { w.id == ws_id }) |> option.from_result
}

fn replace_ws(list_ws: List(Workspace), updated: Workspace) -> List(Workspace) {
  list.map(list_ws, fn(w) {
    case w.id == updated.id {
      True -> updated
      False -> w
    }
  })
}

fn has_member(w: Workspace, user_id: String) -> Bool {
  list.any(w.members, fn(m) { m.user_id == user_id })
}

fn find_valid_invite(
  list_ws: List(Workspace),
  wanted_hash: String,
  now: Int,
) -> Option(#(Workspace, Invite)) {
  list.find_map(list_ws, fn(w) {
    list.find_map(w.invites, fn(inv) {
      case
        option.is_none(inv.revoked_at_ms)
        && inv.expires_at_ms > now
        && crypto.secure_compare(<<inv.token_hash:utf8>>, <<wanted_hash:utf8>>)
      {
        True -> Ok(#(w, inv))
        False -> Error(Nil)
      }
    })
  })
  |> option.from_result
}

fn store_path(data_dir: String) -> String {
  data_dir <> "/workspaces.json"
}

fn load_workspaces(data_dir: String) -> Result(List(Workspace), String) {
  let path = store_path(data_dir)
  case read_file(path) {
    Error(NotFound) -> Ok([])
    Error(IoError(msg)) -> Error("cannot read " <> path <> ": " <> msg)
    Ok(bits) ->
      case bit_array.to_string(bits) {
        Error(_) -> Error("non-utf8 workspaces file: " <> path)
        Ok(raw) ->
          json.parse(raw, decode.list(workspace_decoder()))
          |> result.map_error(fn(e) {
            "corrupt workspaces file " <> path <> ": " <> string.inspect(e)
          })
      }
  }
}

fn persist_workspaces(
  data_dir: Option(String),
  list_ws: List(Workspace),
) -> Result(Nil, WorkspaceError) {
  case data_dir {
    None -> Ok(Nil)
    Some(dir) -> {
      use _ <- result.try(
        ensure_dir(dir)
        |> result.map_error(fn(e) { WsIoError("cannot create data dir: " <> e) }),
      )
      let body = json.to_string(json.array(list_ws, workspace_storage_json))
      write_atomic(store_path(dir), <<body:utf8>>)
      |> result.map_error(fn(e) {
        WsIoError("cannot persist workspaces.json: " <> e)
      })
    }
  }
}

fn workspace_storage_json(w: Workspace) -> Json {
  json.object([
    #("id", json.string(w.id)),
    #("name", json.string(w.name)),
    #("created_by", json.string(w.created_by)),
    #("created_at_ms", json.int(w.created_at_ms)),
    #("updated_at_ms", json.int(w.updated_at_ms)),
    #("members", json.array(w.members, member_to_json)),
    #("invites", json.array(w.invites, invite_storage_json)),
    #("tokens", json.array(w.tokens, token_storage_json)),
    #(
      "github_installations",
      json.array(w.github_installations, github_installation_to_json),
    ),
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
  decode.success(Member(user_id:, login:, added_at_ms:))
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

@external(erlang, "open_loop_ffi", "ensure_dir")
fn ensure_dir(dir: String) -> Result(Nil, String)

@external(erlang, "open_loop_ffi", "read_file")
fn read_file(path: String) -> Result(BitArray, ReadError)

@external(erlang, "open_loop_ffi", "write_atomic")
fn write_atomic(path: String, content: BitArray) -> Result(Nil, String)
