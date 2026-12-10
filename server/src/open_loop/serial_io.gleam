//// Mailbox-owned admission for a serial I/O stream. The caller starts the
//// returned job outside the actor and advances the queue on completion.

import gleam/list
import gleam/option.{type Option, None, Some}

pub opaque type Queue(a) {
  Idle
  Busy(front: List(a), back: List(a))
}

pub fn new() -> Queue(a) {
  Idle
}

pub fn enqueue(queue: Queue(a), job: a) -> #(Queue(a), Option(a)) {
  case queue {
    Idle -> #(Busy([], []), Some(job))
    Busy(front, back) -> #(Busy(front, [job, ..back]), None)
  }
}

pub fn complete(queue: Queue(a)) -> #(Queue(a), Option(a)) {
  case queue {
    Idle | Busy([], []) -> #(Idle, None)
    Busy([next, ..rest], back) -> #(Busy(rest, back), Some(next))
    Busy([], back) -> complete(Busy(list.reverse(back), []))
  }
}
