//// A shared deadline and admission gate for one API operation.

import open_loop/broker/port as broker

type Gate

pub opaque type Budget {
  Budget(deadline: Int, gate: Gate)
}

pub fn new(deadline: Int) -> Budget {
  Budget(deadline:, gate: new_gate())
}

pub fn remaining(budget: Budget) -> Int {
  budget.deadline - broker.monotonic_ms()
}

pub fn admit(budget: Budget) -> Bool {
  remaining(budget) > 0 && admit_gate(budget.gate)
}

/// Atomically closes admission and reports whether execution already began.
pub fn expire(budget: Budget) -> Bool {
  expire_gate(budget.gate)
}

@external(erlang, "open_loop_ffi", "new_request_gate")
fn new_gate() -> Gate

@external(erlang, "open_loop_ffi", "admit_request")
fn admit_gate(gate: Gate) -> Bool

@external(erlang, "open_loop_ffi", "expire_request")
fn expire_gate(gate: Gate) -> Bool
