// Package check contains the history checkers used by the fault-injection
// harness:
//
//   - history recording (Op / MicroOp / Recorder, JSON-lines dump and load),
//   - linearizability of register histories via porcupine,
//   - an Elle-style list-append transactional checker (snapshot isolation
//     and serializability, optionally strengthened with realtime/process
//     order),
//   - a bank total-balance invariant checker.
package check
