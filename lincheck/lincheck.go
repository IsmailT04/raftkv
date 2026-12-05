// Package lincheck checks whether a recorded history of concurrent operations
// is linearizable: whether every operation can be given a single point in
// time, between its call and its return, such that executing the operations
// one by one in that order on a sequential model produces exactly the
// outputs that clients observed.
//
// It implements the Wing & Gong search with Lowe's memoization (the same
// approach as Porcupine and Knossos): repeatedly pick an operation that
// could take effect next (one whose call precedes every pending return),
// step the model, and backtrack when stuck. A cache of (set of linearized
// operations, model state) pairs that already failed keeps the search from
// redoing work. Histories are split into independent parts first (for a
// key-value store, one part per key), which keeps each search small.
//
// Operations whose outcome is unknown (the client timed out) are given a
// return time of +infinity: they may take effect at any point after their
// call, or effectively never.
package lincheck

import (
	"math"
	"math/big"
	"sort"
)

// Operation is one client request as observed from outside the system.
type Operation[I, O any] struct {
	ClientID int
	Input    I
	Output   O
	Call     int64 // when the request was sent
	Return   int64 // when the response arrived; math.MaxInt64 if unknown
}

// Unknown is the Return time to use for an operation whose outcome is unknown.
const Unknown = math.MaxInt64

// Model is a sequential specification of the system.
type Model[S comparable, I, O any] struct {
	Init func() S
	// Step applies input to state. It reports whether output is a possible
	// result and returns the new state.
	Step func(state S, input I, output O) (bool, S)
	// Partition optionally splits a history into parts that can be checked
	// independently (for example by key).
	Partition func(history []Operation[I, O]) [][]Operation[I, O]
	// Describe optionally formats an operation for failure reports.
	Describe func(op Operation[I, O]) string
}

// Result of a check.
type Result struct {
	OK bool
	// Failed shows where the first non-linearizable part goes wrong: the
	// shortest prefix of it (by call time) that is already not
	// linearizable is found, and its last operations are listed, formatted
	// with Model.Describe. The final one is usually the culprit.
	Failed []string
	// Parts is how many independent parts the history was split into.
	Parts int
}

// Check reports whether history is linearizable with respect to model.
func Check[S comparable, I, O any](model Model[S, I, O], history []Operation[I, O]) Result {
	parts := [][]Operation[I, O]{history}
	if model.Partition != nil {
		parts = model.Partition(history)
	}
	res := Result{OK: true, Parts: len(parts)}
	for _, part := range parts {
		if !checkPart(model, part) {
			res.OK = false
			res.Failed = explain(model, part)
			return res
		}
	}
	return res
}

// reportContext is how many operations a failure report shows.
const reportContext = 12

func explain[S comparable, I, O any](model Model[S, I, O], part []Operation[I, O]) []string {
	sorted := append([]Operation[I, O](nil), part...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Call < sorted[j].Call })
	// Binary search for the shortest failing prefix. (Prefixes are not
	// strictly monotonic, but whatever k we land on is verified to fail.)
	lo, hi := 1, len(sorted)
	for lo < hi {
		mid := (lo + hi) / 2
		if checkPart(model, sorted[:mid]) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	prefix := sorted[:lo]
	if checkPart(model, prefix) {
		prefix = sorted
	}
	from := 0
	if len(prefix) > reportContext {
		from = len(prefix) - reportContext
	}
	var out []string
	for _, op := range prefix[from:] {
		if model.Describe != nil {
			out = append(out, model.Describe(op))
		}
	}
	return out
}

// entry is a call or return event in a doubly linked list ordered by time.
type entry struct {
	id         int  // operation index
	isCall     bool // call event (false = return event)
	match      *entry
	prev, next *entry
	time       int64
}

func buildList[I, O any](history []Operation[I, O]) *entry {
	type ev struct {
		id     int
		isCall bool
		time   int64
	}
	evs := make([]ev, 0, 2*len(history))
	for i, op := range history {
		evs = append(evs, ev{i, true, op.Call}, ev{i, false, op.Return})
	}
	// Calls sort before returns at the same instant: treating such
	// operations as concurrent can only make the checker more permissive,
	// never report a violation that didn't happen.
	sort.SliceStable(evs, func(a, b int) bool {
		if evs[a].time != evs[b].time {
			return evs[a].time < evs[b].time
		}
		return evs[a].isCall && !evs[b].isCall
	})
	head := &entry{id: -1}
	calls := make(map[int]*entry, len(history))
	cur := head
	for _, e := range evs {
		n := &entry{id: e.id, isCall: e.isCall, time: e.time, prev: cur}
		cur.next = n
		cur = n
		if e.isCall {
			calls[e.id] = n
		} else {
			calls[e.id].match = n
		}
	}
	return head
}

// lift removes a call and its matching return from the list.
func lift(call *entry) {
	call.prev.next = call.next
	call.next.prev = call.prev
	ret := call.match
	ret.prev.next = ret.next
	if ret.next != nil {
		ret.next.prev = ret.prev
	}
}

// unlift reinserts them, undoing lift (in reverse order).
func unlift(call *entry) {
	ret := call.match
	ret.prev.next = ret
	if ret.next != nil {
		ret.next.prev = ret
	}
	call.prev.next = call
	call.next.prev = call
}

type cacheKey struct {
	bits  string // the linearized set, as bytes of a big.Int
	state any
}

func checkPart[S comparable, I, O any](model Model[S, I, O], history []Operation[I, O]) bool {
	if len(history) == 0 {
		return true
	}
	head := buildList(history)
	type frame struct {
		call  *entry
		state S
	}
	var stack []frame
	linearized := new(big.Int)
	seen := map[cacheKey]bool{}
	state := model.Init()
	e := head.next
	for head.next != nil {
		if e.isCall {
			op := history[e.id]
			ok, next := model.Step(state, op.Input, op.Output)
			if ok {
				lin := new(big.Int).SetBit(linearized, e.id, 1)
				key := cacheKey{string(lin.Bytes()), next}
				if !seen[key] {
					seen[key] = true
					stack = append(stack, frame{e, state})
					state = next
					linearized = lin
					lift(e)
					e = head.next
					continue
				}
			}
			e = e.next
			continue
		}
		// A return event: the operation it belongs to has not been
		// linearized, and nothing after this point can come before it.
		if len(stack) == 0 {
			return false
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized = new(big.Int).SetBit(linearized, top.call.id, 0)
		unlift(top.call)
		e = top.call.next
	}
	return true
}
