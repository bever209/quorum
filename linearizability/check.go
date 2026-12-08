// Package linearizability checks a recorded history of concurrent KV
// operations for linearizability: is there a single sequential order of the
// operations, consistent with real time, in which every read returns the
// latest write? It implements the Wing & Gong search with Lowe's
// memoization (the approach used by Jepsen's Knossos and Porcupine),
// checking each key independently.
package linearizability

import (
	"fmt"
	"math/big"
	"sort"
	"strings"
	"time"
)

type OpKind int

const (
	Get OpKind = iota
	Put
	Delete
	CAS
)

// Op is one client operation. Return is zero if the outcome is unknown (the
// client timed out): the operation may or may not have taken effect, so it
// is treated as concurrent with everything after its call.
type Op struct {
	ClientID int
	Kind     OpKind
	Key      string
	Value    string // Put/CAS: new value. Get: observed value.
	Found    bool   // Get: whether the key existed.
	Expected string // CAS
	ExpMiss  bool   // CAS: expect key missing
	OK       bool   // CAS: whether it succeeded (ignored if Unknown)
	Unknown  bool
	Call     int64 // nanoseconds
	Return   int64
}

type kvState struct {
	val   string
	found bool
}

func step(s kvState, op Op) (bool, kvState) {
	switch op.Kind {
	case Get:
		return op.Found == s.found && (!s.found || op.Value == s.val), s
	case Put:
		return true, kvState{op.Value, true}
	case Delete:
		return true, kvState{}
	case CAS:
		match := (op.ExpMiss && !s.found) || (!op.ExpMiss && s.found && s.val == op.Expected)
		next := s
		if match {
			next = kvState{op.Value, true}
		}
		if op.Unknown {
			return true, next // either outcome is acceptable
		}
		return op.OK == match, next
	}
	return false, s
}

type entry struct {
	isCall bool
	id     int
	op     *Op
	time   int64
	match  *entry // call -> its return
	prev   *entry
	next   *entry
}

// Result of checking a history.
type Result struct {
	OK       bool
	Keys     int
	Ops      int
	TimedOut bool
	// BadKey is a key whose history is not linearizable.
	BadKey string
	Detail string
}

// Check verifies the whole history, per key, within timeout.
func Check(history []Op, timeout time.Duration) Result {
	byKey := map[string][]Op{}
	for _, op := range history {
		if op.Kind == Get && op.Unknown {
			continue // a read with no result constrains nothing
		}
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	res := Result{OK: true, Keys: len(keys), Ops: len(history)}
	deadline := time.Now().Add(timeout)
	for _, k := range keys {
		ok, timedOut := checkKey(byKey[k], deadline)
		if timedOut {
			res.TimedOut = true
			return res
		}
		if !ok {
			res.OK = false
			res.BadKey = k
			res.Detail = describe(byKey[k])
			return res
		}
	}
	return res
}

func checkKey(ops []Op, deadline time.Time) (ok, timedOut bool) {
	const inf = int64(1) << 62
	var events []*entry
	for i := range ops {
		op := &ops[i]
		ret := op.Return
		if op.Unknown || ret == 0 {
			ret = inf
		}
		c := &entry{isCall: true, id: i, op: op, time: op.Call}
		r := &entry{id: i, op: op, time: ret}
		c.match = r
		events = append(events, c, r)
	}
	// Order by time; at equal times calls come before returns.
	sort.SliceStable(events, func(a, b int) bool {
		if events[a].time != events[b].time {
			return events[a].time < events[b].time
		}
		return events[a].isCall && !events[b].isCall
	})
	head := &entry{}
	cur := head
	for _, e := range events {
		cur.next = e
		e.prev = cur
		cur = e
	}

	lift := func(c *entry) {
		c.prev.next = c.next
		if c.next != nil {
			c.next.prev = c.prev
		}
		r := c.match
		r.prev.next = r.next
		if r.next != nil {
			r.next.prev = r.prev
		}
	}
	unlift := func(c *entry) {
		r := c.match
		r.prev.next = r
		if r.next != nil {
			r.next.prev = r
		}
		c.prev.next = c
		if c.next != nil {
			c.next.prev = c
		}
	}

	type frame struct {
		call  *entry
		state kvState
	}
	type cacheKey struct {
		bits string
		st   kvState
	}
	cache := map[cacheKey]bool{}
	linearized := new(big.Int)
	state := kvState{}
	var stack []frame
	e := head.next
	steps := 0
	for head.next != nil {
		steps++
		if steps%4096 == 0 && time.Now().After(deadline) {
			return false, true
		}
		if e != nil && e.isCall {
			okStep, next := step(state, *e.op)
			if okStep {
				nl := new(big.Int).SetBit(linearized, e.id, 1)
				k := cacheKey{nl.Text(16), next}
				if !cache[k] {
					cache[k] = true
					stack = append(stack, frame{e, state})
					state = next
					linearized = nl
					lift(e)
					e = head.next
					continue
				}
			}
			e = e.next
			continue
		}
		// Hit a return whose call is not yet linearized (or ran off the
		// end): backtrack.
		if len(stack) == 0 {
			return false, false
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized = new(big.Int).SetBit(linearized, top.call.id, 0)
		unlift(top.call)
		e = top.call.next
	}
	return true, false
}

func describe(ops []Op) string {
	var b strings.Builder
	sorted := append([]Op(nil), ops...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Call < sorted[j].Call })
	if len(sorted) > 40 {
		sorted = sorted[:40]
	}
	t0 := sorted[0].Call
	for _, op := range sorted {
		ret := "?"
		if !op.Unknown {
			ret = fmt.Sprintf("%.1fms", float64(op.Return-t0)/1e6)
		}
		var what string
		switch op.Kind {
		case Get:
			what = fmt.Sprintf("get -> %q (found=%v)", op.Value, op.Found)
		case Put:
			what = fmt.Sprintf("put %q", op.Value)
		case Delete:
			what = "delete"
		case CAS:
			what = fmt.Sprintf("cas %q->%q ok=%v", op.Expected, op.Value, op.OK)
		}
		fmt.Fprintf(&b, "  c%d [%.1fms, %s] %s\n", op.ClientID, float64(op.Call-t0)/1e6, ret, what)
	}
	return b.String()
}
