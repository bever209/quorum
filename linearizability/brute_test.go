package linearizability

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"
)

// This file checks the optimized checker against a brute-force one written
// straight from the definition of linearizability (Herlihy & Wing 1990):
//
//	A history H is linearizable if some set of the ops with unknown outcome
//	can be dropped and the rest put in one total order such that (1) if op a
//	returned before op b was called, a comes before b, and (2) running the
//	ops in that order on a sequential KV map gives every result the clients
//	saw.
//
// The brute force checks the whole history at once with a map of all keys,
// so it does not rely on the per-key split that Check makes (that split is
// correct by the locality theorem, and this test also checks it).

// bruteLinearizable tries every subset of the unknown ops and every order
// of the chosen ops that respects real time.
func bruteLinearizable(h []Op) bool {
	var unknown, known []int
	for i, op := range h {
		if op.Unknown {
			unknown = append(unknown, i)
		} else {
			known = append(known, i)
		}
	}
	for mask := 0; mask < 1<<len(unknown); mask++ {
		ops := append([]int(nil), known...)
		for j, i := range unknown {
			if mask&(1<<j) != 0 {
				ops = append(ops, i)
			}
		}
		if anyOrder(h, ops) {
			return true
		}
	}
	return false
}

// precedes is the real-time order: a returned strictly before b was called.
// An op with unknown outcome never returned, so it precedes nothing.
func precedes(a, b Op) bool { return !a.Unknown && a.Return < b.Call }

// anyOrder enumerates every permutation of ops that respects precedes, and
// reports whether one of them is legal for the sequential map.
func anyOrder(h []Op, ops []int) bool {
	used := make([]bool, len(ops))
	order := make([]int, 0, len(ops))
	var rec func() bool
	rec = func() bool {
		if len(order) == len(ops) {
			return legal(h, order)
		}
		for i := range ops {
			if used[i] {
				continue
			}
			// ops[i] may go next only if nothing unplaced must precede it.
			ready := true
			for j := range ops {
				if !used[j] && j != i && precedes(h[ops[j]], h[ops[i]]) {
					ready = false
					break
				}
			}
			if !ready {
				continue
			}
			used[i] = true
			order = append(order, ops[i])
			if rec() {
				return true
			}
			order = order[:len(order)-1]
			used[i] = false
		}
		return false
	}
	return rec()
}

// legal runs ops in the given order on a sequential map (written separately
// from step in check.go on purpose).
func legal(h []Op, order []int) bool {
	m := map[string]string{}
	for _, i := range order {
		op := h[i]
		cur, found := m[op.Key]
		switch op.Kind {
		case Get:
			if op.Unknown {
				continue
			}
			if op.Found != found || (found && op.Value != cur) {
				return false
			}
		case Put:
			m[op.Key] = op.Value
		case Delete:
			delete(m, op.Key)
		case CAS:
			var match bool
			if op.ExpMiss {
				match = !found
			} else {
				match = found && cur == op.Expected
			}
			if !op.Unknown && op.OK != match {
				return false
			}
			if match {
				m[op.Key] = op.Value
			}
		}
	}
	return true
}

var (
	genKeys = []string{"x", "y"}
	genVals = []string{"a", "b", "c"}
)

// randomOp makes an op with random kind and arguments but no results.
func randomOp(rng *rand.Rand, keys int) Op {
	op := Op{ClientID: rng.Intn(4), Key: genKeys[rng.Intn(keys)], Value: genVals[rng.Intn(len(genVals))]}
	switch r := rng.Intn(10); {
	case r < 4:
		op.Kind = Get
	case r < 7:
		op.Kind = Put
	case r < 8:
		op.Kind = Delete
	default:
		op.Kind = CAS
		if rng.Intn(3) == 0 {
			op.ExpMiss = true
		} else {
			op.Expected = genVals[rng.Intn(len(genVals))]
		}
	}
	return op
}

// randomTimes gives op a call time and (unless unknown) a return time on a
// coarse integer clock, so ties and overlaps are common. Times start at 1
// because Check reads Return == 0 as "unknown".
func randomTimes(rng *rand.Rand, op *Op, pUnknown float64) {
	op.Call = int64(1 + rng.Intn(12))
	if rng.Float64() < pUnknown {
		op.Unknown = true
		op.Return = 0
		return
	}
	op.Return = op.Call + int64(rng.Intn(6))
}

// genRandom: random intervals and random results. Most are not
// linearizable, some are.
func genRandom(rng *rand.Rand) []Op {
	n := 1 + rng.Intn(7)
	keys := 1 + rng.Intn(2)
	h := make([]Op, n)
	for i := range h {
		h[i] = randomOp(rng, keys)
		randomTimes(rng, &h[i], 0.2)
		switch h[i].Kind {
		case Get:
			h[i].Found = rng.Intn(4) != 0
			if !h[i].Found {
				h[i].Value = ""
			}
		case CAS:
			h[i].OK = rng.Intn(2) == 0
		}
	}
	return h
}

// genLinearizable simulates a real atomic map: each op takes effect at a
// random instant inside its interval (an unknown op at a random instant
// after its call, or not at all), and results come from running the ops in
// the order of those instants. Every such history is linearizable.
func genLinearizable(rng *rand.Rand) []Op {
	n := 1 + rng.Intn(7)
	keys := 1 + rng.Intn(2)
	h := make([]Op, n)
	type point struct {
		at float64
		i  int
	}
	var pts []point
	for i := range h {
		h[i] = randomOp(rng, keys)
		randomTimes(rng, &h[i], 0.2)
		if h[i].Unknown {
			if rng.Intn(3) == 0 {
				continue // never took effect
			}
			pts = append(pts, point{float64(h[i].Call) + 20*rng.Float64(), i})
		} else {
			pts = append(pts, point{float64(h[i].Call) + float64(h[i].Return-h[i].Call)*rng.Float64(), i})
		}
	}
	sort.Slice(pts, func(a, b int) bool { return pts[a].at < pts[b].at })
	m := map[string]string{}
	for _, p := range pts {
		op := &h[p.i]
		cur, found := m[op.Key]
		switch op.Kind {
		case Get:
			op.Found, op.Value = found, cur
		case Put:
			m[op.Key] = op.Value
		case Delete:
			delete(m, op.Key)
		case CAS:
			op.OK = (op.ExpMiss && !found) || (!op.ExpMiss && found && cur == op.Expected)
			if op.OK {
				m[op.Key] = op.Value
			}
		}
	}
	// Ops that never took effect still need plausible fields.
	for i := range h {
		if h[i].Kind == Get && !h[i].Found {
			h[i].Value = ""
		}
	}
	return h
}

// mutate changes one observed result or one interval of a history.
func mutate(rng *rand.Rand, h []Op) []Op {
	h = append([]Op(nil), h...)
	i := rng.Intn(len(h))
	// Prefer an op whose result was observed, since changing a result is
	// the mutation most likely to break linearizability.
	var observed []int
	for j, op := range h {
		if op.Kind == Get || (op.Kind == CAS && !op.Unknown) {
			observed = append(observed, j)
		}
	}
	if len(observed) > 0 && rng.Intn(4) != 0 {
		i = observed[rng.Intn(len(observed))]
	}
	op := &h[i]
	switch rng.Intn(4) {
	case 0: // change what a read saw
		if op.Kind == Get {
			if op.Found && rng.Intn(2) == 0 {
				op.Found, op.Value = false, ""
			} else {
				op.Found, op.Value = true, genVals[rng.Intn(len(genVals))]
			}
			op.Unknown = false
			if op.Return == 0 {
				op.Return = op.Call + 1
			}
			return h
		}
		fallthrough
	case 1: // flip a CAS result
		if op.Kind == CAS && !op.Unknown {
			op.OK = !op.OK
			return h
		}
		fallthrough
	case 2: // move the op later in time
		d := int64(1 + rng.Intn(8))
		op.Call += d
		if !op.Unknown {
			op.Return += d
		}
	default: // a timed-out op is reported as acknowledged
		if op.Unknown {
			op.Unknown = false
			op.Return = op.Call + int64(rng.Intn(4))
			if op.Kind == CAS {
				op.OK = rng.Intn(2) == 0
			}
			if op.Kind == Get {
				op.Found, op.Value = true, genVals[rng.Intn(len(genVals))]
			}
		} else {
			op.Value = genVals[rng.Intn(len(genVals))]
		}
	}
	return h
}

func show(h []Op) string {
	s := ""
	for _, op := range h {
		s += fmt.Sprintf("  %#v\n", op)
	}
	return s
}

func TestCheckerMatchesBruteForce(t *testing.T) {
	per := 20000
	if testing.Short() {
		per = 3000
	}
	type class struct {
		name string
		gen  func(*rand.Rand) []Op
	}
	classes := []class{
		{"random", genRandom},
		{"simulated", genLinearizable},
		{"mutated", func(r *rand.Rand) []Op { return mutate(r, genLinearizable(r)) }},
	}
	for ci, c := range classes {
		rng := rand.New(rand.NewSource(int64(1000 + ci)))
		lin, notLin, unknownOps := 0, 0, 0
		for k := 0; k < per; k++ {
			h := c.gen(rng)
			for _, op := range h {
				if op.Unknown {
					unknownOps++
				}
			}
			want := bruteLinearizable(h)
			got := Check(h, 10*time.Second)
			if got.TimedOut {
				t.Fatalf("%s #%d: checker timed out on %d ops", c.name, k, len(h))
			}
			if got.OK != want {
				t.Fatalf("%s #%d: checker says %v, brute force says %v\n%s", c.name, k, got.OK, want, show(h))
			}
			if c.name == "simulated" && !want {
				t.Fatalf("simulated history #%d is not linearizable by brute force:\n%s", k, show(h))
			}
			if want {
				lin++
			} else {
				notLin++
			}
		}
		t.Logf("%-9s %d histories: %d linearizable, %d not, %d unknown-outcome ops; checker agreed on all",
			c.name, per, lin, notLin, unknownOps)
		if c.name != "simulated" && (lin < per/20 || notLin < per/20) {
			t.Errorf("%s: classes badly unbalanced (%d linearizable, %d not)", c.name, lin, notLin)
		}
	}
}
