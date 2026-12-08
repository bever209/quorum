package linearizability

import (
	"testing"
	"time"
)

func ms(n int) int64 { return int64(n) * int64(time.Millisecond) }

func TestSequentialOK(t *testing.T) {
	h := []Op{
		{Kind: Put, Key: "x", Value: "1", Call: ms(0), Return: ms(1)},
		{Kind: Get, Key: "x", Value: "1", Found: true, Call: ms(2), Return: ms(3)},
		{Kind: Delete, Key: "x", Call: ms(4), Return: ms(5)},
		{Kind: Get, Key: "x", Found: false, Call: ms(6), Return: ms(7)},
	}
	if r := Check(h, time.Second); !r.OK {
		t.Fatalf("expected linearizable: %+v", r)
	}
}

func TestStaleReadDetected(t *testing.T) {
	// The write of "2" completes before the read starts, but the read
	// returns the older value: not linearizable.
	h := []Op{
		{Kind: Put, Key: "x", Value: "1", Call: ms(0), Return: ms(1)},
		{Kind: Put, Key: "x", Value: "2", Call: ms(2), Return: ms(3)},
		{Kind: Get, Key: "x", Value: "1", Found: true, Call: ms(4), Return: ms(5)},
	}
	if r := Check(h, time.Second); r.OK {
		t.Fatal("stale read was accepted")
	}
}

func TestConcurrentWritesEitherOrder(t *testing.T) {
	// Overlapping puts may linearize in either order.
	h := []Op{
		{ClientID: 1, Kind: Put, Key: "x", Value: "a", Call: ms(0), Return: ms(10)},
		{ClientID: 2, Kind: Put, Key: "x", Value: "b", Call: ms(1), Return: ms(9)},
		{ClientID: 3, Kind: Get, Key: "x", Value: "a", Found: true, Call: ms(11), Return: ms(12)},
	}
	if r := Check(h, time.Second); !r.OK {
		t.Fatalf("expected linearizable: %+v", r)
	}
}

func TestReadsMustAgreeOnOrder(t *testing.T) {
	// Two sequential reads after concurrent writes cannot observe a then b
	// then a again.
	h := []Op{
		{ClientID: 1, Kind: Put, Key: "x", Value: "a", Call: ms(0), Return: ms(10)},
		{ClientID: 2, Kind: Put, Key: "x", Value: "b", Call: ms(0), Return: ms(10)},
		{ClientID: 3, Kind: Get, Key: "x", Value: "a", Found: true, Call: ms(11), Return: ms(12)},
		{ClientID: 3, Kind: Get, Key: "x", Value: "b", Found: true, Call: ms(13), Return: ms(14)},
	}
	if r := Check(h, time.Second); r.OK {
		t.Fatal("non-linearizable read order accepted")
	}
}

func TestUnknownWriteMayOrMayNotApply(t *testing.T) {
	timedOut := Op{Kind: Put, Key: "x", Value: "2", Call: ms(2), Unknown: true}
	base := Op{Kind: Put, Key: "x", Value: "1", Call: ms(0), Return: ms(1)}
	seen2 := []Op{base, timedOut, {Kind: Get, Key: "x", Value: "2", Found: true, Call: ms(5), Return: ms(6)}}
	seen1 := []Op{base, timedOut, {Kind: Get, Key: "x", Value: "1", Found: true, Call: ms(5), Return: ms(6)}}
	for _, h := range [][]Op{seen1, seen2} {
		if r := Check(h, time.Second); !r.OK {
			t.Fatalf("timed-out write should allow both outcomes: %+v", r)
		}
	}
}

func TestCAS(t *testing.T) {
	ok := []Op{
		{Kind: CAS, Key: "x", ExpMiss: true, Value: "1", OK: true, Call: ms(0), Return: ms(1)},
		{Kind: CAS, Key: "x", Expected: "1", Value: "2", OK: true, Call: ms(2), Return: ms(3)},
		{Kind: CAS, Key: "x", Expected: "1", Value: "3", OK: false, Call: ms(4), Return: ms(5)},
		{Kind: Get, Key: "x", Value: "2", Found: true, Call: ms(6), Return: ms(7)},
	}
	if r := Check(ok, time.Second); !r.OK {
		t.Fatalf("valid CAS history rejected: %+v", r)
	}
	// Two clients both "win" a CAS from the same value: impossible.
	bad := []Op{
		{Kind: Put, Key: "x", Value: "0", Call: ms(0), Return: ms(1)},
		{ClientID: 1, Kind: CAS, Key: "x", Expected: "0", Value: "a", OK: true, Call: ms(2), Return: ms(5)},
		{ClientID: 2, Kind: CAS, Key: "x", Expected: "0", Value: "b", OK: true, Call: ms(2), Return: ms(5)},
	}
	if r := Check(bad, time.Second); r.OK {
		t.Fatal("double CAS success accepted")
	}
}

func TestLargeHistoryPerformance(t *testing.T) {
	// 5 clients x 400 ops of interleaved puts/gets on 10 keys, all
	// consistent with a single register per key; should check quickly.
	var h []Op
	vals := map[string]string{}
	clock := int64(0)
	for i := 0; i < 2000; i++ {
		key := string(rune('a' + i%10))
		clock += ms(1)
		if i%3 == 0 {
			v := string(rune('A' + i%26))
			vals[key] = v
			h = append(h, Op{ClientID: i % 5, Kind: Put, Key: key, Value: v, Call: clock, Return: clock + ms(2)})
		} else {
			v, f := vals[key]
			h = append(h, Op{ClientID: i % 5, Kind: Get, Key: key, Value: v, Found: f, Call: clock + ms(2), Return: clock + ms(3)})
		}
	}
	start := time.Now()
	if r := Check(h, 10*time.Second); !r.OK {
		t.Fatalf("expected linearizable: %+v", r)
	}
	t.Logf("checked %d ops in %v", len(h), time.Since(start))
}
