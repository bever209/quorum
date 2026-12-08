package raft

import (
	"os"
	"path/filepath"
	"testing"
)

func entries(from, to, term uint64) []Entry {
	var out []Entry
	for i := from; i <= to; i++ {
		out = append(out, Entry{Index: i, Term: term, Data: []byte{byte(i)}})
	}
	return out
}

func reopen(t *testing.T, dir string) (*FileStorage, HardState, Snapshot, []Entry) {
	t.Helper()
	fs, err := NewFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	hs, snap, es, err := fs.Load()
	if err != nil {
		t.Fatal(err)
	}
	return fs, hs, snap, es
}

func TestFileStorageRoundTrip(t *testing.T) {
	dir := t.TempDir()
	fs, _, _, _ := reopen(t, dir)
	fs.SetHardState(HardState{Term: 3, VotedFor: "n2"})
	fs.Append(entries(1, 10, 1))
	fs.Append(entries(6, 8, 2)) // truncates 6..10 and replaces with term-2 entries
	fs.Close()

	fs, hs, _, es := reopen(t, dir)
	defer fs.Close()
	if hs.Term != 3 || hs.VotedFor != "n2" {
		t.Fatalf("hard state = %+v", hs)
	}
	if len(es) != 8 || es[7].Index != 8 || es[5].Term != 2 || es[4].Term != 1 {
		t.Fatalf("entries after truncation = %+v", es)
	}
}

func TestFileStorageTornWrite(t *testing.T) {
	dir := t.TempDir()
	fs, _, _, _ := reopen(t, dir)
	fs.Append(entries(1, 5, 1))
	fs.Close()
	// Simulate a crash in the middle of writing record 6: append half a record.
	rec := encodeRecord(Entry{Index: 6, Term: 1, Data: []byte("partial")})
	f, _ := os.OpenFile(filepath.Join(dir, "wal"), os.O_APPEND|os.O_WRONLY, 0)
	f.Write(rec[:len(rec)/2])
	f.Close()

	fs, _, _, es := reopen(t, dir)
	if len(es) != 5 {
		t.Fatalf("torn record should be discarded, got %d entries", len(es))
	}
	// New appends must land cleanly after the discarded tail.
	fs.Append(entries(6, 7, 2))
	fs.Close()
	fs, _, _, es = reopen(t, dir)
	defer fs.Close()
	if len(es) != 7 || es[6].Term != 2 {
		t.Fatalf("append after torn tail: %+v", es)
	}
}

func TestFileStorageCorruptRecord(t *testing.T) {
	dir := t.TempDir()
	fs, _, _, _ := reopen(t, dir)
	fs.Append(entries(1, 3, 1))
	fs.Close()
	path := filepath.Join(dir, "wal")
	b, _ := os.ReadFile(path)
	b[len(b)-2] ^= 0xFF // flip bits inside the last record's payload
	os.WriteFile(path, b, 0o644)
	fs, _, _, es := reopen(t, dir)
	defer fs.Close()
	if len(es) != 2 {
		t.Fatalf("checksum should reject the corrupt record, got %d entries", len(es))
	}
}

func TestFileStorageSnapshot(t *testing.T) {
	dir := t.TempDir()
	fs, _, _, _ := reopen(t, dir)
	fs.Append(entries(1, 100, 1))
	all := entries(1, 100, 1)
	fs.SaveSnapshot(Snapshot{LastIndex: 90, LastTerm: 1, Data: []byte("state@90")}, all[90:])
	fs.Append(entries(101, 105, 2))
	fs.Close()

	fs, _, snap, es := reopen(t, dir)
	defer fs.Close()
	if snap.LastIndex != 90 || string(snap.Data) != "state@90" {
		t.Fatalf("snapshot = %+v", snap)
	}
	if len(es) != 15 || es[0].Index != 91 || es[14].Index != 105 {
		t.Fatalf("entries after snapshot: first=%d n=%d", es[0].Index, len(es))
	}
}
