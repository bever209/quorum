package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Storage persists Raft state. Implementations must make every call durable
// before returning: Raft's safety depends on it.
type Storage interface {
	// Load returns the persisted hard state, the latest snapshot (may be
	// empty), and the log entries that follow it.
	Load() (HardState, Snapshot, []Entry, error)
	SetHardState(HardState) error
	// Append writes entries to the end of the log. If the first entry's index
	// is at or below the current last index, the log is truncated first.
	Append(entries []Entry) error
	// SaveSnapshot persists a snapshot and discards log entries it covers,
	// keeping `remaining` (entries after snap.LastIndex).
	SaveSnapshot(snap Snapshot, remaining []Entry) error
	Close() error
}

// ---------------------------------------------------------------------------
// MemoryStorage: used by tests. Survives a simulated crash because the test
// harness reuses the same object when it restarts a node.
// ---------------------------------------------------------------------------

type MemoryStorage struct {
	mu      sync.Mutex
	hs      HardState
	snap    Snapshot
	entries []Entry
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (m *MemoryStorage) Load() (HardState, Snapshot, []Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Entry, len(m.entries))
	copy(out, m.entries)
	snap := m.snap
	snap.Data = append([]byte(nil), m.snap.Data...)
	snap.Config = m.snap.Config.Clone()
	return m.hs, snap, out, nil
}

func (m *MemoryStorage) SetHardState(hs HardState) error {
	m.mu.Lock()
	m.hs = hs
	m.mu.Unlock()
	return nil
}

func (m *MemoryStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	first := entries[0].Index
	cut := len(m.entries)
	for i, e := range m.entries {
		if e.Index >= first {
			cut = i
			break
		}
	}
	m.entries = append(m.entries[:cut:cut], cloneEntries(entries)...)
	return nil
}

func (m *MemoryStorage) SaveSnapshot(snap Snapshot, remaining []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = Snapshot{LastIndex: snap.LastIndex, LastTerm: snap.LastTerm, Config: snap.Config.Clone(), Data: append([]byte(nil), snap.Data...)}
	m.entries = cloneEntries(remaining)
	return nil
}

func (m *MemoryStorage) Close() error { return nil }

// Size returns bytes held, for tests that check compaction.
func (m *MemoryStorage) Size() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := len(m.snap.Data)
	for _, e := range m.entries {
		n += len(e.Data) + 24
	}
	return n
}

func cloneEntries(es []Entry) []Entry {
	out := make([]Entry, len(es))
	for i, e := range es {
		out[i] = e
		out[i].Data = append([]byte(nil), e.Data...)
	}
	return out
}

// ---------------------------------------------------------------------------
// FileStorage: a write-ahead log on disk.
//
//	dir/state.json   hard state, replaced atomically (write temp + fsync + rename)
//	dir/snapshot     snapshot image, replaced atomically
//	dir/wal          append-only records: [len u32][crc32 u32][payload]
//
// Appends are fsynced before returning. On startup a torn or corrupt tail
// record (from a crash mid-write) is detected by its checksum and discarded.
// ---------------------------------------------------------------------------

type FileStorage struct {
	mu      sync.Mutex
	dir     string
	wal     *os.File
	entries []Entry // in-memory mirror of the WAL, used to rewrite on truncation
	NoSync  bool    // benchmarks only: skip fsync
}

func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fs := &FileStorage{dir: dir}
	return fs, nil
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type walRecord struct {
	Index uint64    `json:"i"`
	Term  uint64    `json:"t"`
	Type  EntryType `json:"y"`
	Data  []byte    `json:"d"`
}

type snapHeader struct {
	LastIndex uint64      `json:"last_index"`
	LastTerm  uint64      `json:"last_term"`
	Config    *Membership `json:"config,omitempty"` // absent in pre-membership snapshots
}

func (f *FileStorage) Load() (HardState, Snapshot, []Entry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var hs HardState
	if b, err := os.ReadFile(filepath.Join(f.dir, "state.json")); err == nil {
		if err := json.Unmarshal(b, &hs); err != nil {
			return hs, Snapshot{}, nil, fmt.Errorf("state.json: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return hs, Snapshot{}, nil, err
	}

	var snap Snapshot
	if b, err := os.ReadFile(filepath.Join(f.dir, "snapshot")); err == nil {
		if len(b) < 4 {
			return hs, snap, nil, errors.New("snapshot: truncated header")
		}
		hl := binary.BigEndian.Uint32(b[:4])
		var h snapHeader
		if err := json.Unmarshal(b[4:4+hl], &h); err != nil {
			return hs, snap, nil, fmt.Errorf("snapshot header: %w", err)
		}
		snap = Snapshot{LastIndex: h.LastIndex, LastTerm: h.LastTerm, Data: b[4+hl:]}
		if h.Config != nil {
			snap.Config = *h.Config
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return hs, snap, nil, err
	}

	path := filepath.Join(f.dir, "wal")
	entries, validLen, err := readWAL(path)
	if err != nil {
		return hs, snap, nil, err
	}
	// Drop entries already covered by the snapshot (possible if we crashed
	// between writing the snapshot and rewriting the WAL).
	kept := entries[:0]
	for _, e := range entries {
		if e.Index > snap.LastIndex {
			kept = append(kept, e)
		}
	}
	f.entries = kept
	w, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return hs, snap, nil, err
	}
	// Chop off any torn tail so new appends start on a clean boundary.
	if err := w.Truncate(validLen); err != nil {
		return hs, snap, nil, err
	}
	if _, err := w.Seek(validLen, io.SeekStart); err != nil {
		return hs, snap, nil, err
	}
	f.wal = w
	return hs, snap, cloneEntries(kept), nil
}

func readWAL(path string) ([]Entry, int64, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	defer file.Close()
	r := bufio.NewReader(file)
	var out []Entry
	var off int64
	hdr := make([]byte, 8)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			break // EOF or torn header
		}
		n := binary.BigEndian.Uint32(hdr[:4])
		sum := binary.BigEndian.Uint32(hdr[4:])
		if n > 64<<20 {
			break
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			break // torn payload
		}
		if crc32.Checksum(payload, crcTable) != sum {
			break // corrupt record: everything after it is untrusted
		}
		var rec walRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			break
		}
		e := Entry{Index: rec.Index, Term: rec.Term, Type: rec.Type, Data: rec.Data}
		// A record whose index is not past the previous one means the log
		// was truncated and rewritten at this point; replay the truncation.
		for len(out) > 0 && out[len(out)-1].Index >= e.Index {
			out = out[:len(out)-1]
		}
		out = append(out, e)
		off += int64(8 + n)
	}
	return out, off, nil
}

func encodeRecord(e Entry) []byte {
	payload, _ := json.Marshal(walRecord{Index: e.Index, Term: e.Term, Type: e.Type, Data: e.Data})
	buf := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(payload, crcTable))
	copy(buf[8:], payload)
	return buf
}

func (f *FileStorage) SetHardState(hs HardState) error {
	b, _ := json.Marshal(hs)
	return atomicWrite(filepath.Join(f.dir, "state.json"), b, !f.NoSync)
}

func (f *FileStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wal == nil {
		return errors.New("filestorage: Load must be called first")
	}
	// Truncation does not need a rewrite: readWAL replays it, because a record
	// whose index does not advance supersedes everything at or after it.
	first := entries[0].Index
	cut := len(f.entries)
	for i, e := range f.entries {
		if e.Index >= first {
			cut = i
			break
		}
	}
	f.entries = append(f.entries[:cut:cut], cloneEntries(entries)...)
	var buf []byte
	for _, e := range entries {
		buf = append(buf, encodeRecord(e)...)
	}
	if _, err := f.wal.Write(buf); err != nil {
		return err
	}
	if f.NoSync {
		return nil
	}
	return f.wal.Sync()
}

func (f *FileStorage) SaveSnapshot(snap Snapshot, remaining []Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	hdr := snapHeader{LastIndex: snap.LastIndex, LastTerm: snap.LastTerm}
	if !snap.Config.Empty() {
		c := snap.Config
		hdr.Config = &c
	}
	h, _ := json.Marshal(hdr)
	buf := make([]byte, 4, 4+len(h)+len(snap.Data))
	binary.BigEndian.PutUint32(buf, uint32(len(h)))
	buf = append(buf, h...)
	buf = append(buf, snap.Data...)
	if err := atomicWrite(filepath.Join(f.dir, "snapshot"), buf, !f.NoSync); err != nil {
		return err
	}
	// Rewrite the WAL with only the entries after the snapshot.
	var walBuf []byte
	for _, e := range remaining {
		walBuf = append(walBuf, encodeRecord(e)...)
	}
	path := filepath.Join(f.dir, "wal")
	if err := atomicWrite(path, walBuf, !f.NoSync); err != nil {
		return err
	}
	if f.wal != nil {
		f.wal.Close()
	}
	w, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	f.wal = w
	f.entries = cloneEntries(remaining)
	return nil
}

func (f *FileStorage) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.wal != nil {
		err := f.wal.Close()
		f.wal = nil
		return err
	}
	return nil
}

func atomicWrite(path string, data []byte, sync bool) error {
	tmp := path + ".tmp"
	file, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if sync {
		if err := file.Sync(); err != nil {
			file.Close()
			return err
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if sync {
		if d, err := os.Open(filepath.Dir(path)); err == nil {
			d.Sync()
			d.Close()
		}
	}
	return nil
}
