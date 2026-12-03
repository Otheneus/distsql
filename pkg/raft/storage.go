package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"

	"github.com/Otheneus/distsql/pkg/storage"
)

// Key layout, all under KeyPrefix(group) = "/raft/<group BE8>/":
//
//	h            hard state: term, vote, commit (3 x BE uint64)
//	t            truncated state: index, term of the entry preceding the log
//	s            latest snapshot (gob Snapshot)
//	l<index BE8> log entry: term BE8, type byte, data

// KeyPrefix returns the engine key prefix holding all Raft state of a group.
func KeyPrefix(group uint64) []byte {
	k := make([]byte, 0, 16)
	k = append(k, "/raft/"...)
	k = binary.BigEndian.AppendUint64(k, group)
	return append(k, '/')
}

type hardState struct {
	term, vote, commit uint64
}

type logStore struct {
	eng    storage.Engine
	prefix []byte
}

func newLogStore(eng storage.Engine, group uint64) *logStore {
	return &logStore{eng: eng, prefix: KeyPrefix(group)}
}

func (s *logStore) key(tag byte) []byte {
	return append(append([]byte(nil), s.prefix...), tag)
}

func (s *logStore) entryKey(index uint64) []byte {
	return binary.BigEndian.AppendUint64(s.key('l'), index)
}

func (s *logStore) putHardState(b *storage.Batch, hs hardState) {
	v := make([]byte, 24)
	binary.BigEndian.PutUint64(v, hs.term)
	binary.BigEndian.PutUint64(v[8:], hs.vote)
	binary.BigEndian.PutUint64(v[16:], hs.commit)
	b.Put(s.key('h'), v)
}

func (s *logStore) putTrunc(b *storage.Batch, index, term uint64) {
	v := make([]byte, 16)
	binary.BigEndian.PutUint64(v, index)
	binary.BigEndian.PutUint64(v[8:], term)
	b.Put(s.key('t'), v)
}

func (s *logStore) putSnapshot(b *storage.Batch, snap *Snapshot) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		return err
	}
	b.Put(s.key('s'), buf.Bytes())
	return nil
}

func (s *logStore) putEntry(b *storage.Batch, e Entry) {
	v := make([]byte, 9+len(e.Data))
	binary.BigEndian.PutUint64(v, e.Term)
	v[8] = byte(e.Type)
	copy(v[9:], e.Data)
	b.Put(s.entryKey(e.Index), v)
}

func (s *logStore) deleteEntry(b *storage.Batch, index uint64) {
	b.Delete(s.entryKey(index))
}

type loadedState struct {
	empty      bool
	hs         hardState
	truncIndex uint64
	truncTerm  uint64
	snap       *Snapshot
	ents       []Entry
}

func (s *logStore) load() (*loadedState, error) {
	st := &loadedState{empty: true}
	get := func(tag byte) ([]byte, error) {
		v, err := s.eng.Get(s.key(tag))
		if errors.Is(err, storage.ErrNotFound) {
			return nil, nil
		}
		if err == nil {
			st.empty = false
		}
		return v, err
	}
	v, err := get('h')
	if err != nil {
		return nil, err
	}
	if v != nil {
		if len(v) != 24 {
			return nil, fmt.Errorf("raft: corrupt hard state")
		}
		st.hs = hardState{binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:]), binary.BigEndian.Uint64(v[16:])}
	}
	if v, err = get('t'); err != nil {
		return nil, err
	}
	if v != nil {
		if len(v) != 16 {
			return nil, fmt.Errorf("raft: corrupt truncated state")
		}
		st.truncIndex, st.truncTerm = binary.BigEndian.Uint64(v), binary.BigEndian.Uint64(v[8:])
	}
	if v, err = get('s'); err != nil {
		return nil, err
	}
	if v != nil {
		st.snap = &Snapshot{}
		if err := gob.NewDecoder(bytes.NewReader(v)).Decode(st.snap); err != nil {
			return nil, fmt.Errorf("raft: corrupt snapshot: %w", err)
		}
	}
	lo := s.key('l')
	hi := s.key('l' + 1)
	it := s.eng.NewIter(lo, hi)
	defer it.Close()
	next := st.truncIndex + 1
	for it.First(); it.Valid(); it.Next() {
		k, v := it.Key(), it.Value()
		if len(k) != len(lo)+8 || len(v) < 9 {
			return nil, fmt.Errorf("raft: corrupt log entry key/value")
		}
		st.empty = false
		idx := binary.BigEndian.Uint64(k[len(lo):])
		if idx < next {
			continue // leftover below the truncation point
		}
		if idx != next {
			return nil, fmt.Errorf("raft: log gap: want index %d, found %d", next, idx)
		}
		st.ents = append(st.ents, Entry{
			Index: idx,
			Term:  binary.BigEndian.Uint64(v),
			Type:  EntryType(v[8]),
			Data:  append([]byte(nil), v[9:]...),
		})
		next++
	}
	return st, nil
}
