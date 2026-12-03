package catalog

import (
	"context"
	"encoding/binary"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Otheneus/distsql/pkg/kv/kvapi"
	"github.com/Otheneus/distsql/pkg/pgwire/pgerr"
	"github.com/Otheneus/distsql/pkg/sql/encoding"
)

// Descriptor leases implement the F1 / CockroachDB "at most two versions in
// use" rule. A node may only use a descriptor version for which it holds an
// unexpired lease record in KV. A schema changer publishes version v+1 and
// then waits (WaitForOneVersion) until no unexpired lease on a version < v+1
// exists before taking the next step.
//
// Acquisition protocol (snapshot isolation safe): write the lease record for
// the version read, commit, then re-read the descriptor in a NEW txn; if the
// version moved, drop the lease and retry. A lease committed after the
// waiter's scan is therefore never used, and one committed before is seen.

// Leased is a descriptor version held under a lease. Callers must Release it.
type Leased struct {
	Desc *Table
	exp  atomic.Int64 // unix nanos
	refs int          // guarded by Manager.mu
	old  bool         // superseded; release when refs drops to 0
}

// Valid reports whether the lease is still unexpired (txn commit deadline).
func (l *Leased) Valid() bool { return time.Now().UnixNano() < l.exp.Load() }

type ManagerOptions struct {
	InstanceID      string
	LeaseDuration   time.Duration // default 10s
	RefreshInterval time.Duration // default 50ms
	StatsTTL        time.Duration // default 10s
}

type tableState struct {
	acq      sync.Mutex // serializes slow-path acquisition
	cur      *Leased
	olds     []*Leased
	checked  time.Time
	lastUsed time.Time
}

type statsEntry struct {
	s  *TableStats
	at time.Time
}

type Manager struct {
	db   kvapi.DB
	opts ManagerOptions

	mu     sync.Mutex
	tables map[uint64]*tableState
	names  map[string]uint64
	stats  map[uint64]statsEntry

	stop chan struct{}
	wg   sync.WaitGroup
}

func NewManager(db kvapi.DB, opts ManagerOptions) *Manager {
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 10 * time.Second
	}
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = 50 * time.Millisecond
	}
	if opts.StatsTTL <= 0 {
		opts.StatsTTL = 10 * time.Second
	}
	m := &Manager{db: db, opts: opts, tables: map[uint64]*tableState{}, names: map[string]uint64{},
		stats: map[uint64]statsEntry{}, stop: make(chan struct{})}
	m.wg.Add(1)
	go m.loop()
	return m
}

func (m *Manager) DB() kvapi.DB { return m.db }

// Close stops the background loop and releases all leases.
func (m *Manager) Close() {
	close(m.stop)
	m.wg.Wait()
	m.mu.Lock()
	var all []*Leased
	for _, st := range m.tables {
		if st.cur != nil {
			all = append(all, st.cur)
		}
		all = append(all, st.olds...)
	}
	m.tables = map[uint64]*tableState{}
	m.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, l := range all {
		m.dropRecord(ctx, l.Desc.ID, l.Desc.Version)
	}
}

func (m *Manager) loop() {
	defer m.wg.Done()
	tk := time.NewTicker(m.opts.RefreshInterval)
	defer tk.Stop()
	for {
		select {
		case <-m.stop:
			return
		case <-tk.C:
		}
		m.mu.Lock()
		ids := make([]uint64, 0, len(m.tables))
		now := time.Now()
		for id, st := range m.tables {
			if st.cur == nil {
				continue
			}
			if now.Sub(st.lastUsed) > m.opts.LeaseDuration && st.cur.refs == 0 && len(st.olds) == 0 {
				// idle: let go of the lease entirely
				l := st.cur
				st.cur = nil
				delete(m.tables, id)
				m.mu.Unlock()
				m.dropRecord(context.Background(), l.Desc.ID, l.Desc.Version)
				m.mu.Lock()
				continue
			}
			ids = append(ids, id)
		}
		m.mu.Unlock()
		for _, id := range ids {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = m.refresh(ctx, id)
			cancel()
		}
	}
}

func (m *Manager) state(id uint64) *tableState {
	st := m.tables[id]
	if st == nil {
		st = &tableState{}
		m.tables[id] = st
	}
	return st
}

// Acquire returns the current version of table id under a lease.
func (m *Manager) Acquire(ctx context.Context, id uint64) (*Leased, error) {
	m.mu.Lock()
	st := m.state(id)
	now := time.Now()
	// The current version's lease record exists until it expires or is
	// dropped, so using it is safe even if a newer version was published
	// meanwhile (the schema changer waits for this lease to go away; the
	// background loop notices the new version within RefreshInterval).
	if l := st.cur; l != nil && l.exp.Load() > now.Add(m.opts.LeaseDuration/4).UnixNano() {
		l.refs++
		st.lastUsed = now
		m.mu.Unlock()
		return l, nil
	}
	m.mu.Unlock()
	if _, err := m.refresh(ctx, id); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	st = m.state(id)
	if st.cur == nil {
		return nil, pgerr.New(pgerr.UndefinedTable, "relation does not exist")
	}
	st.cur.refs++
	st.lastUsed = time.Now()
	return st.cur, nil
}

// Release drops a reference obtained from Acquire.
func (m *Manager) Release(l *Leased) {
	m.mu.Lock()
	l.refs--
	drop := l.old && l.refs == 0
	if drop {
		if st := m.tables[l.Desc.ID]; st != nil {
			for i, o := range st.olds {
				if o == l {
					st.olds = append(st.olds[:i], st.olds[i+1:]...)
					break
				}
			}
		}
	}
	m.mu.Unlock()
	if drop {
		m.dropRecord(context.Background(), l.Desc.ID, l.Desc.Version)
	}
}

func (m *Manager) dropRecord(ctx context.Context, id, version uint64) {
	_ = Txn(ctx, m.db, func(txn kvapi.Txn) error {
		return txn.Delete(ctx, leaseKey(id, version, m.opts.InstanceID))
	})
}

// Refresh forces a re-read of the descriptor (used by the node that just
// published a new version).
func (m *Manager) Refresh(ctx context.Context, id uint64) { _, _ = m.refresh(ctx, id) }

// refresh makes st.cur the latest version with a valid lease.
func (m *Manager) refresh(ctx context.Context, id uint64) (*Leased, error) {
	m.mu.Lock()
	st := m.state(id)
	m.mu.Unlock()
	st.acq.Lock()
	defer st.acq.Unlock()
	// Cheap path: read-only check. If the version we hold is still
	// current and its lease is far from expiry, nothing needs writing.
	m.mu.Lock()
	held := st.cur
	m.mu.Unlock()
	if held != nil && held.exp.Load() > time.Now().Add(m.opts.LeaseDuration/2).UnixNano() {
		var cur uint64
		err := Txn(ctx, m.db, func(txn kvapi.Txn) error {
			d, err := GetDesc(ctx, txn, id)
			if err != nil {
				return err
			}
			cur = 0
			if d != nil && !d.Dropped {
				cur = d.Version
			}
			return nil
		})
		if err == nil && cur == held.Desc.Version {
			m.mu.Lock()
			st.checked = time.Now()
			m.mu.Unlock()
			return held, nil
		}
	}
	for {
		var desc *Table
		exp := time.Now().Add(m.opts.LeaseDuration)
		err := Txn(ctx, m.db, func(txn kvapi.Txn) error {
			var err error
			desc, err = GetDesc(ctx, txn, id)
			if err != nil || desc == nil || desc.Dropped {
				return err
			}
			return txn.Put(ctx, leaseKey(id, desc.Version, m.opts.InstanceID),
				binary.BigEndian.AppendUint64(nil, uint64(exp.UnixNano())))
		})
		if err != nil {
			return nil, err
		}
		if desc == nil || desc.Dropped {
			m.retire(id, st, nil)
			m.mu.Lock()
			for n, i := range m.names {
				if i == id {
					delete(m.names, n)
				}
			}
			m.mu.Unlock()
			return nil, pgerr.New(pgerr.UndefinedTable, "relation does not exist")
		}
		// Verify in a fresh txn that the version is still current.
		var cur uint64
		err = Txn(ctx, m.db, func(txn kvapi.Txn) error {
			d, err := GetDesc(ctx, txn, id)
			if err != nil {
				return err
			}
			cur = 0
			if d != nil && !d.Dropped {
				cur = d.Version
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		if cur != desc.Version {
			m.mu.Lock()
			held := st.cur != nil && st.cur.Desc.Version == desc.Version
			m.mu.Unlock()
			if !held {
				m.dropRecord(ctx, id, desc.Version)
			}
			continue
		}
		m.mu.Lock()
		if st.cur != nil && st.cur.Desc.Version == desc.Version {
			st.cur.exp.Store(exp.UnixNano())
			st.checked = time.Now()
			l := st.cur
			m.mu.Unlock()
			return l, nil
		}
		m.mu.Unlock()
		l := &Leased{Desc: desc}
		l.exp.Store(exp.UnixNano())
		m.retire(id, st, l)
		return l, nil
	}
}

// retire installs nl (may be nil) as current and releases the previous
// version as soon as it is unreferenced.
func (m *Manager) retire(id uint64, st *tableState, nl *Leased) {
	m.mu.Lock()
	old := st.cur
	st.cur = nl
	st.checked = time.Now()
	drop := false
	if old != nil {
		old.old = true
		if old.refs == 0 {
			drop = true
		} else {
			st.olds = append(st.olds, old)
		}
	}
	m.mu.Unlock()
	if drop {
		m.dropRecord(context.Background(), id, old.Desc.Version)
	}
}

// ResolveName maps a table name to its ID (cached).
func (m *Manager) ResolveName(ctx context.Context, name string) (uint64, error) {
	m.mu.Lock()
	id, ok := m.names[name]
	m.mu.Unlock()
	if ok {
		return id, nil
	}
	var found bool
	err := Txn(ctx, m.db, func(txn kvapi.Txn) error {
		var err error
		id, found, err = LookupName(ctx, txn, name)
		return err
	})
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, pgerr.New(pgerr.UndefinedTable, "relation %q does not exist", name)
	}
	m.mu.Lock()
	m.names[name] = id
	m.mu.Unlock()
	return id, nil
}

// AcquireByName resolves and leases a table.
func (m *Manager) AcquireByName(ctx context.Context, name string) (*Leased, error) {
	for attempt := 0; ; attempt++ {
		id, err := m.ResolveName(ctx, name)
		if err != nil {
			return nil, err
		}
		l, err := m.Acquire(ctx, id)
		if err == nil && l.Desc.Name == name {
			return l, nil
		}
		if err == nil {
			m.Release(l)
		} else if pgerr.CodeOf(err) != pgerr.UndefinedTable {
			return nil, err
		}
		// stale name cache entry (table dropped / recreated)
		m.mu.Lock()
		delete(m.names, name)
		m.mu.Unlock()
		if attempt >= 2 {
			return nil, pgerr.New(pgerr.UndefinedTable, "relation %q does not exist", name)
		}
	}
}

// ForgetName drops a name cache entry.
func (m *Manager) ForgetName(name string) {
	m.mu.Lock()
	delete(m.names, name)
	m.mu.Unlock()
}

// Stats returns cached table statistics (nil if never collected).
func (m *Manager) Stats(ctx context.Context, id uint64) *TableStats {
	m.mu.Lock()
	e, ok := m.stats[id]
	m.mu.Unlock()
	if ok && time.Since(e.at) < m.opts.StatsTTL {
		return e.s
	}
	var s *TableStats
	err := Txn(ctx, m.db, func(txn kvapi.Txn) error {
		var err error
		s, err = GetStats(ctx, txn, id)
		return err
	})
	if err != nil {
		return e.s
	}
	m.mu.Lock()
	m.stats[id] = statsEntry{s: s, at: time.Now()}
	m.mu.Unlock()
	return s
}

func (m *Manager) InvalidateStats(id uint64) {
	m.mu.Lock()
	delete(m.stats, id)
	m.mu.Unlock()
}

// WaitForOneVersion blocks until no unexpired lease exists on any version of
// table id below version.
func WaitForOneVersion(ctx context.Context, db kvapi.DB, id, version uint64) error {
	p := leasePrefix(id)
	for {
		busy := false
		err := Txn(ctx, db, func(txn kvapi.Txn) error {
			busy = false
			kvs, err := txn.Scan(ctx, p, encoding.PrefixEnd(p), 0)
			if err != nil {
				return err
			}
			now := time.Now().UnixNano()
			for _, kv := range kvs {
				_, v, err := encoding.DecodeUvarint(kv.Key[len(p):])
				if err != nil || len(kv.Value) != 8 {
					continue
				}
				if v < version && int64(binary.BigEndian.Uint64(kv.Value)) > now {
					busy = true
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if !busy {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// ClearLeases removes all lease records of a dropped table.
func ClearLeases(ctx context.Context, txn kvapi.Txn, id uint64) error {
	p := leasePrefix(id)
	return txn.DeleteRange(ctx, p, encoding.PrefixEnd(p))
}
