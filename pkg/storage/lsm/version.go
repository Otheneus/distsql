package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
)

const numLevels = 7

type fileMeta struct {
	num      uint64
	size     uint64
	smallest []byte // internal keys
	largest  []byte
	refs     int // number of live versions containing the file; guarded by DB.obsMu
}

func (f *fileMeta) overlaps(lo, hi []byte) bool { // user-key range, inclusive
	return bytes.Compare(userKey(f.largest), lo) >= 0 && bytes.Compare(userKey(f.smallest), hi) <= 0
}

// version is an immutable snapshot of the LSM file layout. L0 is ordered
// newest first (by file number); L1+ are sorted by key and disjoint, and a
// user key never spans two files of one level.
type version struct {
	files [numLevels][]*fileMeta
	refs  atomic.Int32
	db    *DB
}

func (v *version) ref() { v.refs.Add(1) }

func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		v.db.releaseFiles(v)
	}
}

func (v *version) levelBytes(l int) uint64 {
	var n uint64
	for _, f := range v.files[l] {
		n += f.size
	}
	return n
}

// overlapping returns files of level l intersecting user keys [lo, hi].
func (v *version) overlapping(l int, lo, hi []byte) []*fileMeta {
	var out []*fileMeta
	for _, f := range v.files[l] {
		if f.overlaps(lo, hi) {
			out = append(out, f)
		}
	}
	return out
}

// versionEdit is a delta applied to a version and logged to the MANIFEST.
type versionEdit struct {
	logNum, nextFile, lastSeq   uint64
	hasLog, hasNext, hasLastSeq bool
	deleted                     map[[2]uint64]bool // (level, num)
	added                       []addedFile
}

type addedFile struct {
	level int
	meta  *fileMeta
}

const (
	tagLogNum = iota + 1
	tagNextFile
	tagLastSeq
	tagDeleted
	tagAdded
)

func (e *versionEdit) deleteFile(level int, num uint64) {
	if e.deleted == nil {
		e.deleted = map[[2]uint64]bool{}
	}
	e.deleted[[2]uint64{uint64(level), num}] = true
}

func (e *versionEdit) encode() []byte {
	var b []byte
	u := func(x uint64) { b = binary.AppendUvarint(b, x) }
	bs := func(x []byte) { u(uint64(len(x))); b = append(b, x...) }
	if e.hasLog {
		u(tagLogNum)
		u(e.logNum)
	}
	if e.hasNext {
		u(tagNextFile)
		u(e.nextFile)
	}
	if e.hasLastSeq {
		u(tagLastSeq)
		u(e.lastSeq)
	}
	for k := range e.deleted {
		u(tagDeleted)
		u(k[0])
		u(k[1])
	}
	for _, a := range e.added {
		u(tagAdded)
		u(uint64(a.level))
		u(a.meta.num)
		u(a.meta.size)
		bs(a.meta.smallest)
		bs(a.meta.largest)
	}
	return b
}

func decodeEdit(p []byte) (*versionEdit, error) {
	e := &versionEdit{}
	var err error
	u := func() uint64 {
		x, n := binary.Uvarint(p)
		if n <= 0 {
			err = errCorrupt
			p = nil
			return 0
		}
		p = p[n:]
		return x
	}
	bs := func() []byte {
		n := u()
		if err != nil || uint64(len(p)) < n {
			err = errCorrupt
			p = nil
			return nil
		}
		s := append([]byte(nil), p[:n]...)
		p = p[n:]
		return s
	}
	for len(p) > 0 && err == nil {
		switch u() {
		case tagLogNum:
			e.logNum, e.hasLog = u(), true
		case tagNextFile:
			e.nextFile, e.hasNext = u(), true
		case tagLastSeq:
			e.lastSeq, e.hasLastSeq = u(), true
		case tagDeleted:
			l := u()
			e.deleteFile(int(l), u())
		case tagAdded:
			l := int(u())
			m := &fileMeta{num: u(), size: u()}
			m.smallest = bs()
			m.largest = bs()
			if l >= numLevels || len(m.smallest) < 8 || len(m.largest) < 8 {
				err = errCorrupt
			}
			e.added = append(e.added, addedFile{l, m})
		default:
			err = errCorrupt
		}
	}
	return e, err
}

// apply builds a new version from base + edit (files are shared).
func (e *versionEdit) apply(base *version, db *DB) *version {
	v := &version{db: db}
	for l := 0; l < numLevels; l++ {
		for _, f := range base.files[l] {
			if !e.deleted[[2]uint64{uint64(l), f.num}] {
				v.files[l] = append(v.files[l], f)
			}
		}
	}
	for _, a := range e.added {
		v.files[a.level] = append(v.files[a.level], a.meta)
	}
	sort.Slice(v.files[0], func(i, j int) bool { return v.files[0][i].num > v.files[0][j].num })
	for l := 1; l < numLevels; l++ {
		fs := v.files[l]
		sort.Slice(fs, func(i, j int) bool { return icmp(fs[i].smallest, fs[j].smallest) < 0 })
	}
	return v
}

// manifest state (guarded by DB.manifestMu for writes; fields read under DB.mu).
type manifest struct {
	dir     string
	w       *logWriter
	num     uint64
	logNum  uint64
	nextNum atomic.Uint64
	lastSeq uint64
}

func (m *manifest) newFileNum() uint64 { return m.nextNum.Add(1) - 1 }

// recoverManifest loads CURRENT and replays the MANIFEST into a version.
// ok=false means a fresh directory.
func recoverManifest(dir string, db *DB) (m *manifest, v *version, ok bool, err error) {
	m = &manifest{dir: dir}
	m.nextNum.Store(1)
	v = &version{db: db}
	cur, err := os.ReadFile(filepath.Join(dir, "CURRENT"))
	if os.IsNotExist(err) {
		return m, v, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	name := strings.TrimSpace(string(cur))
	var num uint64
	if _, err := fmt.Sscanf(name, "MANIFEST-%d", &num); err != nil {
		return nil, nil, false, fmt.Errorf("lsm: bad CURRENT %q", name)
	}
	m.num = num
	var next uint64
	_, err = readRecords(filepath.Join(dir, name), func(p []byte) error {
		e, err := decodeEdit(p)
		if err != nil {
			return err
		}
		if e.hasLog {
			m.logNum = e.logNum
		}
		if e.hasNext {
			next = e.nextFile
		}
		if e.hasLastSeq {
			m.lastSeq = e.lastSeq
		}
		v = e.apply(v, db)
		return nil
	})
	if err != nil {
		return nil, nil, false, fmt.Errorf("lsm: manifest: %w", err)
	}
	m.nextNum.Store(max(next, num+1, 1))
	return m, v, true, nil
}

// snapshotEdit is an edit that recreates v from scratch.
func snapshotEdit(v *version) *versionEdit {
	e := &versionEdit{}
	for l := 0; l < numLevels; l++ {
		for _, f := range v.files[l] {
			e.added = append(e.added, addedFile{l, f})
		}
	}
	return e
}

// rotate starts a fresh MANIFEST containing a full snapshot and points
// CURRENT at it. Called at open.
func (m *manifest) rotate(v *version) error {
	num := m.newFileNum()
	w, err := createLog(filepath.Join(m.dir, manifestName(num)), num)
	if err != nil {
		return err
	}
	e := snapshotEdit(v)
	e.logNum, e.hasLog = m.logNum, true
	e.lastSeq, e.hasLastSeq = m.lastSeq, true
	e.nextFile, e.hasNext = m.nextNum.Load(), true
	if err := w.write(e.encode()); err != nil {
		w.close()
		return err
	}
	if err := w.sync(); err != nil {
		w.close()
		return err
	}
	if err := setCurrent(m.dir, manifestName(num)); err != nil {
		w.close()
		return err
	}
	old := m.w
	m.w, m.num = w, num
	old.close()
	return nil
}

// logEdit appends an edit and fsyncs the MANIFEST.
func (m *manifest) logEdit(e *versionEdit) error {
	e.nextFile, e.hasNext = m.nextNum.Load(), true
	if err := m.w.write(e.encode()); err != nil {
		return err
	}
	return m.w.sync()
}

func setCurrent(dir, name string) error {
	tmp := filepath.Join(dir, "CURRENT.tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(name + "\n"); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, "CURRENT")); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	d.Sync() // best effort; unsupported on some platforms
	return nil
}
