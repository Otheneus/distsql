package lsm

import (
	"bytes"
	"errors"
	"os"
)

var errCompactionAborted = errors.New("lsm: compaction aborted")

// logAndApply logs an edit to the MANIFEST and installs the resulting
// version. onInstall runs under d.mu at the moment of installation.
func (d *DB) logAndApply(e *versionEdit, onInstall func()) error {
	d.manifestMu.Lock()
	defer d.manifestMu.Unlock()
	// Only logAndApply replaces d.current, and we hold manifestMu, so the
	// base cannot change underneath us.
	d.mu.Lock()
	base := d.current
	d.mu.Unlock()
	v := e.apply(base, d)
	if err := d.man.logEdit(e); err != nil {
		return err
	}
	d.mu.Lock()
	d.installVersion(v)
	if onInstall != nil {
		onInstall()
	}
	d.bgCond.Broadcast()
	d.mu.Unlock()
	return nil
}

func (d *DB) maybeScheduleCompaction() {
	if !d.opts.DisableCompaction {
		d.signal(d.compactCh)
	}
}

func (d *DB) closing() bool {
	select {
	case <-d.closeCh:
		return true
	default:
		return false
	}
}

func (d *DB) flushLoop() {
	defer d.wg.Done()
	for {
		select {
		case <-d.closeCh:
			return
		case <-d.flushCh:
		}
		if err := d.flushImm(); err != nil {
			d.setBgErr(err)
		}
	}
}

func (d *DB) flushImm() error {
	d.mu.Lock()
	imm := d.imm
	nextLog := d.mem.logNum
	d.mu.Unlock()
	if imm == nil {
		return nil
	}
	meta, err := d.writeL0(imm)
	if err != nil {
		return err
	}
	e := &versionEdit{added: []addedFile{{0, meta}}}
	e.logNum, e.hasLog = nextLog, true
	e.lastSeq, e.hasLastSeq = d.visibleSeq.Load(), true
	if err := d.logAndApply(e, func() {
		d.imm = nil
		d.man.logNum = nextLog
	}); err != nil {
		os.Remove(fileName(d.dir, meta.num, "sst"))
		return err
	}
	os.Remove(fileName(d.dir, imm.logNum, "log"))
	d.maybeScheduleCompaction()
	return nil
}

func (d *DB) compactLoop() {
	defer d.wg.Done()
	for {
		select {
		case <-d.closeCh:
			return
		case <-d.compactCh:
		}
		for !d.closing() && !d.opts.DisableCompaction {
			d.compactMu.Lock()
			c := d.pickCompaction()
			var err error
			if c != nil {
				err = d.runCompaction(c)
				c.v.unref()
			}
			d.compactMu.Unlock()
			if c == nil || err == errCompactionAborted {
				break
			}
			if err != nil {
				d.setBgErr(err)
				return
			}
		}
	}
}

// Compact flushes the memtable and pushes every level down into the next,
// ending with all data in the bottom level. Shadowed versions and
// tombstones not needed by open snapshots are dropped.
func (d *DB) Compact() error {
	if err := d.Flush(); err != nil {
		return err
	}
	for l := 0; l < numLevels; l++ {
		d.compactMu.Lock()
		d.mu.Lock()
		v := d.current
		v.ref()
		d.mu.Unlock()
		var err error
		if len(v.files[l]) > 0 {
			c := &compaction{v: v, level: l, out: min(l+1, numLevels-1)}
			c.inputs[0] = append([]*fileMeta(nil), v.files[l]...)
			if c.out > l {
				lo, hi := ukRange(c.inputs[0])
				c.inputs[1] = v.overlapping(l+1, lo, hi)
			}
			err = d.runCompaction(c)
		}
		v.unref()
		d.compactMu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

type compaction struct {
	v      *version
	level  int // inputs[0] level
	out    int // output level: level+1, or level itself for a bottom rewrite
	inputs [2][]*fileMeta
}

func (d *DB) maxBytesForLevel(l int) float64 {
	b := float64(d.opts.BaseLevelSize)
	for i := 1; i < l; i++ {
		b *= float64(d.opts.LevelMultiplier)
	}
	return b
}

func ukRange(files ...[]*fileMeta) (lo, hi []byte) {
	for _, fs := range files {
		for _, f := range fs {
			if lo == nil || bytes.Compare(userKey(f.smallest), lo) < 0 {
				lo = userKey(f.smallest)
			}
			if hi == nil || bytes.Compare(userKey(f.largest), hi) > 0 {
				hi = userKey(f.largest)
			}
		}
	}
	return
}

func (d *DB) pickCompaction() *compaction {
	d.mu.Lock()
	v := d.current
	v.ref()
	d.mu.Unlock()

	best, bestScore := -1, 1.0
	if s := float64(len(v.files[0])) / float64(d.opts.L0CompactionTrigger); s >= bestScore {
		best, bestScore = 0, s
	}
	for l := 1; l < numLevels-1; l++ {
		if s := float64(v.levelBytes(l)) / d.maxBytesForLevel(l); s > bestScore {
			best, bestScore = l, s
		}
	}
	if best < 0 {
		v.unref()
		return nil
	}
	c := &compaction{v: v, level: best, out: best + 1}
	if best == 0 {
		c.inputs[0] = append([]*fileMeta(nil), v.files[0]...)
	} else {
		fs := v.files[best]
		pick := fs[0]
		if ptr := d.compactPtr[best]; ptr != nil {
			for _, f := range fs {
				if icmp(f.largest, ptr) > 0 {
					pick = f
					break
				}
			}
		}
		c.inputs[0] = []*fileMeta{pick}
	}
	lo, hi := ukRange(c.inputs[0])
	c.inputs[1] = v.overlapping(best+1, lo, hi)
	return c
}

// isBaseLevelForKey reports whether no level below the output can hold ukey.
func (c *compaction) isBaseLevelForKey(ukey []byte) bool {
	for l := c.out + 1; l < numLevels; l++ {
		for _, f := range c.v.files[l] {
			if f.overlaps(ukey, ukey) {
				return false
			}
		}
	}
	return true
}

func (d *DB) runCompaction(c *compaction) error {
	out := c.out
	e := &versionEdit{}
	for i, fs := range c.inputs {
		for _, f := range fs {
			e.deleteFile(c.level+i, f.num)
		}
	}
	if c.level > 0 && c.out > c.level {
		d.compactPtr[c.level] = append([]byte(nil), c.inputs[0][len(c.inputs[0])-1].largest...)
	}

	// Trivial move: one file, nothing to merge with below.
	if c.out > c.level && len(c.inputs[0]) == 1 && len(c.inputs[1]) == 0 {
		e.added = append(e.added, addedFile{out, c.inputs[0][0]})
		return d.logAndApply(e, nil)
	}

	var its []internalIterator
	var readBytes uint64
	for i, fs := range c.inputs {
		if len(fs) == 0 {
			continue
		}
		for _, f := range fs {
			readBytes += f.size
		}
		if i == 0 && c.level == 0 {
			for _, f := range fs {
				t, err := d.tables.get(f.num)
				if err != nil {
					return err
				}
				its = append(its, t.newIter(false))
			}
		} else {
			its = append(its, &levelIter{db: d, files: fs, fill: false})
		}
	}
	mi := newMergingIter(its)
	defer mi.Close()

	smallestSnap := d.smallestSnapshot()
	var (
		outputs []*fileMeta
		tb      *tableBuilder
		tbNum   uint64
		curUK   []byte
		hasCur  bool
		lastSeq uint64
		written uint64
		n       int
	)
	abandon := func() {
		if tb != nil {
			tb.abandon()
		}
		for _, f := range outputs {
			os.Remove(fileName(d.dir, f.num, "sst"))
		}
	}
	finishOutput := func() error {
		size, err := tb.finish()
		if err != nil {
			os.Remove(fileName(d.dir, tbNum, "sst"))
			tb = nil
			return err
		}
		written += size
		outputs = append(outputs, &fileMeta{num: tbNum, size: size, smallest: tb.smallest, largest: append([]byte(nil), tb.largest...)})
		tb = nil
		return nil
	}

	for mi.First(); mi.Valid(); mi.Next() {
		if n++; n%1024 == 0 && d.closing() {
			abandon()
			return errCompactionAborted
		}
		ik := mi.Key()
		uk, seq, k := parseIKey(ik)
		newKey := !hasCur || !bytes.Equal(uk, curUK)
		if newKey {
			curUK = append(curUK[:0], uk...)
			hasCur = true
			lastSeq = maxSeq
		}
		drop := false
		switch {
		case lastSeq <= smallestSnap:
			// A newer entry for this key is visible to every reader.
			drop = true
		case k == kindDelete && seq <= smallestSnap && c.isBaseLevelForKey(uk):
			// Nothing older below and every reader sees the tombstone.
			drop = true
		}
		lastSeq = seq
		if drop {
			continue
		}
		// Split outputs only at user-key boundaries.
		if tb != nil && newKey && tb.estimatedSize() >= uint64(d.opts.TargetFileSize) {
			if err := finishOutput(); err != nil {
				abandon()
				return err
			}
		}
		if tb == nil {
			tbNum = d.man.newFileNum()
			var err error
			if tb, err = newTableBuilder(fileName(d.dir, tbNum, "sst"), &d.opts); err != nil {
				abandon()
				return err
			}
		}
		tb.add(ik, mi.Value())
	}
	if err := mi.Close(); err != nil {
		abandon()
		return err
	}
	if tb != nil {
		if err := finishOutput(); err != nil {
			abandon()
			return err
		}
	}
	for _, f := range outputs {
		e.added = append(e.added, addedFile{out, f})
	}
	if err := d.logAndApply(e, nil); err != nil {
		abandon()
		return err
	}
	d.m.compactions.Add(1)
	d.m.compactRead.Add(readBytes)
	d.m.compactWrite.Add(written)
	return nil
}
