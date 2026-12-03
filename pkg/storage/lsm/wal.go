package lsm

import (
	"encoding/binary"
	"errors"
	"os"

	"github.com/Otheneus/distsql/pkg/storage"
)

// Record framing (used by both the WAL and the MANIFEST):
//
//	crc32c(len || payload) uint32 LE | len uint32 LE | payload
//
// A reader stops at the first short or corrupt record; anything after it is
// treated as a torn tail from a crash and ignored.

const recHeader = 8

var errCorrupt = errors.New("lsm: corrupt record")

func appendRecord(dst, payload []byte) []byte {
	start := len(dst)
	dst = append(dst, 0, 0, 0, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(payload)))
	dst = append(dst, payload...)
	binary.LittleEndian.PutUint32(dst[start:], crc(dst[start+4:]))
	return dst
}

// logWriter appends framed records to a file. Not safe for concurrent use;
// the DB serialises writes through the commit leader.
type logWriter struct {
	f    *os.File
	num  uint64
	size int64
	buf  []byte
}

func createLog(path string, num uint64) (*logWriter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &logWriter{f: f, num: num}, nil
}

// write appends all payloads with a single write syscall.
func (w *logWriter) write(payloads ...[]byte) error {
	w.buf = w.buf[:0]
	for _, p := range payloads {
		w.buf = appendRecord(w.buf, p)
	}
	n, err := w.f.Write(w.buf)
	w.size += int64(n)
	return err
}

func (w *logWriter) sync() error { return w.f.Sync() }

func (w *logWriter) close() error {
	if w == nil || w.f == nil {
		return nil
	}
	err := w.f.Sync()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	w.f = nil
	return err
}

// readRecords calls fn for each intact record in the file. It returns the
// number of bytes of valid records; a torn/corrupt tail is not an error.
func readRecords(path string, fn func(payload []byte) error) (int64, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var off int64
	for {
		rest := data[off:]
		if len(rest) < recHeader {
			return off, nil
		}
		n := binary.LittleEndian.Uint32(rest[4:])
		if uint64(n) > uint64(len(rest)-recHeader) {
			return off, nil
		}
		if crc(rest[4:recHeader+n]) != binary.LittleEndian.Uint32(rest) {
			return off, nil
		}
		if err := fn(rest[recHeader : recHeader+n]); err != nil {
			return off, err
		}
		off += int64(recHeader + n)
	}
}

// Batch payload: seq uint64 | count uint32 | ops...
// op: kind byte | uvarint klen | key | (set only) uvarint vlen | value
func encodeBatch(dst []byte, seq uint64, b *storage.Batch) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, seq)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b.Ops)))
	for _, op := range b.Ops {
		k := kindSet
		if op.Kind == storage.OpDelete {
			k = kindDelete
		}
		dst = append(dst, byte(k))
		dst = binary.AppendUvarint(dst, uint64(len(op.Key)))
		dst = append(dst, op.Key...)
		if k == kindSet {
			dst = binary.AppendUvarint(dst, uint64(len(op.Value)))
			dst = append(dst, op.Value...)
		}
	}
	return dst
}

// decodeBatch calls fn for each op with its sequence number.
func decodeBatch(p []byte, fn func(seq uint64, k kind, key, val []byte)) error {
	if len(p) < 12 {
		return errCorrupt
	}
	seq := binary.LittleEndian.Uint64(p)
	count := binary.LittleEndian.Uint32(p[8:])
	p = p[12:]
	readSlice := func() ([]byte, error) {
		n, w := binary.Uvarint(p)
		if w <= 0 || uint64(len(p)-w) < n {
			return nil, errCorrupt
		}
		s := p[w : w+int(n)]
		p = p[w+int(n):]
		return s, nil
	}
	for i := uint32(0); i < count; i++ {
		if len(p) < 1 {
			return errCorrupt
		}
		k := kind(p[0])
		p = p[1:]
		key, err := readSlice()
		if err != nil {
			return err
		}
		var val []byte
		if k == kindSet {
			if val, err = readSlice(); err != nil {
				return err
			}
		} else if k != kindDelete {
			return errCorrupt
		}
		fn(seq+uint64(i), k, key, val)
	}
	return nil
}
