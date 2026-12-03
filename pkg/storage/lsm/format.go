// Package lsm is a log-structured merge-tree implementation of storage.Engine.
//
// Layout on disk (all in one directory):
//
//	NNNNNN.log      write-ahead log (one live at a time, older ones until flushed)
//	NNNNNN.sst      sorted string tables
//	MANIFEST-NNNNNN version edits (record framed like the WAL)
//	CURRENT         name of the live MANIFEST (replaced atomically via rename)
//
// Internal keys are userKey followed by an 8-byte little-endian trailer
// (seq<<8 | kind). They sort by user key ascending, then trailer descending,
// so the newest version of a key comes first.
package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

type kind uint8

const (
	kindDelete kind = 0
	kindSet    kind = 1
	kindMax         = kindSet
)

const maxSeq = uint64(1)<<56 - 1

var crcTable = crc32.MakeTable(crc32.Castagnoli)

func crc(b []byte) uint32 { return crc32.Checksum(b, crcTable) }

// makeIKey appends the internal key for (ukey, seq, k) to dst.
func makeIKey(dst, ukey []byte, seq uint64, k kind) []byte {
	dst = append(dst, ukey...)
	return binary.LittleEndian.AppendUint64(dst, seq<<8|uint64(k))
}

func parseIKey(ik []byte) (ukey []byte, seq uint64, k kind) {
	n := len(ik) - 8
	t := binary.LittleEndian.Uint64(ik[n:])
	return ik[:n:n], t >> 8, kind(t & 0xff)
}

func userKey(ik []byte) []byte { return ik[: len(ik)-8 : len(ik)-8] }

func trailer(ik []byte) uint64 { return binary.LittleEndian.Uint64(ik[len(ik)-8:]) }

// icmp compares internal keys.
func icmp(a, b []byte) int {
	if c := bytes.Compare(userKey(a), userKey(b)); c != 0 {
		return c
	}
	ta, tb := trailer(a), trailer(b)
	switch {
	case ta > tb:
		return -1
	case ta < tb:
		return 1
	}
	return 0
}

func fileName(dir string, num uint64, ext string) string {
	return fmt.Sprintf("%s/%06d.%s", dir, num, ext)
}

func manifestName(num uint64) string { return fmt.Sprintf("MANIFEST-%06d", num) }
