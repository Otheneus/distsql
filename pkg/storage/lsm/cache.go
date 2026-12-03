package lsm

import (
	"container/list"
	"sync"
	"sync/atomic"
)

// blockCache is a sharded LRU keyed by (file number, block offset) with a
// byte capacity split evenly across shards. Values are immutable block
// payloads, so a slice handed out stays valid after eviction.

const cacheShards = 16

type cacheKey struct{ file, off uint64 }

type cacheEntry struct {
	key  cacheKey
	data []byte
}

type cacheShard struct {
	mu   sync.Mutex
	m    map[cacheKey]*list.Element
	ll   list.List
	used int64
	cap  int64
}

type blockCache struct {
	shards [cacheShards]cacheShard
	hits   atomic.Uint64
	misses atomic.Uint64
}

func newBlockCache(capacity int64) *blockCache {
	c := &blockCache{}
	for i := range c.shards {
		c.shards[i].m = make(map[cacheKey]*list.Element)
		c.shards[i].cap = max(capacity/cacheShards, 1)
	}
	return c
}

func (c *blockCache) shard(k cacheKey) *cacheShard {
	h := k.file*0x9e3779b97f4a7c15 ^ k.off*0xc2b2ae3d27d4eb4f
	return &c.shards[(h>>59)%cacheShards]
}

func (c *blockCache) get(k cacheKey) ([]byte, bool) {
	s := c.shard(k)
	s.mu.Lock()
	e, ok := s.m[k]
	if ok {
		s.ll.MoveToFront(e)
	}
	s.mu.Unlock()
	if !ok {
		c.misses.Add(1)
		return nil, false
	}
	c.hits.Add(1)
	return e.Value.(*cacheEntry).data, true
}

func (c *blockCache) put(k cacheKey, data []byte) {
	s := c.shard(k)
	charge := int64(len(data)) + 64
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.m[k]; ok {
		s.ll.MoveToFront(e)
		return
	}
	s.m[k] = s.ll.PushFront(&cacheEntry{key: k, data: data})
	s.used += charge
	for s.used > s.cap && s.ll.Len() > 1 {
		b := s.ll.Back()
		ce := b.Value.(*cacheEntry)
		s.ll.Remove(b)
		delete(s.m, ce.key)
		s.used -= int64(len(ce.data)) + 64
	}
}

// evictFile drops all blocks of a deleted table.
func (c *blockCache) evictFile(file uint64) {
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		for e := s.ll.Front(); e != nil; {
			next := e.Next()
			ce := e.Value.(*cacheEntry)
			if ce.key.file == file {
				s.ll.Remove(e)
				delete(s.m, ce.key)
				s.used -= int64(len(ce.data)) + 64
			}
			e = next
		}
		s.mu.Unlock()
	}
}

func (c *blockCache) usedBytes() int64 {
	var n int64
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		n += s.used
		s.mu.Unlock()
	}
	return n
}
