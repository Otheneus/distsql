package lsm

// Bloom filter over user keys, one per table. Encoding: bit array followed
// by one byte holding the probe count k. Probes use double hashing on a
// 64-bit hash (h1 + i*h2).

func bloomHash(key []byte) uint64 {
	// FNV-1a 64 followed by a murmur3 finaliser for good bit dispersion.
	h := uint64(14695981039346656037)
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	k := int(float64(bitsPerKey) * 0.69) // ln 2
	k = max(1, min(k, 30))
	nbits := max(len(hashes)*bitsPerKey, 64)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	f := make([]byte, nbytes+1)
	f[nbytes] = byte(k)
	for _, h := range hashes {
		h1, h2 := uint32(h), uint32(h>>32)|1
		for i := 0; i < k; i++ {
			bit := (h1 + uint32(i)*h2) % uint32(nbits)
			f[bit/8] |= 1 << (bit % 8)
		}
	}
	return f
}

// bloomMayContain reports whether the key may be in the set. An empty or
// malformed filter always answers true.
func bloomMayContain(f []byte, h uint64) bool {
	if len(f) < 2 {
		return true
	}
	nbits := uint32(len(f)-1) * 8
	k := int(f[len(f)-1])
	if k > 30 {
		return true
	}
	h1, h2 := uint32(h), uint32(h>>32)|1
	for i := 0; i < k; i++ {
		bit := (h1 + uint32(i)*h2) % nbits
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}
