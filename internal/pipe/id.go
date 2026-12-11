package pipe

import (
	"crypto/rand"
	"encoding/hex"
	"math"
)

const (
	idAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	// Largest multiple of len(idAlphabet) (36) within [0, 256) for rejection sampling.
	maxUnbiasedByte = 36 * (256 / 36)
)

// chooseIDLength returns the shortest length >= minLen where adding one ID keeps
// occupancy at or below 50% of the 36^length space.
func chooseIDLength(minLen int, lenCounts map[int]int) int {
	l := max(minLen, 1)
	// 36^l / 2 = 18 * 36^(l-1); stop multiplying once it would overflow int.
	half := 18
	for i := 1; i < l; i++ {
		if half > math.MaxInt/36 {
			return l
		}
		half *= 36
	}
	for lenCounts[l] >= half {
		l++
		if half > math.MaxInt/36 {
			return l
		}
		half *= 36
	}
	return l
}

func randomID(length int) string {
	out := make([]byte, length)
	buf := make([]byte, max(length*2, 16))
	for filled := 0; filled < length; {
		_, _ = rand.Read(buf)
		for _, b := range buf {
			if int(b) >= maxUnbiasedByte {
				continue
			}
			out[filled] = idAlphabet[int(b)%len(idAlphabet)]
			filled++
			if filled == length {
				break
			}
		}
	}
	return string(out)
}

func randomToken() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	return hex.EncodeToString(raw[:])
}
