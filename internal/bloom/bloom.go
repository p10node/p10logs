// Package bloom is a fixed-size trigram bloom filter used to skip whole chunks
// during search. It is sound for the substring semantics of the query grammar:
// if `term` occurs as a substring of any token in the chunk, every trigram of the
// term's tokens is present, so a negative answer is never wrong.
//
// Add folds ASCII case only, while query.Filter matches on Unicode-lowercased text, so
// a stored line may spell a rune of the term with other bytes. MayContain tries every
// such spelling.
package bloom

import (
	"encoding/base64"
	"errors"
	"unicode"
	"unicode/utf8"
)

const (
	mBits = 1 << 19 // 64 KiB per chunk
	k     = 4
)

// Filter is the bit set.
type Filter struct {
	bits []uint64
	n    int
}

// New allocates an empty filter.
func New() *Filter { return &Filter{bits: make([]uint64, mBits/64)} }

// Count is the number of trigram insertions (not unique).
func (f *Filter) Count() int { return f.n }

func isTok(c byte) bool {
	return c == '_' || c >= '0' && c <= '9' || c >= 'a' && c <= 'z' || c >= 0x80
}

func lower(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + 32
	}
	return c
}

func h3(a, b, c byte) (uint32, uint32) {
	h := uint32(2166136261)
	h = (h ^ uint32(a)) * 16777619
	h = (h ^ uint32(b)) * 16777619
	h = (h ^ uint32(c)) * 16777619
	return h, h*0x9E3779B1 | 1
}

func (f *Filter) set(a, b, c byte) {
	h1, h2 := h3(a, b, c)
	for i := uint32(0); i < k; i++ {
		x := (h1 + i*h2) % mBits
		f.bits[x/64] |= 1 << (x % 64)
	}
	f.n++
}

func (f *Filter) has(a, b, c byte) bool {
	h1, h2 := h3(a, b, c)
	for i := uint32(0); i < k; i++ {
		x := (h1 + i*h2) % mBits
		if f.bits[x/64]&(1<<(x%64)) == 0 {
			return false
		}
	}
	return true
}

// Add inserts the trigrams of every token in msg.
func (f *Filter) Add(msg []byte) {
	var a, b byte
	run := 0
	for i := 0; i < len(msg); i++ {
		c := lower(msg[i])
		if !isTok(c) {
			run = 0
			continue
		}
		run++
		if run >= 3 {
			f.set(a, b, c)
		}
		a, b = b, c
	}
}

// spellings appends to dst the runes a stored line may have where its lowercased text has
// r. ASCII capitals are left out because Add folds them. U+0130 lowercases to i but is not
// in its SimpleFold orbit; every other rune that lowercases to r is in the orbit of r.
func spellings(dst []rune, r rune) []rune {
	dst = append(dst, r)
	for x := unicode.SimpleFold(r); x != r; x = unicode.SimpleFold(x) {
		if x >= utf8.RuneSelf && unicode.ToLower(x) == r {
			dst = append(dst, x)
		}
	}
	if r == 'i' {
		dst = append(dst, '\u0130')
	}
	return dst
}

// hasSpelling reports whether got followed by some spelling of rest has all its trigrams
// in the filter. It is true when that is shorter than three bytes.
func (f *Filter) hasSpelling(got []byte, rest []rune) bool {
	if len(rest) == 0 {
		for i := 2; i < len(got); i++ {
			if !f.has(got[i-2], got[i-1], got[i]) {
				return false
			}
		}
		return true
	}
	var buf [4]rune
	for _, x := range spellings(buf[:0], rest[0]) {
		if f.hasSpelling(utf8.AppendRune(got, x), rest[1:]) {
			return true
		}
	}
	return false
}

// MayContain reports whether term, lowercased as query.Compile does, could occur in the
// lowercased text of an added line. It checks every window of three runes of a token, and
// a shorter token as a whole. U+FFFD ends a token, because bytes.ToLower writes it for
// every invalid byte. A term with no token of three bytes always returns true (cannot be
// decided).
func (f *Filter) MayContain(term string) bool {
	var win [3]rune
	var buf [3 * utf8.UTFMax]byte
	n := 0 // runes in win
	for _, r := range term {
		if r < utf8.RuneSelf {
			r = rune(lower(byte(r)))
		}
		if r == utf8.RuneError || r < utf8.RuneSelf && !isTok(byte(r)) {
			if n < 3 && !f.hasSpelling(buf[:0], win[:n]) {
				return false
			}
			n = 0
			continue
		}
		if n == 3 {
			copy(win[:], win[1:])
			n--
		}
		win[n] = r
		n++
		if n == 3 && !f.hasSpelling(buf[:0], win[:]) {
			return false
		}
	}
	return n == 3 || f.hasSpelling(buf[:0], win[:n])
}

// Marshal encodes the bit set (base64 of little-endian words).
func (f *Filter) Marshal() string {
	raw := make([]byte, len(f.bits)*8)
	for i, w := range f.bits {
		for j := 0; j < 8; j++ {
			raw[i*8+j] = byte(w >> (8 * j))
		}
	}
	return base64.StdEncoding.EncodeToString(raw)
}

// Unmarshal decodes a Marshal string.
func Unmarshal(s string) (*Filter, error) {
	raw, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, err
	}
	if len(raw) != mBits/8 {
		return nil, errors.New("bloom: wrong size")
	}
	f := New()
	for i := range f.bits {
		var w uint64
		for j := 0; j < 8; j++ {
			w |= uint64(raw[i*8+j]) << (8 * j)
		}
		f.bits[i] = w
	}
	return f, nil
}

// Clone copies the filter (for a consistent snapshot of an open chunk).
func (f *Filter) Clone() *Filter {
	c := &Filter{bits: make([]uint64, len(f.bits)), n: f.n}
	copy(c.bits, f.bits)
	return c
}
