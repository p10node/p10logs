package bloom

import (
	"bytes"
	"math/rand"
	"strings"
	"testing"
	"unicode"
)

func TestBloom(t *testing.T) {
	f := New()
	f.Add([]byte(`{"level":"error","msg":"GET /v1/charges 502 upstream timeout after 900ms","user_id":42}`))
	yes := []string{"error", "ERROR", "upstream timeout", "charges", "user_id", "rror", "900ms", "ms", "x"}
	no := []string{"warning", "healthz", "database", "upstream timeouts"}
	for _, s := range yes {
		if !f.MayContain(s) {
			t.Errorf("false negative for %q", s)
		}
	}
	for _, s := range no {
		if f.MayContain(s) {
			t.Errorf("unexpected positive for %q", s)
		}
	}
	g, err := Unmarshal(f.Marshal())
	if err != nil || !g.MayContain("timeout") || g.MayContain("healthz") {
		t.Fatal("roundtrip", err)
	}
}

// A line that matches the way query.Filter does must never be reported absent.
func TestMayContainIsSound(t *testing.T) {
	pieces := []string{
		"i", "k", "I", "K", "s", "disk", "Kafka", "failed", "_", "7", " ", "-",
		"\u0130", "\u0131", "\u212a", "\u017f", "\u1e9e", "ß", "ü", "Ü", "é", "É", "Σ", "ς", "σ", "Д", "д", "Ǆ", "ǅ",
		"连接", "超时", "한", "ก", "ع", "\ufffd", "\xff", "\xc4", "\xe2\x84", "😀",
	}
	rng := rand.New(rand.NewSource(1))
	text := func(n int) string {
		var b strings.Builder
		for range n {
			b.WriteString(pieces[rng.Intn(len(pieces))])
		}
		return b.String()
	}
	check := func(msg, q string) {
		f := New()
		f.Add([]byte(msg))
		if low := strings.ToLower(q); bytes.Contains(bytes.ToLower([]byte(msg)), []byte(low)) && !f.MayContain(low) {
			t.Fatalf("false negative: msg %q (% x), term %q", msg, msg, low)
		}
	}
	for _, c := range [][2]string{
		{"İstanbul siparişi alındı", "istanbul"},
		{"İstanbul siparişi alındı", "İstanbul"},
		{"İptal edildi", "iptal"},
		{"dİs\u212a full", "disk"},
		{"istanbul", "İSTANBUL"},
		{"Über CAFÉ", "über café"},
		{"bad \xffbyte", "\xffbyte"},
	} {
		check(c[0], c[1])
	}
	for range 4000 {
		msg := text(1 + rng.Intn(8))
		low := []rune(string(bytes.ToLower([]byte(msg))))
		from := rng.Intn(len(low))
		to := from + 1 + rng.Intn(len(low)-from)
		check(msg, string(low[from:to]))
		check(msg, strings.ToUpper(string(low[from:to])))
		check(msg, text(1+rng.Intn(3)))
	}
}

// The terms the filter can still decide must skip a chunk that lacks them.
func TestMayContainStillSkips(t *testing.T) {
	f := New()
	f.Add([]byte("GET /v1/charges 502 upstream timeout"))
	for _, q := range []string{"disk", "kafka", "failed", "istanbul", "连接超时", "한국어", "überall", "straße"} {
		if f.MayContain(q) {
			t.Errorf("%q is not in the line but was not ruled out", q)
		}
	}
	for _, q := range []string{"üb", "éé", "привет", "\ufffd\ufffd"} {
		if !f.MayContain(q) {
			t.Errorf("%q cannot be decided but was ruled out", q)
		}
	}
}

// MayContain relies on these two facts of Go's Unicode tables.
func TestUnicodeCaseFacts(t *testing.T) {
	toASCII := map[rune]rune{0x130: 'i', 0x212a: 'k'}
	for r := rune(0x80); r <= unicode.MaxRune; r++ {
		l := unicode.ToLower(r)
		if l < 0x80 && toASCII[r] != l {
			t.Errorf("%U lowercases to %q", r, l)
		}
		if l != r && l >= 0x80 && !ambiguous(l) {
			t.Errorf("%U is the lowercase of %U but has no case variant", l, r)
		}
	}
}
