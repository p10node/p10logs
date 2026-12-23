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
		"lỗi", "LỖI", "nối", "NỐI", "Đ", "đ", "ошибка", "ОШИБКА", "θ", "ϴ", "ω", "\u2126", "å", "\u212b",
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
		{"LỖI Kết Nối tới máy chủ", "lỗi kết nối"},
		{"ОШИБКА соединения", "ошибка СОЕДИНЕНИЯ"},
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
	for _, q := range []string{
		"disk", "kafka", "failed", "istanbul", "连接超时", "한국어", "überall", "straße",
		"lỗi", "kết nối", "không", "ошибка", "σφάλμα", "błąd", "éé", "ỗ",
	} {
		if f.MayContain(q) {
			t.Errorf("%q is not in the line but was not ruled out", q)
		}
	}
	for _, q := range []string{"zz", "ü", "đ", "z é", "\ufffd\ufffd"} {
		if !f.MayContain(q) {
			t.Errorf("%q cannot be decided but was ruled out", q)
		}
	}
}

// spellings relies on Go's Unicode tables: it must know every rune that lowercases to
// another one.
func TestEveryCasedRuneIsFound(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		l := unicode.ToLower(r)
		if l == r {
			continue
		}
		f := New()
		f.Add([]byte("x" + string(r) + "y"))
		if !f.MayContain("x" + string(l) + "y") {
			t.Errorf("%U lowercases to %U but is not one of its spellings", r, l)
		}
	}
}
