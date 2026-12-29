package store

import (
	"context"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/p10node/p10logs/internal/index"
	"github.com/p10node/p10logs/internal/query"
	"github.com/p10node/p10logs/internal/s3"
	"net/http/httptest"
)

func body(key, file string, s, e int64, lines ...string) string {
	var b strings.Builder
	b.WriteString(`{"k":"` + key + `","f":"` + file + `","o":[` + itoa(s) + `,` + itoa(e) + `],"r":0}` + "\n")
	for i, l := range lines {
		b.WriteString(`{"t":` + itoa(1_700_000_000_000_000_000+s*1e9+int64(i)*1e9) + `,"s":"o","m":"` + l + `"}` + "\n")
	}
	return b.String()
}
func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func TestQueryNonASCIICaseAfterFlushAndSeal(t *testing.T) {
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	st, err := Open(Config{Dir: dir, TargetBytes: 1 << 20}, log)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	key := "payments/api-1/uid-1/app"
	if _, err := st.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 0, 100, "Über CAFÉ", "İstanbul siparişi alındı", "İptal edildi", "300 \u212aelvin", "LỖI Kết Nối"))); err != nil {
		t.Fatal(err)
	}
	run := func(q string) Result {
		t.Helper()
		res, err := st.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, 1<<62, query.Compile(q), 10)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	// both the flushed open chunk and the sealed one are read through their bloom filter
	check := func(state string) {
		t.Helper()
		for _, q := range []string{"über", "café", "istanbul", "İstanbul", "iptal", "kelvin", "lỗi", `"kết nối"`} {
			if res := run(q); len(res.Lines) != 1 || res.Chunks != 1 || res.Skipped != 0 {
				t.Errorf("%s, %q: lines=%d chunks=%d skipped=%d", state, q, len(res.Lines), res.Chunks, res.Skipped)
			}
		}
		for _, q := range []string{"überall", "连接超时", "disk", "không", "ошибка"} {
			if res := run(q); len(res.Lines) != 0 || res.Chunks != 0 || res.Skipped != 1 {
				t.Errorf("%s, %q: lines=%d chunks=%d skipped=%d", state, q, len(res.Lines), res.Chunks, res.Skipped)
			}
		}
	}
	st.mu.Lock()
	st.flushAll()
	st.mu.Unlock()
	check("flushed")
	st.mu.Lock()
	for _, oc := range st.open {
		st.seal(oc)
	}
	st.mu.Unlock()
	if n := st.OpenChunks(); n != 0 {
		t.Fatalf("%d chunks still open after the seal", n)
	}
	check("sealed")
}

// readPages follows Next from the newest page to the oldest and returns every message.
func readPages(t *testing.T, st *Store, q string, limit int) (msgs []string, pages int) {
	t.Helper()
	for end := int64(1 << 62); ; pages++ {
		res, err := st.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, end, query.Compile(q), limit)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Lines) > limit {
			t.Fatalf("%d lines in a page of %d", len(res.Lines), limit)
		}
		for _, l := range res.Lines {
			if l.TS <= res.Next || l.TS > end {
				t.Fatalf("line at %d in the page (%d, %d]", l.TS, res.Next, end)
			}
			msgs = append(msgs, l.Msg)
		}
		if res.Next == 0 {
			if res.Truncated {
				t.Fatalf("page ending at %d is truncated and has no next", end)
			}
			return msgs, pages + 1
		}
		if res.Next >= end {
			t.Fatalf("next %d does not move back from %d", res.Next, end)
		}
		end = res.Next
	}
}

// A search that hits MaxScanBytes before it finds anything must say where to go on.
func TestScanLimitBeforeFirstMatchCanContinue(t *testing.T) {
	st, err := Open(Config{Dir: t.TempDir(), TargetBytes: 1, FlushBytes: 1, MaxScanBytes: 1 << 10}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	push := func(i int64, line string) {
		t.Helper()
		if _, err := st.Ingest("prod", "n", strings.NewReader(body("ns/p/u/c", "f", i, i+1, line))); err != nil {
			t.Fatal(err)
		}
	}
	push(0, "needle")
	for i := int64(1); i <= 20; i++ {
		push(i, strings.Repeat("hay ", 100))
	}
	// a regex cannot be decided by the bloom filter, so every chunk is read
	res, err := st.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, 1<<62, query.Compile("/needle/"), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Lines) != 0 || !res.Truncated || res.Next == 0 {
		t.Fatalf("first page: lines=%d truncated=%v next=%d", len(res.Lines), res.Truncated, res.Next)
	}
	if got, pages := readPages(t, st, "/needle/", 10); len(got) != 1 || got[0] != "needle" || pages < 3 {
		t.Fatalf("%q in %d pages", got, pages)
	}
}

// Two streams have a line at the same instant and the scan limit falls between them.
func TestScanLimitBetweenEqualTimestamps(t *testing.T) {
	st, err := Open(Config{Dir: t.TempDir(), TargetBytes: 1, FlushBytes: 1, MaxScanBytes: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, b := range []string{body("ns/a/u/c", "f", 0, 2, "a0", "a1"), body("ns/b/u/c", "f", 0, 1, "b0")} { // a0 and b0 tie
		if _, err := st.Ingest("prod", "n", strings.NewReader(b)); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := readPages(t, st, "", 10)
	if len(got) != 3 || got[0] != "a1" || got[1] == got[2] {
		t.Fatalf("%q", got)
	}
}

// Following Next returns every match once, newest first, wherever the scan limit falls and
// however the streams overlap in time.
func TestPagesAreCompleteUnderScanLimit(t *testing.T) {
	for seed := int64(1); seed <= 2; seed++ {
		rng := rand.New(rand.NewSource(seed))
		st, err := Open(Config{Dir: t.TempDir(), TargetBytes: 1 << 10, FlushBytes: 300}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		const n = 300
		var want []string
		type buf struct {
			lines []string
			off   int64
		}
		bufs := make([]buf, 7)
		push := func(k int) {
			if b := &bufs[k]; len(b.lines) > 0 {
				id := strconv.Itoa(k)
				sec := `{"k":"ns/p` + id + `/u` + id + `/c","f":"f","o":[` + itoa(b.off) + `,` + itoa(b.off+int64(len(b.lines))) + `],"r":0}` + "\n" + strings.Join(b.lines, "\n") + "\n"
				if _, err := st.Ingest("prod", "n", strings.NewReader(sec)); err != nil {
					t.Fatal(err)
				}
				b.off += int64(len(b.lines))
				b.lines = nil
			}
		}
		for i := range n {
			k := rng.Intn(len(bufs))
			if k == 0 && rng.Intn(10) > 0 {
				k = 1 // stream 0 is slow: its frames and chunks span many of the others
			}
			msg := "hay " + strconv.Itoa(i)
			if rng.Intn(15) == 0 {
				msg = "needle " + strconv.Itoa(i)
				want = append(want, msg)
			}
			bufs[k].lines = append(bufs[k].lines, `{"t":`+itoa(1_700_000_000_000_000_000+int64(i))+`,"s":"o","m":"`+msg+`"}`)
			if rng.Intn(12) == 0 {
				push(k)
			}
		}
		for k := range bufs {
			push(k)
		}
		for i, j := 0, len(want)-1; i < j; i, j = i+1, j-1 {
			want[i], want[j] = want[j], want[i]
		}
		for _, budget := range []int64{1, 2_000, 1 << 30} {
			for _, limit := range []int{3, 1000} {
				st.cfg.MaxScanBytes = budget
				if got, _ := readPages(t, st, "/needle/", limit); strings.Join(got, ",") != strings.Join(want, ",") {
					t.Fatalf("seed %d, scan limit %d, page %d: got %d matches, want %d\n%q\n%q", seed, budget, limit, len(got), len(want), got, want)
				}
			}
		}
		st.Close()
	}
}

// A chunk whose download is cut short by the timeout is not searched, so the page ends
// there. When the page starts there there is nothing to continue from.
func TestTimeoutDuringFetchKeepsPosition(t *testing.T) {
	fake := s3.NewFake()
	slow := false
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow && r.Method == http.MethodGet {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		fake.ServeHTTP(w, r)
	}))
	defer srv.Close()
	defer close(release)
	cl, err := s3.New(s3.Config{Endpoint: srv.URL, Bucket: "logs", AccessKey: "a", SecretKey: "s", PathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	st, err := Open(Config{Dir: t.TempDir(), TargetBytes: 1, FlushBytes: 1, Object: cl, UploadAfter: time.Nanosecond}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for i := int64(0); i < 3; i++ {
		if _, err := st.Ingest("prod", "n", strings.NewReader(body("ns/p/u/c", "f", i, i+1, "line "+itoa(i)))); err != nil {
			t.Fatal(err)
		}
		if i == 1 { // the two oldest lines exist only in the bucket
			if err := st.Offload(context.Background()); err != nil {
				t.Fatal(err)
			}
			if st.evictLocal(1) == 0 {
				t.Fatal("nothing evicted")
			}
		}
	}
	slow = true
	st.cfg.QueryTimeout = 300 * time.Millisecond
	const ts1 = 1_700_000_001_000_000_000
	res, err := st.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, 1<<62, query.Compile(""), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Lines) != 1 || res.Lines[0].Msg != "line 2" || !res.Truncated || res.Next != ts1 {
		t.Fatalf("first page: %+v", res)
	}
	if res, err = st.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, res.Next, query.Compile(""), 10); err != nil {
		t.Fatal(err)
	}
	if len(res.Lines) != 0 || !res.Truncated || res.Next != 0 {
		t.Fatalf("stuck page: %+v", res)
	}
}

func TestIngestDedupQueryRecover(t *testing.T) {
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	st, err := Open(Config{Dir: dir, TargetBytes: 1 << 20}, log)
	if err != nil {
		t.Fatal(err)
	}
	key := "payments/api-1/uid-1/app"
	r1, err := st.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 0, 100, "hello world", "error: boom")))
	if err != nil || r1.Lines != 2 {
		t.Fatalf("ingest %+v %v", r1, err)
	}
	// exact resend → deduped
	r2, _ := st.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 0, 100, "hello world", "error: boom")))
	if r2.Deduped != 2 || r2.Lines != 0 {
		t.Fatalf("dedup %+v", r2)
	}
	// next range → accepted
	r3, _ := st.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 100, 200, "third line")))
	if r3.Lines != 1 {
		t.Fatalf("append %+v", r3)
	}
	q := func(s *Store, f string) []Line {
		res, err := s.Query(context.Background(), index.Selector{Cluster: "prod", Pod: "api-*"}, 0, 1<<62, query.Compile(f), 100)
		if err != nil {
			t.Fatal(err)
		}
		return res.Lines
	}
	if l := q(st, ""); len(l) != 3 || l[0].Msg != "third line" {
		t.Fatalf("query all: %+v", l)
	}
	if l := q(st, "error"); len(l) != 1 || l[0].Msg != "error: boom" {
		t.Fatalf("query filter: %+v", l)
	}
	// crash: close without sealing, reopen → recovery from .open + cursor re-derived
	st.Idx.Close()
	st2, err := Open(Config{Dir: dir}, log)
	if err != nil {
		t.Fatal(err)
	}
	if l := q(st2, ""); len(l) != 3 {
		t.Fatalf("after recovery: %+v", l)
	}
	r4, _ := st2.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 100, 200, "third line")))
	if r4.Deduped != 1 {
		t.Fatalf("cursor not recovered: %+v", r4)
	}
	// flush memtables, seal, then rebuild the index from files only
	st2.mu.Lock()
	st2.flushAll()
	for _, oc := range st2.open {
		st2.seal(oc)
	}
	st2.mu.Unlock()
	if err := st2.RebuildIndex(); err != nil {
		t.Fatal(err)
	}
	if l := q(st2, "third"); len(l) != 1 {
		t.Fatalf("after rebuild: %+v", l)
	}
	r5, _ := st2.Ingest("prod", "node-a", strings.NewReader(body(key, "f1", 100, 200, "third line")))
	if r5.Deduped != 1 {
		t.Fatalf("cursor not rebuilt from footer: %+v", r5)
	}
	// bloom: a word that never occurred skips every sealed chunk without reading it
	res, _ := st2.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, 1<<62, query.Compile("nonexistentword"), 10)
	if res.Skipped == 0 || res.Chunks != 0 || len(res.Lines) != 0 {
		t.Fatalf("bloom skip: %+v", res)
	}
	res, _ = st2.Query(context.Background(), index.Selector{Cluster: "prod"}, 0, 1<<62, query.Compile("boom"), 10)
	if res.Skipped != 0 || len(res.Lines) != 1 {
		t.Fatalf("bloom false negative: %+v", res)
	}
	// labels: ingest with enrichment, select by label
	lb := `{"k":"payments/api-2/uid-2/app","f":"g","o":[0,10],"r":0,"l":{"app":"api","team":"pay"}}` + "\n" + `{"t":1700000000000000000,"s":"o","m":"labeled"}` + "\n"
	if _, err := st2.Ingest("prod", "n", strings.NewReader(lb)); err != nil {
		t.Fatal(err)
	}
	res, _ = st2.Query(context.Background(), index.Selector{Labels: map[string]string{"team": "pay"}}, 0, 1<<62, query.Compile(""), 10)
	if len(res.Lines) != 1 || res.Lines[0].Msg != "labeled" {
		t.Fatalf("label selector: %+v", res)
	}
	st2.Close()
}

func TestWALCrashRecoveryNoDupNoLoss(t *testing.T) {
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := Config{Dir: dir, FlushBytes: 1 << 20, FlushAge: time.Hour} // nothing flushes on its own
	st, err := Open(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	key := "ns/pod/uid/app"
	for i := int64(0); i < 5; i++ {
		if _, err := st.Ingest("c", "n", strings.NewReader(body(key, "f", i*100, i*100+100, "line "+itoa(i)))); err != nil {
			t.Fatal(err)
		}
	}
	// flush 3 of the 5 records' worth: force a flush now, then add 2 more that stay in WAL only
	st.mu.Lock()
	st.flushAll()
	st.mu.Unlock()
	for i := int64(5); i < 7; i++ {
		st.Ingest("c", "n", strings.NewReader(body(key, "f", i*100, i*100+100, "line "+itoa(i))))
	}
	// crash: do not Close (no flush, no checkpoint); just drop the handles
	st.Idx.Close()
	st.wal.Close()
	st2, err := Open(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	res, _ := st2.Query(context.Background(), index.Selector{Cluster: "c"}, 0, 1<<62, query.Compile(""), 100)
	if len(res.Lines) != 7 {
		t.Fatalf("after crash want 7 lines, got %d: %+v", len(res.Lines), res.Lines)
	}
	seen := map[string]int{}
	for _, l := range res.Lines {
		seen[l.Msg]++
	}
	for k, v := range seen {
		if v != 1 {
			t.Fatalf("duplicate %q x%d", k, v)
		}
	}
	// the replayed records must be in the memtable, not re-flushed twice: flush, checkpoint, reopen
	st2.Close()
	st3, err := Open(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	res, _ = st3.Query(context.Background(), index.Selector{Cluster: "c"}, 0, 1<<62, query.Compile(""), 100)
	if len(res.Lines) != 7 {
		t.Fatalf("after clean restart want 7, got %d", len(res.Lines))
	}
	memB, _, walB := st3.MemStats()
	if memB != 0 || walB != 0 {
		t.Fatalf("clean restart should have empty memtable/wal: mem=%d wal=%d", memB, walB)
	}
	// resend of an old range is still deduped after everything
	r, _ := st3.Ingest("c", "n", strings.NewReader(body(key, "f", 600, 700, "line 6")))
	if r.Deduped != 1 {
		t.Fatalf("cursor lost across restarts: %+v", r)
	}
	st3.Close()
}

func TestObjectStoreOffloadEvictFetchRebuild(t *testing.T) {
	srv := httptest.NewServer(s3.NewFake())
	defer srv.Close()
	obj, _ := s3.New(s3.Config{Endpoint: srv.URL, Bucket: "logs", AccessKey: "a", SecretKey: "s", PathStyle: true})
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := Config{Dir: dir, Object: obj, UploadAfter: time.Nanosecond, MaxDiskBytes: 1, MaxAge: 1000000 * time.Hour}
	st, err := Open(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	key := "ns/pod/uid/app"
	st.Ingest("c", "n", strings.NewReader(body(key, "f", 0, 100, "cold line one", "cold line two")))
	st.mu.Lock()
	st.flushAll()
	for _, oc := range st.open {
		st.seal(oc)
	}
	st.mu.Unlock()
	if err := st.Offload(context.Background()); err != nil {
		t.Fatal(err)
	}
	stats, _ := st.Idx.Stats()
	if stats.RemoteChunks != 1 {
		t.Fatalf("not offloaded: %+v", stats)
	}
	// disk cap of 1 byte: retention must evict the local copy, not delete the day
	if err := st.Retention(); err != nil {
		t.Fatal(err)
	}
	stats, _ = st.Idx.Stats()
	if stats.RemoteOnlyChunks != 1 || stats.Chunks != 1 {
		t.Fatalf("expected local eviction keeping the chunk: %+v", stats)
	}
	res, _ := st.Query(context.Background(), index.Selector{Cluster: "c"}, 0, 1<<62, query.Compile("cold"), 10)
	if len(res.Lines) != 2 || res.Chunks != 1 {
		t.Fatalf("query should fetch the cold chunk: %+v", res)
	}
	if _, err := os.Stat(dir + "/cache"); err != nil {
		t.Fatal("cache dir missing")
	}
	// lose the index entirely, rebuild from the bucket listing
	st.Close()
	os.Remove(dir + "/index.sqlite")
	os.RemoveAll(dir + "/cache")
	st2, err := Open(cfg, log)
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.RebuildIndex(); err != nil {
		t.Fatal(err)
	}
	res, _ = st2.Query(context.Background(), index.Selector{Cluster: "c"}, 0, 1<<62, query.Compile(""), 10)
	if len(res.Lines) != 2 {
		t.Fatalf("after rebuild from bucket: %+v", res)
	}
	rep := st2.Check()
	if !rep.OK || rep.IndexChunks != 1 {
		t.Fatalf("check: %+v", rep)
	}
	st2.Close()
}
