package counterledger

import (
	"errors"
	"math"
	"slices"
	"sync"
	"testing"
	"time"
)

const testKey = "one"

func observation() Record[string] {
	return Record[string]{Key: testKey, Source: 3, Generation: 7, Segment: 1,
		Calendar: "UTC", DayStart: 0, DayEnd: 86400, Start: 120, End: 180, Grain: Minute,
		In: 10, Out: 6, Events: 3}
}

func commit(t *testing.T, m *Memory[string], l Ledger[string], rs ...Record[string]) Result {
	t.Helper()
	var result Result
	err := m.Update(func(tx Tx[string]) error {
		var err error
		result, err = l.Apply(tx, rs)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func buckets(t *testing.T, m *Memory[string], grain Grain, from, to Unix) []Bucket[string] {
	t.Helper()
	var got []Bucket[string]
	err := m.View(func(r Reader[string]) error {
		var err error
		got, err = (Ledger[string]{}).Range(r, testKey, grain, from, to)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// wantArchived requires that the first bucket of grain holds exactly counts
// and that the other grain is empty.
func wantArchived(t *testing.T, m *Memory[string], full, empty Grain, counts Counts) {
	t.Helper()
	if b := buckets(t, m, full, 0, 1); len(b) != 1 || b[0].Counts != counts {
		t.Fatal(b)
	}
	if b := buckets(t, m, empty, 0, 1); len(b) != 0 {
		t.Fatal(b)
	}
}

// wantRejected requires that Coalesce reports a conflict and leaves r unchanged.
func wantRejected(t *testing.T, r *Record[string], other Record[string]) {
	t.Helper()
	before := *r
	if r.Coalesce(other) || *r != before {
		t.Fatal(*r)
	}
}

func TestReplayAcrossProducersAndGenerations(t *testing.T) {
	var m Memory[string]
	r := observation()
	next, peer, late := r, r, r
	next.Generation = 1
	peer.Source++
	late.Counts = Counts{In: 8, Out: 9}
	l := Ledger[string]{}
	if got := commit(t, &m, l, r, next, peer, r, late); got != (Result{Applied: 4, Replayed: 1}) {
		t.Fatal(got)
	}
	// A fresh consumer has no process-local watermarks.
	if got := commit(t, &m, Ledger[string]{}, peer, late, next, r); got != (Result{Replayed: 4}) {
		t.Fatal(got)
	}
	for _, g := range []Grain{Minute, Hour, Day} {
		b := buckets(t, &m, g, 0, 180)
		if len(b) != 1 || b[0].Counts != (Counts{30, 21, 9}) {
			t.Fatalf("%v: %+v", g, b)
		}
	}
}

func TestWindowBindingAndZero(t *testing.T) {
	var m Memory[string]
	r := observation()
	r.Counts = Counts{}
	conflict, invalid, other := r, r, r
	conflict.Calendar = "calendar B"
	invalid.End++
	other.Segment++
	other.Start, other.End = 240, 300
	got := commit(t, &m, Ledger[string]{}, other, r, invalid, conflict, r)
	if got != (Result{Applied: 2, Conflict: 1, Invalid: 1, Replayed: 1}) {
		t.Fatal(got)
	}
	b := buckets(t, &m, Minute, 0, 300)
	if len(b) != 2 || b[0].Start != 120 || b[1].Start != 240 || b[0].Counts != (Counts{}) {
		t.Fatal(b)
	}
	if got := buckets(t, &m, Minute, 121, 240); len(got) != 0 {
		t.Fatal(got)
	}
	if got := buckets(t, &m, Minute, 1, math.MinInt64); len(got) != 0 {
		t.Fatal(got)
	}
	wrong := r
	wrong.Segment = 0
	if got := commit(t, &m, Ledger[string]{}, wrong); got.Invalid != 1 {
		t.Fatal(got)
	}
}

func TestSealAndRetention(t *testing.T) {
	r := observation()
	var m Memory[string]
	l := Ledger[string]{Chunk: 1, Expire: func(g Grain, seal Unix) Unix {
		if g == Minute {
			return seal
		}
		return 0
	}}
	newer := r
	newer.Segment++
	newer.Start, newer.End = 180, 240
	commit(t, &m, l, r, newer)
	seal := func(c Unix, want int) {
		t.Helper()
		err := m.Update(func(tx Tx[string]) error {
			n, err := l.Seal(tx, c)
			if n != want {
				t.Fatalf("removed %d, want %d", n, want)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	seal(180, 1)
	if got := commit(t, &m, Ledger[string]{}, r, newer); got != (Result{Late: 1, Replayed: 1}) {
		t.Fatal(got)
	}
	seal(100, 1)
	seal(100, 0)
	if b := buckets(t, &m, Minute, 0, 300); len(b) != 1 || b[0].Start != 180 {
		t.Fatal(b)
	}
	if b := buckets(t, &m, Day, 0, 300); len(b) != 1 || b[0].In != 20 {
		t.Fatal(b)
	}
	if got := commit(t, &m, Ledger[string]{AcceptAfter: 240}, newer); got.Late != 1 {
		t.Fatal(got)
	}
}

func TestCountersAndGenerationSnapshots(t *testing.T) {
	a := Counts{math.MaxUint64 - 1, 0, math.MaxUint64}
	if got := a.Add(Counts{4, 2, 1}); got != (Counts{math.MaxUint64, 2, math.MaxUint64}) {
		t.Fatal(got)
	}
	var g Generations
	g, _ = g.Advance(Watermark{0, Counts{In: 5}})
	g, _ = g.Advance(Watermark{2, Counts{Out: 3}})
	saved := g
	g, d := g.Advance(Watermark{0, Counts{In: 7}})
	if d != (Counts{In: 2}) || saved.Previous[0].In != 5 || g.Previous[0].In != 7 {
		t.Fatal(g, d, saved)
	}
	if _, d = g.Advance(Watermark{0, Counts{In: 6}}); d != (Counts{}) {
		t.Fatal(d)
	}
}

func TestCoalesce(t *testing.T) {
	a := observation()
	b := a
	b.Counts, b.Sequence = Counts{Out: 12}, 2
	if !b.Coalesce(a) || b.Counts != (Counts{10, 12, 3}) || b.Sequence != 2 {
		t.Fatal(b)
	}
	a.Calendar = "changed"
	wantRejected(t, &b, a)
	a = b
	a.Source++
	wantRejected(t, &b, a)
}

func TestConcurrentSamplingAndCommits(t *testing.T) {
	var s Sampler[string]
	var m Memory[string]
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := s.Add(testKey, Counts{In: 1}, time.Unix(50, 0)); err != nil {
				t.Error(err)
			}
			batch := s.Flush(0)
			err := m.Update(func(tx Tx[string]) error { _, err := (Ledger[string]{}).Apply(tx, batch); return err })
			if err != nil {
				t.Error(err)
			}
			s.Snapshot(0)
		})
	}
	wg.Wait()
	if rows := buckets(t, &m, Day, 0, 1); len(rows) != 1 || rows[0].In != 8 {
		t.Fatal(rows)
	}
}

func TestSamplerPolicyAndRetention(t *testing.T) {
	s := NewSampler[string](SamplerConfig{Source: 8, Generation: 2})
	at := time.Unix(130, 0)
	w := Window{Calendar: "offset A", DayStart: 12, DayEnd: 90012, Start: 123, End: 250, Grain: Minute}
	add := func(w Window) {
		t.Helper()
		if err := s.AddWithin(testKey, Counts{In: 2}, at, w); err != nil {
			t.Fatal(err)
		}
	}
	add(w)
	add(w)
	old := s.Snapshot(0)
	if len(old) != 1 || old[0].Start != 123 || old[0].End != 180 || old[0].Source != 8 || old[0].Generation != 2 {
		t.Fatal(old)
	}
	w.Calendar = "offset B"
	w.DayStart, w.DayEnd = 0, 82800
	add(w)
	rs := s.Flush(0)
	if len(rs) != 2 || rs[0].In != 4 || rs[0].Calendar != "offset A" || rs[0].Segment == rs[1].Segment || rs[0].Sequence != rs[1].Sequence {
		t.Fatal(rs)
	}
	if got := s.Flush(0); len(got) != 0 {
		t.Fatal(got)
	}
	add(w)
	if got := s.Snapshot(180); len(got) != 0 || s.dirty != nil || s.expiry != nil || s.rows != nil {
		t.Fatal(got)
	}
	if err := s.AddWithin(testKey, Counts{}, at, w); !errors.Is(err, ErrSealed) {
		t.Fatal(err)
	}
	if got := s.Flush(100); len(got) != 0 {
		t.Fatal(got)
	}
	if old[0].In != 4 {
		t.Fatal(old)
	}
}

func TestWindowEdges(t *testing.T) {
	r := observation()
	for _, w := range []Window{
		{}, {Start: 2, End: 1, DayEnd: 10}, {Start: 1, End: 61, DayEnd: 100, Grain: Minute},
		{Start: 0, End: 3, DayStart: 1, DayEnd: 5}, {Start: 1, End: 4, DayEnd: 3},
		{Start: 0, End: 3, DayEnd: 5, Grain: Month},
		{Start: math.MaxInt64 - 1, End: math.MaxInt64, DayEnd: math.MaxInt64, Grain: Minute},
	} {
		if w.Valid() {
			t.Fatal(w)
		}
	}
	var s Sampler[string]
	for _, at := range []Unix{r.Start - 1, r.End} {
		if err := s.AddWithin("", Counts{}, at.Time(), r.Window); !errors.Is(err, ErrWindow) {
			t.Fatal(err)
		}
	}
	for _, ts := range []int64{-1, math.MaxInt64} {
		if err := s.Add("", Counts{}, time.Unix(ts, 0)); !errors.Is(err, ErrWindow) {
			t.Fatal(err)
		}
	}
	s.next = math.MaxUint64
	if err := s.Add("", Counts{}, time.Unix(2, 0)); !errors.Is(err, ErrExhausted) {
		t.Fatal(err)
	}
}

func TestBucketSaturation(t *testing.T) {
	var m Memory[string]
	r := observation()
	r.Counts = Counts{math.MaxUint64 - 1, math.MaxUint64, math.MaxUint64}
	peer := r
	peer.Source++
	commit(t, &m, Ledger[string]{}, r, peer)
	for _, g := range []Grain{Day, Hour, Minute} {
		rows := buckets(t, &m, g, 0, 300)
		if len(rows) != 1 || rows[0].Counts != (Counts{math.MaxUint64, math.MaxUint64, math.MaxUint64}) {
			t.Fatal(rows)
		}
	}
}

var errInjected = errors.New("injected transaction failure")

const readSeal = "read seal"

type failingTx struct {
	Tx[string]
	fail string
}

func (f failingTx) SealedThrough() (Unix, error) {
	if f.fail == readSeal {
		return 0, errInjected
	}
	return f.Tx.SealedThrough()
}
func (f failingTx) Mark(id ID[string]) (Window, Counts, bool, error) {
	if f.fail == "read mark" {
		return Window{}, Counts{}, false, errInjected
	}
	return f.Tx.Mark(id)
}
func (f failingTx) PutMark(r Record[string]) error {
	if f.fail == "write mark" {
		return errInjected
	}
	return f.Tx.PutMark(r)
}
func (f failingTx) AddBucket(b Bucket[string]) error {
	if f.fail == map[Grain]string{Day: "day", Hour: "hour", Minute: "minute"}[b.Grain] {
		return errInjected
	}
	return f.Tx.AddBucket(b)
}
func (f failingTx) SetSealedThrough(c Unix) error {
	if f.fail == "write seal" {
		return errInjected
	}
	return f.Tx.SetSealedThrough(c)
}
func (f failingTx) DeleteMarks(c Unix, n int) (int, error) {
	if f.fail == "prune marks" {
		return 0, errInjected
	}
	return f.Tx.DeleteMarks(c, n)
}
func (f failingTx) DeleteBuckets(g Grain, c Unix, n int) (int, error) {
	if f.fail == "prune buckets" {
		return 0, errInjected
	}
	return f.Tx.DeleteBuckets(g, c, n)
}

func TestRollbackAndRetry(t *testing.T) {
	r := observation()
	l := Ledger[string]{Expire: func(Grain, Unix) Unix { return r.End }}
	for _, op := range []string{readSeal, "read mark", "write mark", "day", "hour", "minute"} {
		t.Run(op, func(t *testing.T) {
			var m Memory[string]
			err := m.Update(func(tx Tx[string]) error { _, e := l.Apply(failingTx{tx, op}, []Record[string]{r}); return e })
			if !errors.Is(err, errInjected) || len(m.state.marks)+len(m.state.buckets) != 0 {
				t.Fatal(err, m.state)
			}
			if got := commit(t, &m, l, r, r); got != (Result{Applied: 1, Replayed: 1}) {
				t.Fatal(got)
			}
		})
	}
	for _, op := range []string{readSeal, "write seal", "prune marks", "prune buckets"} {
		t.Run("seal "+op, func(t *testing.T) {
			var m Memory[string]
			commit(t, &m, l, r)
			err := m.Update(func(tx Tx[string]) error { _, e := l.Seal(failingTx{tx, op}, r.End); return e })
			if !errors.Is(err, errInjected) || m.state.seal != 0 || len(m.state.marks) != 1 {
				t.Fatal(err, m.state)
			}
			r2 := r
			r2.In++
			if got := commit(t, &m, l, r2); got.Applied != 1 {
				t.Fatal(got)
			}
		})
	}
}

type failedRead struct{}

func (failedRead) Visit(_ string, _ Grain, _, _ Unix, yield func(Bucket[string])) error {
	yield(Bucket[string]{})
	return errInjected
}
func TestRangeErrors(t *testing.T) {
	l := Ledger[string]{}
	rows, err := l.Range(failedRead{}, "", Day, 0, 1)
	if rows != nil || !errors.Is(err, errInjected) {
		t.Fatal(rows, err)
	}
	if _, err = l.Range(failedRead{}, "", Month+1, 0, 1); !errors.Is(err, ErrWindow) {
		t.Fatal(err)
	}
}

func TestDaysWithDifferentCalendarBounds(t *testing.T) {
	var m Memory[string]
	r := observation()
	b := r
	b.Source++
	b.Calendar = "offset change"
	b.DayEnd -= 3600
	commit(t, &m, Ledger[string]{}, r, b)
	rows := buckets(t, &m, Day, 0, 1)
	want := []Bucket[string]{{Key: testKey, Start: 0, End: r.DayEnd, Grain: Day, Counts: r.Add(b.Counts)}}
	if !slices.Equal(rows, want) {
		t.Fatal(rows)
	}
}

func TestArchiveDay(t *testing.T) {
	var m Memory[string]
	l := Ledger[string]{}
	r := observation()
	commit(t, &m, l, r)
	archive := func(hi Unix) (bool, error) {
		var moved bool
		err := m.Update(func(tx Tx[string]) error {
			var err error
			moved, err = l.ArchiveDay(tx, ArchiveRequest[string]{Key: r.Key, Source: r.Source, DayStart: r.DayStart, MonthEnd: hi})
			return err
		})
		return moved, err
	}
	if _, err := archive(r.DayEnd); !errors.Is(err, ErrUnsealed) {
		t.Fatal(err)
	}
	if _, err := archive(r.DayEnd - 1); !errors.Is(err, ErrWindow) {
		t.Fatal(err)
	}
	if err := m.Update(func(tx Tx[string]) error { _, err := l.Seal(tx, r.DayEnd); return err }); err != nil {
		t.Fatal(err)
	}
	if moved, err := archive(31 * r.DayEnd); !moved || err != nil {
		t.Fatal(moved, err)
	}
	if moved, err := archive(31 * r.DayEnd); moved || err != nil {
		t.Fatal(moved, err)
	}
	wantArchived(t, &m, Month, Day, r.Counts)
	if got := commit(t, &m, l, r); got.Late != 1 {
		t.Fatal(got)
	}
}

type archiveFailure struct {
	ArchiveTx[string]
}

func (archiveFailure) AddBucket(_ Bucket[string]) error { return errInjected }

func TestFailedArchivePreservesDay(t *testing.T) {
	r := observation()
	var m Memory[string]
	l := Ledger[string]{}
	commit(t, &m, l, r)
	err := m.Update(func(tx Tx[string]) error {
		_, err := l.Seal(tx, r.DayEnd)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	err = m.Update(func(tx Tx[string]) error {
		_, moveErr := l.ArchiveDay(archiveFailure{tx}, ArchiveRequest[string]{Key: r.Key, Source: r.Source, DayStart: r.DayStart, MonthEnd: r.DayEnd})
		return moveErr
	})
	if !errors.Is(err, errInjected) {
		t.Fatal(err)
	}
	wantArchived(t, &m, Day, Month, r.Counts)
}

func TestRepeatedLocalHour(t *testing.T) {
	// These instants have the same civil clock reading on opposite sides
	// of the fall transition. Both fall inside one 25-hour reporting day.
	first := time.Date(2025, 11, 2, 1, 30, 0, 0, time.FixedZone("daylight", -4*3600))
	second := time.Date(2025, 11, 2, 1, 30, 0, 0, time.FixedZone("standard", -5*3600))
	start := UnixOf(first.Add(-90 * time.Minute))
	end := start + 25*3600
	w := Window{DayStart: start, Start: start, DayEnd: end, End: end, Calendar: "fall", Grain: Hour}
	var s Sampler[string]
	for _, at := range []time.Time{second, first} {
		if err := s.AddWithin(testKey, Counts{Events: 1}, at, w); err != nil {
			t.Fatal(err)
		}
	}
	var m Memory[string]
	rs := s.Flush(0)
	l := Ledger[string]{}
	if got := commit(t, &m, l, rs...); got.Applied != 2 {
		t.Fatal(got)
	}
	if got := commit(t, &m, l, rs...); got.Replayed != 2 {
		t.Fatal(got)
	}
	if rows := buckets(t, &m, Hour, start, end); len(rows) != 2 || rows[1].Start-rows[0].Start != 3600 {
		t.Fatal(rows)
	}
	if rows := buckets(t, &m, Day, start, end); len(rows) != 1 || rows[0].End != end || rows[0].Events != 2 {
		t.Fatal(rows)
	}
}

func TestFlushKeepsDirtySurvivors(t *testing.T) {
	var s Sampler[string]
	w := Window{DayEnd: 86400, End: 86400, Grain: Minute}
	for _, ts := range []Unix{65, 125, 185} {
		if err := s.AddWithin(testKey, Counts{In: 1}, ts.Time(), w); err != nil {
			t.Fatal(err)
		}
	}
	kept := s.Snapshot(120)
	if len(kept) != 2 {
		t.Fatal(kept)
	}
	batch := s.Flush(180)
	if len(batch) != 1 || batch[0].Start != 180 {
		t.Fatal(batch)
	}
	if rs := s.Flush(0); len(rs) != 0 {
		t.Fatal(rs)
	}
}

func TestViewAllowsUpdateWhileKeepingSnapshot(t *testing.T) {
	var m Memory[string]
	l := Ledger[string]{}
	r := observation()
	commit(t, &m, l, r)
	err := m.View(func(reader Reader[string]) error {
		if !m.mu.TryLock() {
			t.Fatal("View callback prevents committing an independent write")
		}
		m.mu.Unlock()
		later := r
		later.In++
		commit(t, &m, l, later)
		rows, err := l.Range(reader, r.Key, Day, 0, 1)
		if err != nil {
			return err
		}
		if len(rows) != 1 || rows[0].Counts != r.Counts {
			t.Fatal(rows)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows := buckets(t, &m, Day, 0, 1); len(rows) != 1 || rows[0].In != r.In+1 {
		t.Fatal(rows)
	}
}

func TestArchiveWaitsForAllProjectedDayBounds(t *testing.T) {
	var m Memory[string]
	l := Ledger[string]{}
	first := observation()
	later := first
	later.Segment++
	later.Calendar = "offset change"
	later.DayEnd += Hour.seconds()
	later.Start, later.End = first.DayEnd, first.DayEnd+Minute.seconds()
	commit(t, &m, l, first, later)
	if rows := buckets(t, &m, Day, 0, 1); len(rows) != 1 || rows[0].End != later.DayEnd || rows[0].Calendar != "" {
		t.Fatal(rows)
	}

	archive := func(seal Unix) (bool, error) {
		t.Helper()
		if err := m.Update(func(tx Tx[string]) error { _, err := l.Seal(tx, seal); return err }); err != nil {
			t.Fatal(err)
		}
		var moved bool
		err := m.Update(func(tx Tx[string]) error {
			var err error
			moved, err = l.ArchiveDay(tx, ArchiveRequest[string]{Key: first.Key, Source: first.Source, DayStart: first.DayStart, MonthEnd: later.DayEnd})
			return err
		})
		return moved, err
	}
	if moved, err := archive(first.DayEnd); moved || !errors.Is(err, ErrUnsealed) {
		t.Fatalf("archive at first end: %v, %v", moved, err)
	}
	if moved, err := archive(later.DayEnd); !moved || err != nil {
		t.Fatalf("archive at latest end: %v, %v", moved, err)
	}
	wantArchived(t, &m, Month, Day, first.Add(later.Counts))
}

func FuzzCumulativeReplay(f *testing.F) {
	f.Add([]byte{10, 0, 2, 3, 8, 0, 10, 0, 2})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, values []byte) {
		const fields = 3
		const maxReports = 32
		if len(values) > fields*maxReports {
			t.Skip()
		}
		var m Memory[string]
		l := Ledger[string]{}
		r := observation()
		var want Counts
		records := make([]Record[string], 0, len(values)/fields)
		for i := 0; i+fields <= len(values); i += fields {
			r.Counts = Counts{In: uint64(values[i]), Out: uint64(values[i+1]), Events: uint64(values[i+2])}
			want = want.High(r.Counts)
			records = append(records, r)
		}
		commit(t, &m, l, records...)
		slices.Reverse(records)
		commit(t, &m, l, records...)
		rows := buckets(t, &m, Minute, r.Start, r.End)
		if len(records) == 0 {
			if len(rows) != 0 {
				t.Fatal(rows)
			}
		} else if len(rows) != 1 || rows[0].Counts != want {
			t.Fatalf("got %+v, want %+v", rows, want)
		}
	})
}
