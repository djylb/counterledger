package counterledger

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"testing"
)

func expireDays(g Grain, seal Unix) Unix {
	if g == Day {
		return seal
	}
	return 0
}

func sealDays(t *testing.T, db *Memory[string], l Ledger[string], cutoff Unix) {
	t.Helper()
	if err := db.Update(func(tx Tx[string]) error {
		_, err := l.Seal(tx, cutoff)
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDailyRetentionAcrossRuleChange(t *testing.T) {
	var sampler Sampler[string]
	short := Window{Calendar: "old", DayEnd: 86400, End: 86400}
	long := Window{Calendar: "new", DayEnd: 90000, End: 90000}
	if err := sampler.AddWithin(testKey, Counts{In: 10}, short.Start.Time(), short); err != nil {
		t.Fatal(err)
	}
	if err := sampler.AddWithin(testKey, Counts{In: 20}, short.End.Time(), long); err != nil {
		t.Fatal(err)
	}
	records := sampler.Flush(0)
	if len(records) != 2 || records[0].Source != records[1].Source || records[0].Segment == records[1].Segment {
		t.Fatalf("want distinct segments of one source: %+v", records)
	}
	var db Memory[string]
	l := Ledger[string]{Expire: expireDays}
	if got := commit(t, &db, l, records...); got != (Result{Applied: 2}) {
		t.Fatal(got)
	}
	sealDays(t, &db, l, short.End)
	if got := commit(t, &db, l, records...); got != (Result{Late: 1, Replayed: 1}) {
		t.Fatal(got)
	}
	want := []Bucket[string]{{Key: testKey, Grain: Day, End: long.End, In: 30}}
	if got := buckets(t, &db, Day, 0, 1); !slices.Equal(got, want) {
		t.Fatalf("unsealed contribution lost: %+v", got)
	}
	sealDays(t, &db, l, long.End)
	if got := buckets(t, &db, Day, 0, 1); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestBucketMergeOrder(t *testing.T) {
	for _, grain := range []Grain{Day, Month} {
		a := Bucket[string]{Key: testKey, End: 100, Calendar: "old", Grain: grain, In: math.MaxUint64, Out: 1}
		b := Bucket[string]{Key: testKey, End: 200, Calendar: "new", Grain: grain, In: 20, Events: 2}
		for _, pair := range [][2]Bucket[string]{{a, b}, {b, a}} {
			var db Memory[string]
			if err := db.Update(func(tx Tx[string]) error {
				if err := tx.AddBucket(pair[0]); err != nil {
					return err
				}
				return tx.AddBucket(pair[1])
			}); err != nil {
				t.Fatal(err)
			}
			want := []Bucket[string]{{Key: testKey, End: b.End, Grain: grain, In: math.MaxUint64, Out: 1, Events: 2}}
			if got := buckets(t, &db, grain, 0, 1); !slices.Equal(got, want) {
				t.Errorf("merging %+v: got %+v", pair, got)
			}
		}
	}
}

const (
	dayEnd  = 86400
	endStep = 900
)

func dailyRecord(i uint8) Record[string] {
	const segments = 4
	const calendars = 3
	end := Unix(dayEnd) + Unix(i)*endStep
	return Record[string]{
		Key: testKey, Source: 7, Generation: uint64(i / segments), Segment: uint64(i%segments + 1),
		Calendar: fmt.Sprintf("rules-%d", i%calendars), DayEnd: end, End: end,
	}
}

// Rebuild one source's day from per-identity maxima, saturating only the final sums.
type dailyModel [12]Counts

func (m *dailyModel) bucket() Bucket[string] {
	var totals [3]big.Int
	var value big.Int
	want := Bucket[string]{Key: testKey, Grain: Day}
	for index, counts := range m {
		if counts == (Counts{}) {
			continue
		}
		r := dailyRecord(uint8(index))
		if want.End == 0 {
			want.Calendar = r.Calendar
		} else if want.Calendar != r.Calendar {
			want.Calendar = ""
		}
		want.End = max(want.End, r.DayEnd)
		for j, n := range [...]uint64{counts.In, counts.Out, counts.Events} {
			totals[j].Add(&totals[j], value.SetUint64(n))
		}
	}
	for i, dst := range [...]*uint64{&want.In, &want.Out, &want.Events} {
		*dst = math.MaxUint64
		if totals[i].IsUint64() {
			*dst = totals[i].Uint64()
		}
	}
	return want
}

func rollbackReport(t *testing.T, db *Memory[string], l Ledger[string], r Record[string]) {
	t.Helper()
	err := db.Update(func(tx Tx[string]) error {
		if _, err := l.Apply(tx, []Record[string]{r}); err != nil {
			return err
		}
		return errInjected
	})
	if !errors.Is(err, errInjected) {
		t.Fatal(err)
	}
}

func FuzzReplayAndRetention(f *testing.F) {
	f.Add([]byte{0, 0, 10, 1, 0, 4, 20, 2, 2, 0, 0, 0, 1, 4, 20, 2})
	f.Add([]byte{0, 0, 255, 0, 0, 1, 255, 1, 3, 2, 15, 3, 1, 0, 0, 0})
	f.Add([]byte{0, 2, 0, 0, 0, 2, 1, 1, 2, 15, 0, 0, 0, 2, 255, 2})
	// The first two calendars agree. After a conflict, the original name
	// must not reappear even when a later contribution uses it again.
	f.Add([]byte{0, 0, 1, 0, 0, 3, 2, 0, 0, 4, 3, 0, 0, 6, 4, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		const fields, maxOps, cutoffs, eventRange = 4, 32, 16, 7
		var db Memory[string]
		l := Ledger[string]{Expire: expireDays}
		var accepted dailyModel
		var seal Unix
		for step := range min(len(data)/fields, maxOps) {
			op := data[step*fields:]
			index := op[1] % uint8(len(accepted))
			r := dailyRecord(index)
			r.Counts = Counts{In: uint64(op[2]), Out: uint64(op[3]), Events: uint64(op[2] % eventRange)}
			if op[2] == math.MaxUint8 {
				r.In = math.MaxUint64 - r.Out
			}
			switch op[0] % 4 {
			case 0, 1:
				batch := []Record[string]{r, r}
				commit(t, &db, l, batch[:1+op[0]%2]...)
				if r.End > seal {
					old := accepted[index]
					accepted[index] = Counts{In: max(old.In, r.In), Out: max(old.Out, r.Out), Events: max(old.Events, r.Events)}
				}
			case 2:
				cutoff := dayEnd + Unix(op[1]%cutoffs)*endStep
				sealDays(t, &db, l, cutoff)
				seal = max(seal, cutoff)
				if accepted.bucket().End <= seal {
					accepted = dailyModel{}
				}
			case 3:
				rollbackReport(t, &db, l, r)
			}
			var want []Bucket[string]
			if b := accepted.bucket(); b.End != 0 {
				want = []Bucket[string]{b}
			}
			if got := buckets(t, &db, Day, 0, 1); !slices.Equal(got, want) {
				t.Fatalf("step=%d seal=%d: got %+v, want %+v", step, seal, got, want)
			}
		}
	})
}

func BenchmarkApplyAndReplay(b *testing.B) {
	var records [16]Record[string]
	for i := range records {
		records[i] = dailyRecord(uint8(i))
		records[i].Counts = Counts{In: uint64(10 + i), Out: uint64(20 + i), Events: 1}
	}
	l := Ledger[string]{}
	b.ReportAllocs()
	for b.Loop() {
		var db Memory[string]
		for range 2 {
			if err := db.Update(func(tx Tx[string]) error {
				_, err := l.Apply(tx, records[:])
				return err
			}); err != nil {
				b.Fatal(err)
			}
		}
	}
}
