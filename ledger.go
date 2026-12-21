package counterledger

// Bucket is a projected total. Daily buckets retain Source and Calendar for
// consumers that keep per-producer detail. Fine buckets are shared UTC bins.
type Bucket[K comparable] struct {
	Key        K
	Calendar   string
	Source     uint64
	Start, End Unix
	Counts
	Grain Grain
}

// merge combines contributions to the same bucket, including when Range
// folds several sources into one total.
func (b *Bucket[K]) merge(other Bucket[K]) {
	b.Counts = b.Add(other.Counts)
	b.End = max(b.End, other.End)
	if b.Calendar != other.Calendar {
		b.Calendar = ""
	}
}

// ApplyTx supplies primitives within ONE serializable write transaction.
// Mark returns false for an absent identity. AddBucket inserts a new row
// keyed by (Key, Grain, Start, Source). For an existing row it adds each
// counter with saturation (Counts.Add), keeps the greatest End and clears
// Calendar on disagreement. A cleared Calendar stays empty. All calls must
// see earlier writes. Roll back on any error.
type ApplyTx[K comparable] interface {
	SealedThrough() (Unix, error)
	Mark(id ID[K]) (Window, Counts, bool, error)
	PutMark(r Record[K]) error
	AddBucket(b Bucket[K]) error
}

// SealTx advances the durable replay fence and prunes state in the same
// write transaction. Delete methods remove at most limit rows with End <=
// cutoff, and return the number removed. An absent fence reads as zero.
type SealTx interface {
	SealedThrough() (Unix, error)
	SetSealedThrough(cutoff Unix) error
	DeleteMarks(cutoff Unix, limit int) (int, error)
	DeleteBuckets(grain Grain, cutoff Unix, limit int) (int, error)
}

// Reader visits matching bucket starts in [from,to), in ascending order,
// from one consistent snapshot. Equal starts may have per-source detail.
type Reader[K comparable] interface {
	Visit(key K, grain Grain, from, to Unix, yield func(Bucket[K])) error
}

// Tx is the write surface of a complete storage backend.
type Tx[K comparable] interface {
	ApplyTx[K]
	ArchiveTx[K]
	SealTx
}

// Result classifies every processed record. Counts are meaningful after
// commit. Late counts records whose interval ended at or before the fence.
type Result struct {
	Applied, Replayed, Late, Conflict, Invalid int
}

// Ledger merges cumulative reports. Its zero value accepts every unsealed
// window and retains all buckets. Configuration is immutable during use.
type Ledger[K comparable] struct {
	// AcceptAfter is an additional exclusive lower bound on segment ends.
	// Seal persists a fence when replay metadata is to be forgotten.
	AcceptAfter Unix
	// Chunk limits rows removed per Seal call. Zero selects 512.
	Chunk int
	// Expire returns an inclusive bucket end cutoff for each grain, or
	// zero to retain that grain. It receives the effective durable seal.
	Expire func(grain Grain, sealed Unix) Unix
}

// Apply projects new component-wise increments into daily and sampled
// buckets. Invalid, conflicting and sealed inputs are counted and skipped.
// A backend error requires aborting the entire supplied transaction.
func (l Ledger[K]) Apply(tx ApplyTx[K], records []Record[K]) (Result, error) {
	var result Result
	if len(records) == 0 {
		return result, nil
	}
	seal, err := tx.SealedThrough()
	if err != nil {
		return Result{}, err
	}
	seal = max(seal, l.AcceptAfter)
	for _, r := range records {
		switch {
		case r.Segment == 0 || !r.Valid():
			result.Invalid++
		case r.End <= seal:
			result.Late++
		default:
			if err := apply(tx, r, &result); err != nil {
				return Result{}, err
			}
		}
	}
	return result, nil
}

func apply[K comparable](tx ApplyTx[K], r Record[K], result *Result) error {
	w, old, found, err := tx.Mark(r.ID)
	if err != nil {
		return err
	}
	if found && w != r.Window {
		result.Conflict++
		return nil
	}
	next, delta := old.advance(r.Counts)
	if found && delta == (Counts{}) {
		result.Replayed++
		return nil
	}
	r.Counts = next
	if err := tx.PutMark(r); err != nil {
		return err
	}
	if delta != (Counts{}) {
		if err := tx.AddBucket(Bucket[K]{Key: r.Key, Source: r.Source, Calendar: r.Calendar, Grain: Day, Start: r.DayStart, End: r.DayEnd, Counts: delta}); err != nil {
			return err
		}
	}
	for g := Hour; g <= r.Grain; g++ {
		width := g.seconds()
		start := r.Start / width * width
		if err := tx.AddBucket(Bucket[K]{Key: r.Key, Grain: g, Start: start, End: start + width, Counts: delta}); err != nil {
			return err
		}
	}
	result.Applied++
	return nil
}

// Seal advances the replay fence even if pruning takes several transactions.
// Repeat in fresh transactions until removed is less than the chunk size.
func (l Ledger[K]) Seal(tx SealTx, cutoff Unix) (int, error) {
	prev, err := tx.SealedThrough()
	if err != nil {
		return 0, err
	}
	cutoff = max(prev, cutoff)
	if cutoff > prev {
		if err = tx.SetSealedThrough(cutoff); err != nil {
			return 0, err
		}
	}
	limit := l.Chunk
	if limit <= 0 {
		limit = 512
	}
	n, err := tx.DeleteMarks(cutoff, limit)
	if err != nil {
		return 0, err
	}
	if l.Expire != nil {
		for _, g := range [...]Grain{Minute, Hour, Day, Month} {
			if n == limit {
				break
			}
			end := min(cutoff, l.Expire(g, cutoff))
			if end <= 0 {
				continue
			}
			count, err := tx.DeleteBuckets(g, end, limit-n)
			if err != nil {
				return 0, err
			}
			n += count
		}
	}
	return n, nil
}

// Range returns observed totals ordered by start, folding per-source daily
// detail with saturation. Missing buckets are omitted. A measured fine zero
// is returned even when both adjacent bins are missing.
func (Ledger[K]) Range(r Reader[K], key K, grain Grain, from, to Unix) ([]Bucket[K], error) {
	if to <= from {
		return nil, nil
	}
	if grain > Month {
		return nil, ErrWindow
	}
	var out []Bucket[K]
	err := r.Visit(key, grain, from, to, func(b Bucket[K]) {
		b.Source = 0
		if n := len(out); n > 0 && out[n-1].Start == b.Start {
			out[n-1].merge(b)
		} else {
			out = append(out, b)
		}
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
