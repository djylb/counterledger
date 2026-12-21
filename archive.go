package counterledger

import "errors"

// ArchiveTx moves one daily projection into its monthly archive within a
// write transaction. TakeDay reads and deletes that exact per-source row,
// returning false if absent. AddBucket follows the same count, End and
// Calendar rules as ApplyTx.AddBucket. Roll back on any error.
type ArchiveTx[K comparable] interface {
	SealedThrough() (Unix, error)
	TakeDay(key K, source uint64, start Unix) (Bucket[K], bool, error)
	AddBucket(b Bucket[K]) error
}

// ErrUnsealed indicates that a daily row is still open to late reports.
var ErrUnsealed = errors.New("counterledger: daily bucket has not been sealed")

// ArchiveRequest names one per-source daily row and its frozen civil month.
type ArchiveRequest[K comparable] struct {
	Key    K
	Source uint64
	// DayStart is the start of the daily bucket to move.
	DayStart Unix
	// MonthStart and MonthEnd bound the month [MonthStart, MonthEnd) as it
	// was defined when the day was recorded.
	MonthStart, MonthEnd Unix
}

// ArchiveDay moves one sealed daily row into its month. The caller commits
// or rolls back the supplied transaction. Retrying after commit finds the
// day absent and returns false.
func (Ledger[K]) ArchiveDay(tx ArchiveTx[K], req ArchiveRequest[K]) (bool, error) {
	if req.MonthStart < 0 || req.DayStart < req.MonthStart || req.DayStart >= req.MonthEnd {
		return false, ErrWindow
	}
	sealed, err := tx.SealedThrough()
	if err != nil {
		return false, err
	}
	b, found, err := tx.TakeDay(req.Key, req.Source, req.DayStart)
	if err != nil || !found {
		return false, err
	}
	if b.End <= req.DayStart || b.End > req.MonthEnd {
		return false, ErrWindow
	}
	if b.End > sealed {
		return false, ErrUnsealed
	}
	b.Start, b.End, b.Grain, b.Source = req.MonthStart, req.MonthEnd, Month, 0
	if err = tx.AddBucket(b); err != nil {
		return false, err
	}
	return true, nil
}
