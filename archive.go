package counterledger

import "errors"

// ArchiveTx moves one daily projection into its monthly archive within a
// write transaction. TakeDay reads and deletes that exact per-source row,
// returning false if absent. Roll back the transaction on any error.
type ArchiveTx[K comparable] interface {
	SealedThrough() (int64, error)
	TakeDay(key K, source uint64, start int64) (Bucket[K], bool, error)
	AddBucket(b Bucket[K]) error
}

// ErrOpen indicates that a daily row is still open to late reports.
var ErrOpen = errors.New("daily bucket has not been sealed")

// ArchiveDay moves one sealed daily row into [monthStart, monthEnd).
// The caller supplies the frozen month boundaries and commits or rolls back
// the supplied transaction. Retrying after commit finds the day absent.
func (Ledger[K]) ArchiveDay(tx ArchiveTx[K], key K, source uint64, dayStart, monthStart, monthEnd int64) (bool, error) {
	if monthStart < 0 || dayStart < monthStart || dayStart >= monthEnd {
		return false, ErrWindow
	}
	sealed, err := tx.SealedThrough()
	if err != nil {
		return false, err
	}
	b, found, err := tx.TakeDay(key, source, dayStart)
	if err != nil || !found {
		return false, err
	}
	if b.End <= dayStart || b.End > monthEnd {
		return false, ErrWindow
	}
	if b.End > sealed {
		return false, ErrOpen
	}
	b.Start, b.End, b.Grain, b.Source = monthStart, monthEnd, Month, 0
	if err = tx.AddBucket(b); err != nil {
		return false, err
	}
	return true, nil
}
