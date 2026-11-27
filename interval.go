package counterledger

import (
	"errors"
	"math"
	"time"
)

// Grain identifies a daily total, fixed-width sample or monthly archive.
type Grain uint8

// Supported bucket grains. Month is an archive projection only.
const (
	Day Grain = iota
	Hour
	Minute
	Month
)

// Width returns the fixed bucket width in seconds, or zero for civil periods.
func (g Grain) Width() int64 {
	switch g {
	case Hour:
		return int64(time.Hour / time.Second)
	case Minute:
		return int64(time.Minute / time.Second)
	default:
		return 0
	}
}

// Window is a frozen reporting interval [Start, End) within a civil day.
// Bounds are nonnegative Unix seconds. Calendar is an opaque ruleset name.
type Window struct {
	Calendar                     string
	DayStart, DayEnd, Start, End int64
	Grain                        Grain
}

// Valid checks the day, interval and fine-bucket boundaries.
func (w Window) Valid() bool {
	if w.DayStart < 0 || w.DayStart > w.Start || w.End <= w.Start || w.End > w.DayEnd || w.Grain > Minute {
		return false
	}
	width := w.Grain.Width()
	return width == 0 || w.Start/width == (w.End-1)/width && w.Start/Hour.Width()*Hour.Width() <= math.MaxInt64-Hour.Width()
}

// Clip restricts a policy window to the fixed bucket containing at.
// It returns false for instants outside the supplied window or invalid bounds.
func (w Window) Clip(at time.Time) (Window, bool) {
	t := at.Unix()
	if w.DayStart < 0 || w.Start < w.DayStart || w.End > w.DayEnd || t < w.Start || t >= w.End {
		return Window{}, false
	}
	if width := w.Grain.Width(); width != 0 {
		base := t / width * width
		if base > math.MaxInt64-width {
			return Window{}, false
		}
		w.Start, w.End = max(w.Start, base), min(w.End, base+width)
	}
	return w, w.Valid()
}

// ID identifies a source segment. Each producer must use a fresh generation
// whenever it restarts its segment numbering.
type ID[K comparable] struct {
	Key                         K
	Source, Generation, Segment uint64
}

// Record is a cumulative report. Sequence is informational and is never
// used to discard late advances in individual counters.
type Record[K comparable] struct {
	ID[K]
	Window
	Counts
	Sequence uint64
}

// ErrWindow indicates an invalid or unrepresentable sampling interval.
var ErrWindow = errors.New("invalid sampling window")

// ErrSealed indicates that a sample's interval has already expired.
var ErrSealed = errors.New("sampling window is sealed")

// Coalesce merges an uncommitted report with the same identity and frozen
// window. It returns false on conflict and leaves the receiver untouched.
func (r *Record[K]) Coalesce(other Record[K]) bool {
	if r.ID != other.ID || r.Window != other.Window {
		return false
	}
	r.Counts = r.High(other.Counts)
	r.Sequence = max(r.Sequence, other.Sequence)
	return true
}

// ErrExhausted indicates that the producer must start a new generation.
var ErrExhausted = errors.New("segment numbers exhausted")
