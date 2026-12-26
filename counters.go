// Package counterledger samples cumulative counters and merges replayable
// reports into an atomic, time-bucketed ledger.
//
// Observation instants are time.Time values supplied by the caller. Stored
// boundaries, fences and cutoffs use Unix, a count of seconds since the Unix
// epoch, so that windows compare exactly and map directly onto storage rows.
//
// # From producer to total
//
// A producer books deltas in a Sampler and sends what Flush returns until it
// is acknowledged, or resends a Snapshot; saved records keep their
// generation. The receiver passes them to Ledger.Apply in a write transaction
// and commits before it acknowledges. Apply takes the maximum of each counter,
// so a repeated record adds nothing and a late one only what is still new.
//
// Marks, which recognize replays, are kept until Ledger.Seal drops them and
// refuses reports that end at or before its cutoff. A sealed day can move into
// its month with ArchiveDay. When producers may report different ends for one
// day, seal through the latest of them first, and archive days before a policy
// in Ledger.Expire deletes them.
//
// # Storage
//
// Memory suits small ledgers and tests. Another backend implements ApplyTx,
// SealTx, ArchiveTx and Reader over its own transactions: a writer sees its
// earlier writes, is serialized against other writers and is rolled back as a
// whole when the callback fails. Index marks by (key, source, generation,
// segment) and by interval end, buckets by (key, grain, start, source) and by
// (grain, end). When AddBucket moves a bucket's end, update the end index in
// the same transaction, so that the bucket cannot expire too early.
package counterledger

import (
	"math"
	"slices"
	"time"
)

// Unix is a count of seconds since January 1, 1970 UTC.
type Unix int64

// UnixOf truncates t to whole seconds.
func UnixOf(t time.Time) Unix { return Unix(t.Unix()) }

// Time returns u as a UTC time.
func (u Unix) Time() time.Time { return time.Unix(int64(u), 0).UTC() }

// Counts are two directional quantities and an event count.
type Counts struct{ In, Out, Events uint64 }

// SaturatingAdd adds unsigned quantities, saturating at MaxUint64.
func SaturatingAdd(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

// Add returns the component-wise saturating sum.
func (c Counts) Add(d Counts) Counts {
	return Counts{SaturatingAdd(c.In, d.In), SaturatingAdd(c.Out, d.Out), SaturatingAdd(c.Events, d.Events)}
}

// High returns the component-wise maximum.
func (c Counts) High(d Counts) Counts {
	return Counts{max(c.In, d.In), max(c.Out, d.Out), max(c.Events, d.Events)}
}

func (c Counts) advance(report Counts) (Counts, Counts) {
	next := c.High(report)
	return next, Counts{next.In - c.In, next.Out - c.Out, next.Events - c.Events}
}

// Watermark identifies the highest counters observed within one generation.
type Watermark struct {
	Generation uint64
	Counts
}

// Generations tracks a cumulative stream whose producer can restart. Its
// zero value is empty. Generations are opaque and can arrive in any order.
type Generations struct {
	Current  Watermark
	Previous []Watermark
}

// Advance returns a new state and the increment, preserving earlier snapshots.
func (g Generations) Advance(report Watermark) (Generations, Counts) {
	if report.Generation != g.Current.Generation {
		for i, old := range g.Previous {
			if old.Generation == report.Generation {
				next, delta := old.advance(report.Counts)
				if next != old.Counts {
					g.Previous = slices.Clone(g.Previous)
					g.Previous[i].Counts = next
				}
				return g, delta
			}
		}
		if g.Current != (Watermark{}) {
			g.Previous = append(slices.Clone(g.Previous), g.Current)
		}
		g.Current = Watermark{Generation: report.Generation}
	}
	next, delta := g.Current.advance(report.Counts)
	g.Current.Counts = next
	return g, delta
}
