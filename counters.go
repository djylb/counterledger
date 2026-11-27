// Package counterledger samples cumulative counters and merges replayable
// reports into an atomic, time-bucketed ledger.
package counterledger

import (
	"math"
	"slices"
)

// Counts are two directional quantities and an event count.
type Counts struct{ In, Out, Events uint64 }

// Sum adds unsigned quantities, saturating at MaxUint64.
func Sum(a, b uint64) uint64 {
	if math.MaxUint64-a < b {
		return math.MaxUint64
	}
	return a + b
}

// Add returns the component-wise saturating sum.
func (c Counts) Add(d Counts) Counts {
	return Counts{Sum(c.In, d.In), Sum(c.Out, d.Out), Sum(c.Events, d.Events)}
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
