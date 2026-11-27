package counterledger

import (
	"math"
	"sync"
	"time"
)

type slot[K comparable] struct {
	key    K
	window Window
}

type sample[K comparable] struct {
	record Record[K]
	dirty  bool
}

// Sampler accumulates deltas into replayable records. Its zero value uses
// source and generation zero. Methods are concurrent-safe. Do not copy it
// after first use. It has no background tasks or resources to close.
type Sampler[K comparable] struct {
	mu                                 sync.Mutex
	source, generation, next, sequence uint64
	sealed                             Unix
	rows                               map[slot[K]]*sample[K]
	expiry                             map[Unix][]slot[K]
	dirty                              []*sample[K]
}

// SamplerConfig identifies the producer whose records a Sampler emits.
type SamplerConfig struct {
	// Source is an opaque producer number.
	Source uint64
	// Generation is an opaque number that must change whenever the producer
	// restarts its segment numbering.
	Generation uint64
}

// NewSampler binds a sampler to a producer and generation.
func NewSampler[K comparable](c SamplerConfig) *Sampler[K] {
	return &Sampler[K]{source: c.Source, generation: c.Generation}
}

// Add samples the UTC day containing at. A zero delta records an observation.
func (s *Sampler[K]) Add(key K, delta Counts, at time.Time) error {
	const day = Unix(24 * time.Hour / time.Second)
	start := UnixOf(at) / day * day
	if start > math.MaxInt64-day {
		return ErrWindow
	}
	return s.AddWithin(key, delta, at, Window{Calendar: "UTC", DayStart: start, DayEnd: start + day, Start: start, End: start + day})
}

// AddWithin samples inside the supplied day and policy bounds, clipping to
// the selected grain. Changing a boundary produces a distinct segment.
func (s *Sampler[K]) AddWithin(key K, delta Counts, at time.Time, policy Window) error {
	w, ok := policy.Clip(at)
	if !ok {
		return ErrWindow
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if w.End <= s.sealed {
		return ErrSealed
	}
	k := slot[K]{key, w}
	row := s.rows[k]
	if row == nil {
		if s.next == math.MaxUint64 {
			return ErrExhausted
		}
		if s.rows == nil {
			s.rows = make(map[slot[K]]*sample[K])
			s.expiry = make(map[Unix][]slot[K])
		}
		s.next++
		row = &sample[K]{record: Record[K]{ID: ID[K]{key, s.source, s.generation, s.next}, Window: w}}
		s.rows[k] = row
		s.expiry[w.End] = append(s.expiry[w.End], k)
	}
	row.record.Counts = row.record.Add(delta)
	if !row.dirty {
		row.dirty = true
		s.dirty = append(s.dirty, row)
	}
	return nil
}

// expire advances a monotone fence. Snapshots also release expired dirty
// entries even if the caller never drains them with Flush.
func (s *Sampler[K]) expire(cutoff Unix) {
	if cutoff <= s.sealed {
		return
	}
	s.sealed = cutoff
	expiredDirty := false
	for end, keys := range s.expiry {
		if end > cutoff {
			continue
		}
		for _, k := range keys {
			row := s.rows[k]
			expiredDirty = expiredDirty || row.dirty
			row.dirty = false
			delete(s.rows, k)
		}
		delete(s.expiry, end)
	}
	if len(s.rows) == 0 {
		// Release the backing storage after the last retained window expires.
		s.rows, s.expiry, s.dirty = nil, nil, nil
		return
	}
	if expiredDirty {
		keep := s.dirty[:0]
		for _, row := range s.dirty {
			if row.dirty {
				keep = append(keep, row)
			}
		}
		clear(s.dirty[len(keep):])
		s.dirty = keep
	}
}

// Flush returns changed cumulative records in first-dirty order. Intervals
// ending at or before cutoff are permanently discarded. Pass zero to retain all.
func (s *Sampler[K]) Flush(cutoff Unix) []Record[K] {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(cutoff)
	if len(s.dirty) == 0 {
		return nil
	}
	s.sequence = SaturatingAdd(s.sequence, 1)
	out := make([]Record[K], 0, len(s.dirty))
	for _, r := range s.dirty {
		r.record.Sequence = s.sequence
		out = append(out, r.record)
		r.dirty = false
	}
	clear(s.dirty)
	s.dirty = s.dirty[:0]
	return out
}

// Snapshot returns all retained cumulative records in unspecified order,
// including unflushed samples. It advances the same cutoff as Flush.
func (s *Sampler[K]) Snapshot(cutoff Unix) []Record[K] {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(cutoff)
	out := make([]Record[K], 0, len(s.rows))
	for _, r := range s.rows {
		out = append(out, r.record)
	}
	return out
}
