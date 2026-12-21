package counterledger

import (
	"cmp"
	"maps"
	"slices"
	"sync"
)

type bucketKey[K comparable] struct {
	key    K
	start  Unix
	source uint64
	grain  Grain
}

type state[K comparable] struct {
	marks   map[ID[K]]Record[K]
	buckets map[bucketKey[K]]Bucket[K]
	seal    Unix
}

// Memory is an in-process transactional store suitable for small ledgers.
// Its zero value is ready to use. Updates copy the state for rollback.
// Do not copy a Memory after first use.
type Memory[K comparable] struct {
	mu    sync.RWMutex
	state state[K]
}

// Update serializes writers and commits only if fn returns nil. Use tx
// only during fn. Callbacks must not reenter the store.
func (m *Memory[K]) Update(fn func(Tx[K]) error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := state[K]{maps.Clone(m.state.marks), maps.Clone(m.state.buckets), m.state.seal}
	if s.marks == nil {
		s.marks = make(map[ID[K]]Record[K])
		s.buckets = make(map[bucketKey[K]]Bucket[K])
	}
	if err := fn(&s); err != nil {
		return err
	}
	m.state = s
	return nil
}

// View runs fn against a consistent snapshot without holding the store lock.
// The reader is scoped to fn.
func (m *Memory[K]) View(fn func(Reader[K]) error) error {
	m.mu.RLock()
	snapshot := m.state.buckets
	m.mu.RUnlock()
	// Update clones the maps before writing, so this map remains immutable.
	return fn(memoryReader[K]{snapshot})
}

type memoryReader[K comparable] struct {
	buckets map[bucketKey[K]]Bucket[K]
}

func (r memoryReader[K]) Visit(key K, grain Grain, from, to Unix, yield func(Bucket[K])) error {
	var rows []Bucket[K]
	for _, b := range r.buckets {
		if b.Key == key && b.Grain == grain && b.Start >= from && b.Start < to {
			rows = append(rows, b)
		}
	}
	slices.SortFunc(rows, func(a, b Bucket[K]) int { return cmp.Compare(a.Start, b.Start) })
	for _, b := range rows {
		yield(b)
	}
	return nil
}

func (s *state[K]) SealedThrough() (Unix, error)  { return s.seal, nil }
func (s *state[K]) SetSealedThrough(c Unix) error { s.seal = c; return nil }
func (s *state[K]) Mark(id ID[K]) (Window, Counts, bool, error) {
	r, ok := s.marks[id]
	return r.Window, r.Counts, ok, nil
}
func (s *state[K]) PutMark(r Record[K]) error { s.marks[r.ID] = r; return nil }
func (s *state[K]) AddBucket(b Bucket[K]) error {
	k := bucketKey[K]{b.Key, b.Start, b.Source, b.Grain}
	if old, ok := s.buckets[k]; ok {
		old.Counts = old.Add(b.Counts)
		old.End = max(old.End, b.End)
		if old.Calendar != b.Calendar {
			old.Calendar = ""
		}
		b = old
	}
	s.buckets[k] = b
	return nil
}
func (s *state[K]) TakeDay(key K, source uint64, start Unix) (Bucket[K], bool, error) {
	k := bucketKey[K]{key, start, source, Day}
	b, ok := s.buckets[k]
	delete(s.buckets, k)
	return b, ok, nil
}

func (s *state[K]) DeleteMarks(end Unix, limit int) (int, error) {
	n := 0
	for k, r := range s.marks {
		if n == limit {
			break
		}
		if r.End <= end {
			delete(s.marks, k)
			n++
		}
	}
	return n, nil
}
func (s *state[K]) DeleteBuckets(g Grain, end Unix, limit int) (int, error) {
	n := 0
	for k, b := range s.buckets {
		if n == limit {
			break
		}
		if b.Grain == g && b.End <= end {
			delete(s.buckets, k)
			n++
		}
	}
	return n, nil
}
