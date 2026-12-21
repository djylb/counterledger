# counterledger

Merge cumulative reports from independent producers into queryable time buckets. A delayed report can advance one counter even after a newer report has advanced another. Replaying a batch after a lost acknowledgement leaves the totals unchanged.

## Minimal example

```go
package main

import (
	"fmt"
	"time"

	"github.com/djylb/counterledger"
)

func main() {
	s := counterledger.NewSampler[string](counterledger.SamplerConfig{Source: 4, Generation: 19})
	if err := s.Add("press A", counterledger.Counts{In: 12}, time.Unix(125, 0)); err != nil {
		panic(err)
	}

	var db counterledger.Memory[string]
	var ledger counterledger.Ledger[string]
	records := s.Flush(0)
	if err := db.Update(func(tx counterledger.Tx[string]) error {
		_, err := ledger.Apply(tx, records)
		return err
	}); err != nil {
		panic(err)
	}
	if err := db.View(func(r counterledger.Reader[string]) error {
		buckets, err := ledger.Range(r, "press A", counterledger.Day, 0, 86400)
		if err == nil {
			fmt.Println(buckets[0].In) // 12
		}
		return err
	}); err != nil {
		panic(err)
	}
}
```

## Sampling and replay

- Use any comparable series key with stable equality. Assign each producer a distinct source and each restart a fresh generation. Both are opaque numbers. Segment numbering belongs to the sampler. Keep the same generation when resending saved records.
- `Sampler.Add` books a delta into a UTC day. `AddWithin` accepts explicit civil day boundaries, a calendar identifier, policy bounds and a grain. Observation instants are `time.Time`; stored boundaries, fences and cutoffs use `counterledger.Unix`, a nonnegative count of seconds since the Unix epoch (`UnixOf` and `Unix.Time` convert). Windows are half-open. The sampler clips fine intervals to UTC minutes or hours. Supply the actual civil boundaries for short or long local days and freeze calendar rules when constructing reports.
- `Flush(cutoff)` emits changed cumulative values. `Snapshot(cutoff)` includes all retained values, including unflushed changes. Both return owned slices. Keep a batch until acknowledged or resend a snapshot. Both methods permanently drop intervals ending at or before the supplied cutoff. A decreasing cutoff cannot reopen them. The sampler has no timer, goroutine or close operation.
- `Record.Coalesce` combines pending reports of one identity with identical bounds. For streams with a single daily row shared across restarts, `Generations.Advance` maintains an immutable set of generation watermarks and returns the increment.
- `Ledger.Apply` takes the independent maxima of the two directional counts and the event count. It adds increments with saturation. Sequence numbers are informational. The `Result` distinguishes applied records, replays, late reports behind the fence (`Late`), invalid intervals and attempts to redefine an identity. The first report freezes the window, including a report with all counts zero.

## Projections and retention

A nonzero increment updates the daily bucket for its series and source. Hour samples also open an hour bucket. Minute samples open both an hour and a minute. A zero fine observation creates a measured zero in those bins. `Ledger.Range` selects bucket **starts** in `[from, to)`, returns ordered totals across sources, and omits missing bins. Contributions with the same daily start merge first within each source. The bucket keeps the latest end and clears the calendar name if the ruleset names disagree. `Range` applies the same rules across sources.

`Ledger.Seal(tx, cutoff)` stores a monotone fence, then deletes expired watermarks. `Ledger.Chunk` bounds deletions per transaction (default 512). Repeat while a full chunk is removed. `Ledger.Expire` optionally supplies per-grain end cutoffs, clamped to the fence. The default retains projections. `AcceptAfter` may narrow the acceptance window between maintenance runs. Applying with an earlier temporary cutoff never overrides a durable seal.

`Ledger.ArchiveDay(tx, ArchiveRequest{...})` moves one sealed daily bucket, named by key, source and `DayStart`, into the civil month `[MonthStart, MonthEnd)`. A day still open to late reports returns `ErrUnsealed`. Supply its original month boundaries, including when the calendar has since changed. The debit and credit share a transaction, so retrying after commit finds the day absent. When producers can report different end times for the same daily row, seal through the latest admissible end before archiving. Archive days before enabling their deletion policy.

## Storage and concurrency

`Memory[K]` provides a zero-value, concurrent reference store for small datasets. Updates clone its maps for rollback. Persistent or large stores implement `ApplyTx[K]`, `SealTx`, `ArchiveTx[K]` and `Reader[K]` over their own transactional backend. A writer must see its earlier writes, serialize against competing writers, and roll back **all** writes when the callback returns an error. Persist and restore the fence, marks and buckets together. Only use transaction handles inside their callbacks.

Index marks by `(key, source, generation, segment)` and by interval end. Index buckets by `(key, grain, start, source)` and by `(grain, end)`. Both `ApplyTx.AddBucket` and `ArchiveTx.AddBucket` must insert missing rows and atomically merge existing rows. Add each counter with saturation using `Counts.Add` or `SaturatingAdd`, keep `max(existing.End, incoming.End)`, and keep `Calendar` only if both values agree. Once cleared, the name stays empty. Update the end index in the same transaction so a bucket cannot expire or be archived while a contribution is still unsealed.

Read range results from one consistent snapshot. Commit before acknowledging or publishing the result of any mutation. The package uses the standard library and takes all times from the caller.
