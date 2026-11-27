package counterledger_test

import (
	"fmt"
	"time"

	"github.com/djylb/counterledger"
)

func Example() {
	producer := counterledger.NewSampler[string](counterledger.SamplerConfig{Source: 3, Generation: 1})
	at := time.Unix(125, 0)
	if err := producer.Add("line A", counterledger.Counts{In: 12}, at); err != nil {
		panic(err)
	}
	batch := producer.Flush(0)
	var store counterledger.Memory[string]
	var ledger counterledger.Ledger[string]
	err := store.Update(func(tx counterledger.Tx[string]) error {
		result, err := ledger.Apply(tx, append(batch, batch...))
		fmt.Println(result.Applied, result.Replayed)
		return err
	})
	if err != nil {
		panic(err)
	}
	err = store.View(func(r counterledger.Reader[string]) error {
		days, readErr := ledger.Range(r, "line A", counterledger.Day, 0, 86400)
		if readErr == nil {
			fmt.Println(days[0].In)
		}
		return readErr
	})
	if err != nil {
		panic(err)
	}
	err = store.Update(func(tx counterledger.Tx[string]) error {
		n, sealErr := ledger.Seal(tx, 86400)
		if sealErr != nil {
			return sealErr
		}
		moved, archiveErr := ledger.ArchiveDay(tx, counterledger.ArchiveRequest[string]{
			Key: "line A", Source: 3, DayStart: 0, MonthStart: 0, MonthEnd: 31 * 86400,
		})
		fmt.Println(n, moved)
		return archiveErr
	})
	if err != nil {
		panic(err)
	}
	// Output:
	// 1 1
	// 12
	// 1 true
}

func ExampleSampler_AddWithin() {
	var s counterledger.Sampler[int]
	policy := counterledger.Window{Calendar: "UTC", DayStart: 0, DayEnd: 86400, Start: 125, End: 300, Grain: counterledger.Minute}
	if err := s.AddWithin(17, counterledger.Counts{Events: 1}, time.Unix(130, 0), policy); err != nil {
		panic(err)
	}
	r := s.Snapshot(0)[0]
	fmt.Println(r.Start, r.End, r.Events)
	// Output:
	// 125 180 1
}
