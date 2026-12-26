# counterledger

**Add up counters from many machines per minute, hour, day and month, and get the
right totals even when reports arrive twice, late or out of order.**

A machine reports "12 more", the reply gets lost, and it reports again. Now the
total is wrong by 12. Here a machine reports how much it has counted so far in
the day, and the receiver keeps the highest value, so repeating a report changes
nothing.

Use it when

- edge servers, meters or shop tills count something, such as traffic or sales,
  and one place needs totals per customer and day;
- the totals decide about money or quotas, so counting twice is not acceptable;
- connections fail and reports wait for hours before they get through.

It is not a metrics system: it has no gauges, histograms or queries beyond "this
series, this range". It is not needed when one process does all the counting;
add the numbers in your database.

What sets it apart:

- A report can come any number of times and in any order.
- Days follow the time zone you give them, with 23 or 25 hours if need be.
- Old data moves on step by step: days into months, and the marks that recognize
  repeated reports are dropped once you close a period.
- The rules are separate from the storage. Yours implements a few small
  interfaces; an in-memory store for tests and small sets is included.

```sh
go get github.com/djylb/counterledger
```

Requires Go 1.27 and nothing but the standard library.

## Example

A producer counts and sends a batch. Here it arrives twice.

```go
producer := counterledger.NewSampler[string](counterledger.SamplerConfig{Source: 3, Generation: 1})
at := time.Unix(125, 0)
if err := producer.Add("line A", counterledger.Counts{In: 12}, at); err != nil {
	panic(err)
}
batch := producer.Flush(0)
```

```go
var store counterledger.Memory[string]
var ledger counterledger.Ledger[string]
err := store.Update(func(tx counterledger.Tx[string]) error {
	result, err := ledger.Apply(tx, append(batch, batch...))
	fmt.Println(result.Applied, result.Replayed) // 1 1
	return err
})
```

```go
err = store.View(func(r counterledger.Reader[string]) error {
	days, readErr := ledger.Range(r, "line A", counterledger.Day, 0, 86400)
	if readErr == nil {
		fmt.Println(days[0].In) // 12
	}
	return readErr
})
```

## Good to know

- Give every producer its own `Source` and every restart a new `Generation`.
  Resend saved reports with the generation they were made in.
- Commit before you acknowledge. The producer keeps a batch until then, or sends
  a `Snapshot` instead.
- `Seal` closes the past for good: reports that end at or before the cutoff are
  refused from then on. Call it again until it removes less than a full chunk.
- `Memory` copies its content on every update. Use a database for large sets;
  the package documentation says which indexes it needs.
- `Range` returns no entry for a time without reports. A reported zero does get
  one in the minute and hour buckets.

See the [API reference](https://pkg.go.dev/github.com/djylb/counterledger) for the
rest.

## License

[Apache-2.0](LICENSE)
