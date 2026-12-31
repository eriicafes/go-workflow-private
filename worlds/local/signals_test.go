package localworld

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// TestWritesWakeTheWaitersOfWhatTheyChange makes random writes of every kind
// and checks each wakes the waiters of all it changed in the database, before
// it returns, and none of a run and a stream it does not name.
func TestWritesWakeTheWaitersOfWhatTheyChange(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{RecoverActiveRuns: new(false)})
	// With no poll, only the World's own writes wake a waiter.
	world.signals.polling = true
	seed := rand.Uint64()
	random := rand.New(rand.NewPCG(seed, 0))
	effective := map[string]int{}
	for round := range 6 {
		idle := startedRun(t, world)
		unrelated := []subject{{runEnd, string(idle)}, {runEvents, string(idle)}, {streamChunks, streamOf(idle, 0)}}
		var runs []worlds.RunID
		for index := range 4 {
			runID := worlds.NewRunID()
			retention := map[string]string{}
			if index%2 == 0 {
				retention[worlds.RetentionAttribute] = "0"
			}
			if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "storage", Input: []byte("input"), Attributes: retention, AllowReservedAttributes: true}); err != nil {
				t.Fatal(err)
			}
			runs = append(runs, runID)
		}
		for step := range 120 {
			runID := runs[random.IntN(len(runs))]
			name, write := randomWrite(random, step > 60)
			clear := step == 119
			if clear {
				name, write = "clear", func(ctx context.Context, world *World, _ worlds.RunID) error { return world.Clear(ctx) }
			}
			before := contents(t, world)
			subjects := slices.Clone(unrelated)
			for _, run := range runs {
				subjects = append(subjects, subject{runEnd, string(run)}, subject{runEvents, string(run)}, subject{streamChunks, streamOf(run, 0)}, subject{streamChunks, streamOf(run, 1)})
			}
			woken := map[subject]bool{}
			waits := map[subject]<-chan struct{}{}
			var releases []func()
			for _, on := range subjects {
				changed, release := world.signals.wait(on)
				waits[on] = changed
				releases = append(releases, release)
			}
			err := write(ctx, world, runID)
			for on, changed := range waits {
				select {
				case <-changed:
					woken[on] = true
				default:
				}
			}
			for _, release := range releases {
				release()
			}
			after := contents(t, world)
			for _, on := range subjects {
				if before[on] != after[on] {
					effective[name]++
					if !woken[on] {
						t.Fatalf("seed %d, round %d, step %d: %s (err %v) changed %v and did not wake its waiters:\n%s\n%s", seed, round, step, name, err, on, before[on], after[on])
					}
				}
			}
			for _, on := range unrelated {
				if woken[on] && !clear {
					t.Fatalf("seed %d: %s of %s woke the waiters of %v", seed, name, runID, on)
				}
			}
		}
	}
	for name := range writes {
		if effective[name] == 0 && name != "snapshot" {
			t.Errorf("seed %d: no %s changed what a waiter reads", seed, name)
		}
	}
	if effective["clear"] == 0 {
		t.Error("Clear changed nothing")
	}
	if len(world.signals.changes) != 0 {
		t.Errorf("%d subjects kept without a waiter", len(world.signals.changes))
	}
}

// TestWaitersMissNoChange checks that waiters beside random concurrent
// writers, some of them cancelled, get all that a reader of the database
// finds in the end: with one World that has no poll, and with two on one directory, which see each other's by the poll.
func TestWaitersMissNoChange(t *testing.T) {
	t.Parallel()
	for count, name := range []string{"one World", "two Worlds"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			dir := t.TempDir()
			var opened []*World
			for range count + 1 {
				opened = append(opened, storageWorld(t, Config{DataDir: dir, RecoverActiveRuns: new(false)}))
			}
			opened[0].signals.polling = len(opened) == 1
			var runs []worlds.RunID
			for range 6 {
				runs = append(runs, startedRun(t, opened[0]))
			}
			type feed struct {
				world *World
				run   worlds.RunID
				mu    sync.Mutex
				ids   []worlds.EventID
			}
			var feeds []*feed
			var readers sync.WaitGroup
			for _, world := range opened {
				for _, run := range runs {
					fed := &feed{world: world, run: run}
					feeds = append(feeds, fed)
					defer world.EventsSubscribe(ctx, run, 0, func(event worlds.Event) {
						fed.mu.Lock()
						defer fed.mu.Unlock()
						fed.ids = append(fed.ids, event.EventID)
					}, func(err error) { t.Errorf("feed of %s: %v", run, err) })()
					readers.Go(func() {
						if ended, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: run, Timeout: time.Hour}); err != nil || !ended.Status.Terminal() {
							t.Errorf("wait for %s = %s, %v", run, ended.Status, err)
						}
					})
					for index := range 2 {
						readers.Go(func() {
							input := worlds.StreamsGetChunksInput{RunID: run, Name: streamOf(run, index), Wait: time.Hour}
							read := 0
							for {
								page, err := world.StreamsGetChunks(ctx, input)
								if err != nil {
									t.Errorf("read %s after %d chunks: %v", input.Name, read, err)
									return
								}
								read += len(page.Data)
								if input.Cursor = page.Cursor; page.Done && !page.HasMore {
									break
								}
							}
							if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: run, Name: input.Name}); err != nil || info.TailIndex+1 != read {
								t.Errorf("read %d chunks of %s, which has %d (%v)", read, input.Name, info.TailIndex+1, err)
							}
						})
					}
				}
			}
			var writers sync.WaitGroup
			for range 6 {
				random := rand.New(rand.NewPCG(rand.Uint64(), 0))
				writers.Go(func() {
					for range 80 {
						_, write := randomWrite(random, false)
						writeCtx, cancel := ctx, func() {}
						if random.IntN(5) == 0 {
							writeCtx, cancel = context.WithTimeout(ctx, time.Duration(random.IntN(2000))*time.Microsecond)
						}
						// A refused or cancelled write is as good as any.
						_ = write(writeCtx, opened[random.IntN(len(opened))], runs[random.IntN(len(runs))])
						cancel()
					}
				})
			}
			writers.Wait()
			for _, run := range runs {
				for index := range 2 {
					if err := opened[0].StreamsClose(ctx, worlds.StreamsCloseInput{RunID: run, Name: streamOf(run, index)}); err != nil {
						t.Fatal(err)
					}
				}
				appendEvent(t, opened[0], run, worlds.EventTypeRunCancelled, "", nil)
			}
			readers.Wait()
			for _, fed := range feeds {
				var want []worlds.EventID
				for slot := 1; slot <= scalar[int](t, fed.world, "SELECT max(seq) FROM events WHERE run_id = ?", string(fed.run)); slot++ {
					want = append(want, worlds.EventIDForSlot(uint64(slot)))
				}
				for {
					fed.mu.Lock()
					got := slices.Clone(fed.ids)
					fed.mu.Unlock()
					if slices.Equal(got, want) {
						break
					}
					if ctx.Err() != nil {
						t.Fatalf("feed of %s got %d events of %d", fed.run, len(got), len(want))
					}
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
}

// TestChangedElsewhere checks that the poll's check tells the commits of
// another connection pool from the World's own, also when a cancelled write
// replaced the connection it writes on, and reports a change it cannot tell
// while the World is writing.
func TestChangedElsewhere(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	world, other := storageWorld(t, Config{DataDir: dir}), storageWorld(t, Config{DataDir: dir})
	write := func(world *World) {
		t.Helper()
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: "s", Chunk: []byte("x")}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(when string, want bool) {
		t.Helper()
		if got := world.db.changedElsewhere(ctx); got != want {
			t.Fatalf("changed elsewhere %s = %v, want %v", when, got, want)
		}
	}
	// The other World may have written as it opened.
	world.db.changedElsewhere(ctx)
	expect("with no write", false)
	write(world)
	expect("after a write of its own", false)
	world.db.maintain(ctx)
	expect("after a vacuum of its own", false)
	write(other)
	expect("after another's", true)
	expect("after it was reported", false)
	write(other)
	write(world)
	expect("after another's and one of its own", true)

	conn, err := world.db.write.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	write(other)
	expect("while the World writes", true)
	// The database drops a connection reported bad, as one whose query was
	// interrupted is.
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
	write(other)
	expect("on a new connection", true)
	expect("once more", false)
}

// TestCloseAndClearWakeWaiters checks waiters return when the World closes
// and when their run is deleted, and that the poll ends once nothing waits.
func TestCloseAndClearWakeWaiters(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	world := storageWorld(t, Config{})
	for _, end := range []struct {
		run  func() error
		want error
	}{
		{func() error { return world.Clear(ctx) }, worlds.ErrRunNotFound},
		{world.Close, ErrClosed},
	} {
		runID := startedRun(t, world)
		waited := make(chan error, 1)
		go func() {
			_, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: runID, Timeout: time.Hour})
			waited <- err
		}()
		for polling(world) != true {
			time.Sleep(time.Millisecond)
		}
		if err := end.run(); err != nil {
			t.Fatal(err)
		}
		if err := <-waited; !errors.Is(err, end.want) {
			t.Fatalf("wait = %v, want %v", err, end.want)
		}
		if end.want == ErrClosed {
			break
		}
		for polling(world) {
			if ctx.Err() != nil {
				t.Fatal("the poll goes on with nothing waiting")
			}
			time.Sleep(time.Millisecond)
		}
	}
	changed, release := world.signals.wait(subject{runEnd, string(runA)})
	defer release()
	select {
	case <-changed:
	default:
		t.Fatal("a wait on a closed World does not return")
	}
}

// polling reports whether the World polls for other processes' commits.
func polling(world *World) bool {
	world.signals.mu.Lock()
	defer world.signals.mu.Unlock()
	return world.signals.polling
}

// contents returns what a waiter reads of each subject in the database.
func contents(t *testing.T, world *World) map[subject]string {
	t.Helper()
	contents := map[subject]string{}
	for kind, query := range map[subjectKind]string{
		runEnd:       "SELECT run_id, CASE WHEN status IN ('pending', 'running') THEN 'live' ELSE 'ended' END FROM runs",
		runEvents:    "SELECT run_id, seq || doc FROM events ORDER BY run_id, seq",
		streamChunks: "SELECT name, idx || ':' || eof || ':' || coalesce(hex(data), '') FROM stream_chunks ORDER BY name, idx",
	} {
		rows, err := world.db.read.Query(query)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id, value string
			if err := rows.Scan(&id, &value); err != nil {
				t.Fatal(err)
			}
			contents[subject{kind, id}] += value + "\n"
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			t.Fatal(err)
		}
	}
	return contents
}

// streamOf names the run's stream index.
func streamOf(runID worlds.RunID, index int) string { return fmt.Sprintf("%s-%d", runID, index) }

// randomWrite returns a random write and its name, one that ends a run or
// deletes its data only when ending.
func randomWrite(random *rand.Rand, ending bool) (string, func(context.Context, *World, worlds.RunID) error) {
	names := []string{}
	for name := range writes {
		if ending || !strings.HasPrefix(name, "end") {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	name := names[random.IntN(len(names))]
	n, other := random.IntN(3), random.IntN(2)
	return name, func(ctx context.Context, world *World, runID worlds.RunID) error {
		return writes[name](ctx, world, runID, n, other)
	}
}

// writes are the ways to write to a World, each given two small numbers to
// vary it by. Many are refused, which writes nothing or records the refusal.
var writes = map[string]func(ctx context.Context, world *World, runID worlds.RunID, n, m int) error{
	"start": func(ctx context.Context, world *World, runID worlds.RunID, _, _ int) error {
		return create(ctx, world, runID, worlds.EventTypeRunStarted, "", nil)
	},
	"step": func(ctx context.Context, world *World, runID worlds.RunID, n, _ int) error {
		return create(ctx, world, runID, worlds.EventTypeStepCreated, nextCall("step"), protocol.StepCreatedData{StepName: "s", Input: []byte("in")})
	},
	"step result": func(ctx context.Context, world *World, runID worlds.RunID, n, m int) error {
		id := fmt.Sprintf("step_%d", n)
		return errors.Join(
			create(ctx, world, runID, worlds.EventTypeStepCreated, id, protocol.StepCreatedData{StepName: "s", Input: []byte("in")}),
			create(ctx, world, runID, worlds.EventTypeStepStarted, id, nil),
			create(ctx, world, runID, worlds.EventTypeStepCompleted, id, protocol.StepResultData{Result: []byte("out")}))
	},
	"batch": func(ctx context.Context, world *World, runID worlds.RunID, _, _ int) error {
		event := func() worlds.EventsCreateRequest {
			return worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: nextCall("step"), Data: marshalData(protocol.StepCreatedData{StepName: "s"})}
		}
		_, err := world.EventsCreateBatch(ctx, worlds.EventsCreateBatchInput{RunID: runID, Events: []worlds.EventsCreateRequest{event(), event()}})
		return err
	},
	"hook": func(ctx context.Context, world *World, runID worlds.RunID, n, m int) error {
		return create(ctx, world, runID, worlds.EventTypeHookCreated, nextCall("hook"), protocol.HookCreatedData{Token: fmt.Sprint("token", n), Force: m == 0})
	},
	"rate": func(ctx context.Context, world *World, runID worlds.RunID, n, _ int) error {
		return call(ctx, world, runID, newRateCall(map[string]any{"key": fmt.Sprint("rate", n), "periodMs": 1000}))
	},
	"lock": func(ctx context.Context, world *World, runID worlds.RunID, n, _ int) error {
		return call(ctx, world, runID, newLockCall(fmt.Sprint("lock", n), 1, time.Hour))
	},
	"attributes": func(ctx context.Context, world *World, runID worlds.RunID, n, _ int) error {
		value := fmt.Sprint(n)
		_, err := world.RunsSetAttributes(ctx, worlds.RunsSetAttributesInput{RunID: runID, Changes: []worlds.AttributeChange{{Key: "k", Value: &value}}})
		return err
	},
	"stream write": func(ctx context.Context, world *World, runID worlds.RunID, n, m int) error {
		return world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: streamOf(runID, m), Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c")}[:n]})
	},
	"stream session": func(ctx context.Context, world *World, runID worlds.RunID, n, m int) error {
		session, err := world.StreamsCreateWriteSession(ctx, worlds.StreamsCreateWriteSessionInput{RunID: runID, Name: streamOf(runID, m), WriterID: nextCall("wrtr")})
		if err != nil {
			return err
		}
		for range 2 {
			if _, err := session.(worlds.StreamWriteDeduper).WriteDedupe(ctx, 0, [][]byte{[]byte("d")}); err != nil {
				return err
			}
		}
		return nil
	},
	"snapshot": func(ctx context.Context, world *World, runID worlds.RunID, _, m int) error {
		if m == 0 {
			return world.SnapshotsDelete(ctx, worlds.SnapshotsDeleteInput{RunID: runID})
		}
		return world.SnapshotsSave(ctx, worlds.SnapshotsSaveInput{RunID: runID, Snapshot: worlds.Snapshot{}})
	},
	"end stream": func(ctx context.Context, world *World, runID worlds.RunID, _, m int) error {
		return world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: streamOf(runID, m)})
	},
	"end run": func(ctx context.Context, world *World, runID worlds.RunID, n, _ int) error {
		if n == 0 {
			return create(ctx, world, runID, worlds.EventTypeRunCompleted, "", protocol.RunCompletedData{})
		}
		return create(ctx, world, runID, worlds.EventTypeRunCancelled, "", nil)
	},
	"end data": func(ctx context.Context, world *World, runID worlds.RunID, _, _ int) error {
		_, err := world.RunsDeleteDataMany(ctx, worlds.RunsDeleteDataManyInput{RunIDs: []worlds.RunID{runID}})
		return err
	},
}

// create appends an event to the run.
func create(ctx context.Context, world *World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) error {
	_, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: marshalData(data)}})
	return err
}

// call writes the event in band, at the run's position when it is read.
func call(ctx context.Context, world *World, runID worlds.RunID, event worlds.EventsCreateRequest) error {
	page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Limit: 1}})
	if err != nil {
		return err
	}
	_, err = world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: event, InBand: true, ExpectedSeqInBand: &page.Snapshot.SeqInBand})
	return err
}
