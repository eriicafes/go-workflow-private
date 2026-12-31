package localworld

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// storageWorld returns a prepared World that delivers nothing.
func storageWorld(t *testing.T, config Config) *World {
	t.Helper()
	return queueWorld(t, config, func(context.Context, delivery) (worlds.QueueHandlerResult, error) {
		return worlds.QueueHandlerResult{}, nil
	})
}

// startedRun creates a run and starts it.
func startedRun(t *testing.T, world *World) worlds.RunID {
	t.Helper()
	runID := worlds.NewRunID()
	if _, err := world.EventsCreateRun(context.Background(), worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "storage"}); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	return runID
}

func appendEvent(t *testing.T, world *World, runID worlds.RunID, eventType worlds.EventType, correlationID string, data any) worlds.EventResult {
	t.Helper()
	result, err := world.EventsCreate(context.Background(), worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: eventType, CorrelationID: correlationID, Data: marshalData(data)}})
	if err != nil {
		t.Fatalf("%s %s: %v", eventType, correlationID, err)
	}
	return result
}

// claimToken appends a hook_created for token to the run.
func claimToken(world *World, runID worlds.RunID, hookID, token string, created protocol.HookCreatedData, params worlds.EventsCreateInput) (worlds.EventResult, error) {
	created.Token = token
	data, _ := protocol.Marshal(created)
	params.RunID, params.Event = runID, worlds.EventsCreateRequest{EventType: worlds.EventTypeHookCreated, CorrelationID: hookID, Data: data}
	return world.EventsCreate(context.Background(), params)
}

// scalar returns the single value query selects from the World's database.
func scalar[T any](t *testing.T, world *World, query string, args ...any) T {
	t.Helper()
	var value T
	if err := world.db.read.QueryRowContext(context.Background(), query, args...).Scan(&value); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return value
}

// TestWaitRowsAreKeyedByCorrelationID checks a wait's row is keyed by its
// correlation ID, while its doc holds the wait ID that also names the run.
func TestWaitRowsAreKeyedByCorrelationID(t *testing.T) {
	t.Parallel()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	resumeAt := protocol.Timestamp(time.Now().Add(time.Hour).UnixMilli())
	appendEvent(t, world, runID, worlds.EventTypeWaitCreated, "wait_a", protocol.WaitCreatedData{ResumeAt: resumeAt})
	if key := scalar[string](t, world, "SELECT wait_id FROM waits WHERE run_id = ?", string(runID)); key != "wait_a" {
		t.Fatalf("wait_id = %q, want the correlation ID", key)
	}
	doc := scalar[string](t, world, "SELECT doc FROM waits WHERE run_id = ?", string(runID))
	if !strings.Contains(doc, `"`+string(runID)+`-wait_a"`) {
		t.Fatalf("wait doc = %s, want its wait ID", doc)
	}
	// Completing the wait, in band as the run's orchestrator does, updates
	// the same row.
	completed := worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeWaitCompleted, CorrelationID: "wait_a"}, InBand: true, ExpectedSeqInBand: new(seqInBand(t, world, runID))}
	if _, err := world.EventsCreate(context.Background(), completed); err != nil {
		t.Fatal(err)
	}
	if count := scalar[int](t, world, "SELECT count(*) FROM waits WHERE run_id = ?", string(runID)); count != 1 {
		t.Fatalf("wait rows = %d", count)
	}
}

// TestEventPagesEndAtTheByteCap checks a page of a run's events ends early,
// with more to read, once it holds the cap of stored bytes, and always holds
// one event.
func TestEventPagesEndAtTheByteCap(t *testing.T) {
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	step := func(id string, size int) {
		data, _ := protocol.Marshal(protocol.StepCreatedData{StepName: "sized", Input: []byte(strings.Repeat("x", size))})
		appendEvent(t, world, runID, worlds.EventTypeStepCreated, id, data)
	}
	for _, id := range []string{"step_a", "step_b", "step_c", "step_d", "step_e"} {
		step(id, 200)
	}
	step("step_large", 2000)
	appendEvent(t, world, runID, worlds.EventTypeStepStarted, "step_large", nil)

	previous := maxEventPageBytes
	maxEventPageBytes = 600
	defer func() { maxEventPageBytes = previous }()

	for _, order := range []worlds.SortOrder{worlds.SortOrderAscending, worlds.SortOrderDescending} {
		var slots []int
		var sizes []int
		cursor := ""
		for {
			page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID, Pagination: worlds.PaginationOptions{Cursor: cursor, SortOrder: order}})
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Data) == 0 {
				t.Fatalf("%s: empty page after %v", order, slots)
			}
			for _, event := range page.Data {
				if event.CorrelationID == "step_large" && event.EventType == worlds.EventTypeStepCreated && len(page.Data) != 1 {
					t.Fatalf("%s: the event over the cap shares a page of %d", order, len(page.Data))
				}
				slots = append(slots, eventSlot(event))
			}
			sizes = append(sizes, len(page.Data))
			if !page.HasMore {
				break
			}
			cursor = page.Cursor
		}
		want := []int{1, 2, 3, 4, 5, 6, 7, 8, 9}
		if order == worlds.SortOrderDescending {
			want = []int{9, 8, 7, 6, 5, 4, 3, 2, 1}
		}
		if len(slots) != len(want) {
			t.Fatalf("%s: slots = %v", order, slots)
		}
		for index := range want {
			if slots[index] != want[index] {
				t.Fatalf("%s: slots = %v", order, slots)
			}
		}
		if len(sizes) < 4 {
			t.Fatalf("%s: pages of %v, want the cap to split them", order, sizes)
		}
	}
	// A correlation ID's events are capped the same way.
	maxEventPageBytes = 1
	page, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "step_large"})
	if err != nil || len(page.Data) != 1 || !page.HasMore || page.Data[0].EventType != worlds.EventTypeStepCreated {
		t.Fatalf("capped correlated page = %#v err=%v", page, err)
	}
	next, err := world.EventsListByCorrelationID(ctx, worlds.EventsListByCorrelationIDInput{RunID: runID, CorrelationID: "step_large", Pagination: worlds.PaginationOptions{Cursor: page.Cursor}})
	if err != nil || len(next.Data) != 1 || next.HasMore || next.Data[0].EventType != worlds.EventTypeStepStarted {
		t.Fatalf("second correlated page = %#v err=%v", next, err)
	}
	// Under the cap the log is one page.
	maxEventPageBytes = previous
	whole, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil || len(whole.Data) != 9 || whole.HasMore {
		t.Fatalf("uncapped page = %d events more=%v err=%v", len(whole.Data), whole.HasMore, err)
	}
}

// waitData is the data of a wait_created due long after any test ends.
var waitData = marshalData(protocol.WaitCreatedData{ResumeAt: protocol.Timestamp(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).UnixMilli())})

// jsonView returns event Data in JSON, its keys sorted.
func jsonView(t *testing.T, data []byte) string {
	t.Helper()
	var value any
	if err := protocol.Unmarshal(data, &value); err != nil {
		t.Fatal(err)
	}
	text, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(text)
}

// TestStepEventsLeaveTheRunDocument checks the events of a step move only
// the counters of their run's row, as the Workflow SDK writes them, and that
// the document a run's own event writes is the same after them.
func TestStepEventsLeaveTheRunDocument(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := worlds.NewRunID()
	create := worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "storage", Input: []byte("input <&> bytes"), Attributes: map[string]string{"b": "2", "a": "1"}}
	if _, err := world.EventsCreateRun(ctx, create); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeRunStarted, "", nil)
	const query = "SELECT doc FROM runs WHERE run_id = ?"
	stored := scalar[string](t, world, query, string(runID))
	run, err := decodeRun([]byte(stored))
	if err != nil {
		t.Fatal(err)
	}
	if rewritten, err := encodeRun(run); err != nil || string(rewritten) != stored {
		t.Fatalf("the run's document is written again as %s, want %s (%v)", rewritten, stored, err)
	}

	// A field the World does not know shows whether the document is written.
	marked := strings.TrimSuffix(stored, "}") + `,"marker":true}`
	if err := world.write(ctx, func(s *store) error {
		return s.exec("UPDATE runs SET doc = ? WHERE run_id = ?", marked, string(runID))
	}); err != nil {
		t.Fatal(err)
	}
	// An in-band event moves the run's in-band count, and the others only its
	// event count.
	before := seqInBand(t, world, runID)
	created := worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeStepCreated, CorrelationID: "step", Data: marshalData(protocol.StepCreatedData{StepName: "s"})}, InBand: true, ExpectedSeqInBand: &before}
	if _, err := world.EventsCreate(ctx, created); err != nil {
		t.Fatal(err)
	}
	appendEvent(t, world, runID, worlds.EventTypeStepStarted, "step", nil)
	appendEvent(t, world, runID, worlds.EventTypeStepCompleted, "step", nil)
	if doc := scalar[string](t, world, query, string(runID)); doc != marked {
		t.Fatalf("after a step's events the run's document is %s, want %s", doc, marked)
	}
	events, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
	if err != nil || len(events.Data) != 5 || events.Snapshot.Seq != 5 || events.Snapshot.SeqInBand != before+1 {
		t.Fatalf("events = %d snapshot = %+v err = %v, want 5 events, one of them in band", len(events.Data), events.Snapshot, err)
	}

	appendEvent(t, world, runID, worlds.EventTypeRunCompleted, "", nil)
	if doc := scalar[string](t, world, query, string(runID)); strings.Contains(doc, "marker") || !strings.Contains(doc, `"status":"completed"`) {
		t.Fatalf("a finished run's document is %s", doc)
	}
}

// TestReadsOfARunsColumns checks a wait for a run's end and a page of its
// events read the run's columns, not its document.
func TestReadsOfARunsColumns(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	world := storageWorld(t, Config{})
	runID := startedRun(t, world)
	setRun := func(status worlds.Status, doc string) {
		if err := world.write(ctx, func(s *store) error {
			return s.exec("UPDATE runs SET status = ?, doc = ? WHERE run_id = ?", string(status), doc, string(runID))
		}); err != nil {
			t.Fatal(err)
		}
	}
	doc := scalar[string](t, world, "SELECT doc FROM runs WHERE run_id = ?", string(runID))
	setRun(worlds.StatusRunning, "unreadable")
	if page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID}); err != nil || page.Snapshot.Seq != 2 {
		t.Fatalf("snapshot = %+v err = %v", page.Snapshot, err)
	}
	type result struct {
		run worlds.Run
		err error
	}
	ended := make(chan result, 1)
	go func() {
		run, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: runID, Timeout: 30 * time.Second})
		ended <- result{run, err}
	}()
	select {
	case got := <-ended:
		t.Fatalf("the wait ended with %+v, %v", got.run, got.err)
	case <-time.After(100 * time.Millisecond):
	}
	setRun(worlds.StatusCompleted, strings.Replace(doc, `"status":"running"`, `"status":"completed"`, 1))
	if got := <-ended; got.err != nil || got.run.Status != worlds.StatusCompleted {
		t.Fatalf("the wait ended with %+v, %v", got.run, got.err)
	}
	for _, missing := range []worlds.RunID{"wrun_missing", "../unsafe"} {
		_, want := world.RunsGet(ctx, worlds.RunsGetInput{RunID: missing})
		if _, err := world.RunsWaitForTerminalStatus(ctx, worlds.RunsWaitForTerminalStatusInput{RunID: missing}); err == nil || err.Error() != want.Error() {
			t.Errorf("a wait for run %q = %v, want %v", missing, err, want)
		}
	}
}
