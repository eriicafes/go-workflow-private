package awsworld

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

func TestCursor(t *testing.T) {
	cursor := encodeCursor(map[string]string{"pk": "RUN#a", "sk": "META"})
	key, err := cursorKey(cursor)
	if err != nil || read(key, "pk") != "RUN#a" || read(key, "sk") != "META" {
		t.Fatalf("key = %v err=%v", key, err)
	}
	if key, err := cursorKey(""); err != nil || key != nil {
		t.Fatalf("empty cursor = %v err=%v", key, err)
	}
	if _, err := cursorKey("not a cursor!"); err == nil {
		t.Fatal("invalid cursor accepted")
	}
}

func TestSortedPage(t *testing.T) {
	values := []string{"a", "b", "c", "d", "e"}
	identity := func(value string) string { return value }
	var seen []string
	pagination := worlds.PaginationOptions{Limit: 2}
	for {
		page, err := sortedPage(append([]string(nil), values...), identity, pagination)
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, page.Data...)
		if !page.HasMore {
			// The last page's cursor resumes after it.
			if after, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Limit: 2, Cursor: page.Cursor}); err != nil || len(after.Data) != 0 {
				t.Fatalf("page after the last = %+v err = %v", after, err)
			}
			break
		}
		pagination.Cursor = page.Cursor
	}
	if len(seen) != 5 || seen[4] != "e" {
		t.Fatalf("ascending = %v", seen)
	}
	desc, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Limit: 2, SortOrder: worlds.SortOrderDescending})
	if err != nil || desc.Data[0] != "e" || !desc.HasMore {
		t.Fatalf("descending = %#v err=%v", desc, err)
	}
	next, err := sortedPage(append([]string(nil), values...), identity, worlds.PaginationOptions{Cursor: desc.Cursor, SortOrder: worlds.SortOrderDescending})
	if err != nil || len(next.Data) != 3 || next.Data[0] != "c" || next.HasMore {
		t.Fatalf("descending rest = %#v err=%v", next, err)
	}
}

// A page read through an index holds the next Limit matches in order, its
// HasMore says whether another match follows, and its cursor resumes after its
// last one, whatever the filters let through and wherever DynamoDB ends a page.
func TestIndexPagesHoldTheNextMatches(t *testing.T) {
	ctx := context.Background()
	statuses := []worlds.Status{worlds.StatusCompleted, worlds.StatusFailed, worlds.StatusRunning}
	for seed := range uint64(2000) {
		random := rand.New(rand.NewPCG(seed, 1))
		table := &indexTable{pageRows: 1 + random.IntN(400)}
		world := testWorld(t, table, &fakeSQS{}, nil)
		query := runsIndex("", nil)
		if random.IntN(4) > 0 {
			query.status = statuses[:1+random.IntN(2)]
		}
		var match func(map[string]ddb.AttributeValue) bool
		if random.IntN(3) == 0 {
			match = func(item map[string]ddb.AttributeValue) bool { return read(item, "match") == "yes" }
		}
		pagination := worlds.PaginationOptions{Limit: random.IntN(60), SortOrder: worlds.SortOrderAscending}
		if random.IntN(2) == 0 {
			pagination.SortOrder = worlds.SortOrderDescending
		}
		statusRate, matchRate := random.Float64(), random.Float64()
		var want []string
		for index := range random.IntN(600) {
			id := fmt.Sprintf("wrun_%04d", index)
			indexed, current, matches := worlds.StatusRunning, worlds.StatusRunning, "no"
			if random.Float64() < statusRate*statusRate {
				indexed = statuses[random.IntN(3)]
			}
			if current = indexed; random.IntN(20) == 0 {
				// The index lags behind the table.
				current = statuses[random.IntN(3)]
			}
			if random.Float64() < matchRate*matchRate {
				matches = "yes"
			}
			deleted := random.IntN(30) == 0
			table.add(id, indexed, current, matches, deleted)
			if !deleted && (query.status == nil || slices.Contains(query.status, indexed) && slices.Contains(query.status, current)) && (match == nil || matches == "yes") {
				want = append(want, id)
			}
		}
		if pagination.SortOrder == worlds.SortOrderDescending {
			slices.Reverse(want)
		}
		for {
			items, cursor, more, err := world.indexPage(ctx, query, pagination, match)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, item := range items {
				got = append(got, read(item, "runId"))
			}
			count := len(want)
			if pagination.Limit > 0 {
				count = min(count, pagination.Limit)
			}
			if !slices.Equal(got, want[:count]) || more != (len(want) > count) || (cursor != "") != more {
				t.Fatalf("seed %d: page = %v, more = %v, cursor = %q; want %v of %v", seed, got, more, cursor, want[:count], want)
			}
			if want = want[count:]; !more {
				break
			}
			pagination.Cursor = cursor
		}
	}
}

// A filter that matches few runs reads the index in few requests. One that
// matches often reads no more index rows and table items than the page needs.
func TestIndexPagesReadWhatTheirFiltersNeed(t *testing.T) {
	const runs = 20_000
	for _, test := range []struct {
		name                           string
		every, limit                   int
		attribute                      bool
		stale                          int
		maxRequests, maxRows, maxItems int
	}{
		{"every run matches", 1, 20, false, 0, 2, 21, 21},
		{"one of two matches", 2, 20, false, 0, 6, 63, 21},
		{"one of ten matches", 10, 20, false, 0, 12, 420, 21},
		{"few match", 4000, 20, false, 0, 16, runs, 5},
		{"one of ten matches by attribute", 10, 20, true, 0, 12, 420, 420},
		{"a large page", 3, 1000, false, 0, 16, 5000, 1001},
		{"runs the index still lists as matching", 1, 20, false, 1000, 30, 2000, 2000},
	} {
		table := &indexTable{pageRows: 7000}
		for index := range runs {
			status, matches := worlds.StatusCompleted, "no"
			if index%test.every == test.every-1 {
				status, matches = worlds.StatusFailed, "yes"
			}
			current := status
			if index < test.stale {
				status, current = worlds.StatusFailed, worlds.StatusCompleted
			}
			table.add(fmt.Sprintf("wrun_%05d", index), status, current, matches, false)
		}
		query, match := runsIndex("", []worlds.Status{worlds.StatusFailed}), (func(map[string]ddb.AttributeValue) bool)(nil)
		if test.attribute {
			query, match = runsIndex("", nil), func(item map[string]ddb.AttributeValue) bool { return read(item, "match") == "yes" }
		}
		world := testWorld(t, table, &fakeSQS{}, nil)
		items, _, more, err := world.indexPage(context.Background(), query, worlds.PaginationOptions{Limit: test.limit}, match)
		if want := min(test.limit, runs/test.every); err != nil || len(items) != want || more != (runs/test.every > want) {
			t.Fatalf("%s: %d items, more = %v, err = %v", test.name, len(items), more, err)
		}
		if table.requests > test.maxRequests || table.rows > test.maxRows || table.items > test.maxItems {
			t.Errorf("%s: %d requests, %d rows, %d items; want at most %d, %d and %d", test.name, table.requests, table.rows, table.items, test.maxRequests, test.maxRows, test.maxItems)
		}
	}
}

func TestBackoff(t *testing.T) {
	for attempt := range 40 {
		delay := backoff(attempt, 5*time.Millisecond, 250*time.Millisecond)
		if delay < 2*time.Millisecond || delay > 250*time.Millisecond {
			t.Fatalf("attempt %d delay = %v", attempt, delay)
		}
	}
}

func TestEventsReportTheRunsEventCeiling(t *testing.T) {
	for _, test := range []struct {
		env  string
		want int
	}{{"", worlds.DefaultMaxEventsPerRun}, {"100", 100}} {
		t.Setenv("WORKFLOW_MAX_EVENTS", test.env)
		ctx := context.Background()
		client := dynamoClient(t)
		world := dynamoWorld(t, client, newTable(t, client))
		runID := worlds.NewRunID()
		created, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "wf"})
		if err != nil || created.MaxEvents == nil || *created.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_created = %+v err = %v, want MaxEvents %d", test.env, created, err, test.want)
		}
		started, err := world.EventsCreate(ctx, worlds.EventsCreateInput{RunID: runID, Event: worlds.EventsCreateRequest{EventType: worlds.EventTypeRunStarted}})
		if err != nil || started.MaxEvents == nil || *started.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: run_started MaxEvents = %v err = %v, want %d", test.env, started.MaxEvents, err, test.want)
		}
		page, err := world.EventsList(ctx, worlds.EventsListInput{RunID: runID})
		if err != nil || page.MaxEvents == nil || *page.MaxEvents != test.want {
			t.Fatalf("WORKFLOW_MAX_EVENTS %q: page MaxEvents = %v err = %v, want %d", test.env, page.MaxEvents, err, test.want)
		}
		missing, err := world.EventsList(ctx, worlds.EventsListInput{RunID: worlds.NewRunID()})
		if err != nil || missing.MaxEvents != nil {
			t.Fatalf("missing run's page MaxEvents = %v err = %v, want none", missing.MaxEvents, err)
		}
	}
}

func TestPayloadsAreReadFromEvents(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	store := func(item map[string]ddb.AttributeValue) { dynamo.items[itemID(item)] = item }
	event := func(slot uint64, eventType worlds.EventType, correlationID string, data any) {
		encoded, _ := protocol.Marshal(data)
		store(eventItem(worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(slot), EventType: eventType, CorrelationID: correlationID, Data: encoded, CreatedAt: now}, slot))
	}
	event(1, worlds.EventTypeRunCreated, "", protocol.RunCreatedData{WorkflowName: "flow", Input: []byte(`"in"`)})
	event(2, worlds.EventTypeStepCreated, "step_a", protocol.StepCreatedData{StepName: "a", Input: []byte(`"step in"`)})
	event(3, worlds.EventTypeStepRetrying, "step_a", protocol.StepResultData{Error: []byte(`"retry"`)})
	event(4, worlds.EventTypeHookCreated, "hook_a", protocol.HookCreatedData{Token: "tok", Metadata: []byte(`"meta"`)})
	event(5, worlds.EventTypeRunFailed, "", protocol.RunFailedData{Error: []byte(`"boom"`)})
	store(runItem(runView{Run: worlds.Run{RunID: "wrun_1", WorkflowName: "flow", Status: worlds.StatusFailed, CreatedAt: now, UpdatedAt: now}, eventCount: 5, resultEventID: worlds.EventIDForSlot(5)}))
	store(stepItem(stepView{Step: worlds.Step{RunID: "wrun_1", StepID: "step_a", Status: worlds.StatusPending, CreatedAt: now, UpdatedAt: now}, createdEventID: worlds.EventIDForSlot(2), errorEventID: worlds.EventIDForSlot(3)}))
	// The run finished, so its hook is readable while its token retention
	// lasts.
	retained := now.Add(time.Hour)
	hook, err := hookItem(worlds.Hook{RunID: "wrun_1", HookID: "hook_a", Token: "tok", TokenRetentionUntil: &retained, CreatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	setString(hook, "createdEventId", string(worlds.EventIDForSlot(4)))
	store(hook)

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1"})
	if err != nil || string(run.Input) != `"in"` || run.Output != nil || string(run.Error) != `"boom"` {
		t.Fatalf("run = %q %q %q err=%v", run.Input, run.Output, run.Error, err)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1", ResolveData: worlds.ResolveDataNone}); err != nil || run.Input != nil || string(run.Error) != `"boom"` {
		t.Fatalf("unresolved run = %q %q err=%v", run.Input, run.Error, err)
	}
	step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_a"})
	if err != nil || string(step.Input) != `"step in"` || step.Output != nil || string(step.Error) != `"retry"` {
		t.Fatalf("step = %q %q %q err=%v", step.Input, step.Output, step.Error, err)
	}
	if step, err := world.StepsGet(ctx, worlds.StepsGetInput{RunID: "wrun_1", StepID: "step_a", ResolveData: worlds.ResolveDataNone}); err != nil || step.Input != nil || string(step.Error) != `"retry"` {
		t.Fatalf("unresolved step = %q %q err=%v", step.Input, step.Error, err)
	}
	got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a"})
	if err != nil || string(got.Metadata) != `"meta"` {
		t.Fatalf("hook metadata = %q err=%v", got.Metadata, err)
	}
	// Without data, the hook's run is read for its availability and no
	// event is.
	calls := dynamo.batchCalls
	if got, err := world.HooksGet(ctx, worlds.HooksGetInput{HookID: "hook_a", ResolveData: worlds.ResolveDataNone}); err != nil || got.Metadata != nil || dynamo.batchCalls != calls+1 {
		t.Fatalf("unresolved hook metadata = %q err=%v, batch reads %d", got.Metadata, err, dynamo.batchCalls-calls)
	}
}

func TestCompletedPayloadsSkippedWithoutData(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	output, _ := protocol.Marshal(protocol.RunCompletedData{Output: []byte(`"out"`)})
	event := eventItem(worlds.Event{RunID: "wrun_1", EventID: worlds.EventIDForSlot(2), EventType: worlds.EventTypeRunCompleted, Data: output, CreatedAt: now}, 2)
	dynamo.items[itemID(event)] = event
	item := runItem(runView{Run: worlds.Run{RunID: "wrun_1", Status: worlds.StatusCompleted, CreatedAt: now, UpdatedAt: now}, eventCount: 2, resultEventID: worlds.EventIDForSlot(2)})
	dynamo.items[itemID(item)] = item

	run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1", ResolveData: worlds.ResolveDataNone})
	if err != nil || run.Output != nil || run.Error != nil || dynamo.batchCalls != 0 {
		t.Fatalf("run = %q %q err=%v batch calls=%d", run.Output, run.Error, err, dynamo.batchCalls)
	}
	if run, err := world.RunsGet(ctx, worlds.RunsGetInput{RunID: "wrun_1"}); err != nil || string(run.Output) != `"out"` || run.Error != nil {
		t.Fatalf("resolved run = %q %q err=%v", run.Output, run.Error, err)
	}
}

func TestRunsGetManyReadsInBatches(t *testing.T) {
	ctx := context.Background()
	dynamo := newFakeDynamo()
	world := testWorld(t, dynamo, &fakeSQS{}, nil)
	now := time.Now().UTC()
	var ids []worlds.RunID
	for index := range 150 {
		id := worlds.RunID(fmt.Sprintf("wrun_%d", index))
		ids = append(ids, id)
		input, _ := protocol.Marshal(protocol.RunCreatedData{WorkflowName: "flow", Input: fmt.Appendf(nil, "%d", index)})
		event := eventItem(worlds.Event{RunID: id, EventID: worlds.EventIDForSlot(1), EventType: worlds.EventTypeRunCreated, Data: input, CreatedAt: now}, 1)
		run := runItem(runView{Run: worlds.Run{RunID: id, WorkflowName: "flow", Status: worlds.StatusPending, CreatedAt: now, UpdatedAt: now}, eventCount: 1})
		dynamo.items[itemID(event)], dynamo.items[itemID(run)] = event, run
	}
	ids = append(ids, "wrun_missing", ids[0])
	runs, err := world.RunsGetMany(ctx, worlds.RunsGetManyInput{RunIDs: ids})
	if err != nil || len(runs) != len(ids) {
		t.Fatalf("runs = %d err=%v, want %d", len(runs), err, len(ids))
	}
	for index, id := range ids {
		if id == "wrun_missing" {
			if runs[index] != nil {
				t.Fatalf("missing run = %+v", runs[index])
			}
			continue
		}
		if want := strings.TrimPrefix(string(id), "wrun_"); runs[index] == nil || runs[index].RunID != id || string(runs[index].Input) != want {
			t.Fatalf("run %d = %+v, want %s with input %s", index, runs[index], id, want)
		}
	}
	if runs[151] == runs[0] {
		t.Fatal("a run asked for twice is one copy")
	}
	// Two batches of runs, then two of their events.
	if dynamo.batchCalls != 4 {
		t.Fatalf("batch reads = %d, want 4", dynamo.batchCalls)
	}
	if runs, err := world.RunsGetMany(ctx, worlds.RunsGetManyInput{RunIDs: ids[:2], ResolveData: worlds.ResolveDataNone}); err != nil || runs[1].Input != nil || dynamo.batchCalls != 5 {
		t.Fatalf("unresolved runs = %+v err=%v batch reads = %d", runs, err, dynamo.batchCalls)
	}
}

// indexTable is a table of runs in creation order, read through the list
// index. The index holds each run's indexed status, and the table its current
// item.
type indexTable struct {
	dynamoAPI
	index   []map[string]ddb.AttributeValue
	current map[string]map[string]ddb.AttributeValue
	// pageRows is the most rows a Query reads, as DynamoDB's 1 MB limit
	// bounds them.
	pageRows int
	// requests counts the requests made, rows the index rows read and items
	// the items read from the table.
	requests, rows, items int
}

func (t *indexTable) add(id string, indexed, current worlds.Status, match string, deleted bool) {
	row := merge(runKey(id), map[string]ddb.AttributeValue{"list_pk": avs("RUNS"), "list_sk": avs(id), "status": avs(string(indexed))})
	t.index = append(t.index, row)
	if deleted {
		return
	}
	if t.current == nil {
		t.current = map[string]map[string]ddb.AttributeValue{}
	}
	t.current[itemID(row)] = merge(row, map[string]ddb.AttributeValue{"runId": avs(id), "status": avs(string(current)), "match": avs(match)})
}

// Query reads rows from after its start key up to its Limit, and then applies
// the status filter. It answers with the last row it read unless it found the
// end of the index.
func (t *indexTable) Query(_ context.Context, input *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	t.requests++
	step, next := 1, 0
	if !*input.ScanIndexForward {
		step, next = -1, len(t.index)-1
	}
	if input.ExclusiveStartKey != nil {
		position, _ := slices.BinarySearchFunc(t.index, read(input.ExclusiveStartKey, "list_sk"), func(row map[string]ddb.AttributeValue, id string) int {
			return strings.Compare(read(row, "list_sk"), id)
		})
		next = position + step
	}
	limit := t.pageRows
	if input.Limit != nil {
		limit = min(limit, int(*input.Limit))
	}
	output := &dynamodb.QueryOutput{}
	for ; next >= 0 && next < len(t.index); next += step {
		row := t.index[next]
		output.ScannedCount++
		wanted := input.FilterExpression == nil
		for name, value := range input.ExpressionAttributeValues {
			wanted = wanted || strings.HasPrefix(name, ":status") && read(row, "status") == value.(*ddb.AttributeValueMemberS).Value
		}
		if wanted {
			output.Items = append(output.Items, row)
		}
		if int(output.ScannedCount) == limit {
			output.LastEvaluatedKey = row
			break
		}
	}
	t.rows += int(output.ScannedCount)
	return output, nil
}

func (t *indexTable) BatchGetItem(_ context.Context, input *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	t.requests++
	output := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]ddb.AttributeValue{}}
	for table, request := range input.RequestItems {
		if len(request.Keys) == 0 || len(request.Keys) > maxBatchGet {
			return nil, fmt.Errorf("fake: %d keys", len(request.Keys))
		}
		t.items += len(request.Keys)
		for _, key := range request.Keys {
			if item := t.current[itemID(key)]; item != nil {
				output.Responses[table] = append(output.Responses[table], item)
			}
		}
	}
	return output, nil
}
