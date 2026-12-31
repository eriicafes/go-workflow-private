package awsworld

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/eriicafes/go-workflow/worlds"
)

// The queue takes a message due any time ahead with Scheduler, so waits hop
// as the Workflow SDK's do, and caps the hops at SQS's longest delay
// without it.
func TestFeaturesReportTheQueueContract(t *testing.T) {
	without := testWorld(t, newFakeDynamo(), &fakeSQS{}, nil).Features()
	if without.MaxQueueDelayMs != uint64(maxSQSDelay.Milliseconds()) {
		t.Fatalf("features without Scheduler = %+v", without)
	}
	with := testWorld(t, newFakeDynamo(), &fakeSQS{}, newFakeScheduler()).Features()
	if with.MaxQueueDelayMs != 0 {
		t.Fatalf("features with Scheduler = %+v", with)
	}
}

// A delivery due beyond SQS's longest delay, up to an hour, is accepted
// without Scheduler: it is sent with that delay, and each early arrival
// sends it again until it is due.
func TestQueueHoldsALongDelayWithoutScheduler(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)
	later := time.Now().Add(time.Hour)
	result, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: time.Until(later)}))
	if err != nil {
		t.Fatal(err)
	}
	sent := queue.sent()
	if len(sent) != 1 || sent[0].DelaySeconds != int32(maxSQSDelay/time.Second) {
		t.Fatalf("sent = %d messages, first delayed %ds, want one delayed %ds", len(sent), sent[0].DelaySeconds, int32(maxSQSDelay/time.Second))
	}
	executor := &recordingExecutor{}
	response, err := Flow(world, executor)(ctx, events.SQSEvent{Records: []events.SQSMessage{sqsRecord(t, result.MessageID, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: time.Until(later)}))}})
	if err != nil || len(response.BatchItemFailures) != 0 {
		t.Fatalf("early arrival: response = %+v, err = %v", response, err)
	}
	if len(executor.metas) != 0 {
		t.Fatal("an early arrival was executed")
	}
	if sent := queue.sent(); len(sent) != 2 || sent[1].DelaySeconds != int32(maxSQSDelay/time.Second) {
		t.Fatalf("early arrival re-sent %d messages, want one more delayed %ds", len(queue.sent())-1, int32(maxSQSDelay/time.Second))
	}
}

// A delivery due more than an hour ahead is refused without Scheduler, with
// an error the runtime fails the run with, and nothing is stored or sent.
func TestQueueRefusesADeliveryBeyondAnHourWithoutScheduler(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)
	_, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: maxSQSOnlyDelay + time.Second}))
	if !errors.Is(err, worlds.ErrQueueDelayUnsupported) || err.Error() != "workflow/aws: a delivery due more than 1h ahead requires Config.Scheduler" {
		t.Fatalf("err = %v, want the refusal of a delivery due beyond an hour", err)
	}
	if sent := queue.sent(); len(sent) != 0 {
		t.Fatalf("sent %d messages, want none", len(sent))
	}
	// A wait's hop is refused when its wait is due beyond the hour, and
	// accepted when it is due within it.
	hop := func(resumeAt time.Time) worlds.QueueInput {
		hopAt := time.Now().Add(maxSQSDelay)
		return testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_hop", WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_1", ResumeAt: &resumeAt, HopAt: &hopAt}}, worlds.QueueOptions{Delay: maxSQSDelay})
	}
	if _, err := world.Queue(ctx, hop(time.Now().Add(2*time.Hour))); !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("hop of a wait due in 2h: err = %v, want the refusal", err)
	}
	if _, err := world.Queue(ctx, hop(time.Now().Add(50*time.Minute))); err != nil {
		t.Fatalf("hop of a wait due in 50m: %v", err)
	}
	if err := world.queueRunTask(ctx, "expire-wrun_later", "expire", "wrun_later", "wf", world.now().Add(2*time.Hour)); !errors.Is(err, errDueBeyondSQS) {
		t.Fatalf("run task due in 2h: err = %v, want the refusal", err)
	}
	if err := world.queueRunTask(ctx, "expire-wrun_soon", "expire", "wrun_soon", "wf", world.now().Add(time.Hour)); err != nil {
		t.Fatalf("run task due in 1h: %v", err)
	}

	scheduled := testWorld(t, newFakeDynamo(), &fakeSQS{}, newFakeScheduler())
	if _, err := scheduled.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_later"}, worlds.QueueOptions{Delay: 48 * time.Hour})); err != nil {
		t.Fatalf("with Scheduler: %v", err)
	}
}

func TestQueueDeduplicatesByIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	world := testWorld(t, dynamo, queue, nil)

	first, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil {
		t.Fatal(err)
	}
	again, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil {
		t.Fatal(err)
	}
	if again.MessageID != first.MessageID || len(queue.sent()) != 1 {
		t.Fatalf("repeat = %s, first %s, %d sends; want the first message once", again.MessageID, first.MessageID, len(queue.sent()))
	}
	other, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_b"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || other.MessageID == first.MessageID {
		t.Fatalf("another run's key = %s, %v; want its own message", other.MessageID, err)
	}
	for range 2 {
		if _, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{})); err != nil {
			t.Fatal(err)
		}
	}
	if len(queue.sent()) != 4 {
		t.Fatalf("%d sends, want deliveries without a key sent every time", len(queue.sent()))
	}

	// Once the first message is acknowledged, its key queues a new one.
	if err := world.deleteQueueRecord(ctx, first.MessageID); err != nil {
		t.Fatal(err)
	}
	next, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || next.MessageID == first.MessageID || !dynamo.has(next.MessageID) {
		t.Fatalf("key after acknowledgement = %s, %v; want a new message", next.MessageID, err)
	}
	if read(dynamo.items[itemID(dedupeKey("wrun_a", "key"))], "messageId") != next.MessageID {
		t.Fatal("the new message does not hold the key")
	}

	// A claim past its window is taken over even while its message lives.
	dynamo.items[itemID(dedupeKey("wrun_a", "key"))]["dedupeUntil"] = avn(time.Now().Add(-time.Second).UnixMilli())
	late, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || late.MessageID == next.MessageID {
		t.Fatalf("key past its window = %s, %v; want a new message", late.MessageID, err)
	}
}

func TestQueueReleasesTheKeyWhenPublishingFails(t *testing.T) {
	ctx := context.Background()
	dynamo, queue := newFakeDynamo(), &fakeSQS{err: errors.New("sqs down")}
	world := testWorld(t, dynamo, queue, nil)
	if _, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"})); err == nil {
		t.Fatal("queue succeeded while SQS failed")
	}
	if dynamo.count() != 0 {
		t.Fatalf("a failed publish left %d items", dynamo.count())
	}
	queue.err = nil
	result, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a"}, worlds.QueueOptions{IdempotencyKey: "key"}))
	if err != nil || !dynamo.has(result.MessageID) || len(queue.sent()) != 1 {
		t.Fatalf("retry = %+v, %v", result, err)
	}
}

// A batch is sent in SQS batches within SQS's limits, and its results are in
// the order of its items, whatever happens to each.
func TestQueueBatchSendsInBatches(t *testing.T) {
	ctx := context.Background()
	dynamo, queue, schedules := newFakeDynamo(), &fakeSQS{}, newFakeScheduler()
	world := testWorld(t, dynamo, queue, schedules)
	held, err := world.Queue(ctx, testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_a", StepID: "held"}, worlds.QueueOptions{IdempotencyKey: "held"}))
	if err != nil {
		t.Fatal(err)
	}
	var items []worlds.QueueBatchItem
	add := func(step string, opts worlds.QueueOptions) int {
		items = append(items, worlds.QueueBatchItem{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_a", StepID: worlds.StepID(step)}}, Opts: opts})
		return len(items) - 1
	}
	for index := range 12 {
		add(fmt.Sprintf("step_%d", index), worlds.QueueOptions{IdempotencyKey: fmt.Sprint(index), Delay: time.Duration(index) * time.Second})
	}
	repeat := add("step_0", worlds.QueueOptions{IdempotencyKey: "0"})
	taken := add("held", worlds.QueueOptions{IdempotencyKey: "held"})
	later := add("later", worlds.QueueOptions{Delay: time.Hour})
	large := add("large", worlds.QueueOptions{})
	items[large].Message.WorkflowInvoke.CompleteWaits = []string{strings.Repeat("x", maxSQSBatchBytes-100)}
	last := add("last", worlds.QueueOptions{})

	results, err := world.QueueBatch(ctx, worlds.QueueBatchInput{QueueName: worlds.WorkflowQueueName("wf"), Items: items})
	if err != nil || len(results) != len(items) {
		t.Fatalf("%d results, %v; want %d", len(results), err, len(items))
	}
	for index, result := range results {
		if result.Err != nil {
			t.Fatalf("item %d: %v", index, result.Err)
		}
		record, found, err := world.queueRecord(ctx, result.MessageID)
		if err != nil || !found || record.message.WorkflowInvoke.StepID != items[index].Message.WorkflowInvoke.StepID {
			t.Fatalf("item %d: record = %+v, %v, %v", index, record.message.WorkflowInvoke, found, err)
		}
	}
	if results[repeat].MessageID != results[0].MessageID || results[taken].MessageID != held.MessageID {
		t.Fatal("an item whose key is held did not return the holder's message")
	}
	if schedules.schedules[scheduleName(results[later].MessageID)] == nil || schedules.count() != 1 {
		t.Fatal("the message due in an hour is not scheduled")
	}
	// Twelve steps, the large message and the last one, after the held one.
	delays := map[string]int32{}
	for _, message := range queue.sent()[1:] {
		var body queueMessage
		if err := json.Unmarshal([]byte(awsv2.ToString(message.MessageBody)), &body); err != nil {
			t.Fatal(err)
		}
		delays[body.ID] = message.DelaySeconds
	}
	if len(queue.sent()) != 15 || len(delays) != 14 || delays[results[7].MessageID] != 7 || delays[results[last].MessageID] != 0 {
		t.Fatalf("%d sends, delays %v", len(queue.sent()), delays)
	}
	slices.Sort(queue.batches)
	if !slices.Equal(queue.batches, []int{2, 10}) {
		t.Fatalf("SQS batches of %v, want 10 and 2", queue.batches)
	}
}

// Queueing a batch leaves what queueing its items one after another does,
// with each item's outcome in its result.
func TestQueueBatchMatchesQueue(t *testing.T) {
	ctx := context.Background()
	refused := errors.New("refused")
	for seed := range uint64(500) {
		random := rand.New(rand.NewPCG(seed, 1))
		var schedules, eachSchedules *fakeScheduler
		if random.IntN(2) == 0 {
			schedules, eachSchedules = newFakeScheduler(), newFakeScheduler()
		}
		dynamo, queue := newFakeDynamo(), &fakeSQS{}
		eachDynamo, eachQueue := newFakeDynamo(), &fakeSQS{}
		world, each := testWorld(t, dynamo, queue, schedules), testWorld(t, eachDynamo, eachQueue, eachSchedules)
		// SQS refuses the steps whose name says so, and Scheduler or SQS
		// SQS refuses the steps whose name says so, and every message in some
		// batches.
		failing := func(input string) error {
			if strings.Contains(input, "refused") {
				return refused
			}
			return nil
		}
		queue.fail, eachQueue.fail = failing, failing
		// A batch may refuse a message that a send alone takes.
		queue.refuse = func(body string) bool { return failing(body) != nil || strings.Contains(body, "flaky") }
		if random.IntN(10) == 0 {
			queue.err, eachQueue.err = refused, refused
		}
		input := worlds.QueueBatchInput{QueueName: worlds.WorkflowQueueName("wf")}
		for range random.IntN(40) {
			step := []string{"step", "refused", "flaky"}[random.IntN(3)] + fmt.Sprint(random.IntN(30))
			opts := worlds.QueueOptions{Delay: []time.Duration{0, 0, time.Minute, 30 * time.Minute, 2 * time.Hour}[random.IntN(5)]}
			if random.IntN(3) > 0 {
				opts.IdempotencyKey = step
			}
			input.Items = append(input.Items, worlds.QueueBatchItem{Message: worlds.QueuePayload{WorkflowInvoke: &worlds.WorkflowInvokePayload{RunID: "wrun_a", StepID: worlds.StepID(step)}}, Opts: opts})
		}
		results, err := world.QueueBatch(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		want := worlds.QueueEach(ctx, each.Queue, input)
		if len(results) != len(want) {
			t.Fatalf("seed %d: %d results, want %d", seed, len(results), len(want))
		}
		for index := range want {
			if fmt.Sprint(results[index].Err) != fmt.Sprint(want[index].Err) || results[index].Retryable != want[index].Retryable {
				t.Fatalf("seed %d item %d: %+v, want %+v", seed, index, results[index], want[index])
			}
			// The same items share a message.
			for other := range index {
				if (results[index].MessageID == results[other].MessageID) != (want[index].MessageID == want[other].MessageID) {
					t.Fatalf("seed %d: items %d and %d share a message: %t", seed, other, index, results[index].MessageID == results[other].MessageID)
				}
			}
		}
		if len(queue.sent()) != len(eachQueue.sent()) || dynamo.count() != eachDynamo.count() || schedules != nil && schedules.count() != eachSchedules.count() {
			t.Fatalf("seed %d: %d sends and %d items, want %d and %d", seed, len(queue.sent()), dynamo.count(), len(eachQueue.sent()), eachDynamo.count())
		}
	}
}

// A batch whose context ends stores nothing more and reports every item.
func TestQueueBatchStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dynamo, queue := newFakeDynamo(), &fakeSQS{}
	results, err := testWorld(t, dynamo, queue, nil).QueueBatch(ctx, worlds.QueueBatchInput{QueueName: worlds.WorkflowQueueName("wf"), Items: make([]worlds.QueueBatchItem, 40)})
	if err != nil || len(results) != 40 || !errors.Is(results[0].Err, context.Canceled) || !errors.Is(results[39].Err, context.Canceled) || dynamo.count() != 0 || len(queue.sent()) != 0 {
		t.Fatalf("%d results, %v, %d items, %d sends", len(results), err, dynamo.count(), len(queue.sent()))
	}
}

// fullInput sets every field of a run's message the queue carries.
func fullInput() worlds.QueueInput {
	resumeAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	hopAt := resumeAt.Add(-time.Hour)
	return testInput("flow", worlds.WorkflowInvokePayload{
		RunID: "wrun_full", StepID: "step_1", DeploymentMismatchRetryCount: 1,
		ReplayDivergence: &worlds.ReplayDivergence{EventID: "evnt_1", Count: 2},
		StepName:         "step", StepAttempt: 3, StepResent: true, StepCreatedAt: hopAt, RunSpecVersion: worlds.SpecVersion,
		CompleteWaits:    []string{"wait_1"},
		Recovery:         true,
		WaitContinuation: &worlds.WaitContinuation{CorrelationID: "wait_1", Attempt: 2, ResumeAt: &resumeAt, HopAt: &hopAt},
	}, worlds.QueueOptions{IdempotencyKey: "key", DeploymentID: "dpl", Retention: worlds.StepRetention, SpecVersion: worlds.SpecVersion})
}

func TestQueueRoundTripsEveryField(t *testing.T) {
	ctx := context.Background()
	dynamo, queue, schedules := newFakeDynamo(), &fakeSQS{}, newFakeScheduler()
	world := testWorld(t, dynamo, queue, schedules)
	input := fullInput()
	result, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	record, _, err := world.queueRecord(ctx, result.MessageID)
	if err != nil || record.queueName != input.QueueName || !reflect.DeepEqual(record.message, input.Message) || record.opts != input.Opts {
		t.Fatalf("record = %+v %+v, %v; want %+v", record, record.message.WorkflowInvoke, err, input.Message.WorkflowInvoke)
	}
	// The World stamps when the message was queued.
	if record.createdAt.IsZero() || time.Since(record.createdAt) > time.Minute {
		t.Fatalf("record createdAt = %s", record.createdAt)
	}
	var message queueMessage
	if err := json.Unmarshal([]byte(awsv2.ToString(queue.sent()[0].MessageBody)), &message); err != nil || message.Message == nil || !reflect.DeepEqual(*message.Message, input.Message) {
		t.Fatalf("message = %+v, %v", message.Message, err)
	}
	if record.expiresAt == nil || record.expiresAt.Before(time.Now().Add(worlds.StepRetention-time.Minute)) {
		t.Fatalf("expiresAt = %v, want the message's retention from now", record.expiresAt)
	}

	// The delivery's meta comes from the record.
	runtime := &fakeExecutor{}
	if err := world.deliver(ctx, runtime, awsv2.ToString(queue.sent()[0].MessageBody)); err != nil {
		t.Fatal(err)
	}
	wantMeta := worlds.QueueMeta{QueueName: input.QueueName, MessageID: result.MessageID, Attempt: 1, CreatedAt: record.createdAt, DeliveryCount: 1, DeploymentID: "dpl"}
	if len(runtime.metas) != 1 || runtime.metas[0] != wantMeta {
		t.Fatalf("metas = %+v, want %+v", runtime.metas, wantMeta)
	}

	// A schedule carries the message when it fits, and the ID alone
	// otherwise.
	invoke := *input.Message.WorkflowInvoke
	input.Message.WorkflowInvoke = &invoke
	input.Opts.Delay, input.Opts.IdempotencyKey = time.Hour, ""
	scheduled, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	body := awsv2.ToString(schedules.schedules[scheduleName(scheduled.MessageID)].Target.Input)
	message = queueMessage{}
	if err := json.Unmarshal([]byte(body), &message); err != nil || message.ID != scheduled.MessageID || message.Message == nil || !reflect.DeepEqual(message.Message.WorkflowInvoke.CompleteWaits, invoke.CompleteWaits) || message.Message.WorkflowInvoke.WaitContinuation == nil {
		t.Fatalf("schedule body = %s, %v", body, err)
	}
	invoke.CompleteWaits = nil
	for len(invoke.CompleteWaits) < maxScheduleInput/8 {
		invoke.CompleteWaits = append(invoke.CompleteWaits, fmt.Sprintf("wait_%d", len(invoke.CompleteWaits)))
	}
	large, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	body = awsv2.ToString(schedules.schedules[scheduleName(large.MessageID)].Target.Input)
	message = queueMessage{}
	if len(body) > maxScheduleInput || json.Unmarshal([]byte(body), &message) != nil || message.ID != large.MessageID || message.Message != nil {
		t.Fatalf("large schedule body of %d bytes", len(body))
	}
	if record, _, _ := world.queueRecord(ctx, large.MessageID); !reflect.DeepEqual(record.message.WorkflowInvoke.CompleteWaits, invoke.CompleteWaits) {
		t.Fatal("the record lost the large message")
	}
}

func TestConsumerResendsAnEarlyDelivery(t *testing.T) {
	ctx := context.Background()
	queue := &fakeSQS{}
	world := testWorld(t, newFakeDynamo(), queue, newFakeScheduler())
	handler := Flow(world, worlds.Functions{})

	later := time.Now().Add(10 * time.Minute)
	input := testInput("wf", worlds.WorkflowInvokePayload{RunID: "wrun_early"}, worlds.QueueOptions{Delay: time.Until(later)})
	result, err := world.Queue(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	sentBefore := len(queue.sent())

	response, err := handler(ctx, events.SQSEvent{Records: []events.SQSMessage{sqsRecord(t, result.MessageID, input)}})
	if err != nil || len(response.BatchItemFailures) != 0 {
		t.Fatalf("response = %+v, err = %v", response, err)
	}
	sent := queue.sent()
	if len(sent) != sentBefore+1 || awsv2.ToString(sent[len(sent)-1].QueueUrl) != testQueueURL {
		t.Fatalf("early delivery was not sent again: %+v", sent[sentBefore:])
	}
}

// recordingExecutor records the deliveries it executes.
type recordingExecutor struct {
	metas []worlds.QueueMeta
}

func (e *recordingExecutor) Execute(_ context.Context, _ worlds.Runtime, _ worlds.QueuePayload, meta worlds.QueueMeta) (worlds.QueueHandlerResult, error) {
	e.metas = append(e.metas, meta)
	return worlds.QueueHandlerResult{}, nil
}
