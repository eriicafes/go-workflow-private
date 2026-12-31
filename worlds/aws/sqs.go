package awsworld

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"time"

	"github.com/aws/aws-lambda-go/events"
	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

const (
	// maxSQSDelay is the longest DelaySeconds SQS accepts.
	maxSQSDelay = 15 * time.Minute
	// maxSQSOnlyDelay is the furthest ahead a delivery may be due without
	// Config.Scheduler: SQS reaches it in hops of maxSQSDelay, its message
	// sent again on each early arrival.
	maxSQSOnlyDelay = time.Hour
	// maxSQSBatch and maxSQSBatchBytes are the most messages, and the most
	// bytes of their bodies, that one SendMessageBatch takes from every queue.
	maxSQSBatch      = 10
	maxSQSBatchBytes = 256 << 10
	// maxSQSVisibility is the longest visibility timeout SQS accepts.
	maxSQSVisibility = 12 * time.Hour
	// visibilityHeartbeat is how often a running delivery extends its
	// message's visibility, by visibilityExtension each time, so the message
	// is not redelivered to another consumer while it runs.
	visibilityHeartbeat = 30 * time.Second
	visibilityExtension = 90 * time.Second
	// maxRetryBackoff caps how long a failed delivery waits before SQS
	// redelivers it.
	maxRetryBackoff = 15 * time.Minute
)

// errDueBeyondSQS refuses, without Config.Scheduler, a delivery due more
// than maxSQSOnlyDelay ahead.
var errDueBeyondSQS error = dueBeyondSQSError{}

var _ executor = worlds.BoundExecutor{}

// maxScheduleInput is the longest target input a schedule takes.
const maxScheduleInput = 8192

// target returns the World's queue.
func (w *World) target() target {
	queue := target{url: w.config.QueueURL}
	if w.config.Scheduler != nil {
		queue.arn = w.config.Scheduler.TargetARN
	}
	return queue
}

// publish sends message id to queue: through SQS when it is due within 15
// minutes, and otherwise through a one-time schedule named schedule.
func (w *World) publish(ctx context.Context, queue target, id string, message worlds.QueuePayload, delay time.Duration, schedule string) error {
	if !scheduled(delay) {
		body, err := messageBody(id, message)
		if err != nil {
			return err
		}
		_, err = w.sqs.SendMessage(ctx, &sqs.SendMessageInput{
			QueueUrl:     awsv2.String(queue.url),
			MessageBody:  awsv2.String(body),
			DelaySeconds: delaySeconds(delay),
		})
		return err
	}
	return w.createSchedule(ctx, schedule, time.Now().Add(delay), scheduleBody(id, message), queue)
}

// sendBatch sends batch in one request and returns the indexes of the messages
// SQS accepted and refused. A batch of one message is refused without a
// request, to be sent alone. An error leaves the outcome of every message
// unknown.
func (w *World) sendBatch(ctx context.Context, batch *sqsBatch) (accepted, refused []int, err error) {
	if len(batch.indexes) == 1 {
		return nil, batch.indexes, nil
	}
	output, err := w.sqs.SendMessageBatch(ctx, &sqs.SendMessageBatchInput{
		QueueUrl: awsv2.String(w.target().url),
		Entries:  batch.entries,
	})
	if err != nil {
		return nil, nil, err
	}
	successful := make(map[string]bool, len(output.Successful))
	for _, entry := range output.Successful {
		successful[awsv2.ToString(entry.Id)] = true
	}
	for position, entry := range batch.entries {
		if successful[awsv2.ToString(entry.Id)] {
			accepted = append(accepted, batch.indexes[position])
		} else {
			refused = append(refused, batch.indexes[position])
		}
	}
	return accepted, refused, nil
}

// consume handles one SQS batch. Records whose queue item is gone were
// cancelled or already completed, and records that are not queue messages,
// are acknowledged. Records that arrive before their message is due are sent
// again with the remaining delay. A failed record is retried by SQS after a backoff that
// grows with its receive count, so a redrive policy still moves it to a
// dead-letter queue.
//
// When ctx has a deadline, records not started by halfway to it are made
// visible again and reported as failures, so a slow batch leaves them to
// another invocation instead of timing out with them.
func (w *World) consume(ctx context.Context, runtime executor, event events.SQSEvent) events.SQSEventResponse {
	response := events.SQSEventResponse{}
	var cutoff time.Time
	if deadline, ok := ctx.Deadline(); ok {
		now := time.Now()
		cutoff = now.Add(deadline.Sub(now) / 2)
	}
	for i, record := range event.Records {
		queueURL := w.config.QueueURL
		if i > 0 && !cutoff.IsZero() && !time.Now().Before(cutoff) {
			slog.Info("workflow/aws: message left to another invocation near the deadline", "messageId", record.MessageId)
			w.setVisibility(ctx, queueURL, record.ReceiptHandle, 0)
			response.BatchItemFailures = append(response.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
			continue
		}
		stop := w.holdVisibility(ctx, queueURL, record.ReceiptHandle)
		err := w.deliver(ctx, runtime, record.Body)
		stop()
		if err != nil {
			slog.Warn("workflow/aws: message failed", "messageId", record.MessageId, "error", err)
			delay := worlds.DeliveryRetryDelay(err, retryBackoff(record.Attributes["ApproximateReceiveCount"]))
			w.setVisibility(ctx, queueURL, record.ReceiptHandle, min(delay, maxSQSVisibility))
			response.BatchItemFailures = append(response.BatchItemFailures, events.SQSBatchItemFailure{ItemIdentifier: record.MessageId})
		}
	}
	return response
}

// holdVisibility extends the message's visibility until stop is called.
func (w *World) holdVisibility(ctx context.Context, queueURL, receiptHandle string) (stop func()) {
	if receiptHandle == "" {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(visibilityHeartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				w.setVisibility(ctx, queueURL, receiptHandle, visibilityExtension)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (w *World) setVisibility(ctx context.Context, queueURL, receiptHandle string, timeout time.Duration) {
	if receiptHandle == "" {
		return
	}
	_, err := w.sqs.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
		QueueUrl:          awsv2.String(queueURL),
		ReceiptHandle:     awsv2.String(receiptHandle),
		VisibilityTimeout: int32(timeout / time.Second),
	})
	if err != nil && ctx.Err() == nil {
		slog.Warn("workflow/aws: change message visibility failed", "error", err)
	}
}

// deliver executes the delivery a message body names. The queue record keeps
// the delivery's counts, since a redelivery is a new SQS message. A delivery
// that executes again, arrives early, or finds its run's flow lease taken is
// sent again as a new message and its SQS message acknowledged, so waiting
// never counts toward the queue's redrive policy.
func (w *World) deliver(ctx context.Context, runtime executor, body string) error {
	var message queueMessage
	if err := json.Unmarshal([]byte(body), &message); err != nil || message.ID == "" {
		// Redelivering a body that is not a queue message cannot succeed.
		slog.Warn("workflow/aws: dropping invalid queue message", "body", body)
		return nil
	}
	record, found, err := w.queueRecord(ctx, message.ID)
	if err != nil || !found {
		return err
	}
	if record.expiresAt != nil && time.Now().After(*record.expiresAt) {
		slog.Warn("workflow/aws: dropping message past its retention", "messageId", message.ID)
		return w.deleteQueueRecord(ctx, message.ID)
	}
	if record.notBefore != nil {
		now := time.Now()
		if record.expire || record.reclaim {
			// A run task is due by the time the World decides calls by.
			now = w.now()
		}
		if delay := record.notBefore.Sub(now); delay > 0 {
			return w.resend(ctx, message.ID, record, delay)
		}
	}
	if record.expire {
		// The expiry queues the message again, or deletes it.
		return w.expireRun(ctx, message.ID, record)
	}
	if record.reclaim {
		// The release deletes the record once it ends.
		return w.recoverReclaim(ctx, record)
	}
	var lease *flowLease
	if record.message.SerializedFlow() {
		lease, err = w.acquireLease(ctx, record.message.RunID())
		if err != nil {
			return err
		}
		if lease == nil {
			// Another flow of the run executes: wait for it without
			// counting a delivery.
			return w.resend(ctx, message.ID, record, leaseRetryDelay)
		}
		defer lease.release(ctx)
	}
	deliveryCount, attempt, found, err := w.countDelivery(ctx, message.ID)
	if err != nil || !found {
		return err
	}
	meta := worlds.QueueMeta{
		QueueName:     record.queueName,
		MessageID:     message.ID,
		Attempt:       attempt,
		CreatedAt:     record.createdAt,
		DeliveryCount: deliveryCount,
		DeploymentID:  record.opts.DeploymentID,
	}
	result, err := runtime.Execute(ctx, record.message, meta)
	lease.release(ctx)
	if err != nil {
		return err
	}
	if result.Timeout != nil {
		after := *result.Timeout
		if found, err := w.markRedelivery(ctx, message.ID, after); err != nil || !found {
			return err
		}
		return w.resend(ctx, message.ID, record, after)
	}
	return w.deleteQueueRecord(ctx, message.ID)
}

// resend sends delivery id again to the queue it was routed to, due after
// delay. A new schedule name keeps it apart from a schedule that already
// fired.
func (w *World) resend(ctx context.Context, id string, record queueRecord, delay time.Duration) error {
	queue := w.target()
	if w.scheduler == nil {
		delay = min(delay, maxSQSDelay)
	}
	return w.publish(ctx, queue, id, record.message, max(delay, 0), scheduleName(ulid.Make().String()))
}

// sqsAPI is the subset of the SQS client used by World.
type sqsAPI interface {
	SendMessage(context.Context, *sqs.SendMessageInput, ...func(*sqs.Options)) (*sqs.SendMessageOutput, error)
	SendMessageBatch(context.Context, *sqs.SendMessageBatchInput, ...func(*sqs.Options)) (*sqs.SendMessageBatchOutput, error)
	ChangeMessageVisibility(context.Context, *sqs.ChangeMessageVisibilityInput, ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

type dueBeyondSQSError struct{}

func (dueBeyondSQSError) Error() string {
	return "workflow/aws: a delivery due more than 1h ahead requires Config.Scheduler"
}

func (dueBeyondSQSError) Unwrap() error { return worlds.ErrQueueDelayUnsupported }

// queueMessage is the SQS and Scheduler message body. The queue item stays
// authoritative, and the body only identifies it, with its message when it
// fits.
type queueMessage struct {
	ID      string               `json:"id"`
	Message *worlds.QueuePayload `json:"message,omitempty"`
}

// sqsBatch is the entries of one SendMessageBatch, the index of each one's
// message, and the size of their bodies.
type sqsBatch struct {
	entries []sqstypes.SendMessageBatchRequestEntry
	indexes []int
	size    int
}

// fits reports whether the batch takes one more message with body.
func (b *sqsBatch) fits(body string) bool {
	return len(b.entries) == 0 || len(b.entries) < maxSQSBatch && b.size+len(body) <= maxSQSBatchBytes
}

func (b *sqsBatch) add(index int, body string, delay time.Duration) {
	b.entries = append(b.entries, sqstypes.SendMessageBatchRequestEntry{
		Id:           awsv2.String(strconv.Itoa(index)),
		MessageBody:  awsv2.String(body),
		DelaySeconds: delaySeconds(delay),
	})
	b.indexes = append(b.indexes, index)
	b.size += len(body)
}

// executor executes deliveries, as worlds.BoundExecutor does.
type executor interface {
	Execute(context.Context, worlds.QueuePayload, worlds.QueueMeta) (worlds.QueueHandlerResult, error)
}

// target is the queue deliveries are published to.
type target struct {
	url string
	arn string
}

// waitBeyond reports whether message is a hop of the timer of a wait due
// after limit.
func waitBeyond(message worlds.QueuePayload, limit time.Time) bool {
	if !message.Intermediate() {
		return false
	}
	return message.WorkflowInvoke.WaitContinuation.ResumeAt.After(limit)
}

// messageBody is the body of message id's SQS message.
func messageBody(id string, message worlds.QueuePayload) (string, error) {
	body, err := json.Marshal(queueMessage{ID: id, Message: &message})
	return string(body), err
}

// scheduleBody is the body a schedule sends: message id with its message, or
// only its ID when the message does not fit a schedule, since the queue
// record holds it either way.
func scheduleBody(id string, message worlds.QueuePayload) string {
	body, err := json.Marshal(queueMessage{ID: id, Message: &message})
	if err != nil || len(body) > maxScheduleInput {
		body, _ = json.Marshal(queueMessage{ID: id})
	}
	return string(body)
}

// scheduled reports whether a delivery due after delay is published through
// Scheduler: beyond the SQS delay limit.
func scheduled(delay time.Duration) bool {
	return delay > maxSQSDelay
}

// retryBackoff doubles from one second with each receive, up to
// maxRetryBackoff.
func retryBackoff(receiveCount string) time.Duration {
	count, _ := strconv.Atoi(receiveCount)
	backoff := time.Second << min(max(count-1, 0), 10)
	return min(backoff, maxRetryBackoff)
}

// delaySeconds rounds delay up to whole seconds within SQS's range.
func delaySeconds(delay time.Duration) int32 {
	if delay <= 0 {
		return 0
	}
	delay = min(delay, maxSQSDelay)
	return int32((delay + time.Second - 1) / time.Second)
}
