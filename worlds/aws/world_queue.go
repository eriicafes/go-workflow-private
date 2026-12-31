package awsworld

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	awsv2 "github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/oklog/ulid/v2"
)

// maxKeyAttempts bounds how often claimKey retries a claim that races with
// another Queue of the same key.
const maxKeyAttempts = 5

// maxParallelSends bounds the messages a QueueBatch stores at once, and the
// sends it makes at once. The native core sends as many messages in a batch.
const maxParallelSends = 16

// Queue sends a message to the World's SQS queue. A
// message with an IdempotencyKey is stored once while it lives, for
// worlds.MinDeduplicationWindow from its first send, and a repeat returns the
// first message's ID.
func (w *World) Queue(ctx context.Context, input worlds.QueueInput) (worlds.QueueResult, error) {
	send, held, err := w.storeSend(ctx, input)
	if err != nil || held != "" {
		return worlds.QueueResult{MessageID: held}, err
	}
	if err := w.publishSend(ctx, send, input.Message); err != nil {
		return worlds.QueueResult{}, w.withdrawSend(ctx, send, err)
	}
	return worlds.QueueResult{MessageID: send.id}, nil
}

// QueueBatch queues the items as Queue would each, storing up to
// maxParallelSends at once and sending those due within 15 minutes in SQS
// batches. An item that failed is reported in its result. An item with the
// idempotency key of an earlier one is queued after the rest, so it returns
// that one's ID only when that one was sent.
func (w *World) QueueBatch(ctx context.Context, input worlds.QueueBatchInput) ([]worlds.QueueBatchResult, error) {
	results := make([]worlds.QueueBatchResult, len(input.Items))
	settle := func(index int, id string, err error) {
		if err != nil {
			results[index] = worlds.QueueBatchResult{Err: err, Retryable: worlds.IsRetryableWorldError(err)}
			return
		}
		results[index] = worlds.QueueBatchResult{MessageID: id}
	}
	item := func(index int) worlds.QueueInput {
		return worlds.QueueInput{QueueName: input.QueueName, Message: input.Items[index].Message, Opts: input.Items[index].Opts}
	}

	var firsts, repeats []int
	keys := map[string]bool{}
	for index, item := range input.Items {
		if item.Opts.IdempotencyKey != "" {
			key := itemID(dedupeKey(item.Message.RunID(), item.Opts.IdempotencyKey))
			if keys[key] {
				repeats = append(repeats, index)
				continue
			}
			keys[key] = true
		}
		firsts = append(firsts, index)
	}

	sends := make([]storedSend, len(input.Items))
	parallel(len(firsts), func(position int) {
		index := firsts[position]
		send, held, err := w.storeSend(ctx, item(index))
		if err != nil || held != "" {
			settle(index, held, err)
			return
		}
		sends[index] = send
	})
	// sent settles the item of a stored send, which failed when err is set.
	sent := func(index int, err error) {
		if err != nil {
			err = w.withdrawSend(ctx, sends[index], err)
		}
		settle(index, sends[index].id, err)
	}

	var batches []*sqsBatch
	var alone []int
	for _, index := range firsts {
		send := sends[index]
		if send.id == "" {
			continue
		}
		if scheduled(send.delay) {
			alone = append(alone, index)
			continue
		}
		body, err := messageBody(send.id, input.Items[index].Message)
		if err != nil {
			sent(index, err)
			continue
		}
		if len(batches) == 0 || !batches[len(batches)-1].fits(body) {
			batches = append(batches, &sqsBatch{})
		}
		batches[len(batches)-1].add(index, body, send.delay)
	}
	// A message SQS refused in a batch is sent alone, as Queue sends it, so
	// it is retried and refused as Queue's is.
	refused := make([][]int, len(batches))
	parallel(len(batches), func(position int) {
		batch := batches[position]
		accepted, rest, err := w.sendBatch(ctx, batch)
		if err != nil {
			for _, index := range batch.indexes {
				sent(index, err)
			}
			return
		}
		for _, index := range accepted {
			sent(index, nil)
		}
		refused[position] = rest
	})
	alone = append(alone, slices.Concat(refused...)...)
	parallel(len(alone), func(position int) {
		index := alone[position]
		sent(index, w.publishSend(ctx, sends[index], input.Items[index].Message))
	})

	for _, index := range repeats {
		result, err := w.Queue(ctx, item(index))
		settle(index, result.MessageID, err)
	}
	return results, nil
}

// storeSend stores a QUEUE# record of input and claims its idempotency key
// for the record's message, which is then published by its ID. It returns
// held, the ID of the message that holds the key already, when there is one,
// and then leaves nothing stored.
func (w *World) storeSend(ctx context.Context, input worlds.QueueInput) (send storedSend, held string, err error) {
	if err := ctx.Err(); err != nil {
		return storedSend{}, "", err
	}
	delay := input.Opts.Delay
	publishDelay := delay
	if w.scheduler == nil {
		// Without Scheduler a message due later than SQS's longest delay
		// arrives after it, early, and deliver sends it again for the rest,
		// up to maxSQSOnlyDelay. A wait's timer hops every maxSQSDelay, and
		// one for a wait due later is refused with the rest.
		if delay > maxSQSOnlyDelay || waitBeyond(input.Message, time.Now().Add(maxSQSOnlyDelay)) {
			return storedSend{}, "", errDueBeyondSQS
		}
		publishDelay = min(delay, maxSQSDelay)
	}
	send = storedSend{id: ulid.Make().String(), runID: input.Message.RunID(), key: input.Opts.IdempotencyKey, delay: publishDelay}
	now := time.Now()
	item, err := queueItem(send.id, input, now)
	if err != nil {
		return storedSend{}, "", err
	}
	if delay > 0 {
		notBefore := now.Add(delay)
		setTime(item, "notBefore", &notBefore)
	}
	if input.Opts.Retention > 0 {
		// A message lives for its Retention from when it is first due.
		expiresAt := now.Add(max(delay, 0) + input.Opts.Retention)
		setTime(item, "expiresAt", &expiresAt)
	}
	if scheduled(publishDelay) {
		item["schedule"] = avs(scheduleName(send.id))
	}
	if err := checkItemSize(item); err != nil {
		return storedSend{}, "", err
	}
	if _, err := w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           awsv2.String(w.config.TableName),
		Item:                item,
		ConditionExpression: awsv2.String("attribute_not_exists(pk)"),
	}); err != nil {
		return storedSend{}, "", err
	}
	if send.key == "" {
		return send, "", nil
	}
	held, err = w.claimKey(ctx, send.runID, send.key, send.id, now)
	if err != nil {
		if cleanup := w.deleteQueueRecord(context.WithoutCancel(ctx), send.id); cleanup != nil {
			err = errors.Join(err, cleanup)
		}
		return storedSend{}, "", err
	}
	if held != "" {
		return storedSend{}, held, w.deleteQueueRecord(ctx, send.id)
	}
	return send, "", nil
}

// publishSend publishes a stored send, whose message is message.
func (w *World) publishSend(ctx context.Context, send storedSend, message worlds.QueuePayload) error {
	return w.publish(ctx, w.target(), send.id, message, send.delay, scheduleName(send.id))
}

// withdrawSend removes the record and the claim of a send that failed with
// err, and returns err with what failed of the removal.
func (w *World) withdrawSend(ctx context.Context, send storedSend, err error) error {
	ctx = context.WithoutCancel(ctx)
	cleanup := w.deleteQueueRecord(ctx, send.id)
	if send.key != "" {
		cleanup = errors.Join(cleanup, w.releaseKey(ctx, send.runID, send.key, send.id))
	}
	if cleanup != nil {
		return errors.Join(err, cleanup)
	}
	return err
}

// claimKey claims an idempotency key of runID for message id with a DEDUPE#
// item that lasts worlds.MinDeduplicationWindow. It returns the ID of the
// message that holds the key instead, when that message still lives. A claim
// whose window has passed, or whose message was acknowledged or never
// published, is taken over.
func (w *World) claimKey(ctx context.Context, runID worlds.RunID, key, id string, now time.Time) (string, error) {
	until := now.Add(worlds.MinDeduplicationWindow)
	item := merge(dedupeKey(runID, key), map[string]ddb.AttributeValue{
		"messageId":   avs(id),
		"dedupeUntil": avn(until.UnixMilli()),
		"ttl":         avn(until.Unix()),
	})
	for range maxKeyAttempts {
		_, err := w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Item:                      item,
			ConditionExpression:       awsv2.String("attribute_not_exists(pk) OR dedupeUntil < :now"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":now": avn(time.Now().UnixMilli())},
		})
		if err == nil || !conditional(err) {
			return "", err
		}
		claim, found, err := w.item(ctx, dedupeKey(runID, key))
		if err != nil {
			return "", err
		}
		if !found {
			continue
		}
		holder := read(claim, "messageId")
		if holder == id {
			return "", nil
		}
		if _, lives, err := w.queueRecord(ctx, holder); err != nil {
			return "", err
		} else if lives {
			return holder, nil
		}
		// The holder is gone, so the key is free: take it over unless
		// another Queue did first.
		_, err = w.dynamo.PutItem(ctx, &dynamodb.PutItemInput{
			TableName:                 awsv2.String(w.config.TableName),
			Item:                      item,
			ConditionExpression:       awsv2.String("messageId = :holder"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":holder": avs(holder)},
		})
		if err == nil || !conditional(err) {
			return "", err
		}
	}
	return "", fmt.Errorf("workflow/aws: idempotency key %q of run %s is contended", key, runID)
}

// releaseKey removes message id's claim on an idempotency key of runID.
func (w *World) releaseKey(ctx context.Context, runID worlds.RunID, key, id string) error {
	_, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       dedupeKey(runID, key),
		ConditionExpression:       awsv2.String("messageId = :id"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":id": avs(id)},
	})
	if conditional(err) {
		return nil
	}
	return err
}

func (w *World) queueRecord(ctx context.Context, id string) (queueRecord, bool, error) {
	item, found, err := w.item(ctx, queueKey(id))
	if err != nil || !found {
		return queueRecord{}, false, err
	}
	record := queueRecord{queueName: read(item, "queueName"), createdAt: readTime(item, "createdAt"), notBefore: readTimePtr(item, "notBefore"), schedule: read(item, "schedule"), expire: readBool(item, "expire"), reclaim: readBool(item, "reclaim"), expiresAt: readTimePtr(item, "expiresAt")}
	if err := json.Unmarshal([]byte(read(item, "message")), &record.message); err != nil {
		return queueRecord{}, false, fmt.Errorf("workflow/aws: decode queue record %s: %w", id, err)
	}
	if err := json.Unmarshal([]byte(read(item, "opts")), &record.opts); err != nil {
		return queueRecord{}, false, fmt.Errorf("workflow/aws: decode queue record %s: %w", id, err)
	}
	return record, true, nil
}

// countDelivery counts a delivery of message id that is about to execute and
// returns its DeliveryCount and Attempt: every delivery counts, and Attempt
// leaves out the handoffs. found is false when the record is gone.
func (w *World) countDelivery(ctx context.Context, id string) (deliveryCount, attempt int, found bool, err error) {
	output, err := w.dynamo.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                 awsv2.String(w.config.TableName),
		Key:                       queueKey(id),
		UpdateExpression:          awsv2.String("ADD deliveries :one"),
		ConditionExpression:       awsv2.String("attribute_exists(pk)"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": avn(1)},
		ReturnValues:              ddb.ReturnValueAllNew,
	})
	if conditional(err) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	deliveries := int(readInt(output.Attributes, "deliveries"))
	handoffs := int(readInt(output.Attributes, "handoffs"))
	return deliveries, max(deliveries-handoffs, 1), true, nil
}

// markRedelivery records on message id's record that it is delivered again
// after after. A handoff, with zero after, is counted so the next delivery's
// Attempt leaves it out, and a later redelivery is due at its time so an early
// arrival waits for it. found is false when the record is gone.
func (w *World) markRedelivery(ctx context.Context, id string, after time.Duration) (found bool, err error) {
	update := &dynamodb.UpdateItemInput{
		TableName:           awsv2.String(w.config.TableName),
		Key:                 queueKey(id),
		ConditionExpression: awsv2.String("attribute_exists(pk)"),
	}
	if after == 0 {
		update.UpdateExpression = awsv2.String("ADD handoffs :one")
		update.ExpressionAttributeValues = map[string]ddb.AttributeValue{":one": avn(1)}
	} else {
		update.UpdateExpression = awsv2.String("SET notBefore = :due")
		update.ExpressionAttributeValues = map[string]ddb.AttributeValue{":due": avs(stamp(time.Now().Add(after)))}
	}
	_, err = w.dynamo.UpdateItem(ctx, update)
	if conditional(err) {
		return false, nil
	}
	return err == nil, err
}

func (w *World) deleteQueueRecord(ctx context.Context, id string) error {
	_, err := w.dynamo.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: awsv2.String(w.config.TableName),
		Key:       queueKey(id),
	})
	return err
}

// storedSend is a message whose record is stored and whose idempotency key is
// claimed, to be published after delay.
type storedSend struct {
	id    string
	runID worlds.RunID
	key   string
	delay time.Duration
}

type queueRecord struct {
	// queueName is the queue the message was sent to.
	queueName string
	message   worlds.QueuePayload
	opts      worlds.QueueOptions
	createdAt time.Time
	notBefore *time.Time
	schedule  string
	// expire marks the message that deletes a finished run's data.
	expire bool
	// reclaim marks the message that releases what an ended run still holds.
	reclaim bool
	// expiresAt is when the message stops living, from its Retention. Nil
	// keeps it until it is acknowledged.
	expiresAt *time.Time
}

// queueItem returns the QUEUE# record of message id, created at now, holding
// the queue it was sent to, the message as its JSON and its options.
func queueItem(id string, input worlds.QueueInput, now time.Time) (map[string]ddb.AttributeValue, error) {
	message, err := json.Marshal(input.Message)
	if err != nil {
		return nil, err
	}
	opts, err := json.Marshal(input.Opts)
	if err != nil {
		return nil, err
	}
	return merge(queueKey(id), map[string]ddb.AttributeValue{
		"queueName": avs(input.QueueName),
		"message":   avs(string(message)),
		"opts":      avs(string(opts)),
		"createdAt": avs(stamp(now.Truncate(time.Millisecond))),
	}), nil
}

// dedupeKey is the key of the claim on an idempotency key of runID. The key
// is hashed, so any key fits DynamoDB's key size.
func dedupeKey(runID worlds.RunID, idempotencyKey string) map[string]ddb.AttributeValue {
	sum := sha256.Sum256([]byte(idempotencyKey))
	return key("DEDUPE#"+string(runID)+"#"+base64.RawURLEncoding.EncodeToString(sum[:]), "META")
}

// parallel calls do with each of 0 to count-1, up to maxParallelSends at once,
// and returns when every call has.
func parallel(count int, do func(int)) {
	var calls sync.WaitGroup
	next := make(chan int)
	for range min(count, maxParallelSends) {
		calls.Go(func() {
			for index := range next {
				do(index)
			}
		})
	}
	for index := range count {
		next <- index
	}
	close(next)
	calls.Wait()
}
