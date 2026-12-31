package postgresworld

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

const (
	defaultChunkLimit = 100
	streamRetryAfter  = 50 * time.Millisecond
)

// A stream's chunks are rows ordered by their chnk_<ULID> id. A stream is
// keyed by its name alone: each chunk stores its run, for StreamsList and
// purges, but appends, reads, and infos name the stream only. An eof row with
// empty data closes the stream. A chunk's index is its position among the
// stream's other chunks. Writers of one stream take its advisory lock, so each
// new id follows the stream's last.

func (w *World) StreamsWrite(ctx context.Context, input worlds.StreamsWriteInput) error {
	return w.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: input.RunID, Name: input.Name, Chunks: [][]byte{input.Chunk}})
}

func (w *World) StreamsWriteMulti(ctx context.Context, input worlds.StreamsWriteMultiInput) error {
	_, err := w.writeStream(ctx, worlds.StreamsCreateWriteSessionInput{RunID: input.RunID, Name: input.Name}, 0, input.Chunks)
	return err
}

// StreamsCreateWriteSession returns a writer that is also a
// worlds.StreamWriteDeduper.
func (w *World) StreamsCreateWriteSession(_ context.Context, input worlds.StreamsCreateWriteSessionInput) (worlds.StreamWriteSession, error) {
	return &streamWriteSession{StreamWriteSession: worlds.NewDirectStreamWriteSession(w, input), world: w, input: input}, nil
}

type streamWriteSession struct {
	worlds.StreamWriteSession
	world *World
	input worlds.StreamsCreateWriteSessionInput
}

func (s *streamWriteSession) WriteDedupe(ctx context.Context, chunkSeq int, chunks [][]byte) (bool, error) {
	return s.world.writeStream(ctx, s.input, chunkSeq, chunks)
}

// writeStream appends the chunks the writer has not stored, and reports
// whether it had stored them all. A write that names no writer has them all
// to store.
func (w *World) writeStream(ctx context.Context, input worlds.StreamsCreateWriteSessionInput, chunkSeq int, chunks [][]byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if len(chunks) == 0 {
		return false, nil
	}
	duplicate := false
	err := w.appendStream(ctx, input, func(head streamHead) streamAppend {
		duplicate = false
		if head.expired {
			// A deleted run's new stream is closed as it is first written.
			return streamAppend{close: true}
		}
		if input.WriterID == "" {
			return streamAppend{chunks: chunks}
		}
		skip := max(head.stored-chunkSeq, 0)
		if skip >= len(chunks) {
			duplicate = true
			return streamAppend{}
		}
		return streamAppend{chunks: chunks[skip:], stored: chunkSeq + len(chunks)}
	})
	return duplicate, err
}

func (w *World) StreamsClose(ctx context.Context, input worlds.StreamsCloseInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.appendStream(ctx, worlds.StreamsCreateWriteSessionInput{RunID: input.RunID, Name: input.Name}, func(streamHead) streamAppend {
		return streamAppend{close: true}
	})
}

func (w *World) StreamsGetChunks(ctx context.Context, input worlds.StreamsGetChunksInput) (worlds.StreamChunksResponse, error) {
	start, err := worlds.StreamsStartIndex(ctx, w, input)
	if err != nil {
		return worlds.StreamChunksResponse{}, err
	}
	// A cursor that does not decode reads from the start, which a negative
	// StartIndex, not resolved beside a cursor, is before.
	if value, err := strconv.Atoi(input.Cursor); input.Cursor != "" && err == nil && value >= 0 {
		start = value
	}
	start = max(start, 0)
	limit := input.Limit
	if limit <= 0 {
		limit = defaultChunkLimit
	}
	deadline := time.Now().Add(input.Wait)
	for {
		wake, release := w.notifier.wait(channelStreams, streamKey(input.Name))
		result, available, err := w.readChunks(ctx, input.Name, start, limit)
		remaining := time.Until(deadline)
		if err != nil || available || result.Done || input.Wait <= 0 || remaining <= 0 {
			release()
			return result, err
		}
		timer := time.NewTimer(min(remaining, w.interval))
		select {
		case <-ctx.Done():
			release()
			return worlds.StreamChunksResponse{}, ctx.Err()
		case <-wake:
		case <-timer.C:
		}
		release()
	}
}

func (w *World) StreamsGetInfo(ctx context.Context, input worlds.StreamsGetInfoInput) (worlds.StreamInfoResponse, error) {
	key := streamKey(input.Name)
	for {
		from := w.places.at(key, 0)
		var tail streamTail
		sql, args := streamTailSQL(input.Name, from.tail)
		if err := tail.scan(w.pool.QueryRow(ctx, w.q(sql), args...), from.tail); err != nil {
			return worlds.StreamInfoResponse{}, err
		}
		if !w.places.keep(key, from, tail) {
			continue
		}
		return worlds.StreamInfoResponse{TailIndex: tail.chunks - 1, Done: tail.closed}, nil
	}
}

func (w *World) StreamsList(ctx context.Context, input worlds.StreamsListInput) ([]string, error) {
	rows, err := w.pool.Query(ctx, w.q(`SELECT DISTINCT stream_id COLLATE "C" FROM workflow.workflow_stream_chunks WHERE run_id = $1 ORDER BY 1`), input.RunID)
	if err != nil {
		return nil, err
	}
	return collect(rows, func(row pgx.Row) (string, error) {
		var name string
		err := row.Scan(&name)
		return name, err
	})
}

// appendStream appends what add returns for the stream's head to a stream,
// unless it is closed: a closed stream takes no more data, and the write is
// dropped. Every chunk is announced once the append commits.
//
// The append takes two round trips: one takes the locks and reads the head,
// and one stores the rows, commits and announces them. Its statements read
// each what committed before they began, so those that follow a lock see what
// the lock waited for.
func (w *World) appendStream(ctx context.Context, input worlds.StreamsCreateWriteSessionInput, add func(streamHead) streamAppend) error {
	return retryTx(ctx, func() error {
		conn, err := w.pool.Acquire(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		committed, err := w.appendStreamTx(ctx, conn, input, add)
		if !committed {
			// A connection this fails on is not used again.
			_, _ = conn.Exec(ctx, "rollback")
		}
		return err
	})
}

// appendStreamTx runs appendStream's transaction on conn, and reports whether
// it committed.
func (w *World) appendStreamTx(ctx context.Context, conn *pgxpool.Conn, input worlds.StreamsCreateWriteSessionInput, add func(streamHead) streamAppend) (bool, error) {
	head, err := w.lockStream(ctx, conn, input)
	if err != nil || head.swept || head.closed {
		return false, err
	}
	rows := add(head)
	batch := &pgx.Batch{}
	var ids []string
	switch {
	case rows.close:
		ids = chunkIDs(head.last, 1)
		batch.Queue(w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, '', true)`), ids[0], input.Name, input.RunID)
	case len(rows.chunks) > 0:
		if input.WriterID != "" {
			batch.Queue(w.q(`INSERT INTO workflow.workflow_stream_writers (stream_id, writer_id, run_id, stored) VALUES ($1, $2, $3, $4)
				ON CONFLICT (stream_id, writer_id) DO UPDATE SET stored = excluded.stored`), input.Name, input.WriterID, input.RunID, rows.stored)
		}
		ids = chunkIDs(head.last, len(rows.chunks))
		values := make([][]byte, len(rows.chunks))
		for i, chunk := range rows.chunks {
			values[i] = chunk
			if values[i] == nil {
				values[i] = []byte{}
			}
		}
		batch.Queue(w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof)
			SELECT c.id, $1, $2, c.data, false FROM unnest($3::varchar[], $4::bytea[]) AS c(id, data)`), input.Name, input.RunID, ids, values)
	default:
		return false, nil
	}
	committed := false
	batch.Queue("commit").Exec(func(pgconn.CommandTag) error {
		committed = true
		return nil
	})
	// Sent after the commit, as announce sends a transaction's
	// notifications, and as best effort.
	channels, payloads := make([]string, len(ids)), make([]string, len(ids))
	for i, id := range ids {
		payload, err := json.Marshal(chunkNotification{StreamID: streamKey(input.Name), ChunkID: id})
		if err != nil {
			return false, err
		}
		channels[i], payloads[i] = channelStreams, string(payload)
	}
	batch.Queue(notifySQL, channels, payloads)
	if err := conn.SendBatch(ctx, batch).Close(); err != nil && !committed {
		return false, err
	}
	return true, nil
}

// lockStream begins a transaction on conn, takes the locks of a write to a
// stream, and returns the stream's head.
//
// The share lock of the run's row orders the write against a purge of its
// data. A deleted run's streams take nothing, not even a close, and the write
// is dropped, as the Workflow SDK's world-postgres drops it. A write that
// waited for the run's deletion finds no row, and the deletion's tombstone,
// read by a statement of its own, which sees the deletion's commit.
func (w *World) lockStream(ctx context.Context, conn *pgxpool.Conn, input worlds.StreamsCreateWriteSessionInput) (streamHead, error) {
	key := streamKey(input.Name)
	from := w.places.at(key, 0)
	var head streamHead
	found := false
	batch := &pgx.Batch{}
	batch.Queue("begin")
	batch.Queue(w.q(`SELECT expired_at IS NOT NULL FROM workflow.workflow_runs WHERE id = $1 FOR SHARE`), input.RunID).QueryRow(func(row pgx.Row) (err error) {
		found, err = scanOptional(row, &head.expired)
		return err
	})
	batch.Queue(w.q(`SELECT EXISTS (SELECT 1 FROM workflow.workflow_swept_runs WHERE run_id = $1)`), input.RunID).QueryRow(func(row pgx.Row) error {
		err := row.Scan(&head.swept)
		head.swept = head.swept && !found
		return err
	})
	batch.Queue(`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, w.schema+key)
	sql, args := streamTailSQL(input.Name, from.tail)
	batch.Queue(w.q(sql), args...).QueryRow(func(row pgx.Row) error { return head.scan(row, from.tail) })
	if input.WriterID != "" {
		batch.Queue(w.q(`SELECT stored FROM workflow.workflow_stream_writers WHERE stream_id = $1 AND writer_id = $2`), input.Name, input.WriterID).QueryRow(func(row pgx.Row) error {
			_, err := scanOptional(row, &head.stored)
			return err
		})
	}
	if err := conn.SendBatch(ctx, batch).Close(); err != nil {
		return streamHead{}, err
	}
	for !w.places.keep(key, from, head.streamTail) {
		from = w.places.at(key, 0)
		sql, args := streamTailSQL(input.Name, from.tail)
		if err := head.scan(conn.QueryRow(ctx, w.q(sql), args...), from.tail); err != nil {
			return streamHead{}, err
		}
	}
	return head, nil
}

// readChunks reads the page of at most limit chunks from start, in one
// statement, so the page is consistent with Done.
func (w *World) readChunks(ctx context.Context, name string, start, limit int) (worlds.StreamChunksResponse, bool, error) {
	key := streamKey(name)
	for {
		from := w.places.at(key, start)
		sql, args := streamPageSQL(name, from, limit)
		rows, err := w.pool.Query(ctx, w.q(sql), args...)
		if err != nil {
			return worlds.StreamChunksResponse{}, false, err
		}
		result := worlds.StreamChunksResponse{Data: []worlds.StreamChunk{}, RetryAfter: streamRetryAfter}
		var tail streamTail
		var before, last *string
		_, err = collect(rows, func(row pgx.Row) (struct{}, error) {
			var tailLast, beforeID, id *string
			var data []byte
			err := row.Scan(&tail.known, &tail.chunks, &tail.closed, &tailLast, &beforeID, &id, &data)
			if tailLast != nil {
				tail.last, before = *tailLast, beforeID
			}
			switch {
			case err != nil || id == nil:
				// A page of no chunks has one row, without any.
			case len(result.Data) == limit:
				result.HasMore = true
			default:
				result.Data = append(result.Data, worlds.StreamChunk{Index: start + len(result.Data), Data: data})
				last = id
			}
			return struct{}{}, err
		})
		if err != nil {
			return worlds.StreamChunksResponse{}, false, err
		}
		tail.follow(from.tail)
		end := start + len(result.Data)
		if !w.places.keep(key, from, tail, streamPlace{start, before}, streamPlace{end, last}) {
			continue
		}
		result.Done, result.Cursor = tail.closed, strconv.Itoa(end)
		return result, len(result.Data) > 0, nil
	}
}

// purgeStreams deletes the chunks of a run's streams, leaving each empty and
// closed.
func (w *World) purgeStreams(ctx context.Context, tx pgx.Tx, runID worlds.RunID) error {
	rows, err := tx.Query(ctx, w.q(`SELECT DISTINCT stream_id FROM workflow.workflow_stream_chunks WHERE run_id = $1`), runID)
	if err != nil {
		return err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	for _, table := range []string{"workflow_stream_chunks", "workflow_stream_writers"} {
		if _, err := tx.Exec(ctx, w.q(`DELETE FROM workflow.`+table+` WHERE run_id = $1`), runID); err != nil {
			return err
		}
	}
	for _, name := range names {
		if _, err := tx.Exec(ctx, w.q(`INSERT INTO workflow.workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, '', true)`), chunkIDs("", 1)[0], name, runID); err != nil {
			return err
		}
	}
	return nil
}

// streamHead is what an append finds.
type streamHead struct {
	streamTail
	// expired reports that the run's data was deleted, and swept that
	// Config.MetadataRetention deleted the run.
	expired, swept bool
	// stored is how many chunks the writer has stored.
	stored int
}

// streamAppend is what an append stores: chunks, after which the writer has
// stored so many, or the stream's end.
type streamAppend struct {
	chunks [][]byte
	stored int
	close  bool
}

// streamPageSQL returns the statement that reads a page of the stream and its
// tail, from the place from. Its rows are the tail, the ID of the chunk before
// the page, if there are that many, and a chunk of the page. Only the first
// row has the two IDs. The chunk past limit has no data, and says there are
// more. A chunk of a run Config.MetadataRetention deleted reads as empty,
// should one have outlived the deletion.
func streamPageSQL(name string, from streamStart, limit int) (string, []any) {
	tail, args := streamTailSQL(name, from.tail)
	args = append(args, from.id, int64(min(limit, math.MaxInt32)))
	before := `SELECT $3::varchar AS id`
	if from.skip > 0 {
		args = append(args, from.skip-1)
		before = `SELECT id FROM workflow.workflow_stream_chunks WHERE stream_id = $1 AND id > $3 AND NOT eof ORDER BY id OFFSET $5 LIMIT 1`
	}
	return `SELECT tail.known, tail.chunks, tail.closed, CASE WHEN page.number > 1 THEN NULL ELSE tail.last END,
			CASE WHEN page.number > 1 THEN NULL ELSE before.id END, page.id, CASE
			WHEN page.number > $4 THEN NULL
			WHEN EXISTS (SELECT 1 FROM workflow.workflow_swept_runs t WHERE t.run_id = page.run_id) THEN ''::bytea
			ELSE page.data END
		FROM (` + tail + `) tail
		LEFT JOIN (` + before + `) before ON true
		LEFT JOIN LATERAL (SELECT id, run_id, data, row_number() OVER (ORDER BY id) AS number FROM workflow.workflow_stream_chunks
			WHERE stream_id = $1 AND id > before.id AND NOT eof ORDER BY id LIMIT $4 + 1) page ON true
		ORDER BY page.id`, args
}

// streamTailSQL returns the statement that reads what follows the tail from.
// The walk of a whole stream is a statement of its own, so Postgres does not
// plan one for both.
func streamTailSQL(name string, from streamTail) (string, []any) {
	known, after := `true`, ``
	if from.last != "" {
		known = `EXISTS (SELECT 1 FROM workflow.workflow_stream_chunks WHERE stream_id = $1 AND id = $2)`
		after = ` AND id > $2`
	}
	return `SELECT ` + known + ` AS known, coalesce(max(id), $2::varchar) AS last, count(*) FILTER (WHERE NOT eof) AS chunks, coalesce(bool_or(eof), false) AS closed
		FROM workflow.workflow_stream_chunks WHERE stream_id = $1` + after, []any{name, from.last}
}

// chunkIDs returns count new chunk IDs, each after the one before, the first
// after last.
func chunkIDs(last string, count int) []string {
	ids := make([]string, count)
	previous, _ := ulid.ParseStrict(strings.TrimPrefix(last, "chnk_"))
	for i := range ids {
		next := ulid.Make()
		if next.Compare(previous) <= 0 {
			next = incrementULID(previous)
		}
		ids[i], previous = "chnk_"+next.String(), next
	}
	return ids
}

// incrementULID returns the ULID after id.
func incrementULID(id ulid.ULID) ulid.ULID {
	for i := len(id) - 1; i >= 0; i-- {
		id[i]++
		if id[i] != 0 {
			break
		}
	}
	return id
}

// streamKey identifies a stream in notifications. It is a hash, because
// pg_notify payloads must stay under 8000 bytes and stream names are not
// bounded.
func streamKey(name string) string {
	sum := sha256.Sum256([]byte(name))
	return hex.EncodeToString(sum[:])
}

// scanOptional scans the value of row, if there is one, and reports whether
// there is.
func scanOptional(row pgx.Row, value any) (bool, error) {
	err := row.Scan(value)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}
