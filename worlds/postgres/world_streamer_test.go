package postgresworld

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/worlds"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/oklog/ulid/v2"
)

func TestStreamWithALongNameNotifies(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runA, WorkflowName: "w"}); err != nil {
		t.Fatal(err)
	}
	name := strings.Repeat("n", 10_000)
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: name, Chunk: []byte("a")}); err != nil {
		t.Fatalf("write to a stream with a long name: %v", err)
	}
}

// TestStreamsAreKeyedByName checks a stream is read, appended to, and
// described by its name alone, while StreamsList still lists a run's own
// streams.
func TestStreamsAreKeyedByName(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	other := worlds.NewRunID()
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: "shared", Chunk: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	// A write naming another run appends to the same stream.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: other, Name: "shared", Chunk: []byte("b")}); err != nil {
		t.Fatal(err)
	}
	for _, runID := range []worlds.RunID{runA, other, worlds.NewRunID()} {
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runID, Name: "shared"})
		if err != nil || len(chunks.Data) != 2 || string(chunks.Data[0].Data) != "a" || string(chunks.Data[1].Data) != "b" || chunks.Data[1].Index != 1 {
			t.Fatalf("chunks read with run %s = %#v err=%v", runID, chunks, err)
		}
		if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runID, Name: "shared"}); err != nil || info.TailIndex != 1 || info.Done {
			t.Fatalf("info read with run %s = %#v err=%v", runID, info, err)
		}
	}
	// Closing it under either run closes the one stream.
	if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: other, Name: "shared"}); err != nil {
		t.Fatal(err)
	}
	if info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runA, Name: "shared"}); err != nil || !info.Done || info.TailIndex != 1 {
		t.Fatalf("info after close = %#v err=%v", info, err)
	}
	// Listing still goes by the run each chunk was written under.
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: "own", Chunk: []byte("c")}); err != nil {
		t.Fatal(err)
	}
	names, err := world.StreamsList(ctx, worlds.StreamsListInput{RunID: runA})
	if err != nil || !slices.Equal(names, []string{"own", "shared"}) {
		t.Fatalf("streams of run A = %q err=%v", names, err)
	}
	names, err = world.StreamsList(ctx, worlds.StreamsListInput{RunID: other})
	if err != nil || !slices.Equal(names, []string{"shared"}) {
		t.Fatalf("streams of the other run = %q err=%v", names, err)
	}
}

// TestStreamReadWithAnInvalidCursorStartsOver checks a cursor that does not
// decode reads from the start.
func TestStreamReadWithAnInvalidCursorStartsOver(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runA, Name: "out", Chunks: [][]byte{[]byte("a"), []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	for _, cursor := range []string{"not-a-cursor", "-1"} {
		chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runA, Name: "out", Cursor: cursor, StartIndex: -1})
		if err != nil || len(chunks.Data) != 2 || chunks.Data[0].Index != 0 || chunks.Cursor != "2" {
			t.Fatalf("read with cursor %q = %#v err=%v", cursor, chunks, err)
		}
	}
	if chunks, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runA, Name: "out", Cursor: "1"}); err != nil || len(chunks.Data) != 1 || string(chunks.Data[0].Data) != "b" {
		t.Fatalf("read with a valid cursor = %#v err=%v", chunks, err)
	}
}

// TestStreamWriteAnnouncesEachChunk checks a write of several chunks sends a
// workflow_event_chunk notification for each of them, and that a write or a
// close on a closed stream stores nothing.
func TestStreamWriteAnnouncesEachChunk(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	listener, err := world.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Release()
	if _, err := listener.Exec(ctx, "LISTEN "+channelStreams); err != nil {
		t.Fatal(err)
	}
	defer listener.Exec(context.Background(), "UNLISTEN *")
	name := "announced-" + string(worlds.NewRunID())
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runA, Name: name, Chunks: [][]byte{[]byte("a"), []byte("b"), []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	rows, err := world.pool.Query(ctx, `SELECT id FROM workflow_stream_chunks WHERE stream_id = $1 ORDER BY id`, name)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(ids) != 3 {
		t.Fatalf("chunk ids = %v err=%v", ids, err)
	}
	// Other tests' streams are announced on the same channel.
	var announced []string
	for len(announced) < len(ids) {
		notification, err := listener.Conn().WaitForNotification(ctx)
		if err != nil {
			t.Fatalf("announced %v of %v: %v", announced, ids, err)
		}
		var chunk chunkNotification
		if json.Unmarshal([]byte(notification.Payload), &chunk) == nil && chunk.StreamID == streamKey(name) {
			announced = append(announced, chunk.ChunkID)
		}
	}
	if !slices.Equal(announced, ids) {
		t.Fatalf("announced chunks = %v, want %v", announced, ids)
	}

	if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runA, Name: name}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: name, Chunk: []byte("late")}); err != nil {
		t.Fatal(err)
	}
	if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runA, Name: name}); err != nil {
		t.Fatal(err)
	}
	var stored int
	if err := world.pool.QueryRow(ctx, `SELECT count(*) FROM workflow_stream_chunks WHERE stream_id = $1`, name).Scan(&stored); err != nil || stored != 4 {
		t.Fatalf("rows of a closed stream written and closed again = %d err=%v, want 3 chunks and one eof", stored, err)
	}
}

// TestStreamReadsEqualAScan checks reads answer what a scan of all the
// stream's rows does, whatever the reads before them remembered: two Worlds
// read and write random streams of their own rows and of rows stored as
// another writer stores them, some after the stream's end, and purge them.
func TestStreamReadsEqualAScan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url, schema := testSchema(t)
	streamWorlds := []*World{testWorld(t, testPool(t, url, schema), Config{}), testWorld(t, testPool(t, url, schema), Config{})}
	pool := streamWorlds[0].pool
	random := rand.New(rand.NewPCG(1, 2))
	for stream := range 60 {
		name, runID := fmt.Sprintf("stream-%d", stream), worlds.NewRunID()
		if _, err := streamWorlds[0].EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runID, WorkflowName: "w"}); err != nil {
			t.Fatal(err)
		}
		cursors := []string{""}
		for step := range 40 {
			at := fmt.Sprintf("stream %d step %d", stream, step)
			world := streamWorlds[random.IntN(2)]
			switch random.IntN(12) {
			case 0, 1, 2:
				// Another writer's rows, whose clock can be ahead, do
				// not stop at the stream's end.
				last := lastChunkID(t, pool, name)
				if ahead := "chnk_" + ulid.MustNew(ulid.Timestamp(time.Now().Add(time.Minute)), ulid.DefaultEntropy()).String(); random.IntN(20) == 0 && ahead > last {
					last = ahead
				}
				for _, id := range chunkIDs(last, random.IntN(9)) {
					insertChunk(t, pool, name, runID, id, random.IntN(20) == 0)
				}
			case 3, 4, 5:
				before := streamRows(t, pool, name)
				chunks, end := make([][]byte, 1+random.IntN(4)), random.IntN(15) == 0
				for i := range chunks {
					chunks[i] = []byte(strconv.Itoa(random.IntN(1000)))
				}
				var err error
				if end {
					chunks, err = nil, world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runID, Name: name})
				} else {
					err = world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runID, Name: name, Chunks: chunks})
				}
				if err != nil {
					t.Fatalf("%s: append: %v", at, err)
				}
				want := before
				if !slices.ContainsFunc(before, func(row streamRow) bool { return row.EOF }) {
					for _, chunk := range chunks {
						want = append(want, streamRow{Data: chunk})
					}
					if end {
						want = append(want, streamRow{Data: []byte{}, EOF: true})
					}
				}
				if after := streamRows(t, pool, name); !reflect.DeepEqual(after, want) {
					t.Fatalf("%s: rows after an append = %v, want %v", at, after, want)
				}
			case 6:
				if step < 25 {
					break
				}
				if err := world.inTx(ctx, func(tx pgx.Tx) error { return world.purgeStreams(ctx, tx, runID) }); err != nil {
					t.Fatalf("%s: purge: %v", at, err)
				}
			}
			for range 1 + random.IntN(3) {
				input := worlds.StreamsGetChunksInput{RunID: runID, Name: name, Limit: []int{0, 1, 2, 5, 7}[random.IntN(5)]}
				switch random.IntN(4) {
				case 0:
					input.StartIndex = random.IntN(50)
				case 1:
					input.StartIndex = -random.IntN(20)
				case 2:
					input.Cursor = strconv.Itoa(random.IntN(50))
				default:
					// Goes on from a page read before, as a reader does.
					input.Cursor = cursors[max(len(cursors)-1-random.IntN(4), 0)]
				}
				world := streamWorlds[random.IntN(2)]
				page, err := world.StreamsGetChunks(ctx, input)
				if want := scanStream(t, pool, input); err != nil || !reflect.DeepEqual(page, want) {
					t.Fatalf("%s: read of %+v = %+v err=%v, want %+v", at, input, page, err, want)
				}
				cursors = append(cursors, page.Cursor)
			}
			info, err := world.StreamsGetInfo(ctx, worlds.StreamsGetInfoInput{RunID: runID, Name: name})
			rows := streamRows(t, pool, name)
			chunks := slices.DeleteFunc(slices.Clone(rows), func(row streamRow) bool { return row.EOF })
			if want := (worlds.StreamInfoResponse{TailIndex: len(chunks) - 1, Done: len(chunks) < len(rows)}); err != nil || info != want {
				t.Fatalf("%s: info = %+v err=%v, want %+v", at, info, err, want)
			}
		}
	}
}

// TestStreamRowsStoredBeforeTheLastAreFound checks a row that a writer without
// the stream's lock stores before the last is read, and closes the stream,
// once the walk before it is too old to go on from.
func TestStreamRowsStoredBeforeTheLastAreFound(t *testing.T) {
	t.Parallel()
	world := newTestWorld(t)
	ctx := context.Background()
	for _, eof := range []bool{false, true} {
		name := fmt.Sprintf("late-%v", eof)
		ids := chunkIDs("", 4)
		for _, id := range []string{ids[0], ids[2], ids[3]} {
			insertChunk(t, world.pool, name, runA, id, false)
		}
		inputs := []worlds.StreamsGetChunksInput{{Name: name, Limit: 1}, {Name: name, Cursor: "1", Limit: 1}, {Name: name, Cursor: "2"}, {Name: name, Cursor: "3"}}
		for _, input := range inputs {
			if page, err := world.StreamsGetChunks(ctx, input); err != nil || !reflect.DeepEqual(page, scanStream(t, world.pool, input)) {
				t.Fatalf("read of %+v = %+v err=%v", input, page, err)
			}
		}
		insertChunk(t, world.pool, name, runA, ids[1], eof)
		time.Sleep(streamPlacesAge)
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: name, Chunk: []byte("x")}); err != nil {
			t.Fatal(err)
		}
		if rows := streamRows(t, world.pool, name); (len(rows) == 4) != eof {
			t.Fatalf("rows after a write to a stream with a late row, eof %v = %v", eof, rows)
		}
		for _, input := range inputs {
			if page, err := world.StreamsGetChunks(ctx, input); err != nil || !reflect.DeepEqual(page, scanStream(t, world.pool, input)) {
				t.Fatalf("read of %+v after a late row = %+v err=%v", input, page, err)
			}
		}
	}
}

// TestStreamReadersAndWritersAtOnce checks every reader of a stream gets every
// chunk once and in order, whichever World stored it, while a World's readers
// and writers share what it remembers.
func TestStreamReadersAndWritersAtOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	url, schema := testSchema(t)
	streamWorlds := []*World{testWorld(t, testPool(t, url, schema), Config{}), testWorld(t, testPool(t, url, schema), Config{})}
	const writers, writes = 4, 100
	var readers, writing sync.WaitGroup
	read := make([][]string, 6)
	for i := range read {
		readers.Go(func() {
			input := worlds.StreamsGetChunksInput{RunID: runA, Name: "busy", Limit: 1 + i*3, Wait: 5 * time.Second}
			for {
				page, err := streamWorlds[i%2].StreamsGetChunks(ctx, input)
				if err != nil {
					t.Error(err)
					return
				}
				for _, chunk := range page.Data {
					if chunk.Index != len(read[i]) {
						t.Errorf("reader %d got chunk %d after %d", i, chunk.Index, len(read[i]))
					}
					read[i] = append(read[i], string(chunk.Data))
				}
				if page.Done && !page.HasMore {
					return
				}
				input.Cursor = page.Cursor
			}
		})
	}
	for writer := range writers {
		writing.Go(func() {
			session, err := streamWorlds[writer%2].StreamsCreateWriteSession(ctx, worlds.StreamsCreateWriteSessionInput{RunID: runA, Name: "busy", WriterID: strconv.Itoa(writer)})
			if err != nil {
				t.Error(err)
				return
			}
			for seq := range writes {
				// A write sent again stores nothing.
				for sent := range 2 {
					duplicate, err := session.(worlds.StreamWriteDeduper).WriteDedupe(ctx, seq, [][]byte{fmt.Appendf(nil, "%d-%d", writer, seq)})
					if err != nil || duplicate != (sent == 1) {
						t.Errorf("write %d of %d: duplicate %v err=%v", sent, seq, duplicate, err)
						return
					}
				}
			}
		})
	}
	writing.Wait()
	if err := streamWorlds[0].StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runA, Name: "busy"}); err != nil {
		t.Fatal(err)
	}
	readers.Wait()
	var stored []string
	for _, row := range streamRows(t, streamWorlds[0].pool, "busy") {
		if !row.EOF {
			stored = append(stored, string(row.Data))
		}
	}
	if len(stored) != writers*writes {
		t.Fatalf("%d chunks stored, want %d", len(stored), writers*writes)
	}
	for i, got := range read {
		if !slices.Equal(got, stored) {
			t.Fatalf("reader %d read %d chunks, not the %d stored in order", i, len(got), len(stored))
		}
	}
}

// TestStreamRoundTrips checks a page is read in one round trip and an append
// takes two, and that neither walks the stream again.
func TestStreamRoundTrips(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	url, schema := testSchema(t)
	config := testPool(t, url, schema).Config()
	trips := &tripTracer{}
	config.ConnConfig.Tracer = trips
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	world := testWorld(t, pool, Config{})
	if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runA, Name: "out", Chunks: make([][]byte, 250)}); err != nil {
		t.Fatal(err)
	}
	trips.count.Store(0)
	cursor := ""
	for want := range int64(3) {
		page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runA, Name: "out", Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if got := trips.count.Load(); got != want+1 {
			t.Fatalf("%d pages took %d round trips", want+1, got)
		}
		cursor = page.Cursor
		if want == 0 {
			// The walk stays young on a slow machine.
			world.places.walks[streamKey("out")].began = time.Now().Add(time.Hour)
		}
		if from := world.places.at(streamKey("out"), len(page.Data)+int(want)*100); from.skip != 0 || from.tail.chunks != 250 {
			t.Fatalf("the read after page %d starts at %+v", want, from)
		}
	}
	for range 2 {
		trips.count.Store(0)
		if err := world.StreamsWrite(ctx, worlds.StreamsWriteInput{RunID: runA, Name: "out", Chunk: []byte("x")}); err != nil {
			t.Fatal(err)
		}
		if got := trips.count.Load(); got != 2 {
			t.Fatalf("an append took %d round trips", got)
		}
	}
}

// tripTracer counts the statements and batches sent that name the streams'
// chunks.
type tripTracer struct{ count atomic.Int64 }

func (c *tripTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	c.add(data.SQL)
	return ctx
}
func (c *tripTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}
func (c *tripTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	for _, query := range data.Batch.QueuedQueries {
		if c.add(query.SQL) {
			break
		}
	}
	return ctx
}
func (c *tripTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (c *tripTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

func (c *tripTracer) add(sql string) bool {
	named := strings.Contains(sql, "workflow_stream_chunks")
	if named {
		c.count.Add(1)
	}
	return named
}

type streamRow struct {
	Data []byte
	EOF  bool
}

// scanStream returns the page input asks for, computed from all the stream's
// rows.
func scanStream(t *testing.T, pool *pgxpool.Pool, input worlds.StreamsGetChunksInput) worlds.StreamChunksResponse {
	t.Helper()
	rows := streamRows(t, pool, input.Name)
	chunks := slices.DeleteFunc(slices.Clone(rows), func(row streamRow) bool { return row.EOF })
	start := input.StartIndex
	if start < 0 {
		start = max(len(chunks)+start, 0)
	}
	if input.Cursor != "" {
		start, _ = strconv.Atoi(input.Cursor)
	}
	limit := input.Limit
	if limit == 0 {
		limit = defaultChunkLimit
	}
	page := worlds.StreamChunksResponse{Data: []worlds.StreamChunk{}, Done: len(chunks) < len(rows), RetryAfter: streamRetryAfter, Cursor: strconv.Itoa(start)}
	for index := start; index < min(start+limit, len(chunks)); index++ {
		page.Data = append(page.Data, worlds.StreamChunk{Index: index, Data: chunks[index].Data})
		page.Cursor, page.HasMore = strconv.Itoa(index+1), index+1 < len(chunks)
	}
	return page
}

func streamRows(t *testing.T, pool *pgxpool.Pool, name string) []streamRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT data, eof FROM workflow_stream_chunks WHERE stream_id = $1 ORDER BY id`, name)
	if err != nil {
		t.Fatal(err)
	}
	stored, err := pgx.CollectRows(rows, pgx.RowToStructByPos[streamRow])
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func lastChunkID(t *testing.T, pool *pgxpool.Pool, name string) (id string) {
	t.Helper()
	if err := pool.QueryRow(context.Background(), `SELECT coalesce(max(id), '') FROM workflow_stream_chunks WHERE stream_id = $1`, name).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

func insertChunk(t *testing.T, pool *pgxpool.Pool, name string, runID worlds.RunID, id string, eof bool) {
	t.Helper()
	data := []byte(id)
	if eof {
		data = []byte{}
	}
	if _, err := pool.Exec(context.Background(), `INSERT INTO workflow_stream_chunks (id, stream_id, run_id, data, eof) VALUES ($1, $2, $3, $4, $5)`, id, name, runID, data, eof); err != nil {
		t.Fatal(err)
	}
}
