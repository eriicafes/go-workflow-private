package rpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/internal/testsupport"
	"github.com/eriicafes/go-workflow/worlds"
)

func TestStreamsGetReadsWhatStreamsGetChunksPages(t *testing.T) {
	ctx := t.Context()
	world := testsupport.New(t, nil)
	defer world.Close()
	if _, err := world.EventsCreateRun(ctx, worlds.EventsCreateRunInput{RunID: runStream, WorkflowName: "stream"}); err != nil {
		t.Fatal(err)
	}
	var requests, connections atomic.Int32
	handler := NewServer(world)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		handler.ServeHTTP(w, r)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	client := NewClient(server.URL + httpPrefix)

	random := rand.New(rand.NewPCG(1, 2))
	reads := int32(0)
	for _, count := range []int{0, 1, 100, 1234} {
		name := fmt.Sprint("s", count)
		chunks := make([][]byte, count)
		for i := range chunks {
			size := random.IntN(200)
			if random.IntN(100) == 0 {
				size = random.IntN(600_000)
			}
			chunks[i] = bytes.Repeat([]byte{byte(i)}, size)
		}
		if err := world.StreamsWriteMulti(ctx, worlds.StreamsWriteMultiInput{RunID: runStream, Name: name, Chunks: chunks}); err != nil {
			t.Fatal(err)
		}
		if err := world.StreamsClose(ctx, worlds.StreamsCloseInput{RunID: runStream, Name: name}); err != nil {
			t.Fatal(err)
		}
		for _, start := range []int{0, 1, 99, 100, count, count + 5, -1, -100, -count - 1, random.IntN(count + 1)} {
			var want []worlds.StreamChunk
			for cursor := ""; ; {
				page, err := world.StreamsGetChunks(ctx, worlds.StreamsGetChunksInput{RunID: runStream, Name: name, Cursor: cursor, StartIndex: start})
				if err != nil {
					t.Fatal(err)
				}
				want = append(want, page.Data...)
				if page.Done && !page.HasMore {
					break
				}
				cursor = page.Cursor
			}
			got, err := readAll(startRead(t, client, name, start))
			if reads++; err != nil || !sameChunks(got, want) {
				t.Fatalf("%d chunks from %d: read %d err=%v, want %d", count, start, len(got), err, len(want))
			}
		}
	}
	if requests.Load() != reads || connections.Load() != 1 {
		t.Fatalf("%d reads took %d requests on %d connections, want one each on 1", reads, requests.Load(), connections.Load())
	}
}

func TestStreamsGetReadsOnAfterALostResponse(t *testing.T) {
	const chunks, perFrame = 50, 7
	for seed := range uint64(20) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 0))
			starts := []int{}
			client := newPipeClient(t, func(w http.ResponseWriter, r *http.Request) {
				start := startOf(r)
				starts = append(starts, start)
				if start < 0 {
					start += chunks
				}
				var body []byte
				for i := start; i < chunks; i += perFrame {
					data := [][]byte{}
					for j := i; j < min(i+perFrame, chunks); j++ {
						data = append(data, fmt.Append(nil, "chunk ", j))
					}
					body = append(body, encodeFrame(t, streamReadChunks{Type: "chunks", Index: i, NumChunks: len(data)}, streamsocket.EncodeChunks(data))...)
					body = append(body, encodeFrame(t, frameHeader{Type: "ping"}, nil)...)
				}
				body = append(body, encodeFrame(t, frameHeader{Type: "end"}, nil)...)
				if len(starts) > 6 {
					_, _ = w.Write(body)
					return
				}
				switch cut := random.IntN(len(body)); random.IntN(3) {
				case 0:
					// The connection drops, before the response when nothing was sent.
					if cut > 200 {
						_, _ = w.Write(body[:cut])
						_ = http.NewResponseController(w).Flush()
					}
					panic(http.ErrAbortHandler)
				case 1:
					// The body ends as if it were whole.
					_, _ = w.Write(body[:cut])
				case 2:
					// It ends short of its length.
					w.Header().Set("Content-Length", fmt.Sprint(len(body)))
					_, _ = w.Write(body[:cut])
				}
			})
			first := random.IntN(chunks)
			start := first
			if seed%2 == 0 {
				start -= chunks
			}
			got, err := readAll(startRead(t, client, "s", start))
			if err != nil || len(got) != chunks-first {
				t.Fatalf("seed %d: read %d chunks from %d, err=%v", seed, len(got), first, err)
			}
			for i, chunk := range got {
				if chunk.Index != first+i || string(chunk.Data) != fmt.Sprint("chunk ", first+i) {
					t.Fatalf("seed %d: chunk %d = %d %q", seed, first+i, chunk.Index, chunk.Data)
				}
			}
			// A negative start is asked again until a chunk arrived.
			for i, asked := range starts {
				if asked != start && (asked < first || asked < starts[i-1]) {
					t.Fatalf("seed %d: starts = %d", seed, starts)
				}
			}
		})
	}
}

func TestStreamsGetGivesUpAfterTenLostResponsesInARow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests := 0
		client := newPipeClient(t, func(w http.ResponseWriter, r *http.Request) {
			if requests++; requests == 5 {
				// Any frame starts the count again.
				_, _ = w.Write(encodeFrame(t, frameHeader{Type: "ping"}, nil))
				_ = http.NewResponseController(w).Flush()
			}
			panic(http.ErrAbortHandler)
		})
		started := time.Now()
		read := startRead(t, client, "s", 0)
		_, err := read.Next()
		// 0.1, 0.2, 0.4 and 0.8 seconds, then 0.1 to 1.6 and 2 five times.
		if want := 1500*time.Millisecond + 3100*time.Millisecond + 10*time.Second; time.Since(started) != want {
			t.Errorf("gave up after %s, want %s", time.Since(started), want)
		}
		if err == nil || !strings.Contains(err.Error(), "kept losing its connection") || requests != 15 {
			t.Fatalf("err = %v after %d requests, want 15", err, requests)
		}
		// The next call reads on.
		if _, err := read.Next(); err == nil || requests != 26 {
			t.Fatalf("err = %v after %d requests, want 26", err, requests)
		}
	})
}

func TestStreamsGetFailsWhenTheServerRefuses(t *testing.T) {
	requests := 0
	client := NewClient("http://world"+httpPrefix, WithHTTPClient(newInMemoryHTTPClient(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.WriteHeader(http.StatusServiceUnavailable)
	}))))
	_, err := startRead(t, client, "s", 0).Next()
	if status, ok := errors.AsType[statusError](err); !ok || status.HTTPStatus() != http.StatusServiceUnavailable || requests != 1 {
		t.Fatalf("err = %v after %d requests, want one 503", err, requests)
	}
	if _, err := startRead(t, NewClient("nowhere"), "s", 0).Next(); err == nil || !strings.Contains(err.Error(), "invalid server URL") {
		t.Fatalf("err = %v, want an invalid URL", err)
	}
}

func TestStreamsGetReturnsAnErrorFrameAfterItsChunks(t *testing.T) {
	client := NewClient("http://world"+httpPrefix, WithHTTPClient(newInMemoryHTTPClient(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(encodeFrame(t, streamReadChunks{Type: "chunks", Index: 0, NumChunks: 2}, streamsocket.EncodeChunks([][]byte{[]byte("a"), []byte("b")})))
		_, _ = w.Write(encodeFrame(t, frameHeader{Type: "error", Error: newRPCError(&worlds.StreamExpiredError{})}, nil))
	}))))
	read := startRead(t, client, "s", 0)
	chunks, err := read.Next()
	if err != nil || len(chunks) != 2 {
		t.Fatalf("chunks = %v err=%v", chunks, err)
	}
	// A caller may append to a chunk without writing over the next.
	_ = append(chunks[0].Data, "xxxxxxxx"...)
	if string(chunks[1].Data) != "b" {
		t.Fatalf("second chunk = %q", chunks[1].Data)
	}
	if _, err := read.Next(); !isError[*worlds.StreamExpiredError](err) {
		t.Fatalf("err = %v, want a StreamExpiredError", err)
	}
}

func TestStreamsGetReadsAgainAfterFiveSilentMinutes(t *testing.T) {
	for _, headers := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			requests := 0
			client := newPipeClient(t, func(w http.ResponseWriter, r *http.Request) {
				if requests++; requests > 1 {
					_, _ = w.Write(encodeFrame(t, frameHeader{Type: "end"}, nil))
					return
				}
				if headers {
					// Bytes that arrive slower than any frame are not silence.
					for _, b := range encodeFrame(t, frameHeader{Type: "ping"}, nil)[:3] {
						_, _ = w.Write([]byte{b})
						_ = http.NewResponseController(w).Flush()
						time.Sleep(200 * time.Second)
					}
				}
				<-r.Context().Done()
			})
			started := time.Now()
			chunks, err := readAll(startRead(t, client, "s", 0))
			want := streamGetSilence + streamGetWait
			if headers {
				want += 400 * time.Second
			}
			if err != nil || len(chunks) != 0 || requests != 2 || time.Since(started) != want {
				t.Fatalf("headers=%t: %d requests in %s err=%v, want 2 in %s", headers, requests, time.Since(started), err, want)
			}
		})
	}
}

func TestStreamsGetClosesAnUnreadResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		requests, closed := 0, time.Time{}
		client := newPipeClient(t, func(w http.ResponseWriter, r *http.Request) {
			requests++
			for i := startOf(r); i < 1000; i++ {
				if _, err := w.Write(encodeFrame(t, streamReadChunks{Type: "chunks", Index: i, NumChunks: 1}, streamsocket.EncodeChunks([][]byte{make([]byte, 1000)}))); err != nil {
					closed = time.Now()
					return
				}
			}
			_, _ = w.Write(encodeFrame(t, frameHeader{Type: "end"}, nil))
		})
		read := startRead(t, client, "s", 0)
		started := time.Now()
		for want := range 1000 {
			chunks, err := read.Next()
			if err != nil || len(chunks) != 1 || chunks[0].Index != want {
				t.Fatalf("chunk %d = %v err=%v", want, chunks, err)
			}
			switch want {
			case 3:
				time.Sleep(streamGetSilence - time.Second)
				synctest.Wait()
				if !closed.IsZero() {
					t.Fatalf("closed after %s", closed.Sub(started))
				}
			case 4:
				time.Sleep(time.Hour)
				synctest.Wait()
				if got := closed.Sub(started); got != 2*streamGetSilence-time.Second {
					t.Fatalf("closed after %s", got)
				}
			}
		}
		if _, err := read.Next(); err != io.EOF {
			t.Fatalf("err = %v, want io.EOF", err)
		}
		// The read goes on at once.
		if got := time.Since(started); got != streamGetSilence-time.Second+time.Hour || requests != 2 {
			t.Fatalf("read in %s with %d requests", got, requests)
		}
	})
}

func TestStreamsGetClosesTheResponseOfAnAbandonedRead(t *testing.T) {
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(encodeFrame(t, streamReadChunks{Type: "chunks", Index: 0, NumChunks: 1}, streamsocket.EncodeChunks([][]byte{[]byte("a")})))
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		close(closed)
	}))
	defer server.Close()
	func() {
		if _, err := startRead(t, NewClient(server.URL+httpPrefix), "s", 0).Next(); err != nil {
			t.Fatal(err)
		}
	}()
	for deadline := time.After(30 * time.Second); ; {
		runtime.GC()
		select {
		case <-closed:
			return
		case <-deadline:
			t.Fatal("the response is still open")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestStreamsGetEndsWithItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		closed := false
		client := newPipeClient(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
			closed = true
		})
		// The client's Timeout does not end a read.
		client.http.Timeout = time.Second
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		read, err := client.StreamsGet(ctx, worlds.StreamsGetInput{RunID: runStream, Name: "s"})
		if err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		if _, err := read.Next(); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) != time.Minute {
			t.Fatalf("err = %v after %s", err, time.Since(started))
		}
		synctest.Wait()
		if !closed {
			t.Fatal("the request is still open")
		}
	})
}

// newPipeClient returns a Client of handler over in-memory connections, which
// a synctest bubble can wait on.
func newPipeClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	listener := pipeListener{make(chan net.Conn), make(chan struct{})}
	server := &http.Server{Handler: handler}
	go server.Serve(listener)
	transport := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		client, server := net.Pipe()
		listener.connections <- server
		return client, nil
	}}
	t.Cleanup(func() {
		transport.CloseIdleConnections()
		_ = server.Close()
	})
	return NewClient("http://world"+httpPrefix, WithHTTPClient(&http.Client{Transport: transport}))
}

type pipeListener struct {
	connections chan net.Conn
	closed      chan struct{}
}

func (l pipeListener) Accept() (net.Conn, error) {
	select {
	case connection := <-l.connections:
		return connection, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l pipeListener) Close() error   { close(l.closed); return nil }
func (l pipeListener) Addr() net.Addr { return &net.UnixAddr{} }

func startRead(t *testing.T, client *Client, name string, startIndex int) worlds.StreamRead {
	t.Helper()
	read, err := client.StreamsGet(t.Context(), worlds.StreamsGetInput{RunID: runStream, Name: name, StartIndex: startIndex})
	if err != nil {
		t.Fatal(err)
	}
	return read
}

func readAll(read worlds.StreamRead) ([]worlds.StreamChunk, error) {
	var all []worlds.StreamChunk
	for {
		chunks, err := read.Next()
		if err == io.EOF {
			return all, nil
		}
		if err != nil {
			return all, err
		}
		all = append(all, chunks...)
	}
}

func sameChunks(a, b []worlds.StreamChunk) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Index != b[i].Index || !bytes.Equal(a[i].Data, b[i].Data) {
			return false
		}
	}
	return true
}

func startOf(r *http.Request) int {
	var start int
	_, _ = fmt.Sscan(r.URL.Query().Get("startIndex"), &start)
	return start
}

func encodeFrame(t *testing.T, meta any, body []byte) []byte {
	t.Helper()
	frame, err := streamsocket.EncodeFrame(meta, body)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}
