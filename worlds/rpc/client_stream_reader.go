package rpc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"time"

	"github.com/eriicafes/go-workflow/internal/streamsocket"
	"github.com/eriicafes/go-workflow/worlds"
	"github.com/fxamacker/cbor/v2"
)

const (
	// streamGetAttempts is how many times in a row a read that lost its
	// response is made again.
	streamGetAttempts = 10
	// streamGetWait is the wait before a read is made again. It doubles with
	// each response lost in a row, up to streamGetMaxWait.
	streamGetWait    = 100 * time.Millisecond
	streamGetMaxWait = 2 * time.Second
	// streamGetSilence is how long a response may bring nothing before it
	// counts as lost, and how long the caller may leave it unread before it is
	// closed. The server pings at most streamReadPing apart. It is the limit
	// of Node.js's fetch.
	streamGetSilence = 300 * time.Second
	// streamGetEnd bounds the wait for the body's end after the end frame.
	streamGetEnd = 100 * time.Millisecond
)

// StreamsGet reads a stream over one response, which it asks for on the first
// Next. A read that loses its response before the stream's end is made again
// from the index after the last chunk. A response nobody has read for five
// minutes is closed, and the next Next reads on from there.
func (c *Client) StreamsGet(ctx context.Context, input worlds.StreamsGetInput) (worlds.StreamRead, error) {
	ctx, cancel := context.WithCancel(ctx)
	read := &streamRead{ctx: ctx, client: c, input: input}
	// A StreamRead has no Close: its response is closed once nothing
	// references it.
	runtime.AddCleanup(read, func(cancel context.CancelFunc) { cancel() }, cancel)
	return read, nil
}

// streamRead is a stream read and the response it reads. Nothing its response
// holds may reference it, so that it can become unreachable.
type streamRead struct {
	ctx    context.Context
	client *Client
	// input's StartIndex is where the next response starts.
	input worlds.StreamsGetInput
	// response is nil when the next frame needs a new request.
	response *http.Response
	body     *bufio.Reader
	// silence closes the response with cancel when it fires.
	silence *time.Timer
	cancel  context.CancelFunc
}

type streamGetFrame struct {
	frameHeader
	Index     int `cbor:"index"`
	NumChunks int `cbor:"numChunks"`
}

func (r *streamRead) Next() ([]worlds.StreamChunk, error) {
	if r.response != nil && !r.silence.Reset(streamGetSilence) {
		r.close()
	}
	for failures := 0; ; {
		meta, body, err := r.readFrame()
		if err != nil {
			r.close()
			if ctxErr := r.ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			lost, ok := errors.AsType[lostResponseError](err)
			if !ok {
				return nil, err
			}
			if failures++; failures > streamGetAttempts {
				return nil, fmt.Errorf("workflow/rpc: stream read kept losing its connection: %w", lost.error)
			}
			select {
			case <-r.ctx.Done():
				return nil, r.ctx.Err()
			case <-time.After(min(streamGetWait<<(failures-1), streamGetMaxWait)):
			}
			continue
		}
		failures = 0
		var frame streamGetFrame
		if err := cbor.Unmarshal(meta, &frame); err != nil {
			r.close()
			return nil, fmt.Errorf("workflow/rpc: decode stream read frame: %w", err)
		}
		switch frame.Type {
		case "chunks":
			parts, err := streamsocket.DecodeChunks(body, frame.NumChunks)
			if err != nil {
				r.close()
				return nil, err
			}
			r.input.StartIndex = frame.Index + len(parts)
			if len(parts) == 0 {
				continue
			}
			chunks := make([]worlds.StreamChunk, len(parts))
			for i, part := range parts {
				// Each chunk is its own, not a part of the frame.
				chunks[i] = worlds.StreamChunk{Index: frame.Index + i, Data: slices.Clone(part)}
			}
			return chunks, nil
		case "end":
			// A body read to its end leaves its connection to the next request.
			r.silence.Reset(streamGetEnd)
			_, _ = r.body.ReadByte()
			r.close()
			return nil, io.EOF
		case "error":
			r.close()
			if frame.Error == nil {
				return nil, errors.New("workflow/rpc: the stream read failed")
			}
			return nil, newRPCClientError(*frame.Error)
		}
	}
}

// readFrame returns the next frame of the response, making the request when
// there is none. It returns a lostResponseError when the read can be made
// again.
func (r *streamRead) readFrame() (cbor.RawMessage, []byte, error) {
	if r.response == nil {
		if err := r.open(); err != nil {
			return nil, nil, err
		}
	}
	meta, body, err := streamsocket.ReadFrame(r.body)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, nil, lostResponseError{err}
	}
	return meta, body, nil
}

func (r *streamRead) open() error {
	query := url.Values{"runId": {string(r.input.RunID)}, "name": {r.input.Name}, "startIndex": {strconv.Itoa(r.input.StartIndex)}}
	ctx, cancel := context.WithCancel(r.ctx)
	request, err := r.client.request(ctx, http.MethodGet, r.client.methodURL("streams.read", query), nil)
	if err != nil {
		cancel()
		return err
	}
	// The client's Timeout would cut the body off however much it brings.
	client := *r.client.http
	client.Timeout = 0
	silence := time.AfterFunc(streamGetSilence, cancel)
	response, err := client.Do(request)
	if err != nil {
		silence.Stop()
		cancel()
		return lostResponseError{err}
	}
	r.response, r.silence, r.cancel = response, silence, cancel
	if response.StatusCode != http.StatusOK {
		return statusError{call: "stream read", code: response.StatusCode, status: response.Status}
	}
	r.body = bufio.NewReaderSize(silentReader{response.Body, silence}, 64<<10)
	return nil
}

func (r *streamRead) close() {
	if r.response == nil {
		return
	}
	r.silence.Stop()
	r.cancel()
	_ = r.response.Body.Close()
	r.response, r.body = nil, nil
}

// lostResponseError is why a response, or the request for one, was lost.
type lostResponseError struct{ error }

// silentReader starts silence again with any bytes it reads.
type silentReader struct {
	io.Reader
	silence *time.Timer
}

func (r silentReader) Read(data []byte) (int, error) {
	n, err := r.Reader.Read(data)
	if n > 0 {
		r.silence.Reset(streamGetSilence)
	}
	return n, err
}
