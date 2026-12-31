package worlds

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eriicafes/go-workflow/internal/nativecore"
	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// sdkVectors are payloads the Workflow SDK encoded, written by
// testdata/payload/generate.mjs.
type sdkVectors struct {
	DeploymentKey []byte            `json:"deploymentKey"`
	ProjectID     string            `json:"projectId"`
	RunID         RunID             `json:"runId"`
	RunKey        []byte            `json:"runKey"`
	PublicKey     []byte            `json:"publicKey"`
	Values        map[string][]byte `json:"values"`
	Shapes        map[string][]byte `json:"shapes"`
	Encrypted     map[string][]byte `json:"encrypted"`
	Compressed    map[string][]byte `json:"compressed"`
	Stream        map[string][]byte `json:"stream"`
}

func loadSDKVectors(t *testing.T) sdkVectors {
	t.Helper()
	data, err := os.ReadFile("testdata/payload/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors sdkVectors
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	return vectors
}

func TestPayloadKeysMatchTheSDK(t *testing.T) {
	vectors := loadSDKVectors(t)
	runKey, err := DeriveRunKey(vectors.DeploymentKey, vectors.ProjectID, vectors.RunID)
	if err != nil || !bytes.Equal(runKey, vectors.RunKey) {
		t.Fatalf("run key = %x err=%v, want %x", runKey, err, vectors.RunKey)
	}
	keys, err := NewRunKeys(runKey)
	if err != nil || !bytes.Equal(keys.PublicKey, vectors.PublicKey) {
		t.Fatalf("public key = %x err=%v, want %x", keys.PublicKey, err, vectors.PublicKey)
	}
	if got := DecodePublicKey(EncodePublicKey(keys.PublicKey)); !bytes.Equal(got, keys.PublicKey) {
		t.Fatalf("public key round trip = %x", got)
	}
}

func TestPayloadDecodesSDKValues(t *testing.T) {
	vectors := loadSDKVectors(t)
	decode := func(name string, target any) {
		t.Helper()
		if err := DecodePayload(vectors.Values[name], nil, target); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}

	var object struct {
		S      string
		N      float64
		I      int
		B      bool
		Z      *int
		Arr    []any
		Nested map[string]int
	}
	decode("object", &object)
	if object.S != "hi" || object.N != 1.5 || object.I != 42 || !object.B || object.Z != nil || !reflect.DeepEqual(object.Arr, []any{1.0, "a"}) || object.Nested["x"] != 1 {
		t.Fatalf("object = %+v", object)
	}
	var data, empty []byte
	decode("bytes", &data)
	decode("emptyBytes", &empty)
	if !bytes.Equal(data, []byte{1, 2, 3}) || empty == nil || len(empty) != 0 {
		t.Fatalf("bytes = %v %v", data, empty)
	}
	var date time.Time
	decode("date", &date)
	if !date.Equal(time.Date(2024, 1, 2, 3, 4, 5, 678e6, time.UTC)) {
		t.Fatalf("date = %v", date)
	}
	var number *big.Int
	decode("bigint", &number)
	if number.String() != "12345678901234567890" {
		t.Fatalf("bigint = %v", number)
	}
	var m map[int]string
	decode("map", &m)
	if !reflect.DeepEqual(m, map[int]string{1: "a", 2: "b"}) {
		t.Fatalf("map = %v", m)
	}
	var u *url.URL
	decode("url", &u)
	if u.String() != "https://example.com/a?b=c" {
		t.Fatalf("url = %v", u)
	}
	var header http.Header
	decode("headers", &header)
	if header.Get("Content-Type") != "text/plain" || header.Get("X-A") != "1" {
		t.Fatalf("headers = %v", header)
	}
	var specials []float64
	decode("specials", &specials)
	if !math.IsNaN(specials[0]) || !math.Signbit(specials[1]) || !math.IsInf(specials[2], 1) || !math.IsInf(specials[3], -1) || specials[4] != 1 {
		t.Fatalf("specials = %v", specials)
	}
	var top string
	decode("string", &top)
	var repeated []any
	decode("repeated", &repeated)
	var holes []*int
	decode("holes", &holes)
	if top != "top" || !reflect.DeepEqual(repeated, []any{"a", "a", map[string]any{"k": "a"}}) || len(holes) != 3 || holes[1] != nil || *holes[2] != 3 {
		t.Fatalf("top=%q repeated=%v holes=%v", top, repeated, holes)
	}
}

func TestPayloadDecodesSDKErrors(t *testing.T) {
	vectors := loadSDKVectors(t)
	var err error
	if decodeErr := DecodePayload(vectors.Values["error"], nil, &err); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	if err.Error() != "outer" || errors.Unwrap(err) != nil && errors.Unwrap(err).Error() != "inner" {
		t.Fatalf("error = %v", err)
	}
	recorded := err.(*Error)
	if recorded.Type != "Error" || recorded.Cause == nil || recorded.Cause.Message != "inner" || recorded.Cause.Cause != nil {
		t.Fatalf("chain = %+v", recorded)
	}
	var fatal error
	if decodeErr := DecodePayload(vectors.Values["fatal"], nil, &fatal); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	var target FatalError
	if !errors.As(fatal, &target) || fatal.Error() != "fatal" {
		t.Fatalf("fatal = %v", fatal)
	}
	var retryable error
	if decodeErr := DecodePayload(vectors.Values["retryable"], nil, &retryable); decodeErr != nil {
		t.Fatal(decodeErr)
	}
	var retry RetryableError
	if !errors.As(retryable, &retry) || retry.After < 24*time.Hour {
		t.Fatalf("retryable = %v after %v", retryable, retry.After)
	}
}

func TestPayloadDecodesSDKShapesAndEnvelopes(t *testing.T) {
	vectors := loadSDKVectors(t)
	keys, err := NewRunKeys(vectors.RunKey)
	if err != nil {
		t.Fatal(err)
	}
	var arguments []struct{ N int }
	if err := DecodePayload(vectors.Shapes["workflowArguments"], nil, &arguments); err != nil || len(arguments) != 1 || arguments[0].N != 1 {
		t.Fatalf("workflow arguments = %+v err=%v", arguments, err)
	}
	var step struct{ Args []struct{ N int } }
	if err := DecodePayload(vectors.Shapes["stepArguments"], nil, &step); err != nil || len(step.Args) != 1 || step.Args[0].N != 1 {
		t.Fatalf("step arguments = %+v err=%v", step, err)
	}
	for _, name := range []string{"encr", "encp"} {
		var value struct{ Secret string }
		if err := DecodePayload(vectors.Encrypted[name], keys, &value); err != nil || value.Secret != "x" {
			t.Fatalf("%s = %+v err=%v", name, value, err)
		}
		if err := DecodePayload(vectors.Encrypted[name], nil, &value); !errors.Is(err, ErrPayloadInvalid) {
			t.Fatalf("%s without a key: %v", name, err)
		}
	}
	for _, name := range []string{"zstd", "gzip"} {
		if PeekPayload(vectors.Compressed[name]) != PayloadPrefix(name) {
			t.Fatalf("%s vector is %q", name, PeekPayload(vectors.Compressed[name]))
		}
		text, err := OpenPayload(vectors.Compressed[name], nil)
		plain, _ := OpenPayload(vectors.Compressed["plain"], nil)
		if err != nil || !bytes.Equal(text, plain) {
			t.Fatalf("%s: err=%v", name, err)
		}
	}
	for name, frame := range vectors.Stream {
		chunks, err := DecodeStreamFrames(frame, keys)
		if err != nil || len(chunks) != 1 || string(chunks[0]) != "hi" {
			t.Fatalf("stream %s = %q err=%v", name, chunks, err)
		}
	}
}

type payloadRecord struct {
	Name     string            `json:"name"`
	Count    int               `json:"count,omitempty"`
	Data     []byte            `json:"data"`
	At       time.Time         `json:"at"`
	Big      *big.Int          `json:"big"`
	Link     *url.URL          `json:"link"`
	Header   http.Header       `json:"header"`
	Tags     map[string]string `json:"tags"`
	Scores   map[int]float64   `json:"scores"`
	Err      error             `json:"err"`
	Raw      json.RawMessage   `json:"raw"`
	Skip     string            `json:"-"`
	Embedded `json:"embedded"`
}

type Embedded struct{ Inner string }

func TestPayloadRoundTrips(t *testing.T) {
	keys, err := NewRunKeys(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	link, _ := url.Parse("https://example.com/x")
	value := payloadRecord{
		Name: strings.Repeat("long ", 300), Data: []byte{0, 1}, At: time.Date(2024, 5, 6, 7, 8, 9, 0, time.UTC),
		Big: big.NewInt(-5), Link: link, Header: http.Header{"X-Test": {"a", "b"}},
		Tags: map[string]string{"b": "2", "a": "1"}, Scores: map[int]float64{2: 0.5, 1: 1},
		Err: FatalError{Cause: errors.New("nope")}, Raw: json.RawMessage(`{"k":[1,true]}`), Skip: "skipped",
		Embedded: Embedded{Inner: "in"},
	}
	for name, options := range map[string]PayloadOptions{
		"plain":  {},
		"gzip":   {},
		"encr":   {Keys: keys},
		"encp":   {SealTo: keys.PublicKey},
		"stored": {NoCompression: true},
	} {
		codec := ""
		if name == "gzip" {
			codec = "gzip"
		}
		t.Setenv("WORKFLOW_COMPRESSION_CODEC", codec)
		payload, err := EncodePayload(value, options)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		wantLabel := map[string]PayloadPrefix{"plain": PayloadPrefixZstd, "gzip": PayloadPrefixGzip, "encr": PayloadPrefixEncrypted, "encp": PayloadPrefixSealed, "stored": PayloadPrefixDevalue}[name]
		if PeekPayload(payload) != wantLabel {
			t.Fatalf("%s label = %q", name, PeekPayload(payload))
		}
		var got payloadRecord
		if err := DecodePayload(payload, keys, &got); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got.Name != value.Name || !bytes.Equal(got.Data, value.Data) || !got.At.Equal(value.At) || got.Big.Cmp(value.Big) != 0 ||
			got.Link.String() != link.String() || !reflect.DeepEqual(got.Header["X-Test"], []string{"a", "b"}) ||
			!reflect.DeepEqual(got.Tags, value.Tags) || !reflect.DeepEqual(got.Scores, value.Scores) || got.Skip != "" ||
			string(got.Raw) != `{"k":[1,true]}` || got.Inner != "in" {
			t.Fatalf("%s round trip = %+v", name, got)
		}
		var fatal FatalError
		if !errors.As(got.Err, &fatal) || got.Err.Error() != "nope" {
			t.Fatalf("%s error = %v", name, got.Err)
		}
	}
}

func TestPayloadStreamFrames(t *testing.T) {
	keys, _ := NewRunKeys(bytes.Repeat([]byte{9}, 32))
	sealer := keys.PublicKey
	var chunk []byte
	for _, frame := range []struct {
		keys   *RunKeys
		sealer []byte
	}{{nil, nil}, {keys, nil}, {nil, sealer}} {
		encoded, err := EncodeStreamFrame([]byte("chunk"), frame.keys, frame.sealer)
		if err != nil {
			t.Fatal(err)
		}
		chunk = append(chunk, encoded...)
	}
	values, err := DecodeStreamFrames(chunk, keys)
	if err != nil || len(values) != 3 || string(values[2]) != "chunk" {
		t.Fatalf("frames = %q err=%v", values, err)
	}
}

// coreOpen opens a payload with the native core alone, with the error
// OpenPayload gives it.
func coreOpen(data []byte, keys *RunKeys) ([]byte, error) {
	open := &protocol.PureCallOpen{Payload: data}
	if keys != nil {
		open.RunKey = keys.key
	}
	reply, err := nativecore.Pure(protocol.PureCall{Open: open})
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrPayloadInvalid, err)
	}
	text, _ := reply.Value.Value.Devalue()
	return text, nil
}

// checkOpen fails t unless OpenPayload and the native core answer data and
// keys with the same text or the same error, and OpenPayload keeps no
// reference to data.
func checkOpen(t *testing.T, data []byte, keys *RunKeys) {
	t.Helper()
	want, wantErr := coreOpen(data, keys)
	input := bytes.Clone(data)
	got, err := OpenPayload(input, keys)
	clear(input)
	if fmt.Sprint(err) != fmt.Sprint(wantErr) || errors.Is(err, ErrPayloadInvalid) != errors.Is(wantErr, ErrPayloadInvalid) {
		t.Fatalf("open %.80x: err = %v, the core's = %v", data, err, wantErr)
	}
	if !bytes.Equal(got, want) || (got == nil) != (want == nil) {
		t.Fatalf("open %.80x = %.80q, the core's = %.80q", data, got, want)
	}
}

// FuzzPayloadEncryption checks payloads and frames encrypted here against the
// native core: it opens each to the same text, and answers the same for
// each altered one. data is text to encrypt and, encrypted as it is, a
// payload whose inner layer may be anything.
func FuzzPayloadEncryption(f *testing.F) {
	keys, err := NewRunKeys(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		f.Fatal(err)
	}
	other, err := NewRunKeys(bytes.Repeat([]byte{8}, 32))
	if err != nil {
		f.Fatal(err)
	}
	inner := func(options PayloadOptions, text string) []byte {
		payload, err := EncodeDevaluePayload([]byte(text), options)
		if err != nil {
			f.Fatal(err)
		}
		return payload
	}
	long := `["` + strings.Repeat("workflow ", 400) + `"]`
	zstd := inner(PayloadOptions{}, long)
	for _, data := range [][]byte{
		nil, []byte("de"), []byte("devl"), []byte(`["a"]`), []byte(`devl["a"]`), []byte("DEVL[1]"), []byte("abcd[1]"),
		[]byte("encr"), append([]byte("encr"), make([]byte, 27)...), append([]byte("encr"), make([]byte, 28)...),
		[]byte("encp"), append([]byte("encp"), make([]byte, 59)...), append([]byte("encp"), make([]byte, 60)...),
		[]byte(long), zstd, zstd[:len(zstd)-3], append([]byte("zstd"), zstd...), []byte("gzip"),
		inner(PayloadOptions{Keys: keys}, long), inner(PayloadOptions{SealTo: keys.PublicKey}, long),
	} {
		f.Add(data, uint(0), byte(1))
		f.Add(data, uint(17), byte(0x80))
	}
	f.Fuzz(func(t *testing.T, data []byte, at uint, flip byte) {
		for _, k := range []*RunKeys{nil, keys, other} {
			checkOpen(t, data, k)
		}
		wrapped := keys.aead.Seal([]byte("encr"), nil, data, nil)
		payload, err := EncodeDevaluePayload(data, PayloadOptions{Keys: keys})
		if err != nil {
			t.Fatal(err)
		}
		frame, err := EncodeDevalueStreamFrame(data, keys, nil)
		if err != nil {
			t.Fatal(err)
		}
		if size := binary.BigEndian.Uint32(frame); int(size) != len(frame)-4 || PeekPayload(frame[4:]) != PayloadPrefixEncrypted {
			t.Fatalf("frame = %.80x", frame)
		}
		for _, encrypted := range [][]byte{payload, frame[4:]} {
			if text, err := coreOpen(encrypted, keys); err != nil || !bytes.Equal(text, data) {
				t.Fatalf("the core opens %.80q as %.80q err=%v", data, text, err)
			}
		}
		for _, encrypted := range [][]byte{wrapped, payload, frame[4:]} {
			for _, k := range []*RunKeys{nil, keys, other} {
				checkOpen(t, encrypted, k)
			}
			checkOpen(t, encrypted[:at%uint(len(encrypted))], keys)
			altered := bytes.Clone(encrypted)
			altered[at%uint(len(altered))] ^= flip
			checkOpen(t, altered, keys)
		}

		plain, err := EncodeDevalueStreamFrame(data, nil, nil)
		core, coreErr := pureBytes(protocol.PureCall{WriteFrame: &protocol.PureCallWriteFrame{Value: protocol.DevalueValue(data), Protection: new(protection(nil, nil)), Entropy: entropy()}})
		if err != nil || coreErr != nil || !bytes.Equal(plain, core) {
			t.Fatalf("plain frame = %.80x err=%v, the core's = %.80x err=%v", plain, err, core, coreErr)
		}
	})
}

// TestEncryptedPayloadIsCompressedAsTheCoreCompresses checks the layer
// inside the encryption against the core's own, for each codec, spec version and size.
func TestEncryptedPayloadIsCompressedAsTheCoreCompresses(t *testing.T) {
	keys, err := NewRunKeys(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	for _, codec := range []string{"zstd", "gzip"} {
		t.Setenv("WORKFLOW_COMPRESSION_CODEC", codec)
		for _, size := range []int{1, 1000, 1100, 200_000} {
			text := []byte(`["` + strings.Repeat("a", size) + `"]`)
			for _, options := range []PayloadOptions{{}, {NoCompression: true}, {SpecVersion: 4}, {SpecVersion: 5}} {
				want, err := EncodeDevaluePayload(text, options)
				if err != nil {
					t.Fatal(err)
				}
				options.Keys = keys
				payload, err := EncodeDevaluePayload(text, options)
				if err != nil || PeekPayload(payload) != PayloadPrefixEncrypted {
					t.Fatalf("payload = %.40x err=%v", payload, err)
				}
				if got, err := keys.aead.Open(nil, nil, payload[4:], nil); err != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s %d bytes %+v: inner = %.40x err=%v, want %.40x", codec, size, options, got, err, want)
				}
				checkOpen(t, payload, keys)
			}
		}
	}
}

// TestPayloadEncryptionNoncesAreNew encrypts the same text from many
// goroutines and checks that no nonce repeats.
func TestPayloadEncryptionNoncesAreNew(t *testing.T) {
	keys, err := NewRunKeys(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	var seen sync.Map
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for i := range 2000 {
				frame, err := EncodeDevalueStreamFrame([]byte(`["a"]`), keys, nil)
				if err != nil {
					t.Error(err)
					return
				}
				payload := frame[4:]
				if i%100 == 0 {
					if payload, err = EncodeDevaluePayload([]byte(`["a"]`), PayloadOptions{Keys: keys}); err != nil {
						t.Error(err)
						return
					}
				}
				if _, loaded := seen.LoadOrStore([12]byte(payload[4:16]), true); loaded {
					t.Errorf("nonce %x repeats", payload[4:16])
				}
				if text, err := OpenPayload(payload, keys); err != nil || string(text) != `["a"]` {
					t.Errorf("open = %q err=%v", text, err)
				}
			}
		})
	}
	group.Wait()
}

// TestPayloadsWithoutUsableKeysAreRefused checks that a RunKeys NewRunKeys
// did not make never leaves a payload unencrypted.
func TestPayloadsWithoutUsableKeysAreRefused(t *testing.T) {
	const want = "the run key is 0 bytes, not 32"
	if frame, err := EncodeDevalueStreamFrame([]byte("[1]"), &RunKeys{}, nil); err == nil || err.Error() != want {
		t.Fatalf("frame = %x err=%v", frame, err)
	}
	if payload, err := EncodeDevaluePayload([]byte("[1]"), PayloadOptions{Keys: &RunKeys{}}); err == nil || err.Error() != want {
		t.Fatalf("payload = %x err=%v", payload, err)
	}
	checkOpen(t, append([]byte("encr"), make([]byte, 40)...), &RunKeys{})
}

// TestPayloadsMatchTheNativeCoresVectors opens the payload vectors of the
// workflow-sdk-native checkout beside this module, and opens with the native
// core what is written for those that wrap one.
func TestPayloadsMatchTheNativeCoresVectors(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "workflow-sdk-native", "spec", "vectors", "payload", "*.json"))
	if err != nil || len(files) == 0 {
		t.Skip("no workflow-sdk-native checkout beside this module")
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var vector struct {
			Kind, RunKey, Payload, Text, TextHex, PublicKey, Compression, Encryption, Outer, Error string
		}
		if err := json.Unmarshal(data, &vector); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		t.Run(filepath.Base(file), func(t *testing.T) {
			var keys *RunKeys
			if vector.RunKey != "" {
				key, err := hex.DecodeString(vector.RunKey)
				if err != nil {
					t.Fatal(err)
				}
				if keys, err = NewRunKeys(key); err != nil {
					t.Fatal(err)
				}
			}
			text := []byte(vector.Text)
			if vector.TextHex != "" {
				if text, err = hex.DecodeString(vector.TextHex); err != nil {
					t.Fatal(err)
				}
			}
			switch vector.Kind {
			case "open":
				payload, err := hex.DecodeString(vector.Payload)
				if err != nil {
					t.Fatal(err)
				}
				checkOpen(t, payload, keys)
				got, err := OpenPayload(payload, keys)
				if vector.Error != "" {
					if !errors.Is(err, ErrPayloadInvalid) {
						t.Fatalf("open = %.40q err=%v, want %s", got, err, vector.Error)
					}
				} else if err != nil || !bytes.Equal(got, text) {
					t.Fatalf("open = %.40q err=%v, want %.40q", got, err, text)
				}
			case "wrap":
				t.Setenv("WORKFLOW_COMPRESSION_CODEC", vector.Compression)
				options := PayloadOptions{NoCompression: vector.Compression == "none"}
				switch vector.Encryption {
				case "run":
					options.Keys = keys
				case "sealed":
					options.SealTo = keys.PublicKey
				}
				payload, err := EncodeDevaluePayload(text, options)
				if err != nil || string(PeekPayload(payload)) != vector.Outer {
					t.Fatalf("outer = %q err=%v, want %q", PeekPayload(payload), err, vector.Outer)
				}
				if got, err := coreOpen(payload, keys); err != nil || !bytes.Equal(got, text) {
					t.Fatalf("the core opens it as %.40q err=%v", got, err)
				}
			case "runKeys":
				if hex.EncodeToString(keys.PublicKey) != vector.PublicKey {
					t.Fatalf("public key = %x, want %s", keys.PublicKey, vector.PublicKey)
				}
			default:
				t.Fatalf("unknown kind %q", vector.Kind)
			}
		})
	}
}

// TestWriteGoPayloadVectors writes payloads Go encoded for
// testdata/payload/verify.mjs to decode with the Workflow SDK, when
// WORKFLOW_PAYLOAD_VECTORS_OUT names the file to write.
func TestWriteGoPayloadVectors(t *testing.T) {
	out := os.Getenv("WORKFLOW_PAYLOAD_VECTORS_OUT")
	if out == "" {
		t.Skip("set WORKFLOW_PAYLOAD_VECTORS_OUT to write Go payload vectors")
	}
	vectors := loadSDKVectors(t)
	keys, err := NewRunKeys(vectors.RunKey)
	if err != nil {
		t.Fatal(err)
	}
	link, _ := url.Parse("https://example.com/a?b=c")
	values := map[string]any{
		"object":     map[string]any{"s": "hi", "n": 1.5, "list": []any{1, "a"}},
		"bytes":      []byte{1, 2, 3},
		"date":       time.Date(2024, 1, 2, 3, 4, 5, 678e6, time.UTC),
		"bigint":     big.NewInt(42),
		"map":        map[int]string{1: "a"},
		"url":        link,
		"headers":    http.Header{"Content-Type": {"text/plain"}},
		"error":      errors.New("boom"),
		"fatal":      FatalError{Cause: errors.New("fatal")},
		"retryable":  RetryableError{Cause: errors.New("later"), After: time.Hour},
		"conflict":   &HookConflictError{Token: "tok", RunID: "wrun_1", Start: true},
		"claimed":    &HookForceClaimedError{Token: "tok", RunID: "wrun_2", HookID: "hook_2"},
		"notFound":   &HookNotFoundError{Token: "tok"},
		"expired":    &RunExpiredError{RunID: "wrun_3", RunStatus: StatusCompleted},
		"streamGone": &StreamExpiredError{RunID: "wrun_4", StreamID: "strm_1"},
		"large":      strings.Repeat("workflow ", 400),
	}
	result := map[string]map[string]string{"plain": {}, "encr": {}, "encp": {}, "stream": {}}
	for name, value := range values {
		if err, ok := value.(error); ok {
			// Encode as an error value, as the runtime does.
			value = struct{ E error }{err}
		}
		for mode, options := range map[string]PayloadOptions{"plain": {}, "encr": {Keys: keys}, "encp": {SealTo: keys.PublicKey}} {
			payload, err := EncodePayload(value, options)
			if err != nil {
				t.Fatal(err)
			}
			result[mode][name] = base64.StdEncoding.EncodeToString(payload)
		}
	}
	sealer := keys.PublicKey
	for mode, frame := range map[string]struct {
		keys   *RunKeys
		sealer []byte
	}{"plain": {}, "encr": {keys, nil}, "encp": {nil, sealer}} {
		encoded, err := EncodeStreamFrame([]byte("hi"), frame.keys, frame.sealer)
		if err != nil {
			t.Fatal(err)
		}
		result["stream"][mode] = base64.StdEncoding.EncodeToString(encoded)
	}
	// The messages Go writes for a flow route, as a remoteworld.Executor sends
	// them.
	result["queue"] = map[string]string{}
	for name, invoke := range map[string]WorkflowInvokePayload{
		"flow":     {RunID: "wrun_01", RunSpecVersion: SpecVersion},
		"recovery": {RunID: "wrun_01", RunSpecVersion: SpecVersion, Recovery: true, CompleteWaits: []string{"wait_01"}, DeploymentMismatchRetryCount: 1},
		"step":     {RunID: "wrun_01", RunSpecVersion: SpecVersion, StepID: "step_01", StepName: "step//example.com/app//send", StepAttempt: 2, StepResent: true},
	} {
		body, err := json.Marshal(QueuePayload{WorkflowInvoke: &invoke})
		if err != nil {
			t.Fatal(err)
		}
		result["queue"][name] = string(body)
	}
	data, _ := json.MarshalIndent(result, "", "\t")
	if err := os.WriteFile(out, data, 0o644); err != nil {
		t.Fatal(err)
	}
}
