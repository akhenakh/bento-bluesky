package bluesky

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/warpstreamlabs/bento/public/service"
)

// ---- helpers ----

var upgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

// mockJetstream starts a test HTTP server that speaks WebSocket and sends
// the given events, then closes the connection cleanly.
func mockJetstream(t *testing.T, events []JetstreamEvent) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)
		defer conn.Close()

		for _, evt := range events {
			raw, err := json.Marshal(evt)
			require.NoError(t, err)
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, raw))
			time.Sleep(5 * time.Millisecond)
		}
		// Graceful close.
		_ = conn.WriteMessage(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "done"),
		)
	}))
	return srv
}

func wsURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func makeInput(t *testing.T, endpoint string, extraYAML string) *blueskyInput {
	t.Helper()
	yaml := `
endpoint: "` + endpoint + `"
collections:
  - app.bsky.feed.post
max_buffer: 64
` + extraYAML

	spec := blueskyInputSpec()
	pConf, err := spec.ParseYAML(yaml, nil)
	require.NoError(t, err)

	logger := service.MockResources().Logger()
	inp, err := newBlueskyInput(pConf, logger)
	require.NoError(t, err)
	return inp
}

// ---- tests ----

func TestBlueskyInput_ReceivesEvents(t *testing.T) {
	events := []JetstreamEvent{
		{
			Did:    "did:plc:abc123",
			TimeUs: 1_000_000,
			Kind:   "commit",
			Commit: &CommitEvent{
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				RKey:       "3abc",
				Record:     json.RawMessage(`{"text":"hello world","$type":"app.bsky.feed.post"}`),
			},
		},
		{
			Did:    "did:plc:def456",
			TimeUs: 2_000_000,
			Kind:   "commit",
			Commit: &CommitEvent{
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				RKey:       "3def",
				Record:     json.RawMessage(`{"text":"second post","$type":"app.bsky.feed.post"}`),
			},
		},
	}

	srv := mockJetstream(t, events)
	defer srv.Close()

	inp := makeInput(t, wsURL(srv.URL), "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, inp.Connect(ctx))
	defer inp.Close(ctx)

	for i, want := range events {
		msg, _, err := inp.Read(ctx)
		require.NoError(t, err, "event %d", i)

		raw, err := msg.AsBytes()
		require.NoError(t, err)

		var got JetstreamEvent
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.Equal(t, want.Did, got.Did)
		assert.Equal(t, want.TimeUs, got.TimeUs)
		assert.Equal(t, want.Kind, got.Kind)

		// Check metadata.
		did, _ := msg.MetaGet("bluesky_did")
		assert.Equal(t, want.Did, did)
		kind, _ := msg.MetaGet("bluesky_kind")
		assert.Equal(t, want.Kind, kind)
		col, _ := msg.MetaGet("bluesky_collection")
		assert.Equal(t, want.Commit.Collection, col)
	}
}

func TestBlueskyInput_MetadataFields(t *testing.T) {
	events := []JetstreamEvent{
		{
			Did:    "did:plc:meta",
			TimeUs: 9_999,
			Kind:   "commit",
			Commit: &CommitEvent{
				Operation:  "delete",
				Collection: "app.bsky.feed.like",
				RKey:       "rkey1",
			},
		},
	}

	srv := mockJetstream(t, events)
	defer srv.Close()

	inp := makeInput(t, wsURL(srv.URL), "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, inp.Connect(ctx))
	defer inp.Close(ctx)

	msg, _, err := inp.Read(ctx)
	require.NoError(t, err)

	timeUs, _ := msg.MetaGet("bluesky_time_us")
	assert.Equal(t, "9999", timeUs)
	op, _ := msg.MetaGet("bluesky_operation")
	assert.Equal(t, "delete", op)
}

func TestBlueskyInput_CursorPersistence(t *testing.T) {
	cursorFile := t.TempDir() + "/cursor.txt"

	events := []JetstreamEvent{
		{Did: "did:plc:x", TimeUs: 42_000, Kind: "identity"},
	}

	srv := mockJetstream(t, events)
	defer srv.Close()

	inp := makeInput(t, wsURL(srv.URL), `cursor_file: "`+cursorFile+`"`)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	require.NoError(t, inp.Connect(ctx))

	_, _, err := inp.Read(ctx)
	require.NoError(t, err)

	// Give the async cursor save a moment to complete.
	time.Sleep(50 * time.Millisecond)
	inp.Close(ctx)

	cursor, err := loadCursor(cursorFile)
	require.NoError(t, err)
	assert.Equal(t, int64(42_000), cursor)
}

func TestBlueskyInput_CleanShutdown(t *testing.T) {
	// Server that keeps the connection open indefinitely.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)
		defer conn.Close()
		// Block until the client disconnects.
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	inp := makeInput(t, wsURL(srv.URL), "")
	ctx := context.Background()
	require.NoError(t, inp.Connect(ctx))

	// Close should return promptly.
	closeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- inp.Close(closeCtx) }()

	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-closeCtx.Done():
		t.Fatal("Close did not return within the deadline")
	}
}

func TestBlueskyInput_BuildURL(t *testing.T) {
	inp := &blueskyInput{
		endpoint:    "wss://jetstream.example.com/subscribe",
		collections: []string{"app.bsky.feed.post", "app.bsky.feed.like"},
	}

	u, err := inp.buildURL()
	require.NoError(t, err)
	assert.Contains(t, u, "wantedCollections=app.bsky.feed.post")
	assert.Contains(t, u, "wantedCollections=app.bsky.feed.like")
	assert.NotContains(t, u, "cursor=") // no cursor yet

	inp.cursor = 12345
	u, err = inp.buildURL()
	require.NoError(t, err)
	assert.Contains(t, u, "cursor=12345")
}
