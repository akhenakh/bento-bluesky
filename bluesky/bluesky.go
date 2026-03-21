package bluesky

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/warpstreamlabs/bento/public/service"
)

const (
	fieldEndpoint    = "endpoint"
	fieldCollections = "collections"
	fieldCursorFile  = "cursor_file"
	fieldMaxBuffer   = "max_buffer"

	defaultEndpoint = "wss://jetstream2.us-east.bsky.network/subscribe"
	pingInterval    = 30 * time.Second
	reconnectDelay  = 5 * time.Second
	readDeadline    = pingInterval * 2
)

// JetstreamEvent is the top-level envelope delivered by Jetstream.
type JetstreamEvent struct {
	Did    string          `json:"did"`
	TimeUs int64           `json:"time_us"`
	Kind   string          `json:"kind"`
	Commit *CommitEvent    `json:"commit,omitempty"`
	Raw    json.RawMessage `json:"-"`
}

// CommitEvent carries AT Protocol commit details.
type CommitEvent struct {
	Rev        string          `json:"rev"`
	Operation  string          `json:"operation"`
	Collection string          `json:"collection"`
	RKey       string          `json:"rkey"`
	Record     json.RawMessage `json:"record,omitempty"`
	CID        string          `json:"cid,omitempty"`
}

type Post struct {
	Type      string    `json:"$type"`
	Text      string    `json:"text"`
	CreatedAt time.Time `json:"createdAt"`
	Langs     []string  `json:"langs,omitempty"`
	Tags      []string  `json:"tags,omitempty"` // ← official tags field
}

// Community geo lexicon record (community.lexicon.location.geo or similar)
type GeoRecord struct {
	Type      string  `json:"$type"`
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Radius    float64 `json:"radiusKm,omitempty"`
	// venue lexicon adds:
	VenueID   string `json:"venueId,omitempty"` // Foursquare OS Places ID
	VenueName string `json:"venueName,omitempty"`
}

func blueskyInputSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Summary("Streams events from the Bluesky Jetstream WebSocket API.").
		Description(`
Connects to the Bluesky Jetstream service and emits AT Protocol events as
Bento messages. Each message is a raw JSON object with the fields:

- `+"`did`"+` — the DID of the account that produced the event
- `+"`time_us`"+` — Unix microsecond timestamp
- `+"`kind`"+` — one of `+"`commit`"+`, `+"`identity`"+`, `+"`account`"+`
- `+"`commit`"+` — present when kind is `+"`commit`"+`; contains `+"`collection`"+`, `+"`operation`"+`, `+"`record`"+`, etc.

The plugin reconnects automatically on network errors. Set `+"`cursor_file`"+` to
persist the stream cursor across restarts.
`).
		Fields(
			service.NewStringField(fieldEndpoint).
				Description("Jetstream WebSocket endpoint URL.").
				Default(defaultEndpoint),
			service.NewStringListField(fieldCollections).
				Description("AT Protocol collection NSIDs to subscribe to. Leave empty for all events.").
				Default([]any{"app.bsky.feed.post"}),
			service.NewStringField(fieldCursorFile).
				Description("Optional path to a file used to persist the last cursor (time_us). When set, the plugin resumes from the last position after a restart.").
				Default(""),
			service.NewIntField(fieldMaxBuffer).
				Description("Size of the internal event buffer channel.").
				Default(512),
		)
}

func init() {
	err := service.RegisterInput("bluesky_jetstream", blueskyInputSpec(),
		func(pConf *service.ParsedConfig, res *service.Resources) (service.Input, error) {
			return newBlueskyInput(pConf, res.Logger())
		},
	)
	if err != nil {
		panic(err)
	}
}

type blueskyInput struct {
	endpoint    string
	collections []string
	cursorFile  string
	maxBuffer   int
	logger      *service.Logger

	mu       sync.Mutex
	cursor   int64 // last time_us seen
	eventsCh chan []byte

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newBlueskyInput(conf *service.ParsedConfig, logger *service.Logger) (*blueskyInput, error) {
	endpoint, err := conf.FieldString(fieldEndpoint)
	if err != nil {
		return nil, err
	}
	collections, err := conf.FieldStringList(fieldCollections)
	if err != nil {
		return nil, err
	}
	cursorFile, err := conf.FieldString(fieldCursorFile)
	if err != nil {
		return nil, err
	}
	maxBuffer, err := conf.FieldInt(fieldMaxBuffer)
	if err != nil {
		return nil, err
	}

	return &blueskyInput{
		endpoint:    endpoint,
		collections: collections,
		cursorFile:  cursorFile,
		maxBuffer:   maxBuffer,
		logger:      logger,
	}, nil
}

// Connect is called once by Bento before the first Read. It starts the
// background goroutine that manages the WebSocket connection.
func (b *blueskyInput) Connect(ctx context.Context) error {
	if b.eventsCh != nil {
		return nil // already connected
	}

	b.eventsCh = make(chan []byte, b.maxBuffer)
	b.ctx, b.cancel = context.WithCancel(context.Background())

	// Restore cursor from disk if available.
	if b.cursorFile != "" {
		if c, err := loadCursor(b.cursorFile); err == nil {
			b.cursor = c
			b.logger.Infof("Resuming from cursor %d", c)
		}
	}

	b.wg.Add(1)
	go b.runLoop()

	return nil
}

// Read delivers the next event to Bento. It blocks until an event is
// available or the context is cancelled.
func (b *blueskyInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-b.ctx.Done():
		return nil, nil, service.ErrEndOfInput
	case raw, ok := <-b.eventsCh:
		if !ok {
			return nil, nil, service.ErrEndOfInput
		}

		msg := service.NewMessage(raw)

		// Expose top-level fields as metadata for easy filtering in pipelines.
		var evt JetstreamEvent
		if err := json.Unmarshal(raw, &evt); err == nil {
			msg.MetaSet("bluesky_did", evt.Did)
			msg.MetaSet("bluesky_kind", evt.Kind)
			msg.MetaSet("bluesky_time_us", fmt.Sprintf("%d", evt.TimeUs))
			if evt.Commit != nil {
				msg.MetaSet("bluesky_collection", evt.Commit.Collection)
				msg.MetaSet("bluesky_operation", evt.Commit.Operation)
			}
			// Advance cursor; persist asynchronously.
			b.mu.Lock()
			b.cursor = evt.TimeUs
			b.mu.Unlock()
			if b.cursorFile != "" {
				go func(c int64) { _ = saveCursor(b.cursorFile, c) }(evt.TimeUs)
			}
		}

		noop := func(ctx context.Context, err error) error { return nil }
		return msg, noop, nil
	}
}

// Close shuts down the background goroutine and waits for it to finish.
func (b *blueskyInput) Close(ctx context.Context) error {
	if b.cancel != nil {
		b.cancel()
	}
	done := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	return nil
}

// runLoop keeps reconnecting until the input context is cancelled.
// It iterates over reconnect attempts, logs errors, and applies a delay
// defined by `reconnectDelay`. The loop exits when the context is cancelled.
func (b *blueskyInput) runLoop() {
	defer b.wg.Done()
	defer close(b.eventsCh)

	for {
		select {
		case <-b.ctx.Done():
			return
		default:
		}

		if err := b.connectAndRead(); err != nil {
			if b.ctx.Err() != nil {
				return // clean shutdown
			}
			b.logger.Errorf("Jetstream connection error: %v — reconnecting in %s", err, reconnectDelay)
			select {
			case <-b.ctx.Done():
				return
			case <-time.After(reconnectDelay):
			}
		}
	}
}

// connectAndRead opens a single WebSocket connection and reads events until
// the connection is lost or the context is cancelled.
// It establishes the WebSocket, handles pings, reads inbound messages,
// and forwards them to the input channel. Errors are returned to
// trigger reconnection logic.
func (b *blueskyInput) connectAndRead() error {
	u, err := b.buildURL()
	if err != nil {
		return fmt.Errorf("build url: %w", err)
	}

	b.logger.Infof("Connecting to %s", u)
	conn, _, err := websocket.DefaultDialer.DialContext(b.ctx, u, nil)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	b.logger.Info("Connected to Jetstream")

	// Pong handler resets the read deadline, keeping the connection alive.
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(readDeadline))
	})

	// Ping loop — runs until the connection closes or context is done.
	pingDone := make(chan struct{})
	go func() {
		defer close(pingDone)
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-b.ctx.Done():
				return
			case <-pingDone:
				return
			case <-ticker.C:
				if err := conn.WriteMessage(websocket.PingMessage, nil); err != nil {
					return
				}
			}
		}
	}()
	defer func() { <-pingDone }()

	for {
		// Check for shutdown before every read.
		select {
		case <-b.ctx.Done():
			_ = conn.WriteMessage(
				websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, "shutdown"),
			)
			return nil
		default:
		}

		_ = conn.SetReadDeadline(time.Now().Add(readDeadline))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			if b.ctx.Err() != nil {
				return nil // shutdown, not an error
			}
			return fmt.Errorf("read: %w", err)
		}

		// Non-blocking send — drop the event if the consumer is backpressured.
		select {
		case b.eventsCh <- raw:
		case <-b.ctx.Done():
			return nil
		default:
			b.logger.Warn("Event buffer full; dropping event")
		}
	}
}

// buildURL constructs the Jetstream subscribe URL with query parameters.
func (b *blueskyInput) buildURL() (string, error) {
	u, err := url.Parse(b.endpoint)
	if err != nil {
		return "", err
	}
	q := u.Query()
	for _, c := range b.collections {
		if c = strings.TrimSpace(c); c != "" {
			q.Add("wantedCollections", c)
		}
	}
	b.mu.Lock()
	cursor := b.cursor
	b.mu.Unlock()
	if cursor > 0 {
		q.Set("cursor", fmt.Sprintf("%d", cursor))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func saveCursor(path string, cursor int64) error {
	data := fmt.Sprintf("%d", cursor)
	return writeFile(path, []byte(data))
}

func loadCursor(path string) (int64, error) {
	data, err := readFile(path)
	if err != nil {
		return 0, err
	}
	var c int64
	_, err = fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &c)
	return c, err
}
