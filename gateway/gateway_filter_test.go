package gateway

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestDispatchFilter(t *testing.T) {
	var seen []EventType
	transport := baseTransport{
		logger: slog.Default(),
		filter: func(eventType EventType, data []byte) bool {
			seen = append(seen, eventType)
			return !bytes.Contains(data, []byte(`"channel_id":"2"`))
		},
	}

	// The payload isn't a valid message, so it's only dropped when it's never decoded.
	message, _ := transport.parseMessage(strings.NewReader(`{"op":0,"s":7,"t":"MESSAGE_CREATE","d":{"channel_id":"2","id":"not a snowflake"}}`))
	if message == nil {
		t.Fatal("got nil message for a filtered event")
	}
	if _, ok := message.D.(EventFiltered); !ok {
		t.Errorf("got %T, want EventFiltered", message.D)
	}
	if message.S != 7 {
		t.Errorf("got seq %d, want 7", message.S)
	}

	message, _ = transport.parseMessage(strings.NewReader(`{"op":0,"s":8,"t":"MESSAGE_DELETE","d":{"id":"3","channel_id":"1"}}`))
	if _, ok := message.D.(EventMessageDelete); !ok {
		t.Errorf("got %T, want EventMessageDelete", message.D)
	}

	seen = nil
	for _, data := range []string{
		`{"op":0,"s":1,"t":"READY","d":{"v":10,"session_id":"a","channel_id":"2"}}`,
		`{"op":0,"s":2,"t":"RESUMED","d":{"channel_id":"2"}}`,
		`{"op":11}`,
	} {
		message, _ := transport.parseMessage(strings.NewReader(data))
		if _, ok := message.D.(EventFiltered); ok {
			t.Errorf("%s was filtered", data)
		}
	}
	if len(seen) != 0 {
		t.Errorf("filter was called for %v", seen)
	}
}
