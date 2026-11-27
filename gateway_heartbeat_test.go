// TestGatewayHeartbeatBeforeReady drives Session.Open against a fake gateway
// and asserts the client sends IDENTIFY, then a scheduled heartbeat carrying
// a null payload, before the server acknowledges it and emits READY.

package discordgo

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// gatewayTestIntervalEnv optionally overrides the HELLO heartbeat interval in
// milliseconds (minimum 1000) for slower test environments.
const gatewayTestIntervalEnv = "TEST_GATEWAY_HEARTBEAT_INTERVAL_MS"

// fakeGatewayHandler serves the minimal gateway flow: HELLO, IDENTIFY, one
// scheduled heartbeat, heartbeat ACK, READY. Handler problems are reported on
// errCh (never via t.Fatal, which is invalid off the test goroutine) and the
// first invocation closes doneCh when it returns.
func fakeGatewayHandler(intervalMS int, errCh chan<- error, doneCh chan<- struct{}, once *sync.Once) http.HandlerFunc {
	var upgrader websocket.Upgrader
	return func(w http.ResponseWriter, r *http.Request) {
		defer once.Do(func() { close(doneCh) })

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			errCh <- fmt.Errorf("upgrade: %w", err)
			return
		}
		defer conn.Close()

		// HELLO arms the client's heartbeat scheduler and identify flow.
		hello := fmt.Sprintf(`{"op":10,"d":{"heartbeat_interval":%d}}`, intervalMS)
		if err := writeGatewayFrame(conn, hello); err != nil {
			errCh <- fmt.Errorf("send HELLO: %w", err)
			return
		}

		var frame struct {
			Op int              `json:"op"`
			D  json.RawMessage `json:"d"`
		}

		// IDENTIFY must arrive before any heartbeat.
		conn.SetReadDeadline(time.Now().Add(15 * time.Second))
		if err := conn.ReadJSON(&frame); err != nil {
			errCh <- fmt.Errorf("read IDENTIFY: %w", err)
			return
		}
		if frame.Op != 2 {
			errCh <- fmt.Errorf("first frame: expected opcode 2 (IDENTIFY), got %d", frame.Op)
			return
		}
		var identify struct {
			Token string `json:"token"`
		}
		if frame.D == nil {
			errCh <- errors.New("IDENTIFY: missing payload")
			return
		}
		if err := json.Unmarshal(frame.D, &identify); err != nil {
			errCh <- fmt.Errorf("IDENTIFY: bad payload: %w", err)
			return
		}
		if identify.Token != "Bot test" {
			errCh <- fmt.Errorf("IDENTIFY token: expected %q, got %q", "Bot test", identify.Token)
			return
		}

		// The scheduled heartbeat must carry a null "d": no dispatch sequence
		// has been acknowledged yet. Allow up to four intervals plus margin.
		conn.SetReadDeadline(time.Now().Add(4*time.Duration(intervalMS)*time.Millisecond + 20*time.Second))
		frame.D = nil
		if err := conn.ReadJSON(&frame); err != nil {
			errCh <- fmt.Errorf("read heartbeat: %w", err)
			return
		}
		if frame.Op != 1 {
			errCh <- fmt.Errorf("second frame: expected opcode 1 (HEARTBEAT), got %d", frame.Op)
			return
		}
		if string(frame.D) != "null" {
			got := "missing"
			if frame.D != nil {
				got = string(frame.D)
			}
			errCh <- fmt.Errorf("heartbeat payload: expected JSON null, got %s", got)
			return
		}

		// Acknowledge the heartbeat, then emit READY.
		if err := writeGatewayFrame(conn, `{"op":11}`); err != nil {
			errCh <- fmt.Errorf("send heartbeat ACK: %w", err)
			return
		}
		const ready = `{"op":0,"s":1,"t":"READY","d":{"v":6,"user":{"id":"123456789012345678","username":"heartbeat-test-bot","discriminator":"0001","bot":true},"guilds":[],"session_id":"heartbeat-test-session"}}`
		if err := writeGatewayFrame(conn, ready); err != nil {
			errCh <- fmt.Errorf("send READY: %w", err)
			return
		}

		// Drain until the client closes; read errors here are expected.
		conn.SetReadDeadline(time.Now().Add(15 * time.Second))
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}
}

// writeGatewayFrame sends one text frame with a bounded write deadline.
func writeGatewayFrame(conn *websocket.Conn, payload string) error {
	conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	return conn.WriteMessage(websocket.TextMessage, []byte(payload))
}

func TestGatewayHeartbeatBeforeReady(t *testing.T) {
	interval := 1500
	if v := os.Getenv(gatewayTestIntervalEnv); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("%s: invalid value %q: %v", gatewayTestIntervalEnv, v, err)
		}
		if n < 1000 {
			n = 1000 // too-small intervals race with ACK handling
		}
		interval = n
	}

	errCh := make(chan error, 8)
	handlerDone := make(chan struct{})
	server := httptest.NewServer(fakeGatewayHandler(interval, errCh, handlerDone, &sync.Once{}))
	defer server.Close()

	s, err := New("Bot test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.gateway = strings.Replace(server.URL, "http", "ws", 1)

	readyCh := make(chan struct{})
	s.AddHandlerOnce(func(*Session, *Ready) { close(readyCh) })

	if err := s.Open(); err != nil {
		t.Fatalf("Open: %v", err)
	}

	select {
	case <-readyCh:
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for READY")
	}

	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	select {
	case <-handlerDone:
	case <-time.After(20 * time.Second):
		t.Error("timed out waiting for fake gateway handler to finish")
	}

	// All handler assertions run before READY, so any recorded errors are
	// final at this point.
drain:
	for {
		select {
		case err := <-errCh:
			t.Errorf("fake gateway handler: %v", err)
		default:
			break drain
		}
	}
}
