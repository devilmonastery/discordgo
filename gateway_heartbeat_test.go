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
	"sync/atomic"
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
			Op int             `json:"op"`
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

// gatewayFrame is one decoded gateway packet: opcode plus the raw "d" payload,
// so a test can tell an explicit null apart from an absent field or a number.
type gatewayFrame struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d"`
}

// readGatewayFrame reads one gateway packet with a bounded read deadline.
func readGatewayFrame(conn *websocket.Conn, timeout time.Duration) (gatewayFrame, error) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	var f gatewayFrame
	err := conn.ReadJSON(&f)
	return f, err
}

// drainGatewayConn discards packets until the client closes the connection or
// timeout passes. A failed read ends a websocket connection, so it is only used
// where nothing else is read from that connection afterwards.
func drainGatewayConn(conn *websocket.Conn, timeout time.Duration) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

// reportGatewayErrors reports every protocol problem a fake gateway handler
// recorded. Handlers run on their own goroutine and cannot call t.Fatal, so they
// publish failures on errCh instead.
func reportGatewayErrors(t *testing.T, errCh chan error) {
	t.Helper()
	for {
		select {
		case err := <-errCh:
			t.Errorf("fake gateway handler: %v", err)
		default:
			return
		}
	}
}

// waitForHeartbeatReply reads packets until the client answers the ping sent at
// sent with a heartbeat carrying payload, and returns how long that took. A
// heartbeat the client scheduled itself carries a different payload and is
// skipped, so a racing scheduler tick is not mistaken for the answer.
func waitForHeartbeatReply(conn *websocket.Conn, payload string, sent time.Time, timeout time.Duration) (time.Duration, error) {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0, fmt.Errorf("no heartbeat carrying %q within %s", payload, timeout)
		}
		f, err := readGatewayFrame(conn, remaining)
		if err != nil {
			return 0, fmt.Errorf("read heartbeat after ping (waited %s): %w", timeout, err)
		}
		if f.Op != 1 {
			return 0, fmt.Errorf("expected a heartbeat answering the ping, got opcode %d", f.Op)
		}
		if string(f.D) == payload {
			return time.Since(sent), nil
		}
	}
}

const (
	// gatewayPingTimeout bounds how long a fake gateway waits for the client to
	// answer an opcode 1 ping at all.
	gatewayPingTimeout = 10 * time.Second

	// gatewayPingAnsweredWithin is the "immediately" bound: the client answers a
	// ping as soon as it reads it, rather than waiting for its own next
	// scheduled heartbeat.
	gatewayPingAnsweredWithin = 2 * time.Second

	// gatewayIdleHeartbeatIntervalMS is long enough that the client's own
	// heartbeat scheduler stays quiet while a test drives the exchange.
	gatewayIdleHeartbeatIntervalMS = 60000
)

// TestGatewayHeartbeatAnswersPing serves a gateway that pings the client with
// opcode 1 twice: once before READY, while the client knows no dispatch
// sequence, and once after READY. The client must answer each ping immediately
// with opcode 1, carrying a null payload before READY and the last dispatched
// sequence afterwards.
func TestGatewayHeartbeatAnswersPing(t *testing.T) {
	const readySeq = 7

	var (
		errCh       = make(chan error, 8)
		answers     = make(chan time.Duration, 2)
		handlerDone = make(chan struct{})
		once        sync.Once
		upgrader    websocket.Upgrader
	)

	handler := func(w http.ResponseWriter, r *http.Request) {
		defer once.Do(func() { close(handlerDone) })

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			errCh <- fmt.Errorf("upgrade: %w", err)
			return
		}
		defer conn.Close()

		hello := fmt.Sprintf(`{"op":10,"d":{"heartbeat_interval":%d}}`, gatewayIdleHeartbeatIntervalMS)
		if err := writeGatewayFrame(conn, hello); err != nil {
			errCh <- fmt.Errorf("send HELLO: %w", err)
			return
		}

		f, err := readGatewayFrame(conn, 15*time.Second)
		if err != nil {
			errCh <- fmt.Errorf("read IDENTIFY: %w", err)
			return
		}
		if f.Op != 2 {
			errCh <- fmt.Errorf("first frame: expected opcode 2 (IDENTIFY), got %d", f.Op)
			return
		}

		sent := time.Now()
		if err := writeGatewayFrame(conn, `{"op":1,"d":null}`); err != nil {
			errCh <- fmt.Errorf("send pre-READY ping: %w", err)
			return
		}
		latency, err := waitForHeartbeatReply(conn, "null", sent, gatewayPingTimeout)
		if err != nil {
			errCh <- fmt.Errorf("heartbeat answering the pre-READY ping: %w", err)
			return
		}
		answers <- latency

		if err := writeGatewayFrame(conn, `{"op":11}`); err != nil {
			errCh <- fmt.Errorf("send heartbeat ACK: %w", err)
			return
		}
		ready := fmt.Sprintf(`{"op":0,"s":%d,"t":"READY","d":{"v":6,"session_id":"heartbeat-ping-session","resume_gateway_url":%q,"guilds":[]}}`,
			readySeq, "ws://"+r.Host)
		if err := writeGatewayFrame(conn, ready); err != nil {
			errCh <- fmt.Errorf("send READY: %w", err)
			return
		}

		sent = time.Now()
		if err := writeGatewayFrame(conn, `{"op":1,"d":null}`); err != nil {
			errCh <- fmt.Errorf("send post-READY ping: %w", err)
			return
		}
		latency, err = waitForHeartbeatReply(conn, strconv.Itoa(readySeq), sent, gatewayPingTimeout)
		if err != nil {
			errCh <- fmt.Errorf("heartbeat answering the post-READY ping: %w", err)
			return
		}
		answers <- latency

		if err := writeGatewayFrame(conn, `{"op":11}`); err != nil {
			errCh <- fmt.Errorf("send heartbeat ACK after the post-READY ping: %w", err)
			return
		}

		drainGatewayConn(conn, 20*time.Second)
	}

	server := httptest.NewServer(http.HandlerFunc(handler))
	defer server.Close()

	s, err := New("Bot test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.gateway = strings.Replace(server.URL, "http", "ws", 1)

	if err := s.Open(); err != nil {
		t.Fatalf("Open: %v", err)
	}

	got := make([]time.Duration, 0, 2)
	for i := 0; i < cap(got); i++ {
		select {
		case d := <-answers:
			got = append(got, d)
		case <-time.After(30 * time.Second):
			reportGatewayErrors(t, errCh)
			t.Fatalf("timed out waiting for heartbeats answering gateway pings: got %d of 2", len(got))
		}
	}

	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	select {
	case <-handlerDone:
	case <-time.After(30 * time.Second):
		reportGatewayErrors(t, errCh)
		t.Error("timed out waiting for the fake gateway handler to finish")
	}

	reportGatewayErrors(t, errCh)

	for i, d := range got {
		if d > gatewayPingAnsweredWithin {
			t.Errorf("ping %d: client answered opcode 1 after %s, expected within %s",
				i+1, d, gatewayPingAnsweredWithin)
		}
	}
}

// resumeRequest mirrors the opcode 6 RESUME payload a client sends when it
// already holds a session ID and a dispatch sequence.
type resumeRequest struct {
	Token     string `json:"token"`
	SessionID string `json:"session_id"`
	Sequence  int64  `json:"seq"`
}

// serveDroppingGateway completes the gateway handshake, then counts heartbeats
// without acknowledging any of them until the client hangs up. It reports the
// count it saw before returning.
func serveDroppingGateway(conn *websocket.Conn, resumeURL string, intervalMS, readySeq int, sessionID string,
	heartbeats chan<- int, errCh chan<- error) {

	sent := 0
	defer func() { heartbeats <- sent }()

	hello := fmt.Sprintf(`{"op":10,"d":{"heartbeat_interval":%d}}`, intervalMS)
	if err := writeGatewayFrame(conn, hello); err != nil {
		errCh <- fmt.Errorf("send HELLO: %w", err)
		return
	}

	f, err := readGatewayFrame(conn, 15*time.Second)
	if err != nil {
		errCh <- fmt.Errorf("read IDENTIFY: %w", err)
		return
	}
	if f.Op != 2 {
		errCh <- fmt.Errorf("first frame: expected opcode 2 (IDENTIFY), got %d", f.Op)
		return
	}

	ready := fmt.Sprintf(`{"op":0,"s":%d,"t":"READY","d":{"v":6,"session_id":%q,"resume_gateway_url":%q,"guilds":[]}}`,
		readySeq, sessionID, resumeURL)
	if err := writeGatewayFrame(conn, ready); err != nil {
		errCh <- fmt.Errorf("send READY: %w", err)
		return
	}

	// Acknowledge nothing. The deadline only bounds this handler; the client is
	// expected to give up on the unacknowledged heartbeats first.
	conn.SetReadDeadline(time.Now().Add(60 * time.Second))
	for {
		var f gatewayFrame
		if err := conn.ReadJSON(&f); err != nil {
			return
		}
		if f.Op == 1 {
			sent++
		}
	}
}

// serveResumeHandshake re-arms a reconnecting client with HELLO, records the
// opcode 6 RESUME it sends, and completes its handshake with RESUMED.
func serveResumeHandshake(conn *websocket.Conn, resumedSeq int, resumes chan<- resumeRequest, errCh chan<- error) {
	hello := fmt.Sprintf(`{"op":10,"d":{"heartbeat_interval":%d}}`, gatewayIdleHeartbeatIntervalMS)
	if err := writeGatewayFrame(conn, hello); err != nil {
		errCh <- fmt.Errorf("send HELLO on reconnect: %w", err)
		return
	}

	f, err := readGatewayFrame(conn, 15*time.Second)
	if err != nil {
		errCh <- fmt.Errorf("read RESUME on reconnect (waited 15s): %w", err)
		return
	}
	if f.Op != 6 {
		errCh <- fmt.Errorf("frame after HELLO on reconnect: expected opcode 6 (RESUME), got %d", f.Op)
		return
	}

	var resume resumeRequest
	if err := json.Unmarshal(f.D, &resume); err != nil {
		errCh <- fmt.Errorf("RESUME payload %s: %w", string(f.D), err)
		return
	}
	resumes <- resume

	resumed := fmt.Sprintf(`{"op":0,"s":%d,"t":"RESUMED","d":{}}`, resumedSeq)
	if err := writeGatewayFrame(conn, resumed); err != nil {
		errCh <- fmt.Errorf("send RESUMED: %w", err)
		return
	}

	drainGatewayConn(conn, 20*time.Second)
}

// TestGatewayHeartbeatMissedAckResumes serves a gateway that completes the
// handshake and then silently drops every heartbeat acknowledgement. The client
// must treat that socket as dead, reconnect, and resume with opcode 6 carrying
// its token, the session ID from READY, and its last dispatch sequence.
func TestGatewayHeartbeatMissedAckResumes(t *testing.T) {
	const (
		token     = "Bot test"
		sessionID = "heartbeat-resume-session"
		readySeq  = 7
		resumedSe = 8
		// heartbeatIntervalMS is short so a missed acknowledgement is noticed
		// quickly; the waits below still allow several intervals plus the
		// client's own teardown delay.
		heartbeatIntervalMS = 1000
	)

	var (
		errCh      = make(chan error, 8)
		resumes    = make(chan resumeRequest, 2)
		heartbeats = make(chan int, 2)
		firstDone  = make(chan struct{})
		secondDone = make(chan struct{})
		conns      int32
		upgrader   websocket.Upgrader
	)

	handler := func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			errCh <- fmt.Errorf("upgrade: %w", err)
			return
		}
		defer conn.Close()

		if atomic.AddInt32(&conns, 1) == 1 {
			defer close(firstDone)
			serveDroppingGateway(conn, "ws://"+r.Host, heartbeatIntervalMS, readySeq, sessionID, heartbeats, errCh)
			return
		}

		defer close(secondDone)
		serveResumeHandshake(conn, resumedSe, resumes, errCh)
	}

	server := httptest.NewServer(http.HandlerFunc(handler))
	defer server.Close()

	s, err := New(token)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	s.gateway = strings.Replace(server.URL, "http", "ws", 1)

	// The first handshake completes with READY, so the client holds a session ID
	// and a dispatch sequence to resume from.
	if err := s.Open(); err != nil {
		t.Fatalf("Open: %v", err)
	}

	var resume resumeRequest
	select {
	case resume = <-resumes:
	case <-time.After(60 * time.Second):
		s.Lock()
		s.ShouldReconnectOnError = false
		s.Unlock()
		reportGatewayErrors(t, errCh)
		t.Fatal("the client never reconnected with opcode 6 RESUME after the gateway stopped acknowledging heartbeats")
	}

	if resume.Token != token {
		t.Errorf("RESUME token: expected %q, got %q", token, resume.Token)
	}
	if resume.SessionID != sessionID {
		t.Errorf("RESUME session_id: expected %q from READY, got %q", sessionID, resume.SessionID)
	}
	if resume.Sequence < readySeq {
		t.Errorf("RESUME seq: expected at least the READY sequence %d, got %d", readySeq, resume.Sequence)
	}

	// Stop reconnecting before the fake gateway goes away, then close the session.
	s.Lock()
	s.ShouldReconnectOnError = false
	s.Unlock()

	if err := s.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}

	for _, done := range []chan struct{}{firstDone, secondDone} {
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			reportGatewayErrors(t, errCh)
			t.Error("timed out waiting for a fake gateway handler to finish")
		}
	}

	select {
	case n := <-heartbeats:
		if n < 1 {
			t.Errorf("the gateway observed %d heartbeats before the client reconnected, expected at least 1", n)
		}
	default:
		t.Error("the heartbeat-dropping gateway handler reported no heartbeat count")
	}

	reportGatewayErrors(t, errCh)
}
