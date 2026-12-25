// Black-box contract test: the not-running handshake and serving contract through the public API.
package tests

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/shinkar94/gostreamhost"
)

func TestMain(m *testing.M) {
	log.SetOutput(io.Discard)
	os.Exit(m.Run())
}

func dialWS(t *testing.T, srvURL string) *websocket.Conn {
	t.Helper()
	u, _ := url.Parse("ws" + strings.TrimPrefix(srvURL, "http") + "/ws/stream?monitor=0")
	c, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		t.Fatalf("dial %s: %v", u, err)
	}
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	return c
}

// TestE2ENotRunningHandshake: before Start the upgrade completes, then the JSON error + close 4000.
func TestE2ENotRunningHandshake(t *testing.T) {
	h, err := gostreamhost.New(gostreamhost.Config{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws/stream", h.ServeWS)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := dialWS(t, srv.URL)
	defer c.Close()
	_, msg, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read not-running JSON: %v", err)
	}
	if !bytes.Equal(msg, []byte(`{"error":"stream_not_running"}`)) {
		t.Fatalf("not-running message = %q, want the pinned JSON", msg)
	}
	_, _, err = c.ReadMessage()
	ce, ok := err.(*websocket.CloseError)
	if !ok {
		t.Fatalf("close error type = %T (%v), want *websocket.CloseError", err, err)
	}
	if ce.Code != 4000 || ce.Text != "stream_not_running" {
		t.Fatalf("close = %d %q, want 4000 \"stream_not_running\"", ce.Code, ce.Text)
	}
}
