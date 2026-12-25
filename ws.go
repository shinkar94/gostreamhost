package gostreamhost

import (
	"encoding/binary"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/shinkar94/goencode"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

// gopReplayCap caps the GOP replay ring: a client never replays an unbounded GOP.
const gopReplayCap = 512

// Wire formats: 0x02 H264 Annex-B, 0x01 RGBA, 0x03 Opus audio.

// buildH264Message wraps one Annex-B packet into the 0x02 wire message.
func buildH264Message(p goencode.Packet) []byte {
	msg := make([]byte, 14+len(p.Data))
	msg[0] = 0x02
	if p.Keyframe {
		msg[1] = 1
	}
	binary.LittleEndian.PutUint64(msg[2:10], uint64(p.PTS))
	binary.LittleEndian.PutUint32(msg[10:14], uint32(len(p.Data)))
	copy(msg[14:], p.Data)
	return msg
}

// buildRGBAMessage wraps one RGBA frame into the 0x01 wire message.
func buildRGBAMessage(w, h int, pixels []byte) []byte {
	msg := make([]byte, 9+len(pixels))
	msg[0] = 0x01
	binary.LittleEndian.PutUint32(msg[1:5], uint32(w))
	binary.LittleEndian.PutUint32(msg[5:9], uint32(h))
	copy(msg[9:], pixels)
	return msg
}

// wsTransport is the gorilla/websocket Transport: client registry with
// per-client write mutexes and the GOP replay ring.
type wsTransport struct {
	monitorIndex uint

	clientsMu sync.RWMutex
	clients   map[*websocket.Conn]*sync.Mutex

	// lastMessage/lastRing: connect-replay state (packets since the last keyframe in H264 mode).
	lastMsgMu   sync.RWMutex
	lastMessage []byte
	lastRing    [][]byte
	encRing     [][]byte

	closed atomic.Bool

	framesSent atomic.Int64
	bytesSent  atomic.Int64
	sendErrors atomic.Int64
	audioDrops atomic.Uint64
	wireBytes  atomic.Int64 // size of the last built 0x02 wire message
}

func newWSTransport(monitorIndex uint) *wsTransport {
	return &wsTransport{
		monitorIndex: monitorIndex,
		clients:      make(map[*websocket.Conn]*sync.Mutex),
	}
}

func (t *wsTransport) clientSnapshot() []*websocket.Conn {
	t.clientsMu.RLock()
	clients := make([]*websocket.Conn, 0, len(t.clients))
	for client := range t.clients {
		clients = append(clients, client)
	}
	t.clientsMu.RUnlock()
	return clients
}

func (t *wsTransport) clientCount() int {
	t.clientsMu.RLock()
	defer t.clientsMu.RUnlock()
	return len(t.clients)
}

// SendFrame wraps the payload into the 0x02 message and delivers it to every client.
func (t *wsTransport) SendFrame(frame []byte, key bool, pts int64) error {
	if t.closed.Load() {
		return errTransportClosed
	}
	msg := t.pushH264Packet(goencode.Packet{Data: frame, Keyframe: key, PTS: pts})
	t.sendFrameToClients(t.clientSnapshot(), msg)
	return nil
}

// GOP replay ring: reset on keyframe, cap 512.
func (t *wsTransport) pushH264Packet(pk goencode.Packet) (msg []byte) {
	t.lastMsgMu.Lock()
	if pk.Keyframe {
		t.encRing = t.encRing[:0]
	}
	t.encRing = append(t.encRing, buildH264Message(pk))
	if len(t.encRing) > gopReplayCap {
		t.encRing = t.encRing[1:]
	}
	msg = t.encRing[len(t.encRing)-1]
	t.lastMessage = msg
	t.lastRing = append([][]byte(nil), t.encRing...)
	t.lastMsgMu.Unlock()
	t.wireBytes.Store(int64(len(msg)))
	return msg
}

// SendRawFrame sends the 0x01 wire and updates the connect-replay state.
func (t *wsTransport) SendRawFrame(rgba []byte, w, h int) error {
	if t.closed.Load() {
		return errTransportClosed
	}
	msg := buildRGBAMessage(w, h, rgba)
	t.lastMsgMu.Lock()
	t.lastMessage = msg
	t.lastRing = nil
	t.lastMsgMu.Unlock()
	t.wireBytes.Store(int64(len(msg)))
	t.sendFrameToClients(t.clientSnapshot(), msg)
	return nil
}

// SendAudio routes one pre-built 0x03 message to every client; failures count drops, never close.
func (t *wsTransport) SendAudio(wire []byte) (drops int) {
	t.clientsMu.RLock()
	clients := make([]*websocket.Conn, 0, len(t.clients))
	mus := make([]*sync.Mutex, 0, len(t.clients))
	for client, clientMu := range t.clients {
		clients = append(clients, client)
		mus = append(mus, clientMu)
	}
	t.clientsMu.RUnlock()

	for i, client := range clients {
		clientMu := mus[i]
		if clientMu == nil {
			continue
		}
		clientMu.Lock()
		client.SetWriteDeadline(time.Now().Add(2 * time.Second))
		err := client.WriteMessage(websocket.BinaryMessage, wire)
		client.SetWriteDeadline(time.Time{})
		clientMu.Unlock()
		if err != nil {
			drops++
			t.audioDrops.Add(1)
		}
	}
	return drops
}

// lastWireBytes reports the size of the last built wire message.
func (t *wsTransport) lastWireBytes() int {
	return int(t.wireBytes.Load())
}

// resetGOP clears the replay ring so a mid-GOP replay never mixes bitstream configs.
func (t *wsTransport) resetGOP() {
	t.lastMsgMu.Lock()
	t.encRing = t.encRing[:0]
	t.lastRing = nil
	t.lastMsgMu.Unlock()
}

// lastMessagesCopy returns the replay set for a new client: GOP packets, else the last RGBA frame.
func (t *wsTransport) lastMessagesCopy() [][]byte {
	t.lastMsgMu.RLock()
	defer t.lastMsgMu.RUnlock()
	if len(t.lastRing) > 0 {
		out := make([][]byte, len(t.lastRing))
		for i, m := range t.lastRing {
			out[i] = append([]byte(nil), m...)
		}
		return out
	}
	if len(t.lastMessage) == 0 {
		return nil
	}
	return [][]byte{append([]byte(nil), t.lastMessage...)}
}

// sendFrameToClients delivers one wire message to every client, dropping and closing failed connections.
func (t *wsTransport) sendFrameToClients(clients []*websocket.Conn, message []byte) (sendMs float64) {
	sendStart := time.Now()
	clientsToRemove := []*websocket.Conn{}
	delivered := int64(0)
	for _, client := range clients {
		t.clientsMu.RLock()
		clientMu, exists := t.clients[client]
		t.clientsMu.RUnlock()

		if !exists || clientMu == nil {
			continue
		}

		clientMu.Lock()
		client.SetWriteDeadline(time.Now().Add(5 * time.Second))
		err := client.WriteMessage(websocket.BinaryMessage, message)
		client.SetWriteDeadline(time.Time{})
		clientMu.Unlock()

		if err != nil {
			errStr := err.Error()
			if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				log.Printf("[gostreamhost monitor %d] Client closed connection normally (code 1000) while sending frame", t.monitorIndex)
			} else if websocket.IsCloseError(err, websocket.CloseGoingAway) {
				log.Printf("[gostreamhost monitor %d] Client going away (code 1001) while sending frame", t.monitorIndex)
			} else if websocket.IsCloseError(err, websocket.CloseAbnormalClosure) {
				log.Printf("[gostreamhost monitor %d] Connection closed abnormally (code 1006) - client disconnected", t.monitorIndex)
			} else if strings.Contains(errStr, "i/o timeout") {
				log.Printf("[gostreamhost monitor %d] Write timeout - client buffer full or slow processing (frame size: %d bytes)", t.monitorIndex, len(message))
			} else if strings.Contains(errStr, "use of closed network connection") {
				log.Printf("[gostreamhost monitor %d] Connection already closed (by client or server)", t.monitorIndex)
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) {
				log.Printf("[gostreamhost monitor %d] Unexpected error sending frame (server-side issue): %v", t.monitorIndex, err)
			} else {
				log.Printf("[gostreamhost monitor %d] Write error: %v", t.monitorIndex, err)
			}
			t.sendErrors.Add(1)
			clientsToRemove = append(clientsToRemove, client)
			continue
		}
		delivered++
		t.bytesSent.Add(int64(len(message)))
	}
	sendMs = float64(time.Since(sendStart).Microseconds()) / 1000.0
	t.framesSent.Add(delivered)

	if len(clientsToRemove) > 0 {
		t.clientsMu.Lock()
		for _, client := range clientsToRemove {
			if _, exists := t.clients[client]; exists {
				log.Printf("[gostreamhost monitor %d] Removing disconnected client from stream", t.monitorIndex)
				delete(t.clients, client)
				client.Close()
			}
		}
		t.clientsMu.Unlock()
	}
	return sendMs
}

// Stats returns the transport counter snapshot.
func (t *wsTransport) Stats() TransportStats {
	return TransportStats{
		Name:       "ws",
		Clients:    t.clientCount(),
		FramesSent: t.framesSent.Load(),
		BytesSent:  t.bytesSent.Load(),
		SendErrors: t.sendErrors.Load(),
		AudioDrops: t.audioDrops.Load(),
	}
}

// Close disconnects every client; idempotent.
func (t *wsTransport) Close() error {
	if !t.closed.CompareAndSwap(false, true) {
		return nil
	}
	t.clientsMu.Lock()
	clientCount := len(t.clients)
	for client := range t.clients {
		log.Printf("[gostreamhost monitor %d] Server closing client connection (stream stopped)", t.monitorIndex)
		client.Close()
		delete(t.clients, client)
	}
	t.clientsMu.Unlock()
	if clientCount > 0 {
		log.Printf("[gostreamhost monitor %d] Closed %d client connection(s) due to stream stop", t.monitorIndex, clientCount)
	}
	return nil
}

// serveWS handles one connection: upgrade, not-running handshake, registration,
// GOP replay, ping ticker and the read loop.
func (t *wsTransport) serveWS(running bool, w http.ResponseWriter, r *http.Request) {
	monitorIndexStr := r.URL.Query().Get("monitor")
	var monitorIndex uint
	if monitorIndexStr != "" {
		// Advisory only: the Host serves the monitor it was built for.
		_, _ = fmt.Sscanf(monitorIndexStr, "%d", &monitorIndex)
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("[gostreamhost monitor %d] Upgrade error: %v", monitorIndex, err)
		return
	}

	log.Printf("[gostreamhost monitor %d] Client connected from %s", monitorIndex, r.RemoteAddr)
	defer func() {
		log.Printf("[gostreamhost monitor %d] Closing connection (defer) - client: %s", monitorIndex, r.RemoteAddr)
		conn.Close()
	}()

	if !running || t.closed.Load() {
		log.Printf("[gostreamhost monitor %d] Stream not running, closing connection", monitorIndex)
		conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		conn.WriteMessage(websocket.TextMessage, []byte(`{"error":"stream_not_running"}`))
		// client stops its reconnect loop on this code
		conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(4000, "stream_not_running"),
			time.Now().Add(2*time.Second))
		conn.SetWriteDeadline(time.Time{})
		return
	}

	t.clientsMu.Lock()
	t.clients[conn] = &sync.Mutex{}
	clientCount := len(t.clients)
	t.clientsMu.Unlock()
	log.Printf("[gostreamhost monitor %d] Client added to stream. Total clients: %d", monitorIndex, clientCount)

	for _, m := range t.lastMessagesCopy() {
		conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := conn.WriteMessage(websocket.BinaryMessage, m); err != nil {
			log.Printf("[gostreamhost monitor %d] Failed to send initial frame: %v", monitorIndex, err)
			break
		}
		conn.SetWriteDeadline(time.Time{})
	}

	conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		return nil
	})

	pingTicker := time.NewTicker(30 * time.Second)
	defer pingTicker.Stop()

	pingDone := make(chan struct{})
	defer close(pingDone)

	go func() {
		defer func() {
			if r := recover(); r != nil {
			}
		}()
		for {
			select {
			case <-pingTicker.C:
				t.clientsMu.RLock()
				clientMu, exists := t.clients[conn]
				t.clientsMu.RUnlock()

				if !exists || clientMu == nil {
					return
				}

				clientMu.Lock()
				conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				err := conn.WriteMessage(websocket.PingMessage, nil)
				conn.SetWriteDeadline(time.Time{})
				clientMu.Unlock()
				if err != nil {
					log.Printf("[gostreamhost monitor %d] Ping failed, connection closed by server: %v", monitorIndex, err)
					return
				}
			case <-pingDone:
				return
			}
		}
	}()

	connectionStartTime := time.Now()
	for {
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
		_, _, err := conn.ReadMessage()
		if err != nil {
			connectionDuration := time.Since(connectionStartTime)
			errStr := err.Error()
			if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				log.Printf("[gostreamhost monitor %d] Client closed connection normally (code 1000) after %v", monitorIndex, connectionDuration)
			} else if websocket.IsCloseError(err, websocket.CloseGoingAway) {
				log.Printf("[gostreamhost monitor %d] Client going away (code 1001) after %v", monitorIndex, connectionDuration)
			} else if websocket.IsCloseError(err, websocket.CloseAbnormalClosure) {
				log.Printf("[gostreamhost monitor %d] Connection closed abnormally (code 1006) after %v - CLIENT closed connection without proper handshake", monitorIndex, connectionDuration)
			} else if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure, websocket.CloseNormalClosure) {
				if netErr, ok := err.(interface{ Timeout() bool }); ok && netErr.Timeout() {
					log.Printf("[gostreamhost monitor %d] Read timeout after %v - client not responding", monitorIndex, connectionDuration)
				} else {
					log.Printf("[gostreamhost monitor %d] Unexpected read error after %v: %v", monitorIndex, connectionDuration, errStr)
				}
			} else if strings.Contains(errStr, "use of closed network connection") {
				log.Printf("[gostreamhost monitor %d] Connection already closed after %v (likely closed by client)", monitorIndex, connectionDuration)
			} else {
				log.Printf("[gostreamhost monitor %d] Read error after %v (CLIENT closed): %v", monitorIndex, connectionDuration, err)
			}
			break
		}
		conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
	}

	t.clientsMu.Lock()
	delete(t.clients, conn)
	t.clientsMu.Unlock()
	log.Printf("[gostreamhost monitor %d] Client removed from stream", monitorIndex)
}
