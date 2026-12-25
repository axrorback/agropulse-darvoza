package main

import (
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	wsWriteTimeout = 5 * time.Second
	wsPongTimeout  = 30 * time.Second
	wsHeartbeat    = 5 * time.Second
)

type stateMessage struct {
	Type         string `json:"type"`
	ServerTimeMs int64  `json:"server_time_ms"`
	UptimeSec    int64  `json:"uptime_sec"`
	Clients      int    `json:"clients"`
	GateState
}

type command struct {
	ID      string `json:"id"`
	Action  string `json:"action"`
	Channel string `json:"channel"`
}

type ackMessage struct {
	Type   string `json:"type"`
	ID     string `json:"id"`
	Action string `json:"action"`
	OK     bool   `json:"ok"`
	Error  string `json:"error,omitempty"`
}

type wsClient struct {
	conn *websocket.Conn
	send chan []byte
	done chan struct{}
	once sync.Once
}

func (c *wsClient) close() {
	c.once.Do(func() {
		close(c.done)
		_ = c.conn.Close()
	})
}

// queue hech qachon bloklanmaydi: ulgurmagan mijoz uziladi va qayta ulanadi.
func (c *wsClient) queue(v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		log.Printf("JSON xatosi: %v", err)
		return
	}
	select {
	case c.send <- raw:
	case <-c.done:
	default:
		c.close()
	}
}

type Hub struct {
	gate      *Gate
	startedAt time.Time
	upgrader  websocket.Upgrader

	mu      sync.Mutex
	clients map[*wsClient]struct{}
}

func NewHub(cfg Config) *Hub {
	h := &Hub{startedAt: time.Now(), clients: make(map[*wsClient]struct{})}
	h.upgrader.CheckOrigin = func(r *http.Request) bool { return originAllowed(r, cfg.AllowedOrigins) }
	h.gate = NewGate(cfg, h.broadcast)
	return h
}

// originAllowed begona saytlar foydalanuvchi brauzeri orqali buyruq bermasligi uchun.
func originAllowed(r *http.Request, allowed []string) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true // brauzer bo'lmagan mijoz
	}
	u, err := url.Parse(origin)
	if err != nil {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	for _, a := range allowed {
		if strings.EqualFold(a, origin) {
			return true
		}
	}
	return false
}

// broadcast h.mu ostida holat oladi, shunda xabarlar tartibi buzilmaydi.
func (h *Hub) broadcast() {
	h.mu.Lock()
	defer h.mu.Unlock()
	msg := h.stateLocked()
	for c := range h.clients {
		c.queue(msg)
	}
}

func (h *Hub) stateLocked() stateMessage {
	now := time.Now()
	return stateMessage{
		Type:         "state",
		ServerTimeMs: now.UnixMilli(),
		UptimeSec:    int64(now.Sub(h.startedAt).Seconds()),
		Clients:      len(h.clients),
		GateState:    h.gate.State(),
	}
}

// Heartbeat sahifa server tirikligini bilib turishi uchun holatni davriy yuboradi.
func (h *Hub) Heartbeat() {
	for range time.Tick(wsHeartbeat) {
		h.broadcast()
	}
}

func (h *Hub) ServeWS(w http.ResponseWriter, r *http.Request) {
	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket xatosi (%s): %v", r.RemoteAddr, err)
		return
	}
	c := &wsClient{conn: conn, send: make(chan []byte, 32), done: make(chan struct{})}

	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
	h.broadcast()

	go c.writeLoop()
	h.readLoop(c, r.RemoteAddr)

	c.close()
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
	h.broadcast()
}

func (c *wsClient) writeLoop() {
	defer c.close()
	ping := time.NewTicker(wsPongTimeout / 2)
	defer ping.Stop()
	for {
		kind, data := websocket.TextMessage, []byte(nil)
		select {
		case <-c.done:
			return
		case data = <-c.send:
		case <-ping.C:
			kind = websocket.PingMessage
		}
		_ = c.conn.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
		if err := c.conn.WriteMessage(kind, data); err != nil {
			return
		}
	}
}

func (h *Hub) readLoop(c *wsClient, remote string) {
	c.conn.SetReadLimit(1024)
	_ = c.conn.SetReadDeadline(time.Now().Add(wsPongTimeout))
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(wsPongTimeout))
	})

	for {
		_, raw, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		var cmd command
		if err := json.Unmarshal(raw, &cmd); err != nil {
			c.queue(ackMessage{Type: "ack", Error: "JSON noto'g'ri"})
			continue
		}
		if cmd.Action == "status" {
			h.mu.Lock()
			msg := h.stateLocked()
			h.mu.Unlock()
			c.queue(msg)
			c.queue(ackMessage{Type: "ack", ID: cmd.ID, Action: cmd.Action, OK: true})
			continue
		}

		// Submit shu yerda, natijani kutish esa alohida: STOP doim darhol o'tadi.
		result := h.gate.Submit(cmd.Action, cmd.Channel)
		go func() {
			ack := ackMessage{Type: "ack", ID: cmd.ID, Action: cmd.Action, OK: true}
			if err := <-result; err != nil {
				ack.OK, ack.Error = false, err.Error()
			}
			log.Printf("Buyruq %q kanal=%q (%s): ok=%t %s", cmd.Action, cmd.Channel, remote, ack.OK, ack.Error)
			c.queue(ack)
		}()
	}
}
