package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gorilla/websocket"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
)

const base = "agropulse/DTU253/gate"

// fakeDevice Raspberry Pi skriptining gate/... protokolini takrorlaydi.
type fakeDevice struct {
	mu      sync.Mutex
	c       mqtt.Client
	silent  bool
	relays  map[string]Relay
	sensors map[string]Sensor
	log     []string
	at      []time.Time
}

func (d *fakeDevice) publish() {
	raw, _ := json.Marshal(telemetry{Relays: d.relays, Sensors: d.sensors})
	d.c.Publish(base+"/telemetry", 1, true, raw)
}

func (d *fakeDevice) set(fn func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	fn()
	d.publish()
}

func (d *fakeDevice) onCommand(_ mqtt.Client, m mqtt.Message) {
	d.mu.Lock()
	defer d.mu.Unlock()
	p := strings.Split(strings.TrimPrefix(m.Topic(), base+"/"), "/")
	ch, verb, payload := p[0], p[1], string(m.Payload())
	d.log = append(d.log, ch+"/"+verb+"="+payload)
	d.at = append(d.at, time.Now())
	if d.silent {
		return
	}
	r := d.relays[ch]
	switch {
	case verb == "reset", payload == "OFF":
		r.Locked, r.State = false, "OFF"
	case d.sensors[ch].Status == "TRIGGERED":
		r.Locked, r.State = true, "OFF"
	case !r.Locked:
		r.State = "ON"
	}
	d.relays[ch] = r
	d.publish()
}

func (d *fakeDevice) commands() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.log...)
}

type env struct {
	t   *testing.T
	dev *fakeDevice
	hub *Hub
	srv *httptest.Server
	ws  *websocket.Conn
}

func setup(t *testing.T) *env {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b := broker.New(&broker.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	_ = b.AddHook(new(auth.AllowHook), nil)
	_ = b.AddListener(listeners.NewNet("t", l))
	go func() { _ = b.Serve() }()
	t.Cleanup(func() { _ = b.Close() })
	url := "tcp://" + l.Addr().String()

	d := &fakeDevice{
		relays:  map[string]Relay{"1": {GPIO: 17, State: "OFF"}, "2": {GPIO: 27, State: "OFF"}},
		sensors: map[string]Sensor{"1": {GPIO: 20, Status: "CLEAR"}, "2": {GPIO: 21, Status: "CLEAR"}},
	}
	d.c = mqtt.NewClient(mqtt.NewClientOptions().AddBroker(url).SetClientID("pi"))
	if tok := d.c.Connect(); tok.Wait() && tok.Error() != nil {
		t.Fatal(tok.Error())
	}
	t.Cleanup(func() { d.c.Disconnect(0) })
	d.c.Subscribe(base+"/+/+", 1, d.onCommand).Wait()
	d.c.Publish(base+"/status", 1, true, "online").Wait()
	d.set(func() {})

	hub := NewHub(Config{Broker: url, DeviceID: "DTU253", BaseTopic: base,
		ReverseDelay: 300 * time.Millisecond, ConfirmTimeout: time.Second})
	hub.gate.Connect()
	t.Cleanup(hub.gate.Close)
	srv := httptest.NewServer(routes(hub))
	t.Cleanup(srv.Close)

	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	e := &env{t, d, hub, srv, ws}
	e.waitGate("stopped")
	return e
}

func (e *env) waitGate(want string) {
	e.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for e.hub.gate.State().Gate != want {
		if time.Now().After(deadline) {
			e.t.Fatalf("gate = %q, kutilgan %q", e.hub.gate.State().Gate, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *env) send(id, action, ch string) {
	e.t.Helper()
	if err := e.ws.WriteJSON(command{ID: id, Action: action, Channel: ch}); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) ack(id string) ackMessage {
	e.t.Helper()
	_ = e.ws.SetReadDeadline(time.Now().Add(4 * time.Second))
	for {
		var a ackMessage
		if err := e.ws.ReadJSON(&a); err != nil {
			e.t.Fatalf("ack %s: %v", id, err)
		}
		if a.Type == "ack" && a.ID == id {
			return a
		}
	}
}

func (e *env) do(action, ch string) ackMessage {
	e.t.Helper()
	id := fmt.Sprint(time.Now().UnixNano())
	e.send(id, action, ch)
	return e.ack(id)
}

func (e *env) mustDo(action string) {
	e.t.Helper()
	if a := e.do(action, ""); !a.OK {
		e.t.Fatalf("%s: %s", action, a.Error)
	}
}

func TestOpenAndStop(t *testing.T) {
	e := setup(t)
	e.mustDo("open")
	e.waitGate("opening")
	e.mustDo("stop")
	e.waitGate("stopped")
}

func TestReverseWaitsForMotor(t *testing.T) {
	e := setup(t)
	e.mustDo("open")
	e.mustDo("close")
	e.waitGate("closing")
	got := e.dev.commands()
	if fmt.Sprint(got) != "[1/set=ON 1/set=OFF 2/set=ON]" {
		t.Fatalf("buyruqlar: %v", got)
	}
	if gap := e.dev.at[2].Sub(e.dev.at[1]); gap < 300*time.Millisecond {
		t.Fatalf("revers pauzasi juda qisqa: %v", gap)
	}
}

func TestStopCancelsPendingReverse(t *testing.T) {
	e := setup(t)
	e.mustDo("open")
	e.send("rev", "close", "")
	time.Sleep(100 * time.Millisecond) // revers pauzasi ichida
	e.send("stop", "stop", "")
	if a := e.ack("rev"); a.OK {
		t.Fatal("bekor qilingan buyruq OK qaytardi")
	}
	time.Sleep(500 * time.Millisecond)
	for _, c := range e.dev.commands() {
		if c == "2/set=ON" {
			t.Fatal("STOP dan keyin yopish yoqildi")
		}
	}
	e.waitGate("stopped")
}

func TestSensorAndLockBlockMove(t *testing.T) {
	e := setup(t)
	e.dev.set(func() {
		e.dev.sensors["1"] = Sensor{GPIO: 20, Status: "TRIGGERED"}
		e.dev.relays["1"] = Relay{GPIO: 17, State: "OFF", Locked: true}
	})
	e.waitGate("open")
	if a := e.do("open", ""); a.OK {
		t.Fatal("datchik ishlaganda ochish o'tib ketdi")
	}
	e.dev.set(func() { e.dev.sensors["1"] = Sensor{GPIO: 20, Status: "CLEAR"} })
	e.waitGate("stopped")
	if a := e.do("open", ""); a.OK || !strings.Contains(a.Error, "qulf") {
		t.Fatalf("qulf hisobga olinmadi: %+v", a)
	}
	if n := len(e.dev.commands()); n != 0 {
		t.Fatalf("qurilmaga %d buyruq ketdi", n)
	}
	if a := e.do("reset", "1"); !a.OK {
		t.Fatal(a.Error)
	}
	e.mustDo("open")
}

func TestOfflineDevice(t *testing.T) {
	e := setup(t)
	e.dev.c.Publish(base+"/status", 1, true, "offline").Wait()
	e.waitGate("unknown")
	if a := e.do("open", ""); a.OK || a.Error != errOffline.Error() {
		t.Fatalf("%+v", a)
	}
	// STOP baribir yuboriladi
	e.do("stop", "")
	if n := len(e.dev.commands()); n != 2 {
		t.Fatalf("STOP buyruqlari: %d", n)
	}
}

func TestUnconfirmedCommandFails(t *testing.T) {
	e := setup(t)
	e.dev.mu.Lock()
	e.dev.silent = true
	e.dev.mu.Unlock()
	if a := e.do("open", ""); a.OK || a.Error != errNoConfirm.Error() {
		t.Fatalf("%+v", a)
	}
}

func TestBadCommands(t *testing.T) {
	e := setup(t)
	if e.do("explode", "").OK || e.do("reset", "9").OK {
		t.Fatal("noto'g'ri buyruq qabul qilindi")
	}
	if n := len(e.dev.commands()); n != 0 {
		t.Fatalf("qurilmaga %d buyruq ketdi", n)
	}
}

func TestForeignOriginRejected(t *testing.T) {
	e := setup(t)
	url := "ws" + strings.TrimPrefix(e.srv.URL, "http") + "/ws"
	_, resp, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {"https://evil.example"}})
	if err == nil || resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatal("begona origin qabul qilindi")
	}
}
