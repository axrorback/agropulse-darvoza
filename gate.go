package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Rele va datchik raqamlari qurilmadagi (Raspberry Pi) skript bilan bir xil:
// 1 = ochish relesi va yuqori datchik, 2 = yopish relesi va pastki datchik.
const (
	chOpen  = "1"
	chClose = "2"
)

const (
	stateOn        = "ON"
	stateTriggered = "TRIGGERED"
	stateClear     = "CLEAR"
	stateUnknown   = "UNKNOWN"
)

var (
	errNoBroker  = errors.New("MQTT brokerga ulanish yo'q")
	errOffline   = errors.New("Qurilma oflayn")
	errNoData    = errors.New("Qurilma holati hali noma'lum")
	errCancelled = errors.New("Boshqa buyruq bilan bekor qilindi")
	errNoConfirm = errors.New("Qurilma buyruqni tasdiqlamadi")
)

type Relay struct {
	GPIO   int    `json:"gpio"`
	State  string `json:"state"`
	Locked bool   `json:"locked"`
}

type Sensor struct {
	GPIO    int     `json:"gpio"`
	Status  string  `json:"status"`
	Voltage float64 `json:"estimated_voltage_v"`
}

type telemetry struct {
	Relays  map[string]Relay  `json:"relays"`
	Sensors map[string]Sensor `json:"sensors"`
}

// GateState brauzerga yuboriladigan darvoza holati.
type GateState struct {
	DeviceID      string            `json:"device_id"`
	DeviceStatus  string            `json:"device_status"`
	DeviceSeenMs  int64             `json:"device_seen_ms"`
	MQTTConnected bool              `json:"mqtt_connected"`
	Broker        string            `json:"broker"`
	Gate          string            `json:"gate"`
	Relays        map[string]Relay  `json:"relays"`
	Sensors       map[string]Sensor `json:"sensors"`
}

type Gate struct {
	cfg      Config
	client   mqtt.Client
	onChange func()

	mu            sync.Mutex
	mqttConnected bool
	deviceStatus  string
	seenAt        time.Time
	relays        map[string]Relay
	sensors       map[string]Sensor
	changed       chan struct{} // har bir o'zgarishda yopiladi va yangilanadi

	// cmdMu buyruqlar tartibini saqlaydi: STOP dan keyin eski "ON" ketib qolmasin.
	cmdMu  sync.Mutex
	cancel context.CancelFunc
}

func NewGate(cfg Config, onChange func()) *Gate {
	g := &Gate{cfg: cfg, onChange: onChange, changed: make(chan struct{})}
	g.forgetDevice()
	return g
}

// forgetDevice eski ma'lumotga ishonib qolmaslik uchun holatni tozalaydi.
func (g *Gate) forgetDevice() {
	g.deviceStatus = "unknown"
	g.relays = map[string]Relay{chOpen: {State: stateUnknown}, chClose: {State: stateUnknown}}
	g.sensors = map[string]Sensor{chOpen: {Status: stateUnknown}, chClose: {Status: stateUnknown}}
}

func (g *Gate) Connect() {
	opts := mqtt.NewClientOptions()
	opts.AddBroker(g.cfg.Broker)
	opts.SetClientID(fmt.Sprintf("go-darvoza-%s-%d", g.cfg.DeviceID, time.Now().UnixNano()))
	opts.SetUsername(g.cfg.User)
	opts.SetPassword(g.cfg.Pass)
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(true)
	opts.SetConnectRetryInterval(5 * time.Second)
	opts.SetMaxReconnectInterval(30 * time.Second)
	opts.SetKeepAlive(20 * time.Second)
	opts.SetWriteTimeout(5 * time.Second)

	opts.SetOnConnectHandler(func(c mqtt.Client) {
		topics := map[string]byte{
			g.cfg.BaseTopic + "/status":    1,
			g.cfg.BaseTopic + "/telemetry": 1,
		}
		token := c.SubscribeMultiple(topics, g.handleMessage)
		if !token.WaitTimeout(10*time.Second) || token.Error() != nil {
			log.Printf("MQTT obuna xatosi: %v", token.Error())
			return
		}
		log.Printf("MQTT ulandi: %s, topic: %s", g.cfg.brokerHost(), g.cfg.BaseTopic)
		g.update(func() { g.mqttConnected = true })
	})
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		log.Printf("MQTT uzildi: %v", err)
		g.update(func() {
			g.mqttConnected = false
			g.forgetDevice()
		})
	})

	g.client = mqtt.NewClient(opts)
	// Kutmaymiz: broker o'chiq bo'lsa ham sahifa ochilib, sababini ko'rsatadi.
	token := g.client.Connect()
	go func() {
		if token.Wait() && token.Error() != nil {
			log.Printf("MQTT ulanish xatosi: %v", token.Error())
		}
	}()
}

func (g *Gate) Close() {
	g.client.Disconnect(250)
}

func (g *Gate) update(fn func()) {
	g.mu.Lock()
	fn()
	close(g.changed)
	g.changed = make(chan struct{})
	g.mu.Unlock()
	g.onChange()
}

func (g *Gate) handleMessage(_ mqtt.Client, msg mqtt.Message) {
	switch strings.TrimPrefix(msg.Topic(), g.cfg.BaseTopic+"/") {
	case "status":
		status := strings.ToLower(strings.TrimSpace(string(msg.Payload())))
		if status != "online" && status != "offline" {
			status = "unknown"
		}
		g.update(func() { g.deviceStatus = status })

	case "telemetry":
		var t telemetry
		if err := json.Unmarshal(msg.Payload(), &t); err != nil {
			log.Printf("Telemetriya JSON xatosi: %v", err)
			return
		}
		live := !msg.Retained()
		g.update(func() {
			for _, ch := range []string{chOpen, chClose} {
				if r, ok := t.Relays[ch]; ok {
					r.State = strings.ToUpper(r.State)
					g.relays[ch] = r
				}
				if s, ok := t.Sensors[ch]; ok {
					s.Status = strings.ToUpper(s.Status)
					g.sensors[ch] = s
				}
			}
			if live {
				g.seenAt = time.Now()
			}
		})
	}
}

func (g *Gate) State() GateState {
	g.mu.Lock()
	defer g.mu.Unlock()

	s := GateState{
		DeviceID:      g.cfg.DeviceID,
		DeviceStatus:  g.deviceStatus,
		MQTTConnected: g.mqttConnected,
		Broker:        g.cfg.brokerHost(),
		Gate:          g.position(),
		Relays:        make(map[string]Relay, 2),
		Sensors:       make(map[string]Sensor, 2),
	}
	if !g.seenAt.IsZero() {
		s.DeviceSeenMs = g.seenAt.UnixMilli()
	}
	for k, v := range g.relays {
		s.Relays[k] = v
	}
	for k, v := range g.sensors {
		s.Sensors[k] = v
	}
	return s
}

// position g.mu ushlangan holda chaqiriladi.
func (g *Gate) position() string {
	top, bottom := g.sensors[chOpen].Status, g.sensors[chClose].Status
	up, down := g.relays[chOpen].State == stateOn, g.relays[chClose].State == stateOn
	switch {
	case g.ready() != nil:
		return "unknown"
	case up && down, top == stateTriggered && bottom == stateTriggered:
		return "fault"
	case up:
		return "opening"
	case down:
		return "closing"
	case top == stateTriggered:
		return "open"
	case bottom == stateTriggered:
		return "closed"
	default:
		return "stopped"
	}
}

// ready harakat buyrug'i uchun ma'lumot yetarlimi. g.mu ushlangan bo'lishi kerak.
func (g *Gate) ready() error {
	switch {
	case !g.mqttConnected:
		return errNoBroker
	case g.deviceStatus == "offline":
		return errOffline
	case g.deviceStatus != "online",
		g.relays[chOpen].State == stateUnknown, g.relays[chClose].State == stateUnknown,
		g.sensors[chOpen].Status == stateUnknown, g.sensors[chClose].Status == stateUnknown:
		return errNoData
	}
	return nil
}

// Submit buyruqni qabul qiladi va oldingi tugallanmaganini darhol bekor qiladi.
// Navbat Submit chaqirilgan tartibda belgilanadi, natija keyinroq keladi.
func (g *Gate) Submit(action, channel string) <-chan error {
	result := make(chan error, 1)

	var run func(context.Context) error
	switch action {
	case "open":
		run = func(ctx context.Context) error { return g.move(ctx, chOpen, chClose) }
	case "close":
		run = func(ctx context.Context) error { return g.move(ctx, chClose, chOpen) }
	case "stop":
		run = g.stop
	case "reset":
		if channel != chOpen && channel != chClose {
			result <- errors.New("Kanal noto'g'ri (1 yoki 2)")
			return result
		}
		run = func(ctx context.Context) error { return g.reset(ctx, channel) }
	default:
		result <- fmt.Errorf("Noma'lum buyruq: %q", action)
		return result
	}

	ctx, cancel := context.WithCancel(context.Background())
	g.cmdMu.Lock()
	if g.cancel != nil {
		g.cancel()
	}
	g.cancel = cancel
	g.cmdMu.Unlock()

	go func() {
		defer cancel()
		result <- run(ctx)
	}()
	return result
}

func (g *Gate) move(ctx context.Context, ch, opposite string) error {
	if err := g.canMove(ch); err != nil {
		return err
	}

	g.mu.Lock()
	already := g.relays[ch].State == stateOn && g.relays[opposite].State != stateOn
	reversing := g.relays[opposite].State == stateOn
	g.mu.Unlock()
	if already {
		return nil
	}

	if reversing {
		// Motor to'liq to'xtamasdan teskari yo'nalishga tok berilmaydi.
		if err := g.publish(ctx, opposite+"/set", "OFF", 1); err != nil {
			return err
		}
		if err := g.waitFor(ctx, func() (bool, error) {
			return g.relays[opposite].State != stateOn, nil
		}); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return errCancelled
		case <-time.After(g.cfg.ReverseDelay):
		}
		if err := g.canMove(ch); err != nil {
			return err
		}
	}

	// QoS 0: ulanish uzilsa, "ON" navbatda qolib keyinroq o'zicha ketmasligi kerak.
	if err := g.publish(ctx, ch+"/set", "ON", 0); err != nil {
		return err
	}
	return g.waitFor(ctx, func() (bool, error) {
		if g.relays[ch].Locked {
			return false, errors.New("Qurilma bu yo'nalishni qulfladi: " + sensorName(ch) + " datchik ishlagan")
		}
		return g.relays[ch].State == stateOn, nil
	})
}

func (g *Gate) canMove(ch string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.ready(); err != nil {
		return err
	}
	if g.sensors[ch].Status != stateClear {
		if ch == chOpen {
			return errors.New("Darvoza allaqachon ochiq: yuqori datchik ishlagan")
		}
		return errors.New("Darvoza allaqachon yopiq: pastki datchik ishlagan")
	}
	if g.relays[ch].Locked {
		return errors.New("Bu yo'nalish qulflangan, avval qulfni yeching")
	}
	return nil
}

// stop holat noma'lum yoki qurilma oflayn ko'rinsa ham OFF yuboradi.
func (g *Gate) stop(ctx context.Context) error {
	// Ikkalasi birdan ketadi: bittasining kechikishi yoki xatosi ikkinchisini to'xtatmaydi.
	errs := make(chan error, 2)
	for _, ch := range []string{chOpen, chClose} {
		go func() { errs <- g.publish(ctx, ch+"/set", "OFF", 1) }()
	}
	err1, err2 := <-errs, <-errs
	if err1 != nil {
		return err1
	}
	if err2 != nil {
		return err2
	}
	return g.waitFor(ctx, func() (bool, error) {
		if err := g.ready(); err != nil {
			return false, err
		}
		return g.relays[chOpen].State != stateOn && g.relays[chClose].State != stateOn, nil
	})
}

func (g *Gate) reset(ctx context.Context, ch string) error {
	g.mu.Lock()
	err := g.ready()
	g.mu.Unlock()
	if err != nil {
		return err
	}
	if err := g.publish(ctx, ch+"/reset", "1", 1); err != nil {
		return err
	}
	return g.waitFor(ctx, func() (bool, error) { return !g.relays[ch].Locked, nil })
}

func (g *Gate) publish(ctx context.Context, suffix, payload string, qos byte) error {
	g.cmdMu.Lock()
	if ctx.Err() != nil {
		g.cmdMu.Unlock()
		return errCancelled
	}
	if !g.client.IsConnectionOpen() {
		g.cmdMu.Unlock()
		return errNoBroker
	}
	token := g.client.Publish(g.cfg.BaseTopic+"/"+suffix, qos, false, payload)
	g.cmdMu.Unlock()

	if !token.WaitTimeout(g.cfg.ConfirmTimeout) {
		return errors.New("MQTT broker javob bermadi")
	}
	return token.Error()
}

// waitFor telemetriya shartni tasdiqlashini kutadi. cond g.mu ostida ishlaydi.
func (g *Gate) waitFor(ctx context.Context, cond func() (bool, error)) error {
	timeout := time.NewTimer(g.cfg.ConfirmTimeout)
	defer timeout.Stop()
	for {
		g.mu.Lock()
		ok, err := cond()
		changed := g.changed
		g.mu.Unlock()
		if ok || err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return errCancelled
		case <-timeout.C:
			return errNoConfirm
		}
	}
}

func sensorName(ch string) string {
	if ch == chOpen {
		return "yuqori"
	}
	return "pastki"
}
