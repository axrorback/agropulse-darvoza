package main

import (
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr string

	Broker    string
	User      string
	Pass      string
	DeviceID  string
	BaseTopic string

	ReverseDelay   time.Duration
	ConfirmTimeout time.Duration

	AllowedOrigins []string
	TLSCertFile    string
	TLSKeyFile     string
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvDuration(key string, fallback time.Duration) (time.Duration, error) {
	v := getEnv(key, "")
	if v == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s noto'g'ri: %q (masalan: 700ms, 4s)", key, v)
	}
	return d, nil
}

func LoadConfig() (Config, error) {
	cfg := Config{
		HTTPAddr:    getEnv("HTTP_ADDR", ":8080"),
		Broker:      getEnv("MQTT_BROKER", "tcp://localhost:1883"),
		User:        getEnv("MQTT_USER", ""),
		Pass:        os.Getenv("MQTT_PASS"),
		DeviceID:    getEnv("DEVICE_ID", "DTU253"),
		TLSCertFile: getEnv("TLS_CERT_FILE", ""),
		TLSKeyFile:  getEnv("TLS_KEY_FILE", ""),
	}
	cfg.BaseTopic = strings.TrimRight(getEnv("BASE_TOPIC", "agropulse/"+cfg.DeviceID+"/gate"), "/")

	u, err := url.Parse(cfg.Broker)
	if err != nil || u.Host == "" {
		return cfg, fmt.Errorf("MQTT_BROKER noto'g'ri (masalan: tcp://mqtt.example.com:1883)")
	}
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return cfg, fmt.Errorf("TLS_CERT_FILE va TLS_KEY_FILE birga berilishi kerak")
	}
	if cfg.ReverseDelay, err = getEnvDuration("REVERSE_DELAY", 700*time.Millisecond); err != nil {
		return cfg, err
	}
	if cfg.ConfirmTimeout, err = getEnvDuration("CONFIRM_TIMEOUT", 4*time.Second); err != nil {
		return cfg, err
	}
	for _, o := range strings.Split(getEnv("ALLOWED_ORIGINS", ""), ",") {
		if o = strings.TrimRight(strings.TrimSpace(o), "/"); o != "" {
			cfg.AllowedOrigins = append(cfg.AllowedOrigins, o)
		}
	}
	return cfg, nil
}

// brokerHost sahifada ko'rsatish uchun: login va parolsiz.
func (c Config) brokerHost() string {
	u, err := url.Parse(c.Broker)
	if err != nil {
		return ""
	}
	return u.Host
}
