package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Mode  string     `yaml:"mode"` // "server" or "client"
	GRPC  GRPCConfig `yaml:"grpc"`
	Kafka KafkaConfig `yaml:"kafka"`

	Forward FilterConfig `yaml:"forward"` // local kafka → remote
	Receive FilterConfig `yaml:"receive"` // remote → local kafka

	TopicMapping map[string]string `yaml:"topic_mapping"` // source → dest overrides

	Batching   BatchingConfig `yaml:"batching"`
	Ack        AckConfig      `yaml:"ack"`
	Log        LogConfig      `yaml:"log"`
	HealthAddr string         `yaml:"health_addr"` // HTTP health endpoint address (e.g. ":8080")
}

type GRPCConfig struct {
	ListenAddr string        `yaml:"listen_addr"` // server mode
	ConnectAddr string       `yaml:"connect_addr"` // client mode

	Reconnect ReconnectConfig `yaml:"reconnect"`
}

type ReconnectConfig struct {
	InitialInterval time.Duration `yaml:"initial_interval"`
	MaxInterval     time.Duration `yaml:"max_interval"`
	Multiplier      float64       `yaml:"multiplier"`
}

type KafkaConfig struct {
	Brokers  []string    `yaml:"brokers"`
	Auth     *KafkaAuth  `yaml:"auth"`
	GroupID  string      `yaml:"group_id"`
}

type KafkaAuth struct {
	Mechanism string `yaml:"mechanism"` // "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"
	Username  string `yaml:"username"`
	Password  string `yaml:"password"`
}

type FilterConfig struct {
	Mode     string   `yaml:"mode"`     // "all", "exact", "regex"
	Topics   []string `yaml:"topics"`   // for exact mode
	Patterns []string `yaml:"patterns"` // for regex mode
}

type BatchingConfig struct {
	MaxSize  int           `yaml:"max_size"`
	MaxWait  time.Duration `yaml:"max_wait"`
	ChanSize int           `yaml:"chan_size"`
}

type AckConfig struct {
	MaxPending int           `yaml:"max_pending"`
	AckTimeout time.Duration `yaml:"ack_timeout"`
}

type LogConfig struct {
	Level  string `yaml:"level"`  // "debug", "info", "warn", "error"
	Format string `yaml:"format"` // "json", "text"
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	cfg := &Config{
		Batching: BatchingConfig{
			MaxSize:  100,
			MaxWait:  50 * time.Millisecond,
			ChanSize: 64,
		},
		Ack: AckConfig{
			MaxPending: 100,
			AckTimeout: 30 * time.Second,
		},
		Log: LogConfig{
			Level:  "info",
			Format: "text",
		},
		GRPC: GRPCConfig{
			Reconnect: ReconnectConfig{
				InitialInterval: 1 * time.Second,
				MaxInterval:     30 * time.Second,
				Multiplier:      2.0,
			},
		},
	}

	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	switch c.Mode {
	case "server":
		if c.GRPC.ListenAddr == "" {
			return fmt.Errorf("server mode requires grpc.listen_addr")
		}
	case "client":
		if c.GRPC.ConnectAddr == "" {
			return fmt.Errorf("client mode requires grpc.connect_addr")
		}
	default:
		return fmt.Errorf("mode must be 'server' or 'client', got %q", c.Mode)
	}

	if len(c.Kafka.Brokers) == 0 {
		return fmt.Errorf("kafka.brokers must not be empty")
	}

	if c.Kafka.GroupID == "" {
		return fmt.Errorf("kafka.group_id must not be empty")
	}

	if err := validateFilter("forward", c.Forward); err != nil {
		return err
	}
	if err := validateFilter("receive", c.Receive); err != nil {
		return err
	}

	return nil
}

func validateFilter(name string, f FilterConfig) error {
	switch f.Mode {
	case "all", "":
		return nil
	case "exact":
		if len(f.Topics) == 0 {
			return fmt.Errorf("%s: exact mode requires topics", name)
		}
	case "regex":
		if len(f.Patterns) == 0 {
			return fmt.Errorf("%s: regex mode requires patterns", name)
		}
	default:
		return fmt.Errorf("%s: unknown filter mode %q", name, f.Mode)
	}
	return nil
}
