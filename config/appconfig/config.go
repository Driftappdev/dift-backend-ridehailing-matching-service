package appconfig

import (
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"gopkg.in/yaml.v3"
)

type Config struct {
	Server struct {
		Port string `yaml:"grpc_port"`
	} `yaml:"server"`

	Redis struct {
		URL      string
		Password string
		DB       int    `yaml:"db"`
		GeoKey   string `yaml:"geo_key"`
	} `yaml:"redis"`

	EventBus struct {
		Brokers               []string `yaml:"brokers"`
		MatchingRequestTopic  string   `yaml:"matching_request_topic"`
		LegacyMatchingTopic   string   `yaml:"legacy_matching_topic"`
		OrderUpdateTopic      string   `yaml:"order_update_topic"`
		DriverAssignmentTopic string   `yaml:"driver_assignment_topic"`
		PassengerCancelTopic  string   `yaml:"passenger_cancel_topic"`
		GroupID               string   `yaml:"group_id"`
	} `yaml:"event_bus"`

	Logging struct {
		Level string `yaml:"log_level"`
	} `yaml:"logging"`

	Retry struct {
		MaxAttempts int `yaml:"max_attempts"`
		Interval    time.Duration
	} `yaml:"retry"`

	Cache struct {
		TTL time.Duration
	} `yaml:"cache"`
}

func LoadConfig(configPath string) *Config {
	cfg := &Config{}

	data, err := os.ReadFile(configPath)
	if err != nil {
		log.Printf("Cannot read config file %s: %v", configPath, err)
	} else if err := yaml.Unmarshal(data, cfg); err != nil {
		log.Printf("Cannot parse YAML: %v", err)
	}

	_ = godotenv.Load()

	if val := os.Getenv("PORT"); val != "" {
		cfg.Server.Port = val
	}
	if val := os.Getenv("REDIS_PASSWORD"); val != "" {
		cfg.Redis.Password = val
	}
	if val := os.Getenv("REDIS_GEO_DRIVER_REALTIME_KEY"); val != "" {
		cfg.Redis.GeoKey = val
	}
	if val := os.Getenv("KAFKA_BROKERS"); val != "" {
		cfg.EventBus.Brokers = strings.Split(val, ",")
	}
	if val := os.Getenv("KAFKA_MATCHING_REQUEST_TOPIC"); val != "" {
		cfg.EventBus.MatchingRequestTopic = val
	}
	if val := os.Getenv("KAFKA_LEGACY_MATCHING_TOPIC"); val != "" {
		cfg.EventBus.LegacyMatchingTopic = val
	}
	if val := os.Getenv("KAFKA_ORDER_UPDATE_TOPIC"); val != "" {
		cfg.EventBus.OrderUpdateTopic = val
	}
	if val := os.Getenv("KAFKA_DRIVER_ASSIGNMENT_TOPIC"); val != "" {
		cfg.EventBus.DriverAssignmentTopic = val
	}
	if val := os.Getenv("DRIVER_ASSIGNMENT_SUBJECT"); val != "" {
		cfg.EventBus.DriverAssignmentTopic = val
	}
	if val := os.Getenv("MATCHING_REQUEST_SUBJECT"); val != "" {
		cfg.EventBus.MatchingRequestTopic = val
	}
	if val := os.Getenv("MATCHING_CANCEL_SUBJECT"); val != "" {
		cfg.EventBus.PassengerCancelTopic = val
	}
	if val := os.Getenv("ORDER_UPDATE_SUBJECT"); val != "" {
		cfg.EventBus.OrderUpdateTopic = val
	}
	if val := os.Getenv("KAFKA_PASSENGER_CANCEL_TOPIC"); val != "" {
		cfg.EventBus.PassengerCancelTopic = val
	}
	if val := os.Getenv("KAFKA_GROUP_ID"); val != "" {
		cfg.EventBus.GroupID = val
	}
	if cfg.Redis.URL == "" {
		type redisHostPort struct {
			Redis struct {
				Host string `yaml:"host"`
				Port int    `yaml:"port"`
			} `yaml:"redis"`
		}
		var hp redisHostPort
		if err := yaml.Unmarshal(data, &hp); err == nil && hp.Redis.Host != "" && hp.Redis.Port != 0 {
			cfg.Redis.URL = fmt.Sprintf("%s:%d", hp.Redis.Host, hp.Redis.Port)
		} else {
			cfg.Redis.URL = "127.0.0.1:6379"
		}
	}
	if cfg.Redis.GeoKey == "" {
		cfg.Redis.GeoKey = "geo:drivers:realtime:matching"
	}

	type cacheTmp struct {
		Cache struct {
			TTLSeconds int `yaml:"cache_ttl_sec"`
		} `yaml:"cache"`
	}
	var ctmp cacheTmp
	if err := yaml.Unmarshal(data, &ctmp); err == nil && ctmp.Cache.TTLSeconds > 0 {
		cfg.Cache.TTL = time.Duration(ctmp.Cache.TTLSeconds) * time.Second
	} else if cfg.Cache.TTL == 0 {
		cfg.Cache.TTL = 10 * time.Minute
	}

	type retryTmp struct {
		Retry struct {
			IntervalMs int `yaml:"interval_ms"`
		} `yaml:"retry"`
	}
	var rtmp retryTmp
	if err := yaml.Unmarshal(data, &rtmp); err == nil && rtmp.Retry.IntervalMs > 0 {
		cfg.Retry.Interval = time.Duration(rtmp.Retry.IntervalMs) * time.Millisecond
	} else if cfg.Retry.Interval == 0 {
		cfg.Retry.Interval = 200 * time.Millisecond
	}

	if len(cfg.EventBus.Brokers) == 0 {
		cfg.EventBus.Brokers = []string{"localhost:9092"}
	}
	if cfg.EventBus.MatchingRequestTopic == "" {
		cfg.EventBus.MatchingRequestTopic = "matching-requests"
	}
	if cfg.EventBus.LegacyMatchingTopic == "" {
		cfg.EventBus.LegacyMatchingTopic = "matching-events"
	}
	if cfg.EventBus.OrderUpdateTopic == "" {
		cfg.EventBus.OrderUpdateTopic = "match-results"
	}
	if cfg.EventBus.DriverAssignmentTopic == "" {
		cfg.EventBus.DriverAssignmentTopic = "notification.driver.assignment"
	}
	if cfg.EventBus.PassengerCancelTopic == "" {
		cfg.EventBus.PassengerCancelTopic = "matching-cancel-requests"
	}
	if cfg.EventBus.GroupID == "" {
		cfg.EventBus.GroupID = "matching-service-group"
	}
	if cfg.Logging.Level == "" {
		cfg.Logging.Level = "info"
	}
	if cfg.Retry.MaxAttempts == 0 {
		cfg.Retry.MaxAttempts = 3
	}

	return cfg
}
