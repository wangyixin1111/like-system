// Package config 集中管理服务配置，全部来自环境变量，带默认值与校验。
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config 是服务运行所需的全部配置。
type Config struct {
	HTTPAddr          string
	RedisAddr         string
	MySQLDSN          string
	RedisPoolSize     int
	StreamMaxLen      int64
	ReconcileInterval time.Duration
	RateLimitPerSec   float64 // 每对象每秒允许的点赞/取消操作数
	RateLimitBurst    int
	ShutdownTimeout   time.Duration
}

// Load 从环境变量读取配置并校验。
func Load() (*Config, error) {
	c := &Config{
		HTTPAddr:          getenv("HTTP_ADDR", ":8080"),
		RedisAddr:         getenv("REDIS_ADDR", "localhost:6379"),
		MySQLDSN:          getenv("MYSQL_DSN", "root:root@tcp(localhost:3306)/like_system?charset=utf8mb4&parseTime=True&loc=Local"),
		RedisPoolSize:     getenvInt("REDIS_POOL_SIZE", 100),
		StreamMaxLen:      getenvInt64("STREAM_MAXLEN", 100000),
		ReconcileInterval: getenvDuration("RECONCILE_INTERVAL", 30*time.Second),
		RateLimitPerSec:   getenvFloat("RATE_LIMIT_PER_SEC", 1000),
		RateLimitBurst:    getenvInt("RATE_LIMIT_BURST", 2000),
		ShutdownTimeout:   getenvDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
	}
	if err := c.validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) validate() error {
	switch {
	case c.HTTPAddr == "":
		return fmt.Errorf("HTTP_ADDR 不能为空")
	case c.RedisAddr == "":
		return fmt.Errorf("REDIS_ADDR 不能为空")
	case c.MySQLDSN == "":
		return fmt.Errorf("MYSQL_DSN 不能为空")
	case c.RedisPoolSize <= 0:
		return fmt.Errorf("REDIS_POOL_SIZE 必须 > 0")
	case c.StreamMaxLen <= 0:
		return fmt.Errorf("STREAM_MAXLEN 必须 > 0")
	case c.ReconcileInterval <= 0:
		return fmt.Errorf("RECONCILE_INTERVAL 必须 > 0")
	case c.RateLimitPerSec <= 0 || c.RateLimitBurst <= 0:
		return fmt.Errorf("RATE_LIMIT_PER_SEC / RATE_LIMIT_BURST 必须 > 0")
	case c.ShutdownTimeout <= 0:
		return fmt.Errorf("SHUTDOWN_TIMEOUT 必须 > 0")
	}
	return nil
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getenvInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getenvInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func getenvFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func getenvDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
