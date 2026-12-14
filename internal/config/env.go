package config

import (
	"encoding/base64"
	"os"
	"strconv"
	"strings"
	"time"
)

func GetString(key, fallback string) string {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}

	return val
}

func GetStringArray(key string, fallback []string) []string {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback
	}

	parts := strings.Split(val, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func GetInt(key string, fallback int) (int, error) {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback, nil
	}

	n, err := strconv.Atoi(val)
	if err != nil {
		return fallback, err
	}

	return n, nil
}

func GetBool(key string, fallback bool) (bool, error) {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback, nil
	}

	b, err := strconv.ParseBool(val)
	if err != nil {
		return fallback, err
	}

	return b, nil
}

func GetDuration(key string, fallback time.Duration) (time.Duration, error) {
	val, ok := os.LookupEnv(key)
	if !ok {
		return fallback, nil
	}

	d, err := time.ParseDuration(val)
	if err != nil {
		return fallback, err
	}

	return d, nil
}

func GetBase64(key string, fallback []byte) ([]byte, error) {
	val, ok := os.LookupEnv(key)
	if !ok || val == "" {
		return fallback, nil
	}

	b, err := base64.StdEncoding.DecodeString(val)
	if err != nil {
		return fallback, err
	}

	return b, nil
}
