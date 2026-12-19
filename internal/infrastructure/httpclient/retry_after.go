package httpclient

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ParseRetryAfter accepts delta-seconds or HTTP-date and caps untrusted hints at one hour.
func ParseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 128 {
		return 0
	}
	digits := true
	for _, r := range value {
		if r < '0' || r > '9' {
			digits = false
			break
		}
	}
	if digits {
		seconds, err := strconv.ParseUint(value, 10, 64)
		if err != nil || seconds > 3600 {
			return time.Hour
		}
		return time.Duration(seconds) * time.Second
	}
	target, err := http.ParseTime(value)
	if err != nil || !target.After(now) {
		return 0
	}
	delay := target.Sub(now)
	if delay > time.Hour {
		return time.Hour
	}
	return delay
}
