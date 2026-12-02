package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	pluginID = "credential-tier-router"
)

var pluginVersion = "0.4.12"

type strategyName string

const (
	strategyQuota  strategyName = "quota_bands"
	strategyRotate strategyName = "balanced"
	strategyReset  strategyName = "reset_soon"
	strategyManual strategyName = "manual"
)

type settings struct {
	AutoApply          bool                `json:"auto_apply"`
	PoolLock429Enabled bool                `json:"pool_lock_429_enabled"`
	PoolLock403Enabled bool                `json:"pool_lock_403_enabled"`
	Strategy           strategyName        `json:"strategy"`
	ActivePoolSize     int                 `json:"active_pool_size"`
	IntervalMinutes    int                 `json:"interval_minutes"`
	Providers          []string            `json:"providers"`
	AntigravityGroup   string              `json:"antigravity_group"`
	FailureThreshold   int                 `json:"failure_threshold"`
	RestDurationHours  int                 `json:"rest_duration_hours"`
	Geo400RestHours    int                 `json:"geo400_rest_hours"`
	ManualTiers        map[string]tierName `json:"manual_tiers,omitempty"`
}

func defaultSettings() settings {
	return settings{
		AutoApply:          false,
		PoolLock429Enabled: true,
		PoolLock403Enabled: true,
		Strategy:           strategyQuota,
		ActivePoolSize:     4,
		IntervalMinutes:    15,
		Providers:          []string{"codex", "antigravity"},
		AntigravityGroup:   "gemini",
		FailureThreshold:   3,
		RestDurationHours:  16,
		Geo400RestHours:    2,
		ManualTiers:        map[string]tierName{},
	}
}

func normalizeSettings(s settings) settings {
	defaults := defaultSettings()
	if s.RestDurationHours <= 0 {
		s.RestDurationHours = defaults.RestDurationHours
	}
	if s.Geo400RestHours <= 0 {
		s.Geo400RestHours = defaults.Geo400RestHours
	}
	return s
}

func (s settings) validate() error {
	s = normalizeSettings(s)
	switch s.Strategy {
	case strategyQuota, strategyRotate, strategyReset, strategyManual:
	default:
		return fmt.Errorf("unknown strategy %q", s.Strategy)
	}
	if s.ActivePoolSize < 0 {
		return errors.New("active_pool_size must be zero or positive")
	}
	if s.IntervalMinutes < 5 || s.IntervalMinutes > 1440 {
		return errors.New("interval_minutes must be between 5 and 1440")
	}
	if s.FailureThreshold < 2 || s.FailureThreshold > 10 {
		return errors.New("failure_threshold must be between 2 and 10")
	}
	if s.RestDurationHours <= 0 {
		return errors.New("rest_duration_hours must be positive")
	}
	if s.Geo400RestHours <= 0 {
		return errors.New("geo400_rest_hours must be positive")
	}
	if s.AntigravityGroup != "gemini" && s.AntigravityGroup != "claude_gpt" {
		return errors.New("antigravity_group must be gemini or claude_gpt")
	}
	if len(s.Providers) == 0 {
		return errors.New("at least one provider must be selected")
	}
	seen := map[string]bool{}
	for _, provider := range s.Providers {
		if provider != "codex" && provider != "antigravity" {
			return fmt.Errorf("unsupported provider %q", provider)
		}
		if seen[provider] {
			return fmt.Errorf("duplicate provider %q", provider)
		}
		seen[provider] = true
	}
	for authIndex, tier := range s.ManualTiers {
		if strings.TrimSpace(authIndex) == "" || !tier.valid() {
			return errors.New("manual_tiers contains an invalid entry")
		}
	}
	return nil
}

func parsePluginConfig(raw []byte) (settings, error) {
	cfg := defaultSettings()
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return cfg, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		if err := json.Unmarshal([]byte(trimmed), &cfg); err != nil {
			return settings{}, err
		}
		if cfg.ManualTiers == nil {
			cfg.ManualTiers = map[string]tierName{}
		}
		cfg = normalizeSettings(cfg)
		return cfg, cfg.validate()
	}
	values := map[string]string{}
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		if line == "" || strings.HasSuffix(line, ":") {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.Trim(strings.TrimSpace(parts[0]), "\"'")
		value := strings.Trim(strings.TrimSpace(parts[1]), "\"'")
		values[key] = value
	}
	if value := values["auto_apply"]; value != "" {
		cfg.AutoApply = parseBool(value)
	}
	if value := values["pool_lock_429_enabled"]; value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return settings{}, errors.New("pool_lock_429_enabled must be true or false")
		}
		cfg.PoolLock429Enabled = enabled
	}
	if value := values["pool_lock_403_enabled"]; value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			return settings{}, errors.New("pool_lock_403_enabled must be true or false")
		}
		cfg.PoolLock403Enabled = enabled
	}
	if value := values["strategy"]; value != "" {
		cfg.Strategy = strategyName(value)
	}
	if value := values["active_pool_size"]; value != "" {
		cfg.ActivePoolSize, _ = strconv.Atoi(value)
	}
	if value := values["interval_minutes"]; value != "" {
		cfg.IntervalMinutes, _ = strconv.Atoi(value)
	} else if value := values["interval"]; value != "" {
		value = strings.TrimSuffix(value, "m")
		cfg.IntervalMinutes, _ = strconv.Atoi(value)
	}
	if value := values["provider_scope"]; value != "" {
		cfg.Providers = splitProviders(value)
	}
	if value := values["antigravity_group"]; value != "" {
		cfg.AntigravityGroup = value
	}
	if value := values["failure_threshold"]; value != "" {
		cfg.FailureThreshold, _ = strconv.Atoi(value)
	}
	if value := values["rest_duration_hours"]; value != "" {
		cfg.RestDurationHours, _ = strconv.Atoi(value)
	}
	if value := values["geo400_rest_hours"]; value != "" {
		cfg.Geo400RestHours, _ = strconv.Atoi(value)
	}
	cfg = normalizeSettings(cfg)
	return cfg, cfg.validate()
}

func splitProviders(value string) []string {
	value = strings.ReplaceAll(value, ",", "|")
	parts := strings.Split(value, "|")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if provider := strings.ToLower(strings.TrimSpace(part)); provider != "" {
			out = append(out, provider)
		}
	}
	return out
}

func parseBool(value string) bool {
	value = strings.ToLower(strings.TrimSpace(value))
	return value == "true" || value == "1" || value == "yes" || value == "on"
}

func (s settings) interval() time.Duration {
	return time.Duration(s.IntervalMinutes) * time.Minute
}

func (s settings) restDuration() time.Duration {
	return time.Duration(s.RestDurationHours) * time.Hour
}
