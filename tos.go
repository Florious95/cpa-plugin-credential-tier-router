package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Unlike a quota exemption, any explicit TOS detail is enough to deny enablement.
func isGoogleTOSViolation(body string) bool {
	raw := json.RawMessage(body)
	if !json.Valid(raw) {
		return false
	}
	containsDetails := func(raw json.RawMessage) bool {
		var details []json.RawMessage
		if json.Unmarshal(raw, &details) != nil {
			return false
		}
		for _, item := range details {
			var errorInfo, tos bool
			eachJSONField(item, func(key string, value json.RawMessage) bool {
				var s string
				if json.Unmarshal(value, &s) == nil {
					errorInfo = errorInfo || (key == "@type" && s == "type.googleapis.com/google.rpc.ErrorInfo")
					tos = tos || (key == "reason" && s == "TOS_VIOLATION")
				}
				return errorInfo && tos
			})
			if errorInfo && tos {
				return true
			}
		}
		return false
	}
	return eachJSONField(raw, func(key string, value json.RawMessage) bool {
		switch key {
		case "details":
			return containsDetails(value)
		case "error":
			return eachJSONField(value, func(k string, v json.RawMessage) bool {
				return k == "details" && containsDetails(v)
			})
		}
		return false
	})
}

// Iterate rather than unmarshal into a map: repeated keys cannot hide an
// earlier definitive TOS marker. This parser grants no quota exemptions.
func eachJSONField(raw json.RawMessage, match func(string, json.RawMessage) bool) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := d.Token(); err != nil || tok != json.Delim('{') {
		return false
	}
	for d.More() {
		key, err := d.Token()
		if err != nil {
			return false
		}
		var value json.RawMessage
		if err := d.Decode(&value); err != nil {
			return false
		}
		if match(key.(string), value) {
			return true
		}
	}
	return false
}

func nativeTOSStatus(message string) bool {
	return strings.EqualFold(strings.TrimSpace(message), "tos_violation")
}

// Native CPA persists disabled_reason even when the appeal metadata is absent.
// Availability and cooldown bits alone are not a terminal TOS verdict.
func nativeTOSForbidden(root map[string]any) bool {
	text := func(key string) string {
		value, _ := root[key].(string)
		return strings.TrimSpace(value)
	}
	return nativeTOSStatus(text("disabled_reason")) || nativeTOSStatus(text("status_message")) ||
		root["tos_violation"] == true || strings.EqualFold(text("tos_violation"), "true") ||
		(root["disabled"] == true && (text("tos_appeal_url") != "" || text("tos_appeal_url_text") != ""))
}

func dropRest(q quotaSnapshot) quotaSnapshot {
	q.RestUntil, q.ManagedRest, q.NeedsUnpause, q.PauseID = nil, false, false, ""
	return q
}

// Called with mu held. Never discard the first definitive TOS observation or
// grant newer pause ownership over it, even if a stale credential loses its marker.
func (r *runtime) recordTOSLocked(index string) bool {
	if index == "" {
		return false
	}
	if r.state.TOSForbidden == nil {
		r.state.TOSForbidden = map[string]time.Time{}
	}
	changed := r.state.TOSForbidden[index].IsZero()
	if changed {
		r.state.TOSForbidden[index] = time.Now().UTC()
	}
	if q, ok := r.state.Quota[index]; ok && (q.RestUntil != nil || q.ManagedRest || q.NeedsUnpause || q.PauseID != "") {
		r.state.Quota[index] = dropRest(q)
		changed = true
	}
	if _, pending := r.state.PendingRestPauses[index]; pending {
		delete(r.state.PendingRestPauses, index)
		changed = true
	}
	return changed
}

var errTOSProtection = errors.New("terminal TOS protection")

// Caller holds commitMu. Mirror terminal observations not already durable in
// the native file, even when the plugin ledger cannot be persisted.
func (r *runtime) mergeTOS(ctx context.Context, index string, marked bool) (bool, error) {
	r.mu.Lock()
	if r.state.TOSForbidden[index].IsZero() && !marked {
		r.mu.Unlock()
		return false, nil
	}
	var ledgerErr error
	if r.recordTOSLocked(index) {
		ledgerErr = r.loadErr
		if ledgerErr == nil {
			ledgerErr = r.store.save(r.state)
		}
	}
	r.mu.Unlock()
	if err := errors.Join(ledgerErr, r.projectNativeTOS(ctx, index, true)); err != nil {
		return true, errors.Join(errTOSProtection, err)
	}
	return true, nil
}

// A runtime marker may precede or outlive the physical host file write.
func (r *runtime) mergeCurrentTOS(ctx context.Context, index string, root map[string]any) (bool, error) {
	if forbidden, err := r.mergeTOS(ctx, index, nativeTOSForbidden(root)); forbidden || err != nil {
		return forbidden, err
	}
	files, err := r.host.listAuth(ctx)
	if err != nil {
		return false, err
	}
	for _, file := range files {
		if file.AuthIndex == index && providerOf(file) == "antigravity" && nativeTOSStatus(file.StatusMessage) {
			return r.mergeTOS(ctx, index, true)
		}
	}
	return false, nil
}

// A concurrent event can mark a credential after a plan cloned the quota map.
// Called with mu held immediately before committing that map.
func (r *runtime) stripForbiddenRest(cache map[string]quotaSnapshot) {
	for index := range r.state.TOSForbidden {
		if q, ok := cache[index]; ok {
			cache[index] = dropRest(q)
		}
	}
}

func (r *runtime) disableTOS(ctx context.Context, index string) error {
	if index == "" {
		return nil
	}
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	return r.writeNativeTOS(ctx, index)
}

// The explicit usage-event path also clears any old UUID on a terminal file.
func (r *runtime) writeNativeTOS(ctx context.Context, index string) error {
	return r.projectNativeTOS(ctx, index, false)
}

// Called under commitMu. Observations leave already terminal host files alone.
func (r *runtime) projectNativeTOS(ctx context.Context, index string, preserveNative bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	doc, err := r.host.getAuth(ctx, index)
	if err != nil {
		return err
	}
	var root map[string]any
	if json.Unmarshal(doc.JSON, &root) != nil || root == nil ||
		!managedAuthFile(authFile{Name: doc.Name, Provider: "antigravity"}) ||
		(doc.AuthIndex != "" && doc.AuthIndex != index) ||
		(root["type"] != nil && root["type"] != "antigravity") {
		return fmt.Errorf("invalid TOS credential document for %s", index)
	}
	if preserveNative && root["disabled"] == true && nativeTOSForbidden(root) {
		return nil // The persisted host marker already vetoes every old UUID after restart.
	}
	changed := root["disabled"] != true || root["disabled_reason"] != "TOS_VIOLATION" || root["priority"] != float64(-1)
	for _, key := range []string{"cpa_pause_id", "cpa_pause_restored", "credential_tier_router"} {
		if _, exists := root[key]; exists {
			delete(root, key)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	root["disabled"], root["priority"], root["disabled_reason"] = true, -1, "TOS_VIOLATION"
	updated, err := json.Marshal(root)
	if err != nil {
		return err
	}
	return r.host.saveAuth(ctx, doc.Name, updated)
}
