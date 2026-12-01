package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// Native CPA persists disabled_reason even when the appeal metadata is absent.
// Availability and cooldown bits alone are not a terminal TOS verdict.
func nativeTOSForbidden(root map[string]any) bool {
	text := func(key string) string {
		value, _ := root[key].(string)
		return strings.TrimSpace(value)
	}
	return strings.EqualFold(text("disabled_reason"), "TOS_VIOLATION") ||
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

func (r *runtime) mergeTOS(index string, root map[string]any) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.state.TOSForbidden[index].IsZero() && !nativeTOSForbidden(root) {
		return false, nil
	}
	if r.recordTOSLocked(index) {
		return true, r.store.save(r.state)
	}
	return true, nil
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
	if root["disabled"] == true && nativeTOSForbidden(root) {
		return nil // Preserve the host's terminal state unchanged.
	}
	root["disabled"], root["priority"], root["disabled_reason"] = true, -1, "TOS_VIOLATION"
	updated, err := json.Marshal(root)
	if err != nil {
		return err
	}
	return r.host.saveAuth(ctx, doc.Name, updated)
}
