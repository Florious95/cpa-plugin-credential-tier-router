package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
)

var errPool429Changed = errors.New("AG全池熔断状态已变化，请刷新后重新确认人工恢复")
var errPoolInventoryNotReady = errors.New("AG凭据清单未就绪，缺少 auth_index；保留原熔断快照")

func (r *runtime) poolLocked429() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state.PoolLocked429 || r.pool429Pending
}

func (r *runtime) pickWithPoolLock(raw []byte) []byte {
	var request struct {
		Provider  string
		Providers []string
	}
	if err := json.Unmarshal(raw, &request); err != nil {
		return failure("invalid_scheduler", "invalid scheduler request", false)
	}
	ag := strings.EqualFold(strings.TrimSpace(request.Provider), "antigravity")
	for _, provider := range request.Providers {
		ag = ag || strings.EqualFold(strings.TrimSpace(provider), "antigravity")
	}
	if ag {
		r.mu.Lock()
		locked, reason := r.state.PoolLocked429 || r.pool429Pending, firstText(r.state.PoolLockReason, r.poolPendingReason)
		r.mu.Unlock()
		if locked {
			if reason == "" {
				reason = "429"
			}
			// An explicit rejection is essential: an empty/invalid auth ID falls back.
			return success(map[string]any{"Handled": true, "Reject": true, "RejectCode": "antigravity_pool_" + reason + "_locked", "RejectReason": "Antigravity全池" + reason + "熔断，等待人工恢复"})
		}
	}
	return success(map[string]bool{"Handled": false})
}

func (r *runtime) tripPool429(ctx context.Context) error {
	_, err := r.tripPool(ctx, "429", "")
	return err
}

// Status-specific switches share one latch and one original-policy snapshot.
// The pending bit closes selection before waiting for a slow probe or restore.
func (r *runtime) tripPool(ctx context.Context, reason, tosIndex string) (bool, error) {
	r.mu.Lock()
	enabled := (reason == "403" && r.state.Settings.PoolLock403Enabled) || (reason == "429" && r.state.Settings.PoolLock429Enabled)
	if enabled {
		if !r.state.PoolLocked429 && !r.pool429Pending {
			r.poolPendingReason = reason
		}
		r.pool429Pending = true
		r.pool429Revision++
	}
	var tosErr error
	if r.recordTOSLocked(tosIndex) {
		// The 403 switch must not let a concurrent restore commit after
		// its last file check has been invalidated by a terminal event.
		if !enabled && r.state.Pool429Restoring {
			r.pool429Revision++
		}
		if r.loadErr == nil {
			tosErr = r.store.save(r.state)
		}
	}
	revision := r.pool429Revision
	r.mu.Unlock()
	if !enabled {
		return false, tosErr // A switch never clears an existing latch.
	}
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	r.mu.Lock()
	r.state.PoolLocked429 = true
	if r.state.PoolLockReason == "" {
		r.state.PoolLockReason = firstText(r.poolPendingReason, reason)
	}
	r.state.Pool429Restoring = false // A genuinely new trip re-applies the protection projection.
	r.state.Pool429Generation++
	if r.state.Pool429Since == nil {
		now := time.Now().UTC()
		r.state.Pool429Since = &now
	}
	r.mu.Unlock()
	changed, err := r.pauseAllAntigravityCredentials(ctx)
	var nativeErr error
	// A failed ledger write needs a native terminal marker, but a known
	// incomplete inventory fences all auth writes during this pool trip.
	if tosErr != nil && tosIndex != "" && !errors.Is(err, errPoolInventoryNotReady) {
		nativeErr = r.writeNativeTOS(ctx, tosIndex)
	}
	errorsCount := 0
	if err != nil || tosErr != nil || nativeErr != nil {
		errorsCount = 1
	}
	r.recordHistory(reason+"全池熔断", changed, errorsCount, "Antigravity全池已锁定，不会自动恢复；需人工解除")
	saveErr := r.persistState()
	r.mu.Lock()
	if r.pool429Revision == revision {
		r.pool429Pending = false
		r.poolPendingReason = ""
	}
	r.latest = plan{}
	r.mu.Unlock()
	return true, errors.Join(tosErr, nativeErr, err, saveErr)
}

// Caller holds commitMu. This is durable intent plus per-file projection, not a
// filesystem batch transaction. Keep disabling other accounts after any error.
func (r *runtime) pauseAllAntigravityCredentials(ctx context.Context) (int, error) {
	files, listErr := r.host.listAuth(ctx)
	if listErr != nil {
		return 0, listErr // No inventory means no original-policy snapshot yet.
	}
	for _, file := range files {
		if providerOf(file) == "antigravity" && strings.TrimSpace(file.AuthIndex) == "" {
			return 0, errPoolInventoryNotReady
		}
	}
	r.mu.Lock()
	initial := r.state.Pool429Before == nil
	if initial {
		r.state.Pool429Before = map[string]pool429Policy{}
	}
	for _, file := range files {
		if providerOf(file) == "antigravity" && file.AuthIndex != "" {
			if _, exists := r.state.Pool429Before[file.AuthIndex]; !exists {
				previous := pool429Policy{Disabled: true, Priority: -1}
				if initial {
					previous = pool429Policy{Disabled: file.Disabled, Priority: file.Priority}
				} else if q, exists := r.state.Quota[file.AuthIndex]; exists {
					q.ManagedRest, q.NeedsUnpause, q.PauseID = false, false, "" // A new import cannot inherit old auto-enable ownership.
					r.state.Quota[file.AuthIndex] = q
				}
				r.state.Pool429Before[file.AuthIndex] = previous // New arrivals need separate operator enablement.
			}
		}
	}
	r.mu.Unlock()
	failures := []error{r.persistState()}
	changed := 0
	for _, file := range files {
		if providerOf(file) != "antigravity" {
			continue
		}
		if !managedAuthFile(file) || file.AuthIndex == "" {
			failures = append(failures, errors.New("AG凭据没有可写认证文件，全池路由仍锁定"))
			continue
		}
		document, err := r.host.getAuth(ctx, file.AuthIndex)
		var root map[string]any
		if err == nil {
			if err = json.Unmarshal(document.JSON, &root); err == nil && root == nil {
				err = errors.New("AG认证文档不是JSON对象")
			}
		}
		forbidden, guardErr := r.mergeTOS(ctx, file.AuthIndex, nativeTOSForbidden(root) || nativeTOSStatus(file.StatusMessage))
		if forbidden {
			if guardErr != nil {
				failures = append(failures, fmt.Errorf("停用TOS凭据%s失败: %w", file.AuthIndex, guardErr))
			}
			continue // Never overwrite the newly written terminal marker with the old document.
		}
		if err == nil {
			if root["disabled"] == true && root["priority"] == float64(-1) {
				continue
			}
			if root["disabled"] == false {
				delete(root, "cpa_pause_restored") // New lock owns this fresh disable.
			}
			root["disabled"], root["priority"] = true, -1
			var updated []byte
			if updated, err = json.Marshal(root); err == nil {
				err = r.host.saveAuth(ctx, firstText(document.Name, file.Name), updated)
			}
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("停用AG凭据%s失败: %w", file.AuthIndex, err))
			continue
		}
		changed++
	}
	return changed, errors.Join(failures...)
}

func (r *runtime) enforcePoolLock429(ctx context.Context) error {
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	r.mu.Lock()
	locked, restoring := r.state.PoolLocked429, r.state.Pool429Restoring
	r.mu.Unlock()
	if !locked {
		return nil
	}
	var restErr error
	if r.loadErr == nil {
		restErr = r.recoverRestPauseIntents(ctx)
	}
	if restoring {
		return restErr // Keep the routing latch; never undo successful restore writes.
	}
	_, err := r.pauseAllAntigravityCredentials(ctx)
	return errors.Join(restErr, err)
}

func (r *runtime) restorePool429(ctx context.Context) (plan, error) {
	r.commitMu.Lock()
	defer r.commitMu.Unlock()
	r.mu.Lock()
	if r.pool429Pending {
		r.mu.Unlock()
		return plan{}, errPool429Changed
	}
	locked, revision := r.state.PoolLocked429, r.pool429Revision
	restoring := r.state.Pool429Restoring
	r.mu.Unlock()
	if !locked {
		return r.inspect(ctx) // Idempotent: never replay a previous restore snapshot.
	}
	if r.loadErr != nil {
		return plan{}, fmt.Errorf("load state: %w", r.loadErr)
	}
	if err := r.recoverRestPauseIntents(ctx); err != nil {
		return plan{}, err
	}
	if !restoring {
		if _, err := r.pauseAllAntigravityCredentials(ctx); err != nil {
			return plan{}, err
		}
		r.mu.Lock()
		r.state.Pool429Restoring = true
		err := r.store.save(r.state)
		if err != nil {
			r.state.Pool429Restoring = false
		}
		r.mu.Unlock()
		if err != nil {
			return plan{}, err
		}
	}
	files, err := r.host.listAuth(ctx)
	if err != nil {
		return plan{}, err
	}
	r.mu.Lock()
	cfg := normalizeSettings(r.state.Settings)
	cache := cloneQuota(r.state.Quota)
	pools := cloneActivePool(r.state.ActivePool)
	before, pending := r.state.Pool429Before, maps.Clone(r.state.PendingRestPauses)
	r.mu.Unlock()
	cfg.Providers = []string{"antigravity"}
	if err := r.readRestPauseMarkers(ctx, files, cache); err != nil {
		return plan{}, err
	}
	var actual, planning, unowned []authFile
	checked := make(map[string]bool, len(before))
	incomplete := false
	for _, file := range files {
		if providerOf(file) != "antigravity" || !managedAuthFile(file) {
			continue
		}
		if file.RestPauseReadFailed || (pending[file.AuthIndex].PauseID != "" && !file.TOSForbidden) {
			incomplete = true
			continue
		}
		checked[file.AuthIndex] = true
		actual = append(actual, file)
		previous, exists := before[file.AuthIndex]
		q := cache[file.AuthIndex]
		owned := q.ManagedRest && q.NeedsUnpause && file.RestPauseMarker != "" && file.RestPauseMarker == q.PauseID
		restored := !file.Disabled && q.ManagedRest && q.NeedsUnpause && q.PauseID != ""
		if file.TOSForbidden || !exists || (previous.Disabled && !owned && !restored) || (file.Disabled && q.NeedsUnpause && !owned) {
			unowned = append(unowned, file)
			continue // Never admit a late import or an external disable into worker planning.
		}
		file.Disabled, file.Priority = previous.Disabled && !restored, previous.Priority
		planning = append(planning, file)
	}
	for index := range before {
		if !checked[index] {
			incomplete = true
		}
	}
	result, next := planPool(cfg, planning, cache, pools, time.Now().UTC())
	for _, file := range unowned {
		q := cache[file.AuthIndex]
		q.ManagedRest, q.NeedsUnpause, q.PauseID = false, false, ""
		reason := "外部停用或新到账号：需管理员单独显式启用"
		if file.TOSForbidden {
			q = dropRest(q)
			reason = "TOS_VIOLATION：禁止自动启用"
		}
		if q.Status == "" {
			q.Status = quotaUnknown
		}
		cache[file.AuthIndex] = q
		result.Credentials = append(result.Credentials, credentialState{
			Provider: "antigravity", Account: maskAccount(firstText(file.Email, file.Account, file.Name)), AuthIndex: file.AuthIndex,
			CurrentTier: tierFromPriority(file.Priority, file.Disabled), ProposedTier: tierPaused,
			Disabled: file.Disabled, ProposedDisabled: true, Unavailable: file.Unavailable, Quota: q,
			Reason: reason,
		})
		if q.Status == quotaUnknown {
			result.Unknown++
		}
	}
	sortCredentials(result.Credentials)
	byID := map[string]authFile{}
	for _, file := range actual {
		byID[file.AuthIndex] = file
	}
	result.Changes = 0
	for i := range result.Credentials {
		c := &result.Credentials[i]
		file := byID[c.AuthIndex]
		c.Changed = file.Priority != c.ProposedTier.priority() || file.Disabled != c.ProposedDisabled
		if c.Changed {
			result.Changes++
		}
	}
	if err = r.applyPlanWithPoolLock(ctx, actual, result, true); err != nil {
		return plan{}, err
	}
	if incomplete {
		return plan{}, errors.New("snapshot credentials missing or unreadable; pool remains locked")
	}
	if err := r.verifyRestoreInventory(ctx, before, result); err != nil {
		return plan{}, err
	}
	clearIDs := make(map[string]string)
	for _, c := range result.Credentials {
		if id := cache[c.AuthIndex].PauseID; !c.ProposedDisabled && id != "" {
			clearIDs[c.AuthIndex] = id
		}
	}
	finishManagedRestProjection(cache, result)
	r.mu.Lock()
	if revision != r.pool429Revision || r.pool429Pending {
		r.mu.Unlock()
		return plan{}, errPool429Changed
	}
	oldQuota, oldPools, oldSince, oldHistory := r.state.Quota, r.state.ActivePool, r.state.Pool429Since, r.state.History
	oldReason := r.state.PoolLockReason
	if oldReason == "" {
		oldReason = "429"
	}
	r.stripForbiddenRest(cache)
	r.state.Quota, r.state.ActivePool = cache, next
	r.state.PoolLocked429, r.state.Pool429Restoring, r.state.Pool429Since, r.state.Pool429Before, r.state.PoolLockReason = false, false, nil, nil, ""
	r.state.History = append([]historyEntry{{At: time.Now().UTC(), Trigger: oldReason + "人工恢复", Changes: result.Changes, Summary: "已人工解除全池熔断；原停用与普通休眠保留；未调用冷却重置接口"}}, oldHistory...)
	if len(r.state.History) > 12 {
		r.state.History = r.state.History[:12]
	}
	err = r.store.save(r.state)
	if err != nil {
		r.state.PoolLocked429, r.state.Pool429Restoring, r.state.Pool429Since, r.state.Pool429Before, r.state.PoolLockReason = true, true, oldSince, before, oldReason
		r.state.Quota, r.state.ActivePool, r.state.History = oldQuota, oldPools, oldHistory
	} else {
		r.latest = plan{} // Re-read the actual post-write projection on the next GET.
	}
	r.mu.Unlock()
	if err == nil {
		err = r.clearRestoredPauseIDs(ctx, clearIDs)
	}
	return result, err
}

// Cleanup is intentionally after the durable unlock commit. If it is
// interrupted, an on-file ID has no matching lease and grants nothing.
func (r *runtime) clearRestoredPauseIDs(ctx context.Context, ids map[string]string) error {
	var failures []error
	for index, id := range ids {
		doc, err := r.host.getAuth(ctx, index)
		if err != nil {
			continue
		}
		var root map[string]any
		if !managedAuthFile(authFile{Name: doc.Name, Provider: "antigravity"}) ||
			(doc.AuthIndex != "" && doc.AuthIndex != index) || json.Unmarshal(doc.JSON, &root) != nil || root == nil {
			continue
		}
		if forbidden, err := r.mergeCurrentTOS(ctx, index, root); forbidden || err != nil || r.poolLocked429() {
			if errors.Is(err, errTOSProtection) {
				failures = append(failures, err)
			}
			continue
		}
		if root["disabled"] != false || root["cpa_pause_id"] != id || root["cpa_pause_restored"] != true {
			continue
		}
		delete(root, "cpa_pause_id")
		delete(root, "cpa_pause_restored")
		if raw, err := json.Marshal(root); err == nil {
			if err := r.host.saveAuth(ctx, doc.Name, raw); err != nil {
				r.recordHistory("恢复后标记清理", 0, 1, "残留标记无解封权限："+safeError(err))
			}
		}
	}
	return errors.Join(failures...)
}
