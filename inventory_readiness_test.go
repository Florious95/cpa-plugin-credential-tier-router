package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"testing"
)

func TestStartupReplayDoesNotCommitUnindexedAGInventory(t *testing.T) {
	r, h := newPool429Fixture(t)
	ctx := context.Background()
	members := []string{"fixture-ag-00", "fixture-ag-01", "fixture-ag-02", "fixture-ag-03"}
	const generation = 41
	r.state.ActivePool = map[string]activePoolState{"antigravity": {Members: members, Generation: generation}}
	// An early startup host list reports the files but has not assigned indices.
	for key, f := range h.files {
		if f.Provider == "antigravity" {
			f.AuthIndex = ""
			h.files[key] = f
		}
	}
	if err := r.store.save(r.state); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(r.store.path)
	if err != nil {
		t.Fatal(err)
	}
	writes := 0
	h.onSave = func(bool) { writes++ }
	for _, stage := range []string{"startup", "scheduled"} {
		switch stage {
		case "startup":
			err = r.reconcileActivePool(ctx, "加载工位重放")
		case "scheduled":
			_, err = r.run(ctx, true, "自动调度")
		}
		if !errors.Is(err, errPoolInventoryNotReady) {
			t.Fatalf("%s: expected inventory not ready, got %v", stage, err)
		}
		pool := r.state.ActivePool["antigravity"]
		after, err := os.ReadFile(r.store.path)
		if err != nil || !bytes.Equal(before, after) || pool.Generation != generation || !slices.Equal(pool.Members, members) || writes != 0 || h.httpN != 0 {
			t.Fatalf("%s: incomplete inventory changed state or started a write/probe: %v %v", stage, pool, err)
		}
	}
	// A complete list with no AG at all may still remove departed workers.
	for key, f := range h.files {
		if f.Provider == "antigravity" {
			delete(h.files, key)
		}
	}
	if err := r.reconcileActivePool(ctx, "加载工位重放"); err != nil {
		t.Fatal(err)
	}
	if pool := r.state.ActivePool["antigravity"]; len(pool.Members) != 0 || pool.Generation != generation+1 {
		t.Fatalf("complete empty inventory no longer removes departed workers: %v", pool)
	}
}
