package storage

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestDoc14AdminRequestStoreSharedReservationAndExpiry(t *testing.T) {
	ctx := context.Background()
	name := filepath.Join(t.TempDir(), "shared.db")
	dbA, err := NewSQLiteAdapter(name)
	if err != nil {
		t.Fatal(err)
	}
	defer dbA.Close()
	if err := dbA.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	dbB, err := NewSQLiteAdapter(name)
	if err != nil {
		t.Fatal(err)
	}
	defer dbB.Close()
	stores := [2]AdminRequestStore{NewAdminRequestStore(dbA), NewAdminRequestStore(dbB)}
	key := AdminRequestKeyPrefix + "test"
	type outcome struct {
		claimed bool
		err     error
	}
	pending := [2][]byte{[]byte(`{"pending":"first"}`), []byte(`{"pending":"second"}`)}
	var results [2]outcome
	var group sync.WaitGroup
	for i, store := range stores {
		group.Go(func() {
			results[i].claimed, _, results[i].err = store.Claim(ctx, key, pending[i], time.Hour)
		})
	}
	group.Wait()
	if results[0].err != nil || results[1].err != nil || results[0].claimed == results[1].claimed {
		t.Fatalf("exactly one instance must claim the shared key: %+v", results)
	}
	winner := 0
	if results[1].claimed {
		winner = 1
	}
	receipt := []byte(`{"status":200}`)
	if err := stores[winner].Finish(ctx, key, pending[winner], receipt, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := stores[1-winner].PruneExpired(ctx); err != nil {
		t.Fatal(err)
	}
	if claimed, got, err := stores[1-winner].Claim(ctx, key, []byte(`{"pending":"retry"}`), time.Hour); err != nil || claimed || string(got) != string(receipt) {
		t.Fatalf("retry must see the existing receipt: claimed=%v got=%s err=%v", claimed, got, err)
	}
	expired := AdminRequestKeyPrefix + "expired"
	if err := dbA.SaveConfig(ctx, expired, 1, receipt); err != nil {
		t.Fatal(err)
	}
	if err := dbA.SaveConfig(ctx, "adminXrequest:other", 1, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := stores[0].PruneExpired(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, found, err := dbA.LoadConfig(ctx, expired); err != nil || found {
		t.Fatalf("expired receipt still stored: found=%v err=%v", found, err)
	}
	if _, _, found, err := dbA.LoadConfig(ctx, "adminXrequest:other"); err != nil || !found {
		t.Fatalf("cleanup touched a configuration key outside its namespace: found=%v err=%v", found, err)
	}
}

func TestDoc14AdminRequestStorePreservesPendingAcrossLeaseHandoff(t *testing.T) {
	ctx := context.Background()
	db, err := NewSQLiteAdapter(filepath.Join(t.TempDir(), "lease.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.InitSystemTables(ctx); err != nil {
		t.Fatal(err)
	}
	const leaseKey = "admin-test"
	oldTime := time.Now().UnixMilli()
	ok, oldTerm, err := db.TryAcquireOrRenewLeaseAt(ctx, leaseKey, "old", oldTime, 1000)
	if err != nil || !ok {
		t.Fatalf("old leader: acquired=%v err=%v", ok, err)
	}
	oldCtx := WithLeaderFence(ctx, leaseKey, "old", oldTerm, oldTime, db)
	first := NewAdminRequestStore(db)
	key := AdminRequestKeyPrefix + "handoff"
	pending := []byte(`{"pending":"old"}`)
	if claimed, _, err := first.Claim(oldCtx, key, pending, time.Hour); err != nil || !claimed {
		t.Fatalf("reservation failed: claimed=%v err=%v", claimed, err)
	}

	newTime := oldTime + 2000
	ok, newTerm, err := db.TryAcquireOrRenewLeaseAt(ctx, leaseKey, "new", newTime, 1000)
	if err != nil || !ok || newTerm <= oldTerm {
		t.Fatalf("new leader: acquired=%v term=%d err=%v", ok, newTerm, err)
	}
	newCtx := WithLeaderFence(ctx, leaseKey, "new", newTerm, newTime, db)
	if err := first.Finish(oldCtx, key, pending, []byte(`{"status":200}`), time.Hour); !errors.Is(err, ErrLeaseFenced) {
		t.Fatalf("old leader must be fenced: %v", err)
	}
	second := NewAdminRequestStore(db)
	if claimed, got, err := second.Claim(newCtx, key, []byte(`{"pending":"new"}`), time.Hour); err != nil || claimed || string(got) != string(pending) {
		t.Fatalf("new leader must preserve uncertain reservation: claimed=%v got=%s err=%v", claimed, got, err)
	}
}
