package storage

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

func TestRepairQuotaSerializesConcurrentPublishers(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "repair-quota.db")
	var adapters []*SQLiteAdapter
	for range 2 {
		db, err := NewSQLiteAdapter(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if err := db.InitSystemTables(ctx); err != nil {
			t.Fatal(err)
		}
		adapters = append(adapters, db)
	}
	start := make(chan struct{})
	results := make(chan error, len(adapters))
	var keys []string
	for i, db := range adapters {
		key := fmt.Sprintf("%s%064x", RepairJobKeyPrefix, i+1)
		keys = append(keys, key)
		go func() {
			<-start
			results <- SaveRepairConfigBatch(ctx, db, func(yield func(RepairConfigRecord, error) bool) {
				if yield(RepairConfigRecord{Key: key, Version: 1, Payload: []byte("{}"), InsertOnly: true}, nil) {
					yield(RepairConfigRecord{Key: key + ":0:0", Version: 1, Payload: []byte("{}"), InsertOnly: true}, nil)
				}
			}, RepairPlanBudget{Key: key, ReservedBytes: 700 << 10, JobLimitBytes: 1 << 20, NodeLimitBytes: 1 << 20})
		}()
	}
	close(start)
	rejected := 0
	for range adapters {
		if err := <-results; errors.Is(err, ErrRepairQuota) {
			rejected++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if rejected != 1 {
		t.Fatalf("quota rejected %d of two concurrent plans", rejected)
	}
	published := 0
	for _, key := range keys {
		_, _, found, err := adapters[0].LoadConfig(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range []string{key + ":0:0", repairChargePrefix + strings.TrimPrefix(key, RepairJobKeyPrefix)} {
			if _, _, has, err := adapters[0].LoadConfig(ctx, record); err != nil || has != found {
				t.Fatalf("manifest and record were published separately: %s %t %v", record, has, err)
			}
		}
		if found {
			published++
		}
	}
	if published != 1 {
		t.Fatalf("published %d over-budget plans", published)
	}
}
