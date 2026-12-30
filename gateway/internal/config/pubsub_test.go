package config_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/FlamingRanger/distributed-rate-limiter/gateway/internal/config"
)

func syncClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		t.Skipf("redis unavailable at %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestSyncerHotReload(t *testing.T) {
	client := syncClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	// Unique names, so a test never touches the real gateway:rules key.
	suffix := fmt.Sprint(time.Now().UnixNano())
	opts := config.SyncerOptions{
		Key:     "test:rules:" + suffix,
		Channel: "test:rules:invalidate:" + suffix,
		// Long interval: only Pub/Sub can deliver the change in time.
		Interval: time.Hour,
	}

	storeA, _ := config.NewStore(config.DefaultRuleSet(searchURL, coreURL))
	storeB, _ := config.NewStore(config.DefaultRuleSet(searchURL, coreURL))
	a := config.NewSyncer(client, storeA, opts)
	b := config.NewSyncer(client, storeB, opts)
	if err := a.Reload(ctx); err != nil { // seeds the key
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() { b.Run(ctx); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		client.Del(context.Background(), opts.Key)
	})
	eventually(t, "subscription", func() bool {
		n, err := client.PubSubNumSub(ctx, opts.Channel).Result()
		return err == nil && n[opts.Channel] == 1
	})

	next := config.DefaultRuleSet(searchURL, coreURL)
	next.Rules[0].Capacity = 7
	saved, err := a.Save(ctx, next) // version 1 matches the current one
	if err != nil || saved.Version != 2 {
		t.Fatalf("Save = %v, %v", saved, err)
	}
	eventually(t, "replica B at version 2", func() bool { return storeB.Load().Version == 2 })

	// A writer holding the old version is refused.
	if _, err := a.Save(ctx, next); !errors.Is(err, config.ErrVersionConflict) {
		t.Fatalf("want ErrVersionConflict, got %v", err)
	}

	// A bad payload is ignored and the good rules stay.
	client.Set(ctx, opts.Key, "not json", 0)
	client.Publish(ctx, opts.Channel, 99)
	if err := b.Reload(ctx); err == nil {
		t.Fatal("want error for bad payload")
	}
	if storeB.Load().Version != 2 {
		t.Fatalf("version = %d, want 2", storeB.Load().Version)
	}

	// A lost key (Redis restart) is re-seeded from memory at the same version.
	client.Del(ctx, opts.Key)
	if err := b.Reload(ctx); err != nil {
		t.Fatal(err)
	}
	raw, _ := client.Get(ctx, opts.Key).Bytes()
	restored, err := config.ParseRuleSet(raw)
	if err != nil || restored.Version != 2 {
		t.Fatalf("restored = %v, %v", restored, err)
	}
}
