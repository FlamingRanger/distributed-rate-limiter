package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// DefaultRulesKey holds the rule set JSON.
	DefaultRulesKey = "gateway:rules"
	// DefaultChannel receives the new version number after every change.
	DefaultChannel = "gateway:rules:invalidate"
	// DefaultResyncInterval is the safety net for missed Pub/Sub messages.
	DefaultResyncInterval = 10 * time.Second

	saveAttempts = 5
)

// ErrVersionConflict means the rules changed since the caller read them.
var ErrVersionConflict = errors.New("rules version conflict")

// Syncer keeps a Store consistent with Redis. Its client must not use the
// 5ms hot-path timeouts.
type Syncer struct {
	client   *redis.Client
	store    *Store
	key      string
	channel  string
	interval time.Duration
}

// SyncerOptions overrides the defaults; zero values select them.
type SyncerOptions struct {
	Key      string
	Channel  string
	Interval time.Duration
}

// NewSyncer builds a Syncer.
func NewSyncer(client *redis.Client, store *Store, o SyncerOptions) *Syncer {
	if o.Key == "" {
		o.Key = DefaultRulesKey
	}
	if o.Channel == "" {
		o.Channel = DefaultChannel
	}
	if o.Interval <= 0 {
		o.Interval = DefaultResyncInterval
	}
	return &Syncer{client: client, store: store, key: o.Key, channel: o.Channel, interval: o.Interval}
}

// Reload brings the store up to date. If the key is missing (first start, or
// Redis restarted without persistence) it writes the in-memory rules back with
// SETNX, which never overwrites an existing value and keeps versions moving
// forward.
func (s *Syncer) Reload(ctx context.Context) error {
	data, err := s.client.Get(ctx, s.key).Bytes()
	if errors.Is(err, redis.Nil) {
		seed, merr := json.Marshal(s.store.Load())
		if merr != nil {
			return merr
		}
		if err := s.client.SetNX(ctx, s.key, seed, 0).Err(); err != nil {
			return fmt.Errorf("seed rules: %w", err)
		}
		data, err = s.client.Get(ctx, s.key).Bytes()
	}
	if err != nil {
		return fmt.Errorf("load rules: %w", err)
	}
	next, err := ParseRuleSet(data)
	if err != nil {
		return fmt.Errorf("rules in redis rejected, keeping version %d: %w", s.store.Load().Version, err)
	}
	swapped, err := s.store.Swap(next)
	if err != nil {
		return err
	}
	if swapped {
		log.Printf("rules: now at version %d (%d rules)", next.Version, len(next.Rules))
	}
	return nil
}

// Save validates rules, gives them the next version, writes and publishes them.
// A non-zero next.Version must equal the current version (optimistic locking);
// zero overwrites unconditionally.
func (s *Syncer) Save(ctx context.Context, next *RuleSet) (*RuleSet, error) {
	if err := next.Validate(); err != nil {
		return nil, err
	}
	var saved *RuleSet
	txn := func(tx *redis.Tx) error {
		current := s.store.Load().Version
		data, err := tx.Get(ctx, s.key).Bytes()
		switch {
		case errors.Is(err, redis.Nil):
		case err != nil:
			return err
		default:
			var header struct {
				Version int64 `json:"version"`
			}
			if json.Unmarshal(data, &header) == nil {
				current = max(current, header.Version)
			}
		}
		if next.Version != 0 && next.Version != current {
			return fmt.Errorf("%w: you sent version %d, current is %d", ErrVersionConflict, next.Version, current)
		}
		candidate := &RuleSet{Version: current + 1, Rules: next.Rules}
		payload, err := json.Marshal(candidate)
		if err != nil {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Set(ctx, s.key, payload, 0)
			p.Publish(ctx, s.channel, candidate.Version)
			return nil
		})
		if err == nil {
			saved = candidate
		}
		return err
	}
	for range saveAttempts {
		err := s.client.Watch(ctx, txn, s.key)
		if errors.Is(err, redis.TxFailedErr) {
			continue // another writer won the race; re-read and retry
		}
		if err != nil {
			return nil, fmt.Errorf("save rules: %w", err)
		}
		// Apply locally now rather than waiting for our own notification.
		if _, err := s.store.Swap(saved); err != nil {
			return nil, err
		}
		return saved, nil
	}
	return nil, fmt.Errorf("%w: too many concurrent writers", ErrVersionConflict)
}

// Run reloads on every notification and on a timer until ctx is cancelled.
// go-redis reconnects and resubscribes a dropped subscription by itself; the
// timer covers messages published while it was away.
func (s *Syncer) Run(ctx context.Context) {
	sub := s.client.Subscribe(ctx, s.channel)
	defer func() { _ = sub.Close() }()
	messages := sub.Channel()

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	reload := func() {
		rctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := s.Reload(rctx); err != nil && ctx.Err() == nil {
			log.Printf("rules: %v", err)
		}
	}
	reload()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reload()
		case _, ok := <-messages:
			if !ok {
				return // only happens once the subscription is closed
			}
			reload()
		}
	}
}
