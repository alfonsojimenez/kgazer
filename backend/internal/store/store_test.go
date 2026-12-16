package store

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"
)

func setupTestDB(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set, skipping integration tests")
	}

	ctx := context.Background()
	s, err := New(ctx, url)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	migrations := []string{
		`DROP TABLE IF EXISTS keys, messages, topics CASCADE`,
		`CREATE TABLE IF NOT EXISTS topics (
			id              SERIAL PRIMARY KEY,
			cluster         TEXT NOT NULL,
			name            TEXT NOT NULL,
			partitions      INT NOT NULL DEFAULT 0,
			compacted       BOOLEAN NOT NULL DEFAULT false,
			message_count   INT NOT NULL DEFAULT 0,
			key_count       INT NOT NULL DEFAULT 0,
			last_message_at TIMESTAMPTZ,
			message_format  TEXT NOT NULL DEFAULT 'unknown',
			kafka_topic_id  TEXT NOT NULL DEFAULT '',
			synced_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE(cluster, name)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_topics_cluster ON topics(cluster)`,
		`CREATE TABLE IF NOT EXISTS messages (
			topic_id   INT NOT NULL REFERENCES topics(id),
			key        TEXT NOT NULL,
			body       JSONB NOT NULL,
			headers    JSONB,
			format     TEXT NOT NULL DEFAULT 'json',
			partition  INT NOT NULL,
			offset_id  BIGINT NOT NULL,
			timestamp  TIMESTAMPTZ NOT NULL,
			created_at TIMESTAMPTZ DEFAULT NOW(),
			PRIMARY KEY(topic_id, partition, offset_id)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_messages_topic_id_key_ts ON messages(topic_id, key, timestamp DESC)`,
		`CREATE TABLE IF NOT EXISTS keys (
			id            SERIAL PRIMARY KEY,
			topic_id      INT NOT NULL REFERENCES topics(id),
			key           TEXT NOT NULL,
			message_count INT NOT NULL DEFAULT 1,
			partition     INT NOT NULL DEFAULT 0,
			offset_id     BIGINT NOT NULL DEFAULT 0,
			last_updated  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			body          JSONB,
			deleted_at    TIMESTAMPTZ,
			UNIQUE(topic_id, key)
		)`,
		`CREATE INDEX IF NOT EXISTS idx_keys_topic_id_last_updated ON keys(topic_id, last_updated DESC)`,
		`CREATE INDEX IF NOT EXISTS idx_keys_topic_id_offset ON keys(topic_id, offset_id DESC)`,
	}

	for _, m := range migrations {
		if _, err := s.writePool.Exec(ctx, m); err != nil {
			t.Fatalf("failed to run migration: %v", err)
		}
	}

	cleanDB(t, s)

	t.Cleanup(func() {
		s.Close()
	})

	return s
}

func cleanDB(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.writePool.Exec(ctx, "TRUNCATE keys, messages, topics CASCADE"); err != nil {
		t.Fatalf("failed to truncate tables: %v", err)
	}
}

func TestUpsertTopic(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()

	t.Run("insert new topic", func(t *testing.T) {
		cleanDB(t, s)
		id, recreated, err := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
		if err != nil {
			t.Fatalf("UpsertTopic: %v", err)
		}
		if id == 0 {
			t.Error("expected non-zero id")
		}
		if recreated {
			t.Error("expected recreated=false for new topic")
		}
	})

	t.Run("upsert same data", func(t *testing.T) {
		cleanDB(t, s)
		id1, _, err := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
		if err != nil {
			t.Fatalf("first upsert: %v", err)
		}

		id2, recreated, err := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
		if err != nil {
			t.Fatalf("second upsert: %v", err)
		}
		if id1 != id2 {
			t.Errorf("expected same id, got %d and %d", id1, id2)
		}
		if recreated {
			t.Error("expected recreated=false for same kafka_topic_id")
		}
	})

	t.Run("upsert with different kafka_topic_id", func(t *testing.T) {
		cleanDB(t, s)
		_, _, err := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
		if err != nil {
			t.Fatalf("first upsert: %v", err)
		}

		_, recreated, err := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-002")
		if err != nil {
			t.Fatalf("second upsert: %v", err)
		}
		if !recreated {
			t.Error("expected recreated=true for different kafka_topic_id")
		}
	})
}

func TestListTopicsByCluster(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	s.UpsertTopic(ctx, "cluster-a", "users", 1, false, "tid-002")
	s.UpsertTopic(ctx, "cluster-b", "events", 5, false, "tid-003")

	topics, err := s.ListTopicsByCluster(ctx, "cluster-a")
	if err != nil {
		t.Fatalf("ListTopicsByCluster: %v", err)
	}
	if len(topics) != 2 {
		t.Fatalf("expected 2 topics, got %d", len(topics))
	}

	if topics[0].Name != "orders" || topics[1].Name != "users" {
		t.Errorf("expected sorted by name [orders, users], got [%s, %s]", topics[0].Name, topics[1].Name)
	}
	if topics[0].KafkaTopicID != "tid-001" {
		t.Errorf("expected kafka_topic_id=tid-001, got %s", topics[0].KafkaTopicID)
	}
}

func TestListTopics(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	s.UpsertTopic(ctx, "cluster-a", "alpha", 1, false, "")
	time.Sleep(10 * time.Millisecond)
	s.UpsertTopic(ctx, "cluster-a", "beta", 1, false, "")
	time.Sleep(10 * time.Millisecond)
	s.UpsertTopic(ctx, "cluster-b", "gamma", 1, false, "")

	t.Run("list all desc", func(t *testing.T) {
		topics, err := s.ListTopics(ctx, "", "desc")
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if len(topics) != 3 {
			t.Fatalf("expected 3 topics, got %d", len(topics))
		}
		if topics[0].Name != "gamma" {
			t.Errorf("expected first topic gamma (most recent), got %s", topics[0].Name)
		}
	})

	t.Run("list by cluster", func(t *testing.T) {
		topics, err := s.ListTopics(ctx, "cluster-a", "desc")
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if len(topics) != 2 {
			t.Fatalf("expected 2 topics, got %d", len(topics))
		}
	})

	t.Run("list asc", func(t *testing.T) {
		topics, err := s.ListTopics(ctx, "", "asc")
		if err != nil {
			t.Fatalf("ListTopics: %v", err)
		}
		if len(topics) != 3 {
			t.Fatalf("expected 3 topics, got %d", len(topics))
		}
		if topics[0].Name != "alpha" {
			t.Errorf("expected first topic alpha (oldest), got %s", topics[0].Name)
		}
	})
}

func TestGetTopicDetail(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")

	t.Run("existing topic", func(t *testing.T) {
		detail, err := s.GetTopicDetail(ctx, "cluster-a", "orders")
		if err != nil {
			t.Fatalf("GetTopicDetail: %v", err)
		}
		if detail.Name != "orders" {
			t.Errorf("expected name=orders, got %s", detail.Name)
		}
		if detail.Cluster != "cluster-a" {
			t.Errorf("expected cluster=cluster-a, got %s", detail.Cluster)
		}
		if detail.Partitions != 3 {
			t.Errorf("expected partitions=3, got %d", detail.Partitions)
		}
		if !detail.Compacted {
			t.Error("expected compacted=true")
		}
	})

	t.Run("missing topic", func(t *testing.T) {
		_, err := s.GetTopicDetail(ctx, "cluster-a", "nonexistent")
		if err == nil {
			t.Fatal("expected error for missing topic")
		}
	})
}

func TestSaveMessageBatch(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	now := time.Now()

	t.Run("save messages", func(t *testing.T) {
		msgs := []PendingMessage{
			{TopicID: id, Key: "key-1", Body: []byte(`{"a":1}`), Format: "json", Partition: 0, Offset: 0, Timestamp: now},
			{TopicID: id, Key: "key-2", Body: []byte(`{"b":2}`), Format: "json", Partition: 0, Offset: 1, Timestamp: now},
			{TopicID: id, Key: "key-3", Body: []byte(`{"c":3}`), Format: "json", Partition: 1, Offset: 0, Timestamp: now},
		}
		count, err := s.SaveMessageBatch(ctx, msgs)
		if err != nil {
			t.Fatalf("SaveMessageBatch: %v", err)
		}
		if count != 3 {
			t.Errorf("expected 3 rows affected, got %d", count)
		}
	})

	t.Run("duplicate messages ignored", func(t *testing.T) {
		msgs := []PendingMessage{
			{TopicID: id, Key: "key-1", Body: []byte(`{"a":1}`), Format: "json", Partition: 0, Offset: 0, Timestamp: now},
		}
		count, err := s.SaveMessageBatch(ctx, msgs)
		if err != nil {
			t.Fatalf("SaveMessageBatch: %v", err)
		}
		if count != 0 {
			t.Errorf("expected 0 rows affected for duplicate, got %d", count)
		}
	})

	t.Run("empty batch", func(t *testing.T) {
		count, err := s.SaveMessageBatch(ctx, nil)
		if err != nil {
			t.Fatalf("SaveMessageBatch: %v", err)
		}
		if count != 0 {
			t.Errorf("expected 0 for empty batch, got %d", count)
		}
	})
}

func TestListKeys(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	now := time.Now()

	s.UpsertKey(ctx, id, "user-100", 0, 10, now, nil)
	s.UpsertKey(ctx, id, "user-200", 0, 20, now.Add(time.Second), nil)
	s.UpsertKey(ctx, id, "order-300", 1, 30, now.Add(2*time.Second), nil)
	s.IncrementTopicStats(ctx, id, 3, 3, now.Add(2*time.Second), "json")

	t.Run("list all keys", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{SortDir: "desc", Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 3 {
			t.Errorf("expected total=3, got %d", total)
		}
		if len(keys) != 3 {
			t.Errorf("expected 3 keys, got %d", len(keys))
		}
	})

	t.Run("search filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{Search: "user", SortDir: "desc", Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 2 {
			t.Errorf("expected total=2 for search=user, got %d", total)
		}
		if len(keys) != 2 {
			t.Errorf("expected 2 keys, got %d", len(keys))
		}
	})

	t.Run("partition filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{SortDir: "desc", Partitions: []int{1}, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 1 {
			t.Errorf("expected total=1 for partition=1, got %d", total)
		}
		if len(keys) != 1 {
			t.Errorf("expected 1 key, got %d", len(keys))
		}
	})

	t.Run("offset filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{SortDir: "desc", MinOffset: 20, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 2 {
			t.Errorf("expected total=2 for minOffset=20 (offset >= 20), got %d", total)
		}
		if len(keys) != 2 {
			t.Errorf("expected 2 keys, got %d", len(keys))
		}
	})

	t.Run("sort by offset", func(t *testing.T) {
		keys, _, err := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{SortBy: "offset", SortDir: "asc", Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if len(keys) < 2 {
			t.Fatal("expected at least 2 keys")
		}
		if keys[0].Offset > keys[1].Offset {
			t.Errorf("expected ascending offset order, got %d > %d", keys[0].Offset, keys[1].Offset)
		}
	})

	t.Run("topic not found", func(t *testing.T) {
		_, _, err := s.ListKeys(ctx, "cluster-a", "nonexistent", ListKeysParams{SortDir: "desc", Page: 1, Limit: 50})
		if err != ErrTopicNotFound {
			t.Errorf("expected ErrTopicNotFound, got %v", err)
		}
	})
}

func TestGetMaxOffsets(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	now := time.Now()

	msgs := []PendingMessage{
		{TopicID: id, Key: "k1", Body: []byte(`{}`), Format: "json", Partition: 0, Offset: 5, Timestamp: now},
		{TopicID: id, Key: "k2", Body: []byte(`{}`), Format: "json", Partition: 0, Offset: 10, Timestamp: now},
		{TopicID: id, Key: "k3", Body: []byte(`{}`), Format: "json", Partition: 1, Offset: 3, Timestamp: now},
	}
	s.SaveMessageBatch(ctx, msgs)
	s.UpsertKey(ctx, id, "k1", 0, 5, now, nil)
	s.UpsertKey(ctx, id, "k2", 0, 10, now, nil)
	s.UpsertKey(ctx, id, "k3", 1, 3, now, nil)

	offsets, err := s.GetMaxOffsets(ctx, id)
	if err != nil {
		t.Fatalf("GetMaxOffsets: %v", err)
	}
	if len(offsets) != 2 {
		t.Fatalf("expected 2 partitions, got %d", len(offsets))
	}

	m := make(map[int32]int64)
	for _, po := range offsets {
		m[po.Partition] = po.Offset
	}

	if m[0] != 10 {
		t.Errorf("expected max offset for partition 0 = 10, got %d", m[0])
	}
	if m[1] != 3 {
		t.Errorf("expected max offset for partition 1 = 3, got %d", m[1])
	}
}

func TestPurgeTopicData(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	now := time.Now()

	msgs := []PendingMessage{
		{TopicID: id, Key: "k1", Body: []byte(`{}`), Format: "json", Partition: 0, Offset: 0, Timestamp: now},
	}
	s.SaveMessageBatch(ctx, msgs)
	s.UpsertKey(ctx, id, "k1", 0, 0, now, nil)
	s.IncrementTopicStats(ctx, id, 1, 1, now, "json")

	err := s.PurgeTopicData(ctx, id)
	if err != nil {
		t.Fatalf("PurgeTopicData: %v", err)
	}

	offsets, _ := s.GetMaxOffsets(ctx, id)
	if len(offsets) != 0 {
		t.Error("expected no messages after purge")
	}

	keys, total, _ := s.ListKeys(ctx, "cluster-a", "orders", ListKeysParams{SortDir: "desc", Page: 1, Limit: 50})
	if total != 0 || len(keys) != 0 {
		t.Error("expected no keys after purge")
	}

	detail, err := s.GetTopicDetail(ctx, "cluster-a", "orders")
	if err != nil {
		t.Fatalf("topic should still exist after purge: %v", err)
	}
	if detail.ConsumedMessages != 0 {
		t.Errorf("expected message_count=0, got %d", detail.ConsumedMessages)
	}
	if detail.UniqueKeys != 0 {
		t.Errorf("expected key_count=0, got %d", detail.UniqueKeys)
	}
}

func TestDeleteTopic(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 3, true, "tid-001")
	now := time.Now()

	s.SaveMessageBatch(ctx, []PendingMessage{
		{TopicID: id, Key: "k1", Body: []byte(`{}`), Format: "json", Partition: 0, Offset: 0, Timestamp: now},
	})
	s.UpsertKey(ctx, id, "k1", 0, 0, now, nil)

	err := s.DeleteTopic(ctx, id)
	if err != nil {
		t.Fatalf("DeleteTopic: %v", err)
	}

	_, err = s.GetTopicDetail(ctx, "cluster-a", "orders")
	if err == nil {
		t.Error("expected error after DeleteTopic")
	}
}

func TestRemoveStaleTopics(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	s.UpsertTopic(ctx, "cluster-a", "active-topic", 1, false, "")
	s.UpsertTopic(ctx, "cluster-a", "stale-topic", 1, false, "")

	removed, err := s.RemoveStaleTopics(ctx, "cluster-a", []string{"active-topic"})
	if err != nil {
		t.Fatalf("RemoveStaleTopics: %v", err)
	}
	if len(removed) != 1 {
		t.Fatalf("expected 1 removed, got %d", len(removed))
	}
	if removed[0] != "stale-topic" {
		t.Errorf("expected stale-topic removed, got %s", removed[0])
	}

	topics, _ := s.ListTopicsByCluster(ctx, "cluster-a")
	if len(topics) != 1 {
		t.Fatalf("expected 1 remaining topic, got %d", len(topics))
	}
	if topics[0].Name != "active-topic" {
		t.Errorf("expected active-topic remaining, got %s", topics[0].Name)
	}
}

func TestGetClusterStats(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id1, _, _ := s.UpsertTopic(ctx, "cluster-a", "t1", 1, false, "")
	id2, _, _ := s.UpsertTopic(ctx, "cluster-a", "t2", 1, false, "")
	s.UpsertTopic(ctx, "cluster-b", "t3", 1, false, "")

	now := time.Now()
	s.IncrementTopicStats(ctx, id1, 10, 5, now, "json")
	s.IncrementTopicStats(ctx, id2, 20, 8, now, "json")

	stats, err := s.GetClusterStats(ctx)
	if err != nil {
		t.Fatalf("GetClusterStats: %v", err)
	}
	if len(stats) != 2 {
		t.Fatalf("expected 2 clusters, got %d", len(stats))
	}

	m := make(map[string]ClusterStats)
	for _, cs := range stats {
		m[cs.Name] = cs
	}

	if m["cluster-a"].TopicCount != 2 {
		t.Errorf("cluster-a: expected topic_count=2, got %d", m["cluster-a"].TopicCount)
	}
	if m["cluster-a"].MessageCount != 30 {
		t.Errorf("cluster-a: expected message_count=30, got %d", m["cluster-a"].MessageCount)
	}
	if m["cluster-a"].KeyCount != 13 {
		t.Errorf("cluster-a: expected key_count=13, got %d", m["cluster-a"].KeyCount)
	}
	if m["cluster-b"].TopicCount != 1 {
		t.Errorf("cluster-b: expected topic_count=1, got %d", m["cluster-b"].TopicCount)
	}
}

func TestDeleteClusterData(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	s.UpsertTopic(ctx, "cluster-a", "t1", 1, false, "")
	s.UpsertTopic(ctx, "cluster-a", "t2", 1, false, "")
	s.UpsertTopic(ctx, "cluster-b", "t3", 1, false, "")

	err := s.DeleteClusterData(ctx, "cluster-a")
	if err != nil {
		t.Fatalf("DeleteClusterData: %v", err)
	}

	topicsA, _ := s.ListTopicsByCluster(ctx, "cluster-a")
	if len(topicsA) != 0 {
		t.Errorf("expected 0 topics for cluster-a, got %d", len(topicsA))
	}

	topicsB, _ := s.ListTopicsByCluster(ctx, "cluster-b")
	if len(topicsB) != 1 {
		t.Errorf("expected 1 topic for cluster-b, got %d", len(topicsB))
	}
}

func TestIncrementTopicStats(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()

	t.Run("basic increment", func(t *testing.T) {
		cleanDB(t, s)
		id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 1, false, "")
		now := time.Now()

		err := s.IncrementTopicStats(ctx, id, 10, 5, now, "json")
		if err != nil {
			t.Fatalf("IncrementTopicStats: %v", err)
		}

		detail, _ := s.GetTopicDetail(ctx, "cluster-a", "orders")
		if detail.ConsumedMessages != 10 {
			t.Errorf("expected message_count=10, got %d", detail.ConsumedMessages)
		}
		if detail.UniqueKeys != 5 {
			t.Errorf("expected key_count=5, got %d", detail.UniqueKeys)
		}
		if detail.MessageFormat != "json" {
			t.Errorf("expected format=json, got %s", detail.MessageFormat)
		}
	})

	t.Run("accumulative increment", func(t *testing.T) {
		cleanDB(t, s)
		id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 1, false, "")
		now := time.Now()

		s.IncrementTopicStats(ctx, id, 10, 5, now, "json")
		s.IncrementTopicStats(ctx, id, 5, 3, now, "json")

		detail, _ := s.GetTopicDetail(ctx, "cluster-a", "orders")
		if detail.ConsumedMessages != 15 {
			t.Errorf("expected message_count=15, got %d", detail.ConsumedMessages)
		}
		if detail.UniqueKeys != 8 {
			t.Errorf("expected key_count=8, got %d", detail.UniqueKeys)
		}
	})

	t.Run("tombstone format ignored", func(t *testing.T) {
		cleanDB(t, s)
		id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 1, false, "")
		now := time.Now()

		s.IncrementTopicStats(ctx, id, 10, 5, now, "json")
		s.IncrementTopicStats(ctx, id, 1, 0, now, "tombstone")

		detail, _ := s.GetTopicDetail(ctx, "cluster-a", "orders")
		if detail.MessageFormat != "json" {
			t.Errorf("expected format=json (tombstone ignored), got %s", detail.MessageFormat)
		}
	})

	t.Run("mixed formats become other", func(t *testing.T) {
		cleanDB(t, s)
		id, _, _ := s.UpsertTopic(ctx, "cluster-a", "orders", 1, false, "")
		now := time.Now()

		s.IncrementTopicStats(ctx, id, 10, 5, now, "json")
		s.IncrementTopicStats(ctx, id, 5, 3, now, "avro")

		detail, _ := s.GetTopicDetail(ctx, "cluster-a", "orders")
		if detail.MessageFormat != "other" {
			t.Errorf("expected format=other for mixed formats, got %s", detail.MessageFormat)
		}
	})
}

func TestGetTopicFields(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "spend-topic", 1, true, "tid-001")
	now := time.Now()

	body, _ := json.Marshal(map[string]interface{}{
		"spend":     17648.5,
		"ownerId":   "2101498",
		"periodId":  "2026-09",
		"ownerType": "ppc_campaign",
		"spendBreakdown": []map[string]interface{}{
			{"type": "ga:click", "amount": 5659},
			{"type": "ca:click", "amount": 11953.5},
		},
		"metadata": map[string]interface{}{
			"source": "ad-platform",
		},
	})
	s.UpsertKey(ctx, id, "key-1", 0, 0, now, body)

	t.Run("returns nested field paths", func(t *testing.T) {
		fields, err := s.GetTopicFields(ctx, "cluster-a", "spend-topic")
		if err != nil {
			t.Fatalf("GetTopicFields: %v", err)
		}

		expect := []string{
			"metadata.source",
			"ownerId",
			"ownerType",
			"periodId",
			"spend",
			"spendBreakdown[].amount",
			"spendBreakdown[].type",
		}
		if len(fields) != len(expect) {
			t.Fatalf("expected %d fields, got %d: %v", len(expect), len(fields), fields)
		}
		for i, f := range fields {
			if f != expect[i] {
				t.Errorf("field[%d]: expected %q, got %q", i, expect[i], f)
			}
		}
	})

	t.Run("topic not found", func(t *testing.T) {
		_, err := s.GetTopicFields(ctx, "cluster-a", "nonexistent")
		if err == nil {
			t.Error("expected error for nonexistent topic")
		}
	})

	t.Run("no body returns empty", func(t *testing.T) {
		cleanDB(t, s)
		s.UpsertTopic(ctx, "cluster-a", "empty-topic", 1, true, "tid-002")
		fields, err := s.GetTopicFields(ctx, "cluster-a", "empty-topic")
		if err != nil {
			t.Fatalf("GetTopicFields: %v", err)
		}
		if len(fields) != 0 {
			t.Errorf("expected 0 fields for empty topic, got %d", len(fields))
		}
	})
}

func TestListKeysValueFilter(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "spend-topic", 1, true, "tid-001")
	now := time.Now()

	body1, _ := json.Marshal(map[string]interface{}{
		"ownerId": "2101498",
		"spendBreakdown": []map[string]interface{}{
			{"type": "ga:click", "amount": 5659},
			{"type": "ca:click", "amount": 11953.5},
		},
	})
	body2, _ := json.Marshal(map[string]interface{}{
		"ownerId": "2101499",
		"spendBreakdown": []map[string]interface{}{
			{"type": "sa:click", "amount": 36},
		},
	})
	body3, _ := json.Marshal(map[string]interface{}{
		"ownerId": "2101500",
	})

	s.UpsertKey(ctx, id, "key-ca", 0, 10, now, body1)
	s.UpsertKey(ctx, id, "key-sa", 0, 20, now.Add(time.Second), body2)
	s.UpsertKey(ctx, id, "key-no-breakdown", 0, 30, now.Add(2*time.Second), body3)

	t.Run("flat value filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "spend-topic", ListKeysParams{SortDir: "desc", ValueFilter: `{"ownerId":"2101498"}`, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 1 {
			t.Errorf("expected total=1, got %d", total)
		}
		if len(keys) != 1 {
			t.Fatalf("expected 1 key, got %d", len(keys))
		}
		if keys[0].Key != "key-ca" {
			t.Errorf("expected key-ca, got %s", keys[0].Key)
		}
	})

	t.Run("nested array value filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "spend-topic", ListKeysParams{SortDir: "desc", ValueFilter: `{"spendBreakdown":[{"type":"ca:click"}]}`, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 1 {
			t.Errorf("expected total=1, got %d", total)
		}
		if len(keys) != 1 {
			t.Fatalf("expected 1 key, got %d", len(keys))
		}
		if keys[0].Key != "key-ca" {
			t.Errorf("expected key-ca, got %s", keys[0].Key)
		}
	})

	t.Run("nested array filter matches different element type", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "spend-topic", ListKeysParams{SortDir: "desc", ValueFilter: `{"spendBreakdown":[{"type":"sa:click"}]}`, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 1 {
			t.Errorf("expected total=1, got %d", total)
		}
		if len(keys) != 1 {
			t.Fatalf("expected 1 key, got %d", len(keys))
		}
		if keys[0].Key != "key-sa" {
			t.Errorf("expected key-sa, got %s", keys[0].Key)
		}
	})

	t.Run("nested object value filter", func(t *testing.T) {
		keys, total, err := s.ListKeys(ctx, "cluster-a", "spend-topic", ListKeysParams{SortDir: "desc", ValueFilter: `{"ownerId":"2101500"}`, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != 1 {
			t.Errorf("expected total=1, got %d", total)
		}
		if len(keys) != 1 {
			t.Fatalf("expected 1 key, got %d", len(keys))
		}
		if keys[0].Key != "key-no-breakdown" {
			t.Errorf("expected key-no-breakdown, got %s", keys[0].Key)
		}
	})
}

// saveAsConsumer stores messages and keys the way the consumer does, one message per flush.
func saveAsConsumer(t *testing.T, s *Store, msgs []PendingMessage) {
	t.Helper()
	ctx := context.Background()
	for _, m := range msgs {
		if _, err := s.SaveMessageBatch(ctx, []PendingMessage{m}); err != nil {
			t.Fatalf("SaveMessageBatch: %v", err)
		}
		entry := KeyEntry{TopicID: m.TopicID, Key: m.Key, Count: 1, Partition: m.Partition, Offset: m.Offset, Timestamp: m.Timestamp, Body: m.Body}
		if _, err := s.UpsertKeyBatch(ctx, []KeyEntry{entry}); err != nil {
			t.Fatalf("UpsertKeyBatch: %v", err)
		}
	}
}

func TestListKeysAsOf(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "snapshots", 1, true, "tid-snap")
	t0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	msgs := []PendingMessage{
		{TopicID: id, Key: "a", Body: []byte(`{"v":1}`), Format: "json", Partition: 0, Offset: 0, Timestamp: t0},
		{TopicID: id, Key: "b", Body: []byte(`{"v":1}`), Format: "json", Partition: 0, Offset: 1, Timestamp: t0},
		{TopicID: id, Key: "a", Body: []byte(`{"v":2}`), Format: "json", Partition: 0, Offset: 2, Timestamp: t0.Add(time.Hour)},
		{TopicID: id, Key: "b", Body: []byte(`null`), Format: "tombstone", Partition: 0, Offset: 3, Timestamp: t0.Add(2 * time.Hour)},
		{TopicID: id, Key: "c", Body: []byte(`{"v":1}`), Format: "json", Partition: 0, Offset: 4, Timestamp: t0.Add(3 * time.Hour)},
	}
	saveAsConsumer(t, s, msgs)

	listAt := func(t *testing.T, at time.Time, valueFilter string) map[string]KeySummary {
		t.Helper()
		keys, total, err := s.ListKeys(ctx, "cluster-a", "snapshots", ListKeysParams{AsOf: &at, ValueFilter: valueFilter, Status: KeyStatusLive, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != len(keys) {
			t.Errorf("expected total=%d, got %d", len(keys), total)
		}
		byKey := make(map[string]KeySummary, len(keys))
		for _, k := range keys {
			byKey[k.Key] = k
		}
		return byKey
	}

	t.Run("before any message", func(t *testing.T) {
		if got := listAt(t, t0.Add(-time.Minute), ""); len(got) != 0 {
			t.Errorf("expected no keys, got %v", got)
		}
	})

	t.Run("resolves latest version at the instant", func(t *testing.T) {
		got := listAt(t, t0.Add(90*time.Minute), "")
		if len(got) != 2 {
			t.Fatalf("expected keys a and b, got %v", got)
		}
		if got["a"].Offset != 2 || got["a"].MessageCount != 2 {
			t.Errorf("expected a at offset 2 with 2 versions, got %+v", got["a"])
		}
	})

	t.Run("omits keys tombstoned by then", func(t *testing.T) {
		got := listAt(t, t0.Add(3*time.Hour), "")
		if _, ok := got["b"]; ok {
			t.Errorf("expected tombstoned key b to be omitted, got %v", got)
		}
		if len(got) != 2 {
			t.Errorf("expected keys a and c, got %v", got)
		}
	})

	t.Run("deleted status returns keys tombstoned by then", func(t *testing.T) {
		at := t0.Add(3 * time.Hour)
		keys, _, err := s.ListKeys(ctx, "cluster-a", "snapshots", ListKeysParams{AsOf: &at, Status: KeyStatusDeleted, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if len(keys) != 1 || keys[0].Key != "b" || keys[0].DeletedAt == nil || !keys[0].DeletedAt.Equal(t0.Add(2*time.Hour)) {
			t.Errorf("expected b deleted at t0+2h, got %+v", keys)
		}
	})

	t.Run("value filter applies to the historical body", func(t *testing.T) {
		got := listAt(t, t0.Add(30*time.Minute), `{"v":1}`)
		if len(got) != 2 {
			t.Errorf("expected a and b with v=1 at that time, got %v", got)
		}
	})
}

func TestGetKeyHistoryHeaders(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "with-headers", 1, true, "tid-h")
	now := time.Now()
	msgs := []PendingMessage{
		{TopicID: id, Key: "k", Body: []byte(`{"v":1}`), Format: "json", Partition: 0, Offset: 0, Timestamp: now},
		{TopicID: id, Key: "k", Body: []byte(`{"v":2}`), Headers: []byte(`[{"key":"traceparent","value":"00-abc"},{"key":"empty","value":null}]`), Format: "json", Partition: 0, Offset: 1, Timestamp: now.Add(time.Second)},
	}
	if _, err := s.SaveMessageBatch(ctx, msgs); err != nil {
		t.Fatalf("SaveMessageBatch: %v", err)
	}

	history, _, err := s.GetKeyHistory(ctx, "cluster-a", "with-headers", "k", 1, 10)
	if err != nil {
		t.Fatalf("GetKeyHistory: %v", err)
	}
	if len(history) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(history))
	}

	var latest []Header
	if err := json.Unmarshal(history[0].Headers, &latest); err != nil {
		t.Fatalf("unmarshal headers: %v", err)
	}
	if len(latest) != 2 || latest[0].Key != "traceparent" || *latest[0].Value != "00-abc" || latest[1].Value != nil {
		t.Errorf("unexpected headers: %s", history[0].Headers)
	}
	if string(history[1].Headers) != "[]" {
		t.Errorf("expected empty headers array for message without headers, got %s", history[1].Headers)
	}
}

func TestTombstoneTracking(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "tombstones", 1, true, "tid-ts")
	t0 := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	upsert := func(t *testing.T, key string, offset int64, ts time.Time, body string) {
		t.Helper()
		_, err := s.UpsertKeyBatch(ctx, []KeyEntry{{TopicID: id, Key: key, Count: 1, Partition: 0, Offset: offset, Timestamp: ts, Body: []byte(body)}})
		if err != nil {
			t.Fatalf("UpsertKeyBatch: %v", err)
		}
	}
	list := func(t *testing.T, status string) []KeySummary {
		t.Helper()
		keys, total, err := s.ListKeys(ctx, "cluster-a", "tombstones", ListKeysParams{Status: status, Page: 1, Limit: 50})
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		if total != len(keys) {
			t.Errorf("expected total=%d, got %d", len(keys), total)
		}
		return keys
	}

	upsert(t, "alive", 0, t0, `{"v":1}`)
	upsert(t, "gone", 1, t0, `{"v":1}`)
	upsert(t, "gone", 2, t0.Add(time.Hour), `null`)
	if err := s.IncrementTopicStats(ctx, id, 3, 2, t0.Add(time.Hour), "json"); err != nil {
		t.Fatalf("IncrementTopicStats: %v", err)
	}

	t.Run("tombstone sets deleted_at to the tombstone timestamp", func(t *testing.T) {
		deleted := list(t, KeyStatusDeleted)
		if len(deleted) != 1 || deleted[0].Key != "gone" || deleted[0].DeletedAt == nil || !deleted[0].DeletedAt.Equal(t0.Add(time.Hour)) {
			t.Fatalf("expected gone deleted at t0+1h, got %+v", deleted)
		}
	})

	t.Run("live excludes deleted keys and all includes them", func(t *testing.T) {
		if live := list(t, KeyStatusLive); len(live) != 1 || live[0].Key != "alive" || live[0].DeletedAt != nil {
			t.Errorf("expected only alive, got %+v", live)
		}
		if all := list(t, KeyStatusAll); len(all) != 2 {
			t.Errorf("expected 2 keys, got %+v", all)
		}
	})

	t.Run("topic detail counts deleted keys", func(t *testing.T) {
		d, err := s.GetTopicDetail(ctx, "cluster-a", "tombstones")
		if err != nil {
			t.Fatalf("GetTopicDetail: %v", err)
		}
		if d.DeletedKeys != 1 {
			t.Errorf("expected 1 deleted key, got %d", d.DeletedKeys)
		}
	})

	t.Run("re-creating a key clears deleted_at", func(t *testing.T) {
		upsert(t, "gone", 3, t0.Add(2*time.Hour), `{"v":2}`)
		if deleted := list(t, KeyStatusDeleted); len(deleted) != 0 {
			t.Errorf("expected no deleted keys, got %+v", deleted)
		}
	})
}

func TestUpsertKeyBatchCountsOnlyNewKeys(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	a, _, _ := s.UpsertTopic(ctx, "cluster-a", "topic-a", 1, true, "tid-a")
	b, _, _ := s.UpsertTopic(ctx, "cluster-a", "topic-b", 1, true, "tid-b")
	now := time.Now()
	entry := func(topicID int, key string, offset int64) KeyEntry {
		return KeyEntry{TopicID: topicID, Key: key, Count: 1, Offset: offset, Timestamp: now, Body: []byte(`{}`)}
	}

	newKeys, err := s.UpsertKeyBatch(ctx, []KeyEntry{entry(a, "k1", 0), entry(a, "k2", 1), entry(b, "k1", 0)})
	if err != nil {
		t.Fatalf("UpsertKeyBatch: %v", err)
	}
	if newKeys[a] != 2 || newKeys[b] != 1 {
		t.Errorf("first batch: expected a=2 b=1, got %v", newKeys)
	}

	newKeys, err = s.UpsertKeyBatch(ctx, []KeyEntry{entry(a, "k1", 2), entry(a, "k3", 3)})
	if err != nil {
		t.Fatalf("UpsertKeyBatch: %v", err)
	}
	if newKeys[a] != 1 || newKeys[b] != 0 {
		t.Errorf("second batch: expected only k3 to be new, got %v", newKeys)
	}
}

func TestListKeysAsOfPaging(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "paging", 1, true, "tid-page")
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	var msgs []PendingMessage
	// k0..k5 written at t0+i min; odd keys are rewritten after as_of, so the snapshot
	// mixes keys served from the keys table with keys resolved from history.
	for i := 0; i < 6; i++ {
		msgs = append(msgs, PendingMessage{TopicID: id, Key: fmt.Sprintf("k%d", i), Body: []byte(fmt.Sprintf(`{"v":%d}`, i)),
			Format: "json", Offset: int64(i), Timestamp: t0.Add(time.Duration(i) * time.Minute)})
	}
	for i := 1; i < 6; i += 2 {
		msgs = append(msgs, PendingMessage{TopicID: id, Key: fmt.Sprintf("k%d", i), Body: []byte(`{"v":"new"}`),
			Format: "json", Offset: int64(10 + i), Timestamp: t0.Add(time.Hour)})
	}
	saveAsConsumer(t, s, msgs)

	asOf := t0.Add(30 * time.Minute)
	var got []string
	for page := 1; page <= 3; page++ {
		keys, _, err := s.ListKeys(ctx, "cluster-a", "paging", ListKeysParams{AsOf: &asOf, Page: page, Limit: 2})
		if err != nil {
			t.Fatalf("ListKeys page %d: %v", page, err)
		}
		for _, k := range keys {
			got = append(got, k.Key)
			if k.MessageCount != 1 {
				t.Errorf("%s: expected 1 version as of snapshot, got %d", k.Key, k.MessageCount)
			}
		}
	}
	want := []string{"k5", "k4", "k3", "k2", "k1", "k0"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("expected newest-first %v across pages, got %v", want, got)
	}

	keys, _, err := s.ListKeys(ctx, "cluster-a", "paging", ListKeysParams{AsOf: &asOf, ValueFilter: `{"v":"new"}`, Page: 1, Limit: 10})
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	if len(keys) != 0 {
		t.Errorf("expected later values to be invisible as of snapshot, got %+v", keys)
	}
}

func TestListKeysLiveCount(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "live-count", 1, true, "tid-live")
	now := time.Now()
	newKeys, err := s.UpsertKeyBatch(ctx, []KeyEntry{
		{TopicID: id, Key: "a", Count: 1, Offset: 0, Timestamp: now, Body: []byte(`{}`)},
		{TopicID: id, Key: "b", Count: 1, Offset: 1, Timestamp: now, Body: []byte(`{}`)},
		{TopicID: id, Key: "c", Count: 1, Offset: 2, Timestamp: now, Body: []byte(`null`)},
	})
	if err != nil {
		t.Fatalf("UpsertKeyBatch: %v", err)
	}
	if err := s.IncrementTopicStats(ctx, id, 3, newKeys[id], now, "json"); err != nil {
		t.Fatalf("IncrementTopicStats: %v", err)
	}

	keys, total, err := s.ListKeys(ctx, "cluster-a", "live-count", ListKeysParams{Status: KeyStatusLive, Page: 1, Limit: 1})
	if err != nil {
		t.Fatalf("ListKeys: %v", err)
	}
	if total != 2 || len(keys) != 1 {
		t.Errorf("expected total=2 with a 1-row page, got total=%d rows=%d", total, len(keys))
	}
}

func TestValueRangesAndCountKeys(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "campaigns", 1, true, "tid-campaigns")
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	msgs := []PendingMessage{
		{TopicID: id, Key: "nov", Body: []byte(`{"createdAt":"2026-11-30T23:59:59Z","status":"active","budget":100,"meta":{"tier":"gold"}}`), Format: "json", Offset: 0, Timestamp: t0},
		{TopicID: id, Key: "dec-1", Body: []byte(`{"createdAt":"2026-12-01T00:00:00Z","status":"draft","budget":9.5,"meta":{"tier":"gold"}}`), Format: "json", Offset: 1, Timestamp: t0},
		{TopicID: id, Key: "dec-2", Body: []byte(`{"createdAt":"2026-12-15T10:00:00+01:00","status":"draft","budget":"n/a"}`), Format: "json", Offset: 2, Timestamp: t0},
		{TopicID: id, Key: "dec-3", Body: []byte(`{"createdAt":"2026-12-31T23:00:00Z","status":"active","budget":250}`), Format: "json", Offset: 3, Timestamp: t0},
		{TopicID: id, Key: "bad-date", Body: []byte(`{"createdAt":"yesterday","status":"draft"}`), Format: "json", Offset: 4, Timestamp: t0},
		{TopicID: id, Key: "no-date", Body: []byte(`{"status":"active"}`), Format: "json", Offset: 5, Timestamp: t0},
		{TopicID: id, Key: "jan", Body: []byte(`{"createdAt":"2027-01-01T00:00:00Z","status":"active"}`), Format: "json", Offset: 6, Timestamp: t0},
		{TopicID: id, Key: "dec-deleted", Body: []byte(`{"createdAt":"2026-12-10T00:00:00Z","status":"draft"}`), Format: "json", Offset: 7, Timestamp: t0},
		{TopicID: id, Key: "dec-deleted", Body: []byte(`null`), Format: "tombstone", Offset: 8, Timestamp: t0.Add(time.Hour)},
	}
	saveAsConsumer(t, s, msgs)

	december := []ValueRange{{Path: []string{"createdAt"}, Gte: "2026-12-01T00:00:00Z", Lt: "2027-01-01T00:00:00Z"}}
	keysOf := func(t *testing.T, p ListKeysParams) []string {
		t.Helper()
		p.Page, p.Limit = 1, 50
		p.SortBy, p.SortDir = "offset", "asc"
		keys, _, err := s.ListKeys(ctx, "cluster-a", "campaigns", p)
		if err != nil {
			t.Fatalf("ListKeys: %v", err)
		}
		names := make([]string, len(keys))
		for i, k := range keys {
			names[i] = k.Key
		}
		return names
	}

	t.Run("timestamp range compares instants and skips invalid values", func(t *testing.T) {
		got := keysOf(t, ListKeysParams{ValueRanges: december})
		want := []string{"dec-1", "dec-2", "dec-3"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("expected %v, got %v", want, got)
		}
	})

	t.Run("numeric range skips non-numeric values", func(t *testing.T) {
		got := keysOf(t, ListKeysParams{ValueRanges: []ValueRange{{Path: []string{"budget"}, Gt: float64(9)}}})
		if fmt.Sprint(got) != "[nov dec-1 dec-3]" {
			t.Errorf("expected [nov dec-1 dec-3], got %v", got)
		}
	})

	t.Run("text range and nested path", func(t *testing.T) {
		got := keysOf(t, ListKeysParams{ValueRanges: []ValueRange{{Path: []string{"meta", "tier"}, Gte: "g", Lt: "h"}}})
		if fmt.Sprint(got) != "[nov dec-1]" {
			t.Errorf("expected [nov dec-1], got %v", got)
		}
	})

	t.Run("rejects bounds of mixed types and empty ranges", func(t *testing.T) {
		mixed := ListKeysParams{ValueRanges: []ValueRange{{Path: []string{"budget"}, Gt: float64(1), Lt: "2026-12-01T00:00:00Z"}}, Page: 1, Limit: 10}
		if _, _, err := s.ListKeys(ctx, "cluster-a", "campaigns", mixed); err == nil {
			t.Error("expected an error for mixed bound types")
		}
		empty := ListKeysParams{ValueRanges: []ValueRange{{Path: []string{"budget"}}}, Page: 1, Limit: 10}
		if _, _, err := s.ListKeys(ctx, "cluster-a", "campaigns", empty); err == nil {
			t.Error("expected an error for a range without bounds")
		}
	})

	t.Run("range applies to the historical value with as_of", func(t *testing.T) {
		at := t0.Add(30 * time.Minute)
		got := keysOf(t, ListKeysParams{ValueRanges: december, AsOf: &at})
		if fmt.Sprint(got) != "[dec-1 dec-2 dec-3 dec-deleted]" {
			t.Errorf("expected the not-yet-deleted key included, got %v", got)
		}
	})

	t.Run("count without filters uses the cached key count", func(t *testing.T) {
		if err := s.IncrementTopicStats(ctx, id, len(msgs), 8, t0, "json"); err != nil {
			t.Fatalf("IncrementTopicStats: %v", err)
		}
		count, err := s.CountKeys(ctx, "cluster-a", "campaigns", ListKeysParams{}, nil, 50)
		if err != nil || count.Total != 8 || count.Groups != nil {
			t.Errorf("expected 8 keys and no groups, got %+v %v", count, err)
		}
	})

	t.Run("count with range and group_by", func(t *testing.T) {
		count, err := s.CountKeys(ctx, "cluster-a", "campaigns", ListKeysParams{ValueRanges: december}, []string{"status"}, 50)
		if err != nil {
			t.Fatalf("CountKeys: %v", err)
		}
		if count.Total != 3 || count.GroupsOmitted || fmt.Sprint(count.Groups) != "[{draft 2} {active 1}]" {
			t.Errorf("expected 3 = draft 2 + active 1, got %+v", count)
		}
	})

	t.Run("group_by caps groups but keeps the full total", func(t *testing.T) {
		count, err := s.CountKeys(ctx, "cluster-a", "campaigns", ListKeysParams{Status: KeyStatusLive}, []string{"meta", "tier"}, 1)
		if err != nil {
			t.Fatalf("CountKeys: %v", err)
		}
		if count.Total != 7 || !count.GroupsOmitted || len(count.Groups) != 1 || count.Groups[0].Value != nil || count.Groups[0].Count != 5 {
			t.Errorf("expected total 7 with the missing-field group (5) first and the rest omitted, got %+v", count)
		}
	})
}

func TestCountKeysGroupsArrayElements(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "targeting", 1, true, "tid-targeting")
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	saveAsConsumer(t, s, []PendingMessage{
		{TopicID: id, Key: "a", Body: []byte(`{"countries":["US","ES"]}`), Format: "json", Offset: 0, Timestamp: t0},
		{TopicID: id, Key: "b", Body: []byte(`{"countries":["US"]}`), Format: "json", Offset: 1, Timestamp: t0},
		{TopicID: id, Key: "c", Body: []byte(`{"countries":[]}`), Format: "json", Offset: 2, Timestamp: t0},
		{TopicID: id, Key: "d", Body: []byte(`{"countries":"FR"}`), Format: "json", Offset: 3, Timestamp: t0},
		{TopicID: id, Key: "e", Body: []byte(`{}`), Format: "json", Offset: 4, Timestamp: t0},
	})

	count, err := s.CountKeys(ctx, "cluster-a", "targeting", ListKeysParams{}, []string{"countries"}, 50)
	if err != nil {
		t.Fatalf("CountKeys: %v", err)
	}
	got := map[string]int{}
	for _, g := range count.Groups {
		raw, _ := json.Marshal(g.Value)
		got[string(raw)] = g.Count
	}
	want := map[string]int{`"US"`: 2, `"ES"`: 1, `"FR"`: 1, `[]`: 1, `null`: 1}
	if count.Total != 5 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("expected 5 keys with groups %v, got %d %v", want, count.Total, got)
	}
}

func TestSimilarKeys(t *testing.T) {
	s := setupTestDB(t)
	ctx := context.Background()
	cleanDB(t, s)

	id, _, _ := s.UpsertTopic(ctx, "cluster-a", "reviews", 1, true, "tid-reviews")
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	saveAsConsumer(t, s, []PendingMessage{
		{TopicID: id, Key: "\x01$source___123", Body: []byte(`{}`), Format: "json", Offset: 0, Timestamp: t0},
		{TopicID: id, Key: "\x01$sourceX123", Body: []byte(`{}`), Format: "json", Offset: 1, Timestamp: t0},
		{TopicID: id, Key: "Org-ABC", Body: []byte(`{}`), Format: "json", Offset: 2, Timestamp: t0},
	})

	similar := func(key string) []string {
		t.Helper()
		keys, err := s.SimilarKeys(ctx, "cluster-a", "reviews", key, 5)
		if err != nil {
			t.Fatalf("SimilarKeys: %v", err)
		}
		return keys
	}
	if got := similar("source___123"); len(got) != 1 || got[0] != "\x01$source___123" {
		t.Errorf("expected underscores to match literally and the prefixed key to be found, got %q", got)
	}
	if got := similar("org-abc"); len(got) != 1 || got[0] != "Org-ABC" {
		t.Errorf("expected a case-insensitive match, got %q", got)
	}
	if got := similar("100%"); len(got) != 0 {
		t.Errorf("expected %% to match literally, got %q", got)
	}
}
