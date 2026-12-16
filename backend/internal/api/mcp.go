package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/alfonsojimenez/kgazer/backend/internal/progress"
	"github.com/alfonsojimenez/kgazer/backend/internal/status"
	"github.com/alfonsojimenez/kgazer/backend/internal/store"
)

const (
	defaultMCPLimit       = 20
	maxMCPLimit           = 100
	defaultMaxValueBytes  = 4096
	maxMaxValueBytes      = 65536
	searchKeysTimeout     = 20 * time.Second
	maxGroups             = 50
	maxSuggestions        = 5
	keySuggestionTimeout  = 5 * time.Second
	mcpServerInstructions = `KGazer stores the messages of Kafka compacted topics in PostgreSQL. Every tool is read-only.
Typical flow: list_clusters -> list_topics -> get_topic (shows the value fields you can filter on) -> search_keys or count_keys -> get_key / get_key_history.
For "how many" questions use count_keys (with value_ranges and group_by) instead of paging through search_keys. Use fields to fetch only the value fields you need.
Values are decoded JSON (Avro and Protobuf are decoded via Schema Registry). A null value is a tombstone, meaning the key was deleted.
Large values are truncated to max_value_bytes and replaced by {"_truncated": true, "size": <bytes>, "preview": "..."}.`
)

type mcpTools struct {
	store    *store.Store
	clusters *status.Tracker
	progress *progress.Tracker
	admins   *AdminClients
}

func newMCPHandler(s *store.Store, t *status.Tracker, pt *progress.Tracker, admins *AdminClients, version, token string) http.Handler {
	server := mcp.NewServer(&mcp.Implementation{Name: "kgazer", Version: version}, &mcp.ServerOptions{
		Instructions: mcpServerInstructions,
	})
	tools := &mcpTools{store: s, clusters: t, progress: pt, admins: admins}
	tools.register(server)

	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return server }, &mcp.StreamableHTTPOptions{
		Stateless:    true,
		JSONResponse: true,
	})
	if token == "" {
		return handler
	}
	return requireBearerToken(token, handler)
}

func requireBearerToken(token string, next http.Handler) http.Handler {
	expected := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), expected) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func readOnlyTool(name, description string) *mcp.Tool {
	return &mcp.Tool{
		Name:        name,
		Description: description,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
}

func (m *mcpTools) register(server *mcp.Server) {
	mcp.AddTool(server, readOnlyTool("list_clusters",
		"List the Kafka clusters configured in KGazer and their connection status."), m.listClusters)
	mcp.AddTool(server, readOnlyTool("list_topics",
		"List the topics KGazer has consumed with their key counts. Filter by cluster or by a substring of the topic name to keep the list short; use get_topic for details."), m.listTopics)
	mcp.AddTool(server, readOnlyTool("get_topic",
		"Get details for one topic: counts, deleted keys, message format, consumption progress and the JSON field paths found in its values. Call this before search_keys to learn which fields value_contains can use."), m.getTopic)
	mcp.AddTool(server, readOnlyTool("search_keys",
		"Search the keys of a topic. Filter by a key substring, by exact value content (JSON containment, e.g. {\"status\": \"paused\"} or {\"owner\": {\"id\": 42}}), by value ranges (e.g. createdAt within a month), by live/deleted status, or view the topic as it was at a past instant with as_of. Set include_values or fields to also return values. To count matches, use count_keys instead."), m.searchKeys)
	mcp.AddTool(server, readOnlyTool("count_keys",
		"Count the keys of a topic that match the same filters as search_keys, optionally broken down by a value field (group_by). Use it for questions like \"how many campaigns were created in December, by status\": value_ranges [{\"field\": \"createdAt\", \"gte\": \"2026-12-01T00:00:00Z\", \"lt\": \"2027-01-01T00:00:00Z\"}] with group_by \"status\". Counts reflect each key's latest version; deleted keys have no value, so value filters only count live keys."), m.countKeys)
	mcp.AddTool(server, readOnlyTool("get_key",
		"Get the current value of a key (the exact key, not a substring) and how many versions it has."), m.getKey)
	mcp.AddTool(server, readOnlyTool("get_key_history",
		"Get the versions of a key, newest first. Each version lists the field-level changes compared with the previous version. Set include_values to also return the full values."), m.getKeyHistory)
	mcp.AddTool(server, readOnlyTool("compare_keys",
		"Compare the current values of two keys, which can be in different topics or clusters (for example the same key in QA and production). Returns the field-level differences."), m.compareKeys)
	mcp.AddTool(server, readOnlyTool("get_consumer_groups",
		"Query Kafka live for the consumer groups reading a topic and their lag. Without group, lists every group with committed offsets or members on the topic. With group, returns per-partition lag and the assigned consumers."), m.getConsumerGroups)
}

type clusterRef struct {
	Cluster string `json:"cluster" jsonschema:"cluster name, as returned by list_clusters"`
	Topic   string `json:"topic" jsonschema:"topic name"`
}

type listClustersOutput struct {
	Clusters []status.ClusterStatus `json:"clusters"`
}

func (m *mcpTools) listClusters(ctx context.Context, _ *mcp.CallToolRequest, _ struct{}) (*mcp.CallToolResult, listClustersOutput, error) {
	clusters := m.clusters.All()
	sort.Slice(clusters, func(i, j int) bool { return clusters[i].Name < clusters[j].Name })
	return nil, listClustersOutput{Clusters: clusters}, nil
}

type listTopicsInput struct {
	Cluster      string `json:"cluster,omitempty" jsonschema:"only topics of this cluster; omit for all clusters"`
	NameContains string `json:"name_contains,omitempty" jsonschema:"case-insensitive substring of the topic name"`
}

type mcpTopic struct {
	Cluster       string `json:"cluster"`
	Name          string `json:"name"`
	MessageFormat string `json:"message_format"`
	KeyCount      int    `json:"key_count"`
}

type listTopicsOutput struct {
	Topics []mcpTopic `json:"topics" jsonschema:"sorted by cluster and name; see get_topic for counts, progress and fields"`
}

func (m *mcpTools) listTopics(ctx context.Context, _ *mcp.CallToolRequest, in listTopicsInput) (*mcp.CallToolResult, listTopicsOutput, error) {
	configured := m.clusters.ConfiguredClusterNames()
	if in.Cluster != "" && !slices.Contains(configured, in.Cluster) {
		return nil, listTopicsOutput{}, m.clusterNotFound(in.Cluster)
	}
	topics, err := m.store.ListTopics(ctx, in.Cluster, "desc")
	if err != nil {
		return nil, listTopicsOutput{}, toolError("listing topics", err)
	}

	needle := strings.ToLower(in.NameContains)
	out := listTopicsOutput{Topics: []mcpTopic{}}
	for _, t := range topics {
		// Clusters removed from the config keep their stored topics until deleted in Settings.
		if !slices.Contains(configured, t.Cluster) || !strings.Contains(strings.ToLower(t.Name), needle) {
			continue
		}
		out.Topics = append(out.Topics, mcpTopic{Cluster: t.Cluster, Name: t.Name, MessageFormat: t.MessageFormat, KeyCount: t.KeyCount})
	}
	sort.Slice(out.Topics, func(i, j int) bool {
		a, b := out.Topics[i], out.Topics[j]
		return a.Cluster < b.Cluster || a.Cluster == b.Cluster && a.Name < b.Name
	})
	return nil, out, nil
}

type getTopicOutput struct {
	Cluster          string                 `json:"cluster"`
	Name             string                 `json:"name"`
	Partitions       int                    `json:"partitions"`
	Compacted        bool                   `json:"compacted"`
	MessageFormat    string                 `json:"message_format"`
	ConsumedMessages int                    `json:"consumed_messages"`
	UniqueKeys       int                    `json:"unique_keys"`
	DeletedKeys      int                    `json:"deleted_keys"`
	Progress         progress.TopicProgress `json:"progress"`
	Fields           []string               `json:"fields" jsonschema:"JSON field paths sampled from one value; [] marks array elements"`
}

func (m *mcpTools) getTopic(ctx context.Context, _ *mcp.CallToolRequest, in clusterRef) (*mcp.CallToolResult, getTopicOutput, error) {
	d, err := m.store.GetTopicDetail(ctx, in.Cluster, in.Topic)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, getTopicOutput{}, m.topicNotFound(ctx, in.Cluster, in.Topic)
	}
	if err != nil {
		return nil, getTopicOutput{}, toolError("getting topic", err)
	}
	fields, err := m.store.GetTopicFields(ctx, in.Cluster, in.Topic)
	if err != nil {
		return nil, getTopicOutput{}, toolError("getting topic fields", err)
	}
	return nil, getTopicOutput{
		Cluster:          d.Cluster,
		Name:             d.Name,
		Partitions:       d.Partitions,
		Compacted:        d.Compacted,
		MessageFormat:    d.MessageFormat,
		ConsumedMessages: d.ConsumedMessages,
		UniqueKeys:       d.UniqueKeys,
		DeletedKeys:      d.DeletedKeys,
		Progress:         m.progress.Get(in.Cluster, in.Topic),
		Fields:           fields,
	}, nil
}

type fieldRange struct {
	Field string `json:"field" jsonschema:"dotted field path from get_topic, e.g. createdAt or owner.id"`
	Gt    any    `json:"gt,omitempty" jsonschema:"exclusive lower bound"`
	Gte   any    `json:"gte,omitempty" jsonschema:"inclusive lower bound"`
	Lt    any    `json:"lt,omitempty" jsonschema:"exclusive upper bound"`
	Lte   any    `json:"lte,omitempty" jsonschema:"inclusive upper bound"`
}

type keyFilters struct {
	Cluster       string         `json:"cluster" jsonschema:"cluster name"`
	Topic         string         `json:"topic" jsonschema:"topic name"`
	KeyContains   string         `json:"key_contains,omitempty" jsonschema:"case-insensitive substring of the key; exact matches rank first"`
	ValueContains map[string]any `json:"value_contains,omitempty" jsonschema:"JSON object the value must contain (PostgreSQL jsonb @> containment). Use the field paths from get_topic."`
	ValueRanges   []fieldRange   `json:"value_ranges,omitempty" jsonschema:"bounds on value fields, all of which must hold. Numbers compare numerically, RFC 3339 strings as timestamps, other strings as text; values of another type never match. Unlike value_contains this cannot use an index, so on very large topics combine it with other filters."`
	Status        string         `json:"status,omitempty" jsonschema:"live (not deleted) or deleted (latest version is a tombstone); omit for both. Deleted keys have no value, so value filters only match live keys."`
	AsOf          string         `json:"as_of,omitempty" jsonschema:"RFC 3339 timestamp; use the topic as it was at that instant"`
}

func (f keyFilters) params() (store.ListKeysParams, error) {
	params := store.ListKeysParams{Search: f.KeyContains, Status: f.Status}
	switch params.Status {
	case store.KeyStatusAll, store.KeyStatusLive, store.KeyStatusDeleted:
	default:
		return params, errors.New("status must be 'live' or 'deleted'")
	}
	if f.AsOf != "" {
		asOf, err := time.Parse(time.RFC3339, f.AsOf)
		if err != nil {
			return params, errors.New("as_of must be an RFC 3339 timestamp, e.g. 2026-01-31T12:00:00Z")
		}
		params.AsOf = &asOf
	}
	if len(f.ValueContains) > 0 {
		filter, err := json.Marshal(f.ValueContains)
		if err != nil {
			return params, fmt.Errorf("value_contains: %w", err)
		}
		params.ValueFilter = string(filter)
	}
	for _, r := range f.ValueRanges {
		params.ValueRanges = append(params.ValueRanges, store.ValueRange{
			Path: splitPath(r.Field), Gt: r.Gt, Gte: r.Gte, Lt: r.Lt, Lte: r.Lte,
		})
	}
	return params, nil
}

func splitPath(field string) []string {
	if field == "" {
		return nil
	}
	return strings.Split(field, ".")
}

type searchKeysInput struct {
	keyFilters
	SortBy        string   `json:"sort_by,omitempty" jsonschema:"last_updated (default) or offset"`
	SortDir       string   `json:"sort_dir,omitempty" jsonschema:"desc (default) or asc"`
	IncludeValues bool     `json:"include_values,omitempty" jsonschema:"also return each key's value"`
	Fields        []string `json:"fields,omitempty" jsonschema:"return only these dotted value fields (implies include_values); use to keep large pages small"`
	MaxValueBytes int      `json:"max_value_bytes,omitempty" jsonschema:"truncate values larger than this many bytes (default 4096, max 65536)"`
	Page          int      `json:"page,omitempty" jsonschema:"1-based page number (default 1)"`
	Limit         int      `json:"limit,omitempty" jsonschema:"keys per page (default 20, max 100)"`
}

type mcpKey struct {
	Key          string     `json:"key"`
	Partition    int32      `json:"partition"`
	Offset       int64      `json:"offset"`
	LastUpdated  time.Time  `json:"last_updated"`
	DeletedAt    *time.Time `json:"deleted_at,omitempty"`
	MessageCount int        `json:"message_count"`
	Value        any        `json:"value,omitempty"`
}

type searchKeysOutput struct {
	Keys     []mcpKey `json:"keys"`
	Total    int      `json:"total" jsonschema:"total matching keys, or -1 when counting timed out"`
	Page     int      `json:"page"`
	NextPage int      `json:"next_page,omitempty" jsonschema:"set when more keys may follow"`
}

func (m *mcpTools) searchKeys(ctx context.Context, _ *mcp.CallToolRequest, in searchKeysInput) (*mcp.CallToolResult, searchKeysOutput, error) {
	params, err := in.params()
	if err != nil {
		return nil, searchKeysOutput{}, err
	}
	params.SortBy, params.SortDir = in.SortBy, in.SortDir
	params.Page, params.Limit = max(in.Page, 1), clampLimit(in.Limit)

	searchCtx, cancel := context.WithTimeout(ctx, searchKeysTimeout)
	defer cancel()
	keys, total, err := m.store.ListKeys(searchCtx, in.Cluster, in.Topic, params)
	if err := m.queryError(ctx, searchCtx, in.Cluster, in.Topic, "searching keys", err); err != nil {
		return nil, searchKeysOutput{}, err
	}

	out := searchKeysOutput{Keys: make([]mcpKey, len(keys)), Total: total, Page: params.Page}
	refs := make([]store.MessageRef, len(keys))
	for i, k := range keys {
		out.Keys[i] = mcpKey{
			Key:          k.Key,
			Partition:    k.Partition,
			Offset:       k.Offset,
			LastUpdated:  k.LastUpdated,
			DeletedAt:    k.DeletedAt,
			MessageCount: k.MessageCount,
		}
		refs[i] = store.MessageRef{Partition: k.Partition, Offset: k.Offset}
	}
	if len(keys) == params.Limit && (total < 0 || params.Page*params.Limit < total) {
		out.NextPage = params.Page + 1
	}

	if (in.IncludeValues || len(in.Fields) > 0) && len(keys) > 0 {
		bodies, err := m.store.GetMessageBodies(ctx, in.Cluster, in.Topic, refs)
		if err != nil {
			return nil, searchKeysOutput{}, toolError("loading values", err)
		}
		maxBytes := clampValueBytes(in.MaxValueBytes)
		for i, ref := range refs {
			if body, ok := bodies[ref]; ok {
				out.Keys[i].Value = shapeValue(body, in.Fields, maxBytes)
			}
		}
	}
	return nil, out, nil
}

type countKeysInput struct {
	keyFilters
	GroupBy string `json:"group_by,omitempty" jsonschema:"dotted value field to break the count down by, e.g. status. For an array field (e.g. targeting.countryCodes) each element is counted separately."`
}

type countKeysOutput struct {
	Total         int                `json:"total" jsonschema:"number of matching keys"`
	Groups        []store.GroupCount `json:"groups,omitempty" jsonschema:"counts per group_by value, largest first; a null value means the field is missing. For array fields each element is counted, so a key can appear in several groups."`
	GroupsOmitted bool               `json:"groups_omitted,omitempty" jsonschema:"true when only the largest groups are listed"`
}

func (m *mcpTools) countKeys(ctx context.Context, _ *mcp.CallToolRequest, in countKeysInput) (*mcp.CallToolResult, countKeysOutput, error) {
	params, err := in.params()
	if err != nil {
		return nil, countKeysOutput{}, err
	}

	countCtx, cancel := context.WithTimeout(ctx, searchKeysTimeout)
	defer cancel()
	count, err := m.store.CountKeys(countCtx, in.Cluster, in.Topic, params, splitPath(in.GroupBy), maxGroups)
	if err := m.queryError(ctx, countCtx, in.Cluster, in.Topic, "counting keys", err); err != nil {
		return nil, countKeysOutput{}, err
	}
	out := countKeysOutput{Total: count.Total, Groups: count.Groups, GroupsOmitted: count.GroupsOmitted}
	return nil, out, nil
}

func (m *mcpTools) queryError(ctx, queryCtx context.Context, cluster, topic, action string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, store.ErrTopicNotFound):
		return m.topicNotFound(ctx, cluster, topic)
	case queryCtx.Err() != nil && ctx.Err() == nil:
		return fmt.Errorf("query timed out after %s; narrow it with key_contains or a more specific value_contains", searchKeysTimeout)
	default:
		return toolError(action, err)
	}
}

type getKeyInput struct {
	Cluster       string `json:"cluster" jsonschema:"cluster name"`
	Topic         string `json:"topic" jsonschema:"topic name"`
	Key           string `json:"key" jsonschema:"exact key"`
	MaxValueBytes int    `json:"max_value_bytes,omitempty" jsonschema:"truncate the value if larger than this many bytes (default 4096, max 65536)"`
}

type getKeyOutput struct {
	Key       string    `json:"key"`
	Deleted   bool      `json:"deleted" jsonschema:"true when the latest version is a tombstone"`
	Value     any       `json:"value"`
	Partition int32     `json:"partition"`
	Offset    int64     `json:"offset"`
	Timestamp time.Time `json:"timestamp"`
	Versions  int       `json:"versions" jsonschema:"number of stored versions; see get_key_history"`
}

func (m *mcpTools) getKey(ctx context.Context, _ *mcp.CallToolRequest, in getKeyInput) (*mcp.CallToolResult, getKeyOutput, error) {
	latest, versions, err := m.latestVersion(ctx, in.Cluster, in.Topic, in.Key)
	if err != nil {
		return nil, getKeyOutput{}, err
	}
	return nil, getKeyOutput{
		Key:       latest.Key,
		Deleted:   isTombstone(latest.Body),
		Value:     truncateValue(latest.Body, clampValueBytes(in.MaxValueBytes)),
		Partition: latest.Partition,
		Offset:    latest.Offset,
		Timestamp: latest.Timestamp,
		Versions:  versions,
	}, nil
}

type getKeyHistoryInput struct {
	Cluster       string   `json:"cluster" jsonschema:"cluster name"`
	Topic         string   `json:"topic" jsonschema:"topic name"`
	Key           string   `json:"key" jsonschema:"exact key"`
	IncludeValues bool     `json:"include_values,omitempty" jsonschema:"also return the full value of each version"`
	Fields        []string `json:"fields,omitempty" jsonschema:"only report changes to (and values of) these dotted value fields; versions that did not touch them have empty changes"`
	MaxValueBytes int      `json:"max_value_bytes,omitempty" jsonschema:"truncate values and changed fields larger than this many bytes (default 4096, max 65536)"`
	Page          int      `json:"page,omitempty" jsonschema:"1-based page number (default 1)"`
	Limit         int      `json:"limit,omitempty" jsonschema:"versions per page (default 20, max 100)"`
}

type fieldChange struct {
	Path string `json:"path" jsonschema:"dotted path of the field; empty for the whole value"`
	Op   string `json:"op" jsonschema:"added, removed or changed"`
	Old  any    `json:"old,omitempty"`
	New  any    `json:"new,omitempty"`
}

type keyVersion struct {
	Partition int32         `json:"partition"`
	Offset    int64         `json:"offset"`
	Timestamp time.Time     `json:"timestamp"`
	Deleted   bool          `json:"deleted"`
	First     bool          `json:"first,omitempty" jsonschema:"true for the oldest stored version, which has nothing to diff against"`
	Changes   []fieldChange `json:"changes"`
	Headers   any           `json:"headers,omitempty"`
	Value     any           `json:"value,omitempty"`
}

type getKeyHistoryOutput struct {
	Key      string       `json:"key"`
	Versions []keyVersion `json:"versions"`
	Total    int          `json:"total"`
	Page     int          `json:"page"`
	NextPage int          `json:"next_page,omitempty"`
}

func (m *mcpTools) getKeyHistory(ctx context.Context, _ *mcp.CallToolRequest, in getKeyHistoryInput) (*mcp.CallToolResult, getKeyHistoryOutput, error) {
	page, limit := max(in.Page, 1), clampLimit(in.Limit)
	messages, total, err := m.store.GetKeyHistory(ctx, in.Cluster, in.Topic, in.Key, page, limit)
	if err != nil {
		return nil, getKeyHistoryOutput{}, toolError("getting key history", err)
	}
	if len(messages) == 0 && page == 1 {
		return nil, getKeyHistoryOutput{}, m.keyNotFound(ctx, in.Cluster, in.Topic, in.Key)
	}

	// The version just past this page is the baseline for diffing the page's oldest entry.
	older, _, err := m.store.GetKeyHistory(ctx, in.Cluster, in.Topic, in.Key, page*limit+1, 1)
	if err != nil {
		return nil, getKeyHistoryOutput{}, toolError("getting key history", err)
	}
	messages = append(messages, older...)

	maxBytes := clampValueBytes(in.MaxValueBytes)
	out := getKeyHistoryOutput{Key: in.Key, Versions: []keyVersion{}, Total: total, Page: page}
	for i := 0; i < len(messages) && i < limit; i++ {
		msg := messages[i]
		v := keyVersion{
			Partition: msg.Partition,
			Offset:    msg.Offset,
			Timestamp: msg.Timestamp,
			Deleted:   isTombstone(msg.Body),
			Changes:   []fieldChange{},
		}
		if i+1 < len(messages) {
			v.Changes = filterChanges(diffValues(decodeJSON(messages[i+1].Body), decodeJSON(msg.Body), maxBytes), in.Fields)
		} else {
			v.First = true
		}
		if len(msg.Headers) > 0 && string(msg.Headers) != "[]" {
			v.Headers = msg.Headers
		}
		if in.IncludeValues {
			v.Value = shapeValue(msg.Body, in.Fields, maxBytes)
		}
		out.Versions = append(out.Versions, v)
	}
	if page*limit < total {
		out.NextPage = page + 1
	}
	return nil, out, nil
}

type keyRef struct {
	Cluster string `json:"cluster" jsonschema:"cluster name"`
	Topic   string `json:"topic" jsonschema:"topic name"`
	Key     string `json:"key" jsonschema:"exact key"`
}

type compareKeysInput struct {
	Left          keyRef `json:"left"`
	Right         keyRef `json:"right"`
	IncludeValues bool   `json:"include_values,omitempty" jsonschema:"also return both full values"`
	MaxValueBytes int    `json:"max_value_bytes,omitempty" jsonschema:"truncate values and changed fields larger than this many bytes (default 4096, max 65536)"`
}

type compareSide struct {
	keyRef
	Deleted   bool      `json:"deleted"`
	Timestamp time.Time `json:"timestamp"`
	Value     any       `json:"value,omitempty"`
}

type compareKeysOutput struct {
	Identical   bool          `json:"identical"`
	Differences []fieldChange `json:"differences" jsonschema:"changes needed to turn the left value into the right value"`
	Left        compareSide   `json:"left"`
	Right       compareSide   `json:"right"`
}

func (m *mcpTools) compareKeys(ctx context.Context, _ *mcp.CallToolRequest, in compareKeysInput) (*mcp.CallToolResult, compareKeysOutput, error) {
	left, _, err := m.latestVersion(ctx, in.Left.Cluster, in.Left.Topic, in.Left.Key)
	if err != nil {
		return nil, compareKeysOutput{}, fmt.Errorf("left: %w", err)
	}
	right, _, err := m.latestVersion(ctx, in.Right.Cluster, in.Right.Topic, in.Right.Key)
	if err != nil {
		return nil, compareKeysOutput{}, fmt.Errorf("right: %w", err)
	}

	maxBytes := clampValueBytes(in.MaxValueBytes)
	out := compareKeysOutput{
		Differences: diffValues(decodeJSON(left.Body), decodeJSON(right.Body), maxBytes),
		Left:        compareSide{keyRef: in.Left, Deleted: isTombstone(left.Body), Timestamp: left.Timestamp},
		Right:       compareSide{keyRef: in.Right, Deleted: isTombstone(right.Body), Timestamp: right.Timestamp},
	}
	out.Identical = len(out.Differences) == 0
	if in.IncludeValues {
		out.Left.Value = truncateValue(left.Body, maxBytes)
		out.Right.Value = truncateValue(right.Body, maxBytes)
	}
	return nil, out, nil
}

type getConsumerGroupsInput struct {
	Cluster string `json:"cluster" jsonschema:"cluster name"`
	Topic   string `json:"topic" jsonschema:"topic name"`
	Group   string `json:"group,omitempty" jsonschema:"consumer group id; omit to list all groups on the topic"`
}

type getConsumerGroupsOutput struct {
	Groups []consumerGroupInfo     `json:"groups,omitempty"`
	Group  *consumerGroupLagDetail `json:"group,omitempty"`
}

func (m *mcpTools) getConsumerGroups(ctx context.Context, _ *mcp.CallToolRequest, in getConsumerGroupsInput) (*mcp.CallToolResult, getConsumerGroupsOutput, error) {
	admin, ok := m.admins.get(in.Cluster)
	if !ok {
		return nil, getConsumerGroupsOutput{}, m.clusterNotFound(in.Cluster)
	}
	if in.Group == "" {
		groups, err := topicConsumerGroups(ctx, admin, in.Topic)
		return nil, getConsumerGroupsOutput{Groups: groups}, err
	}
	detail, err := consumerGroupLag(ctx, admin, in.Topic, in.Group)
	if err != nil {
		return nil, getConsumerGroupsOutput{}, err
	}
	return nil, getConsumerGroupsOutput{Group: &detail}, nil
}

func (m *mcpTools) latestVersion(ctx context.Context, cluster, topic, key string) (store.Message, int, error) {
	messages, total, err := m.store.GetKeyHistory(ctx, cluster, topic, key, 1, 1)
	if err != nil {
		return store.Message{}, 0, toolError("getting key", err)
	}
	if len(messages) == 0 {
		return store.Message{}, 0, m.keyNotFound(ctx, cluster, topic, key)
	}
	return messages[0], total, nil
}

func toolError(action string, err error) error {
	return fmt.Errorf("%s: %w", action, err)
}

func (m *mcpTools) clusterNotFound(cluster string) error {
	names := m.clusters.ConfiguredClusterNames()
	return fmt.Errorf("cluster %q not found%s; use list_clusters", cluster, didYouMean(cluster, names))
}

func (m *mcpTools) topicNotFound(ctx context.Context, cluster, topic string) error {
	topics, err := m.store.ListTopicsByCluster(ctx, cluster)
	if err != nil || len(topics) == 0 {
		return m.clusterNotFound(cluster)
	}
	names := make([]string, len(topics))
	for i, t := range topics {
		names[i] = t.Name
	}
	return fmt.Errorf("topic %q not found in cluster %q%s; use list_topics", topic, cluster, didYouMean(topic, names))
}

func (m *mcpTools) keyNotFound(ctx context.Context, cluster, topic, key string) error {
	if _, err := m.store.GetTopicID(ctx, cluster, topic); err != nil {
		return m.topicNotFound(ctx, cluster, topic)
	}
	suggestCtx, cancel := context.WithTimeout(ctx, keySuggestionTimeout)
	defer cancel()
	similar, err := m.store.SimilarKeys(suggestCtx, cluster, topic, key, maxSuggestions)
	if err == nil && len(similar) > 0 {
		return fmt.Errorf("key %q not found in topic %q of cluster %q; similar keys (use one exactly, as a JSON string): %s",
			key, topic, cluster, quoteAll(similar))
	}
	return fmt.Errorf("key %q not found in topic %q of cluster %q; use search_keys to find keys", key, topic, cluster)
}

// didYouMean suggests the closest candidates: those containing the input (or
// contained by it), then those within a small edit distance, ignoring case.
func didYouMean(input string, candidates []string) string {
	needle := strings.ToLower(input)
	type scored struct {
		name     string
		distance int
	}
	var matches []scored
	for _, c := range candidates {
		lc := strings.ToLower(c)
		switch d := levenshtein(needle, lc); {
		case lc == needle, strings.Contains(lc, needle), strings.Contains(needle, lc):
			matches = append(matches, scored{c, 0})
		case d <= max(2, len(needle)/4):
			matches = append(matches, scored{c, d})
		}
	}
	if len(matches) == 0 {
		return ""
	}
	sort.Slice(matches, func(i, j int) bool {
		return matches[i].distance < matches[j].distance || matches[i].distance == matches[j].distance && matches[i].name < matches[j].name
	})
	names := make([]string, 0, maxSuggestions)
	for _, m := range matches[:min(len(matches), maxSuggestions)] {
		names = append(names, m.name)
	}
	return "; did you mean " + quoteAll(names)
}

func quoteAll(values []string) string {
	quoted := make([]string, len(values))
	for i, v := range values {
		raw, _ := json.Marshal(v)
		quoted[i] = string(raw)
	}
	return strings.Join(quoted, ", ")
}

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		cur := make([]int, len(rb)+1)
		cur[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			cur[j] = min(prev[j]+1, cur[j-1]+1, prev[j-1]+cost)
		}
		prev = cur
	}
	return prev[len(rb)]
}

func clampLimit(limit int) int {
	if limit <= 0 {
		return defaultMCPLimit
	}
	return min(limit, maxMCPLimit)
}

func clampValueBytes(n int) int {
	if n <= 0 {
		return defaultMaxValueBytes
	}
	return min(n, maxMaxValueBytes)
}

func isTombstone(body json.RawMessage) bool {
	return len(body) == 0 || string(body) == "null"
}

func decodeJSON(body json.RawMessage) any {
	var v any
	if err := json.Unmarshal(body, &v); err != nil {
		return string(body)
	}
	return v
}

func truncateValue(body json.RawMessage, maxBytes int) any {
	if len(body) <= maxBytes {
		return body
	}
	return map[string]any{
		"_truncated": true,
		"size":       len(body),
		"preview":    strings.ToValidUTF8(string(body[:maxBytes]), ""),
	}
}

func shapeValue(body json.RawMessage, fields []string, maxBytes int) any {
	if len(fields) == 0 || isTombstone(body) {
		return truncateValue(body, maxBytes)
	}
	return truncateAny(projectFields(decodeJSON(body), fields), maxBytes)
}

func projectFields(value any, fields []string) map[string]any {
	out := map[string]any{}
	for _, f := range fields {
		path := splitPath(f)
		v, ok := lookupPath(value, path)
		if !ok {
			continue
		}
		node := out
		for _, seg := range path[:len(path)-1] {
			child, ok := node[seg].(map[string]any)
			if !ok {
				child = map[string]any{}
				node[seg] = child
			}
			node = child
		}
		node[path[len(path)-1]] = v
	}
	return out
}

func lookupPath(value any, path []string) (any, bool) {
	for _, seg := range path {
		obj, ok := value.(map[string]any)
		if !ok {
			return nil, false
		}
		if value, ok = obj[seg]; !ok {
			return nil, false
		}
	}
	return value, len(path) > 0
}

// A whole-value change (path "", e.g. a tombstone) is kept because it affects every field.
func filterChanges(changes []fieldChange, fields []string) []fieldChange {
	if len(fields) == 0 {
		return changes
	}
	kept := []fieldChange{}
	for _, c := range changes {
		for _, f := range fields {
			if c.Path == "" || c.Path == f || strings.HasPrefix(c.Path, f+".") || strings.HasPrefix(f, c.Path+".") {
				kept = append(kept, c)
				break
			}
		}
	}
	return kept
}

func truncateAny(v any, maxBytes int) any {
	if v == nil {
		return nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return v
	}
	return truncateValue(raw, maxBytes)
}

// diffValues walks nested objects so changes are reported per field; arrays and
// scalars are compared as a whole.
func diffValues(old, new any, maxBytes int) []fieldChange {
	changes := []fieldChange{}
	var walk func(path string, a, b any)
	walk = func(path string, a, b any) {
		am, aIsMap := a.(map[string]any)
		bm, bIsMap := b.(map[string]any)
		if !aIsMap || !bIsMap {
			if !reflect.DeepEqual(a, b) {
				changes = append(changes, fieldChange{Path: path, Op: "changed", Old: truncateAny(a, maxBytes), New: truncateAny(b, maxBytes)})
			}
			return
		}
		for _, k := range sortedFieldNames(am, bm) {
			av, inA := am[k]
			bv, inB := bm[k]
			p := k
			if path != "" {
				p = path + "." + k
			}
			switch {
			case !inA:
				changes = append(changes, fieldChange{Path: p, Op: "added", New: truncateAny(bv, maxBytes)})
			case !inB:
				changes = append(changes, fieldChange{Path: p, Op: "removed", Old: truncateAny(av, maxBytes)})
			default:
				walk(p, av, bv)
			}
		}
	}
	walk("", old, new)
	return changes
}

func sortedFieldNames(a, b map[string]any) []string {
	names := make([]string, 0, len(a)+len(b))
	for k := range a {
		names = append(names, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	return names
}
