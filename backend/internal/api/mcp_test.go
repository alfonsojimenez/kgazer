package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/alfonsojimenez/kgazer/backend/internal/config"
	"github.com/alfonsojimenez/kgazer/backend/internal/progress"
	"github.com/alfonsojimenez/kgazer/backend/internal/status"
	"github.com/alfonsojimenez/kgazer/backend/internal/store"
)

func connectMCP(t *testing.T, router http.Handler, token string) *mcp.ClientSession {
	t.Helper()
	srv := httptest.NewServer(router)
	t.Cleanup(srv.Close)

	httpClient := srv.Client()
	if token != "" {
		httpClient = &http.Client{Transport: bearerTransport{token: token, next: http.DefaultTransport}}
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "v0"}, nil)
	session, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{
		Endpoint:             srv.URL + "/mcp",
		HTTPClient:           httpClient,
		DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatalf("connecting MCP client: %v", err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

type bearerTransport struct {
	token string
	next  http.RoundTripper
}

func (b bearerTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	return b.next.RoundTrip(r)
}

func callTool[T any](t *testing.T, session *mcp.ClientSession, name string, args any) T {
	t.Helper()
	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if res.IsError {
		t.Fatalf("%s returned a tool error: %s", name, toolText(res))
	}
	raw, err := json.Marshal(res.StructuredContent)
	if err != nil {
		t.Fatalf("%s: marshalling structured content: %v", name, err)
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("%s: decoding %s: %v", name, raw, err)
	}
	return out
}

func toolText(res *mcp.CallToolResult) string {
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func callToolError(t *testing.T, session *mcp.ClientSession, name string, args any) string {
	t.Helper()
	res, err := session.CallTool(context.Background(), &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if !res.IsError {
		t.Fatalf("%s: expected a tool error, got %v", name, res.StructuredContent)
	}
	return toolText(res)
}

var mcpT0 = time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)

func seedMCPStore(t *testing.T) *store.Store {
	t.Helper()
	s := setupTestStore(t)
	ctx := context.Background()

	orders, _, _ := s.UpsertTopic(ctx, "qa", "orders", 1, true, "")
	prodOrders, _, _ := s.UpsertTopic(ctx, "prod", "orders", 1, true, "")
	s.UpsertTopic(ctx, "qa", "payments", 1, true, "")

	msgs := []store.PendingMessage{
		{TopicID: orders, Key: "o-1", Body: []byte(`{"status":"new","total":10,"owner":{"id":1,"name":"ann"}}`), Format: "json", Offset: 0, Timestamp: mcpT0},
		{TopicID: orders, Key: "o-1", Body: []byte(`{"status":"paid","total":10,"owner":{"id":1,"name":"bob"},"paid_at":"x"}`), Headers: []byte(`[{"key":"source","value":"api"}]`), Format: "json", Offset: 1, Timestamp: mcpT0.Add(time.Hour)},
		{TopicID: orders, Key: "o-2", Body: []byte(`{"status":"new","total":5,"note":"` + strings.Repeat("a", 300) + `"}`), Format: "json", Offset: 2, Timestamp: mcpT0.Add(2 * time.Hour)},
		{TopicID: orders, Key: "o-3", Body: []byte(`{"status":"new","total":7}`), Format: "json", Offset: 3, Timestamp: mcpT0.Add(3 * time.Hour)},
		{TopicID: orders, Key: "o-3", Body: []byte(`null`), Format: "tombstone", Offset: 4, Timestamp: mcpT0.Add(4 * time.Hour)},
		{TopicID: prodOrders, Key: "o-1", Body: []byte(`{"status":"paid","total":12,"owner":{"id":1,"name":"bob"}}`), Format: "json", Offset: 0, Timestamp: mcpT0},
	}
	if _, err := s.SaveMessageBatch(ctx, msgs); err != nil {
		t.Fatalf("SaveMessageBatch: %v", err)
	}
	_, err := s.UpsertKeyBatch(ctx, []store.KeyEntry{
		{TopicID: orders, Key: "o-1", Count: 2, Offset: 1, Timestamp: msgs[1].Timestamp, Body: msgs[1].Body},
		{TopicID: orders, Key: "o-2", Count: 1, Offset: 2, Timestamp: msgs[2].Timestamp, Body: msgs[2].Body},
		{TopicID: orders, Key: "o-3", Count: 2, Offset: 4, Timestamp: msgs[4].Timestamp, Body: msgs[4].Body},
		{TopicID: prodOrders, Key: "o-1", Count: 1, Offset: 0, Timestamp: msgs[5].Timestamp, Body: msgs[5].Body},
	})
	if err != nil {
		t.Fatalf("UpsertKeyBatch: %v", err)
	}
	s.IncrementTopicStats(ctx, orders, 5, 3, msgs[4].Timestamp, "json")
	s.IncrementTopicStats(ctx, prodOrders, 1, 1, msgs[5].Timestamp, "json")
	return s
}

func newMCPRouter(s *store.Store, cfg *config.Config) http.Handler {
	st := status.NewTracker()
	st.Set("qa", status.Connected)
	st.Set("prod", status.Connected)
	return NewRouter(s, st, progress.NewTracker(), nil, "test", time.Now(), cfg)
}

func TestMCPTools(t *testing.T) {
	session := connectMCP(t, newMCPRouter(seedMCPStore(t), &config.Config{}), "")

	t.Run("lists only read-only tools", func(t *testing.T) {
		res, err := session.ListTools(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Tools) != 9 {
			t.Errorf("expected 9 tools, got %d", len(res.Tools))
		}
		for _, tool := range res.Tools {
			if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
				t.Errorf("tool %s is not marked read-only", tool.Name)
			}
		}
	})

	t.Run("list_clusters", func(t *testing.T) {
		out := callTool[listClustersOutput](t, session, "list_clusters", map[string]any{})
		if len(out.Clusters) != 2 || out.Clusters[0].Name != "prod" || out.Clusters[1].Name != "qa" {
			t.Errorf("unexpected clusters: %+v", out.Clusters)
		}
	})

	t.Run("list_topics filters by cluster and name", func(t *testing.T) {
		out := callTool[listTopicsOutput](t, session, "list_topics", map[string]any{"cluster": "qa", "name_contains": "ORD"})
		if len(out.Topics) != 1 || out.Topics[0].Name != "orders" || out.Topics[0].KeyCount != 3 {
			t.Errorf("unexpected topics: %+v", out.Topics)
		}
		all := callTool[listTopicsOutput](t, session, "list_topics", map[string]any{})
		var names []string
		for _, topic := range all.Topics {
			names = append(names, topic.Cluster+"/"+topic.Name)
		}
		if fmt.Sprint(names) != "[prod/orders qa/orders qa/payments]" {
			t.Errorf("expected topics sorted by cluster and name, got %v", names)
		}
	})

	t.Run("not-found errors suggest the closest names", func(t *testing.T) {
		cases := []struct {
			tool, want string
			args       map[string]any
		}{
			{"list_topics", `cluster "q" not found; did you mean "qa"`, map[string]any{"cluster": "q"}},
			{"get_topic", `did you mean "orders"`, map[string]any{"cluster": "qa", "topic": "order"}},
			{"get_topic", `did you mean "payments"`, map[string]any{"cluster": "qa", "topic": "paymnets"}},
			{"search_keys", `cluster "qaa" not found; did you mean "qa"`, map[string]any{"cluster": "qaa", "topic": "orders"}},
			{"get_key", `similar keys (use one exactly, as a JSON string): "o-1"`, map[string]any{"cluster": "qa", "topic": "orders", "key": "O-1"}},
			{"get_key_history", `did you mean "orders"`, map[string]any{"cluster": "qa", "topic": "ordres", "key": "o-1"}},
			{"get_key", "use search_keys", map[string]any{"cluster": "qa", "topic": "orders", "key": "zzz"}},
		}
		for _, c := range cases {
			if msg := callToolError(t, session, c.tool, c.args); !strings.Contains(msg, c.want) {
				t.Errorf("%s %v: expected %q in %q", c.tool, c.args, c.want, msg)
			}
		}
	})

	t.Run("get_topic includes value fields", func(t *testing.T) {
		out := callTool[getTopicOutput](t, session, "get_topic", map[string]any{"cluster": "qa", "topic": "orders"})
		if out.UniqueKeys != 3 || out.DeletedKeys != 1 {
			t.Errorf("unexpected counts: %+v", out)
		}
		if !strings.Contains(strings.Join(out.Fields, ","), "status") {
			t.Errorf("expected status in fields, got %v", out.Fields)
		}
		msg := callToolError(t, session, "get_topic", map[string]any{"cluster": "qa", "topic": "missing"})
		if !strings.Contains(msg, "use list_topics") {
			t.Errorf("unexpected error: %s", msg)
		}
	})

	t.Run("search_keys by value with values and truncation", func(t *testing.T) {
		out := callTool[searchKeysOutput](t, session, "search_keys", map[string]any{
			"cluster": "qa", "topic": "orders",
			"value_contains": map[string]any{"status": "new"},
			"include_values": true, "max_value_bytes": 100,
		})
		if len(out.Keys) != 1 || out.Keys[0].Key != "o-2" || out.Total != 1 {
			t.Fatalf("unexpected keys: %+v", out)
		}
		v, ok := out.Keys[0].Value.(map[string]any)
		if !ok || v["_truncated"] != true {
			t.Errorf("expected truncated value, got %v", out.Keys[0].Value)
		}
	})

	t.Run("search_keys status, paging and as_of", func(t *testing.T) {
		deleted := callTool[searchKeysOutput](t, session, "search_keys", map[string]any{"cluster": "qa", "topic": "orders", "status": "deleted"})
		if len(deleted.Keys) != 1 || deleted.Keys[0].Key != "o-3" || deleted.Keys[0].DeletedAt == nil {
			t.Errorf("unexpected deleted keys: %+v", deleted.Keys)
		}

		paged := callTool[searchKeysOutput](t, session, "search_keys", map[string]any{"cluster": "qa", "topic": "orders", "limit": 2})
		if len(paged.Keys) != 2 || paged.NextPage != 2 {
			t.Errorf("expected first page of 2 with next_page=2, got %+v", paged)
		}

		past := callTool[searchKeysOutput](t, session, "search_keys", map[string]any{
			"cluster": "qa", "topic": "orders", "key_contains": "o-1",
			"as_of": mcpT0.Add(30 * time.Minute).Format(time.RFC3339), "include_values": true,
		})
		if len(past.Keys) != 1 || past.Keys[0].Offset != 0 {
			t.Fatalf("expected o-1 at offset 0, got %+v", past.Keys)
		}
		if v := past.Keys[0].Value.(map[string]any); v["status"] != "new" {
			t.Errorf("expected historical value, got %v", v)
		}

		msg := callToolError(t, session, "search_keys", map[string]any{"cluster": "qa", "topic": "orders", "as_of": "yesterday"})
		if !strings.Contains(msg, "RFC 3339") {
			t.Errorf("unexpected error: %s", msg)
		}
	})

	t.Run("get_key", func(t *testing.T) {
		out := callTool[getKeyOutput](t, session, "get_key", map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1"})
		if out.Versions != 2 || out.Deleted || out.Value.(map[string]any)["status"] != "paid" {
			t.Errorf("unexpected key: %+v", out)
		}
		tomb := callTool[getKeyOutput](t, session, "get_key", map[string]any{"cluster": "qa", "topic": "orders", "key": "o-3"})
		if !tomb.Deleted || tomb.Value != nil {
			t.Errorf("expected tombstone, got %+v", tomb)
		}
		msg := callToolError(t, session, "get_key", map[string]any{"cluster": "qa", "topic": "orders", "key": "nope"})
		if !strings.Contains(msg, "use search_keys") {
			t.Errorf("unexpected error: %s", msg)
		}
	})

	t.Run("get_key_history diffs each version against the previous one", func(t *testing.T) {
		out := callTool[getKeyHistoryOutput](t, session, "get_key_history", map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1", "limit": 1})
		if out.Total != 2 || len(out.Versions) != 1 || out.NextPage != 2 {
			t.Fatalf("unexpected history page: %+v", out)
		}
		got := map[string]string{}
		for _, c := range out.Versions[0].Changes {
			got[c.Path] = c.Op
		}
		want := map[string]string{"status": "changed", "owner.name": "changed", "paid_at": "added"}
		if len(got) != len(want) {
			t.Errorf("expected changes %v, got %v", want, got)
		}
		for path, op := range want {
			if got[path] != op {
				t.Errorf("expected %s %s, got %v", path, op, got)
			}
		}
		if out.Versions[0].Headers == nil {
			t.Error("expected headers on the latest version")
		}

		last := callTool[getKeyHistoryOutput](t, session, "get_key_history", map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1", "page": 2, "limit": 1})
		if len(last.Versions) != 1 || !last.Versions[0].First || last.NextPage != 0 {
			t.Errorf("expected the first version on the last page, got %+v", last)
		}

		tomb := callTool[getKeyHistoryOutput](t, session, "get_key_history", map[string]any{"cluster": "qa", "topic": "orders", "key": "o-3"})
		if !tomb.Versions[0].Deleted || len(tomb.Versions[0].Changes) != 1 || tomb.Versions[0].Changes[0].Path != "" {
			t.Errorf("expected whole-value change for tombstone, got %+v", tomb.Versions[0])
		}
	})

	t.Run("compare_keys across clusters", func(t *testing.T) {
		out := callTool[compareKeysOutput](t, session, "compare_keys", map[string]any{
			"left":  map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1"},
			"right": map[string]any{"cluster": "prod", "topic": "orders", "key": "o-1"},
		})
		if out.Identical || len(out.Differences) != 2 {
			t.Fatalf("expected 2 differences, got %+v", out.Differences)
		}
		if out.Differences[0].Path != "paid_at" || out.Differences[0].Op != "removed" ||
			out.Differences[1].Path != "total" || out.Differences[1].Op != "changed" {
			t.Errorf("unexpected differences: %+v", out.Differences)
		}

		same := callTool[compareKeysOutput](t, session, "compare_keys", map[string]any{
			"left":  map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1"},
			"right": map[string]any{"cluster": "qa", "topic": "orders", "key": "o-1"},
		})
		if !same.Identical {
			t.Errorf("expected identical, got %+v", same.Differences)
		}
	})

	t.Run("count_keys with value_ranges and group_by", func(t *testing.T) {
		out := callTool[countKeysOutput](t, session, "count_keys", map[string]any{
			"cluster": "qa", "topic": "orders",
			"value_ranges": []any{map[string]any{"field": "total", "gte": 5, "lt": 11}},
			"group_by":     "status",
		})
		if out.Total != 2 || out.GroupsOmitted || len(out.Groups) != 2 {
			t.Fatalf("expected 2 keys in 2 groups, got %+v", out)
		}
		counts := map[any]int{}
		for _, g := range out.Groups {
			counts[g.Value] = g.Count
		}
		if counts["paid"] != 1 || counts["new"] != 1 {
			t.Errorf("unexpected groups: %+v", out.Groups)
		}

		all := callTool[countKeysOutput](t, session, "count_keys", map[string]any{"cluster": "qa", "topic": "orders"})
		if all.Total != 3 || all.Groups != nil {
			t.Errorf("expected 3 keys without groups, got %+v", all)
		}

		msg := callToolError(t, session, "count_keys", map[string]any{
			"cluster": "qa", "topic": "orders",
			"value_ranges": []any{map[string]any{"field": "total"}},
		})
		if !strings.Contains(msg, "at least one of gt, gte, lt, lte") {
			t.Errorf("unexpected error: %s", msg)
		}
	})

	t.Run("search_keys returns only the requested fields", func(t *testing.T) {
		out := callTool[searchKeysOutput](t, session, "search_keys", map[string]any{
			"cluster": "qa", "topic": "orders", "key_contains": "o-1",
			"fields": []string{"status", "owner.name", "missing"},
		})
		if len(out.Keys) != 1 {
			t.Fatalf("expected o-1, got %+v", out.Keys)
		}
		raw, _ := json.Marshal(out.Keys[0].Value)
		if string(raw) != `{"owner":{"name":"bob"},"status":"paid"}` {
			t.Errorf("unexpected projected value: %s", raw)
		}
	})

	t.Run("get_key_history filters changes by fields", func(t *testing.T) {
		out := callTool[getKeyHistoryOutput](t, session, "get_key_history", map[string]any{
			"cluster": "qa", "topic": "orders", "key": "o-1", "limit": 1,
			"fields": []string{"owner"}, "include_values": true,
		})
		changes := out.Versions[0].Changes
		if len(changes) != 1 || changes[0].Path != "owner.name" {
			t.Errorf("expected only the owner.name change, got %+v", changes)
		}
		raw, _ := json.Marshal(out.Versions[0].Value)
		if string(raw) != `{"owner":{"id":1,"name":"bob"}}` {
			t.Errorf("unexpected projected value: %s", raw)
		}
	})

	t.Run("get_consumer_groups rejects unknown clusters", func(t *testing.T) {
		msg := callToolError(t, session, "get_consumer_groups", map[string]any{"cluster": "nope", "topic": "orders"})
		if !strings.Contains(msg, "use list_clusters") {
			t.Errorf("unexpected error: %s", msg)
		}
	})
}

func TestMCPAuthAndToggle(t *testing.T) {
	enabled := false
	disabled := newMCPRouter(nil, &config.Config{KGazer: config.KGazerConfig{MCP: config.MCPConfig{Enabled: &enabled}}})
	w := httptest.NewRecorder()
	disabled.ServeHTTP(w, httptest.NewRequest("POST", "/mcp", nil))
	if w.Code != http.StatusNotFound {
		t.Errorf("expected 404 when MCP is disabled, got %d", w.Code)
	}

	secured := newMCPRouter(nil, &config.Config{KGazer: config.KGazerConfig{MCP: config.MCPConfig{Token: "s3cret"}}})
	w = httptest.NewRecorder()
	secured.ServeHTTP(w, httptest.NewRequest("POST", "/mcp", strings.NewReader(`{}`)))
	if w.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without a token, got %d", w.Code)
	}

	session := connectMCP(t, secured, "s3cret")
	out := callTool[listClustersOutput](t, session, "list_clusters", map[string]any{})
	if len(out.Clusters) != 2 {
		t.Errorf("expected 2 clusters with a valid token, got %+v", out.Clusters)
	}
}

func TestDidYouMean(t *testing.T) {
	topics := []string{"vendor.organizations", "vendor.products", "revenue-stream.ppc.campaigns.v2", "revenue-stream.ppl.campaigns.v2"}
	cases := []struct{ input, want string }{
		{"vendor.organisations", `; did you mean "vendor.organizations"`},
		{"VENDOR.ORGANIZATIONS", `; did you mean "vendor.organizations"`},
		{"campaigns", `; did you mean "revenue-stream.ppc.campaigns.v2", "revenue-stream.ppl.campaigns.v2"`},
		{"billing", ""},
	}
	for _, c := range cases {
		if got := didYouMean(c.input, topics); got != c.want {
			t.Errorf("didYouMean(%q) = %q, want %q", c.input, got, c.want)
		}
	}
	if got := didYouMean("vbill-prd", []string{"vbill-prod", "vbill-qa", "vcamp-prod"}); got != `; did you mean "vbill-prod"` {
		t.Errorf("unexpected cluster suggestion %q", got)
	}
}
