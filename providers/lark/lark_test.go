package lark

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	uvim "github.com/hengshi/uv-im-connector"
	"github.com/hengshi/uv-im-connector/server"
)

func TestPostDownloadDoesNotBlockFollowingACKOrDisconnectDrain(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	ackDone := make(chan error, 1)
	var api *httptest.Server
	api = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/callback/ws/endpoint":
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"URL": strings.Replace(api.URL, "http:", "ws:", 1) + "/ws?service_id=1"}})
		case "/ws":
			conn, err := (&websocket.Upgrader{}).Upgrade(w, req, nil)
			if err != nil {
				ackDone <- err
				return
			}
			defer conn.Close()
			for i, content := range []string{`{"content":[[{"tag":"img","image_key":"image-1"}]]}`, `{"text":"next"}`} {
				if i == 1 {
					<-started
				}
				kind := []string{"post", "text"}[i]
				raw, _ := json.Marshal(map[string]any{"header": map[string]any{"event_type": "im.message.receive_v1"}, "event": map[string]any{"message": map[string]any{
					"message_id": kind, "chat_id": "chat", "chat_type": "group", "message_type": kind, "content": content,
					"mentions": []any{map[string]any{"key": "@bot", "id": map[string]any{"open_id": "bot"}}},
				}}})
				out := &wsFrame{Method: frameMethodData, Headers: []frameHeader{{Key: frameHeaderMessageID, Value: kind}}, Payload: raw}
				if err := conn.WriteMessage(websocket.BinaryMessage, out.marshal()); err != nil {
					ackDone <- err
					return
				}
				conn.SetReadDeadline(time.Now().Add(time.Second))
				_, raw, err = conn.ReadMessage()
				if err != nil {
					ackDone <- err
					return
				}
				ack, err := unmarshalFrame(raw)
				if err != nil || ack.headerValue(frameHeaderMessageID) != kind {
					ackDone <- errors.New("incorrect ACK")
					return
				}
			}
			ackDone <- nil
		case "/open-apis/auth/v3/tenant_access_token/internal":
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/chats/chat":
			json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"name": "group"}})
		case "/open-apis/im/v1/messages/post/resources/image-1":
			close(started)
			select {
			case <-release:
				w.Write([]byte("image bytes"))
			case <-req.Context().Done():
			}
		default:
			t.Errorf("unexpected path %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer api.Close()
	defer close(release)
	store := &uvim.ResourceStore{Dir: t.TempDir()}
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BotOpenID: "bot", BaseURL: api.URL, CallbackBaseURL: api.URL, ResourceStore: store})
	if err != nil {
		t.Fatal(err)
	}
	log, err := uvim.NewEventLog(t.TempDir() + "/events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	hub := server.NewHub(uvim.NewProviderRegistry(provider), log, store)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- provider.Run(ctx, hub) }()
	if err := <-ackDone; err != nil {
		t.Fatalf("ACK blocked by download: %v", err)
	}
	release <- struct{}{}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("TCP disconnect error missing")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not drain")
	}
	events, err := log.ReadAfter(t.Context(), 0)
	if err != nil || len(events) != 2 || events[0].Message.ID != "post" || events[1].Message.ID != "text" {
		t.Fatalf("events=%+v err=%v", events, err)
	}
	ref := events[0].Message.Resources[0]
	file, _, err := store.Open(ref.InternalURL)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil || string(data) != "image bytes" || ref.Error != "" {
		t.Fatalf("resource=%+v data=%q err=%v", ref, data, err)
	}
	if len(events[0].Message.Elements) != 2 || events[0].Message.Elements[1].Resource == nil || events[0].Message.Elements[1].Resource.ID != ref.ID || events[0].Message.Elements[1].Resource.InternalURL != ref.InternalURL {
		t.Fatalf("ordinary resource lost its element relation: %+v", events[0].Message.Elements)
	}
}

func TestChunkAssemblerWithoutCountOrDefaultExpiry(t *testing.T) {
	now := time.Now()
	assembler := newChunkAssembler(0, func() time.Time { return now })
	// A declaration alone must not allocate an array proportional to sum.
	assembler.admit("sparse", int(^uint(0)>>1), 0, []byte("x"))
	for seq := 256; seq >= 0; seq-- {
		if seq == 0 {
			now = now.Add(time.Hour)
		}
		data, complete := assembler.admit("message", 257, seq, []byte{byte(seq)})
		if seq != 0 && complete {
			t.Fatal("completed before all chunks arrived")
		}
		if seq == 0 {
			if !complete || len(data) != 257 {
				t.Fatalf("complete=%v length=%d", complete, len(data))
			}
			for i, b := range data {
				if b != byte(i) {
					t.Fatalf("chunk %d = %d", i, b)
				}
			}
		}
	}
	assembler.admit("empty", 2, 0, nil)
	assembler.admit("empty", 2, 0, nil)
	if _, complete := assembler.admit("empty", 3, 2, nil); complete {
		t.Fatal("accepted inconsistent sum")
	}
	if _, complete := assembler.admit("empty", 2, 1, nil); !complete {
		t.Fatal("empty chunks never completed")
	}
}

func TestDecodePayloadPostResources(t *testing.T) {
	for _, chatType := range []string{"p2p", "group"} {
		t.Run(chatType, func(t *testing.T) {
			content := `{"title":"Review","content":[[{"tag":"text","text":"flattened text"},{"tag":"img","image_key":"legacy-only"},{"tag":"img","image_key":"image-1"}]],"content_v2":[[{"tag":"md","text":"| A | B |\n|---|---|\n| 1 | 2 |"}],[{"tag":"img","image_key":"image-1"},{"tag":"media","file_key":"video-1","image_key":"preview-1"}]],"files":[{"file_key":"mobile-file","file_name":"attachment.dat","is_folder":false},{"file_key":"folder-1","file_name":"Reports","is_folder":true}]}`
			payload, err := json.Marshal(map[string]any{
				"header": map[string]any{"event_type": "im.message.receive_v1", "event_id": "event-1"},
				"event": map[string]any{"message": map[string]any{
					"message_id": "message-1", "chat_id": "chat-1", "chat_type": chatType,
					"message_type": "post", "content": content,
					"mentions": []any{map[string]any{"key": "@_user_1", "id": map[string]any{"open_id": "bot"}}},
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			event, ok, err := DecodePayload(payload, DecoderConfig{Connector: "main", BotOpenID: "bot"})
			if err != nil || !ok || !event.Addressed || len(event.Message.Resources) != 4 {
				t.Fatalf("ok=%t err=%v event=%+v", ok, err, event)
			}
			if !strings.Contains(event.Message.Text, "| A | B |\n|---|---|\n| 1 | 2 |") || strings.Contains(event.Message.Text, "flattened text") {
				t.Fatalf("expected intact v2 Markdown in post: %q", event.Message.Text)
			}
			folderHint := `[Folder attachment name="Reports": request a ZIP archive or individual files; its contents were not retrieved.]`
			if !strings.HasSuffix(event.Message.Text, "\n"+folderHint) || event.Message.Elements[0].Text != event.Message.Text {
				t.Fatalf("expected the folder guidance in post text and its text element: %q", event.Message.Text)
			}
			for i, want := range []uvim.ResourceRef{{Kind: "image", Key: "legacy-only"}, {Kind: "image", Key: "image-1"}, {Kind: "video", Key: "video-1"}, {Kind: "file", Key: "mobile-file", Name: "attachment.dat"}} {
				ref := event.Message.Resources[i]
				if ref.ID == "" || ref.Kind != want.Kind || ref.Key != want.Key || ref.Name != want.Name || ref.Metadata["message_id"] != "message-1" || ref.Provider != "lark" || ref.Connector != "main" {
					t.Fatalf("resource %d = %+v", i, ref)
				}
				leaf := event.Message.Elements[i+1]
				if leaf.Resource == nil || leaf.Resource.ID != ref.ID {
					t.Fatalf("resource %d did not keep an element relation: %+v", i, leaf)
				}
			}
			ambient, _, err := DecodePayload(payload, DecoderConfig{Connector: "main", BotOpenID: "another-bot"})
			if err != nil || ambient.Addressed != (chatType == "p2p") || len(ambient.Message.Resources) != 4 {
				t.Fatalf("ambient addressed=%t resources=%d err=%v", ambient.Addressed, len(ambient.Message.Resources), err)
			}
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case "/open-apis/im/v1/messages/message-1/resources/legacy-only", "/open-apis/im/v1/messages/message-1/resources/image-1", "/open-apis/im/v1/messages/message-1/resources/video-1", "/open-apis/im/v1/messages/message-1/resources/mobile-file":
					wantType := "file"
					if strings.HasSuffix(req.URL.Path, "/legacy-only") || strings.HasSuffix(req.URL.Path, "/image-1") {
						wantType = "image"
					}
					if req.URL.Query().Get("type") != wantType || req.Header.Get("Authorization") != "Bearer token" {
						t.Errorf("download query=%v authorization=%q", req.URL.Query(), req.Header.Get("Authorization"))
					}
					_, _ = w.Write([]byte("resource bytes"))
				default:
					t.Errorf("unexpected download path %q", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer api.Close()
			store := &uvim.ResourceStore{Dir: t.TempDir()}
			p, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: api.URL, ResourceStore: store})
			if err != nil {
				t.Fatal(err)
			}
			for _, ref := range event.Message.Resources {
				downloaded, err := p.Download(context.Background(), uvim.ResourceDownloadRequest{Resource: ref, Event: event, Message: event.Message})
				if err != nil {
					t.Fatal(err)
				}
				file, _, err := store.Open(downloaded.InternalURL)
				if err != nil {
					t.Fatal(err)
				}
				data, err := io.ReadAll(file)
				file.Close()
				if err != nil || string(data) != "resource bytes" {
					t.Fatalf("downloaded=%q err=%v", data, err)
				}
			}
		})
	}
}

func TestDecodePayloadPreservesNativeThreadID(t *testing.T) {
	payload := []byte(`{
		"header":{"event_id":"evt-thread","event_type":"im.message.receive_v1"},
		"event":{"sender":{"sender_id":{"open_id":"ou-sender"}},"message":{
			"message_id":"om-thread-message","chat_id":"oc-group","chat_type":"group",
			"thread_id":"omt-topic","message_type":"text","content":"{\"text\":\"@bot summarize\"}",
			"mentions":[{"key":"@bot","id":{"open_id":"ou-bot"}}],"create_time":"1700000000000"
		}}
	}`)

	event, ok, err := DecodePayload(payload, DecoderConfig{Connector: "main", BotOpenID: "ou-bot"})
	if err != nil || !ok {
		t.Fatalf("ok=%t err=%v", ok, err)
	}
	if event.Referrer.ThreadID != "omt-topic" {
		t.Fatalf("thread_id=%q, want native thread", event.Referrer.ThreadID)
	}
}

func TestDecodePayloadTextMention(t *testing.T) {
	event := map[string]any{
		"schema": "2.0",
		"header": map[string]any{
			"event_id":   "evt-1",
			"event_type": "im.message.receive_v1",
			"app_id":     "app",
		},
		"event": map[string]any{
			"sender": map[string]any{
				"sender_id": map[string]any{"open_id": "ou_sender"},
			},
			"message": map[string]any{
				"message_id":   "om_msg",
				"parent_id":    "om_parent",
				"root_id":      "om_root",
				"chat_id":      "oc_chat",
				"chat_type":    "group",
				"message_type": "text",
				"content":      `{"text":"@_user_1 帮我看一下  \n"}`,
				"mentions": []any{
					map[string]any{
						"key":  "@_user_1",
						"name": "Bot",
						"id":   map[string]any{"open_id": "ou_bot"},
					},
				},
				"create_time": "1700000000000",
			},
		},
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := DecodePayload(raw, DecoderConfig{BotOpenID: "ou_bot", Connector: "main"})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("ok = false")
	}
	if got.Provider != "lark" || got.Connector != "main" || got.Message.ID != "om_msg" {
		t.Fatalf("event = %+v", got)
	}
	if got.Channel.Type != uvim.ChannelGroup {
		t.Fatalf("channel = %+v", got.Channel)
	}
	if got.Message.Text != "帮我看一下  \n" {
		t.Fatalf("text = %q", got.Message.Text)
	}
	if got.BotMentionPrefix == nil || !*got.BotMentionPrefix {
		t.Fatalf("BotMentionPrefix = %v, want true", got.BotMentionPrefix)
	}
	if got.Referrer.MessageID != "om_msg" || got.Referrer.ParentMessageID != "om_parent" || got.Referrer.RootMessageID != "om_root" {
		t.Fatalf("referrer = %+v", got.Referrer)
	}
}

func TestDecodePayloadPostKeepsBotMentionPrefixUnproven(t *testing.T) {
	content := `{"content":[[{"tag":"at","user_name":"_user_1","user_id":"ou_other"},{"tag":"at","user_name":"Jarvis","user_id":"ou_bot"},{"tag":"text","text":" continue"}]]}`
	payload, err := json.Marshal(map[string]any{
		"header": map[string]any{"event_type": "im.message.receive_v1"},
		"event": map[string]any{"message": map[string]any{
			"message_id": "om_post", "chat_id": "oc_chat", "chat_type": "group", "message_type": "post", "content": content,
			"mentions": []any{map[string]any{"key": "@_user_1", "name": "Jarvis", "id": map[string]any{"open_id": "ou_bot"}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	event, ok, err := DecodePayload(payload, DecoderConfig{BotOpenID: "ou_bot"})
	if err != nil || !ok {
		t.Fatalf("DecodePayload() ok=%v err=%v", ok, err)
	}
	if !event.Addressed {
		t.Fatal("Addressed = false")
	}
	if event.BotMentionPrefix == nil || *event.BotMentionPrefix {
		t.Fatalf("BotMentionPrefix = %v for flattened post text %q, want explicit false", event.BotMentionPrefix, event.Message.Text)
	}
}

func TestDecodePayloadBotMentionPrefixRequiresLeadingOwnNativeMention(t *testing.T) {
	decode := func(t *testing.T, text string, mentions []any) uvim.Event {
		t.Helper()
		content, err := json.Marshal(map[string]string{"text": text})
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(map[string]any{
			"header": map[string]any{"event_type": "im.message.receive_v1"},
			"event": map[string]any{"message": map[string]any{
				"message_id": "om_msg", "chat_id": "oc_chat", "chat_type": "group", "message_type": "text", "content": string(content), "mentions": mentions,
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		event, ok, err := DecodePayload(raw, DecoderConfig{BotOpenID: "ou_bot"})
		if err != nil || !ok {
			t.Fatalf("DecodePayload() ok=%v err=%v", ok, err)
		}
		return event
	}
	bot := func(key string) any {
		return map[string]any{"key": key, "name": "Jarvis", "id": map[string]any{"open_id": "ou_bot"}}
	}
	other := func(key, name string) any {
		return map[string]any{"key": key, "name": name, "id": map[string]any{"open_id": "ou_other"}}
	}
	boolRef := func(value bool) *bool { return &value }
	for _, tt := range []struct {
		name     string
		text     string
		mentions []any
		want     *bool
	}{
		{name: "leading own mention", text: "@_bot continue", mentions: []any{bot("@_bot")}, want: boolRef(true)},
		{name: "leading whitespace then own mention", text: "\t @_bot continue", mentions: []any{bot("@_bot")}, want: boolRef(true)},
		{name: "own mention in middle remains absent", text: "continue @_bot", mentions: []any{bot("@_bot")}},
		{name: "foreign leading display name stays explicitly false", text: "@_other @_bot continue", mentions: []any{other("@_other", "Jarvis"), bot("@_bot")}, want: boolRef(false)},
		{name: "literal display text without native prefix remains absent", text: "@Jarvis continue"},
		{name: "longest native token wins", text: "@_user_10 continue", mentions: []any{bot("@_user_1"), other("@_user_10", "Someone")}, want: boolRef(false)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			event := decode(t, tt.text, tt.mentions)
			if tt.want == nil {
				if event.BotMentionPrefix != nil {
					t.Fatalf("BotMentionPrefix = %v, want nil", *event.BotMentionPrefix)
				}
			} else if event.BotMentionPrefix == nil || *event.BotMentionPrefix != *tt.want {
				t.Fatalf("BotMentionPrefix = %v, want %v", event.BotMentionPrefix, *tt.want)
			}
		})
	}
}

func TestEnrichEventDisplayNamesUsesLarkAPIsAndCache(t *testing.T) {
	var tokenRequests, chatRequests, userRequests int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			tokenRequests++
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/chats/oc_chat":
			chatRequests++
			if req.Header.Get("Authorization") != "Bearer token" {
				t.Errorf("authorization = %q", req.Header.Get("Authorization"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"name": "研发群"}})
		case "/open-apis/contact/v3/users/ou_sender":
			userRequests++
			if req.URL.Query().Get("user_id_type") != "open_id" {
				t.Errorf("user_id_type = %q", req.URL.Query().Get("user_id_type"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"user": map[string]any{"name": "张三", "open_id": "ou_sender", "user_id": "staff", "union_id": "union"}}})
		default:
			t.Errorf("unexpected path %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		event := uvim.Event{Channel: uvim.Channel{ID: "oc_chat", Type: uvim.ChannelGroup}, User: uvim.User{ID: "ou_sender"}}
		provider.enrichEventDisplayNames(context.Background(), &event)
		if event.Channel.Name != "研发群" || event.User.DisplayName != "张三" {
			t.Fatalf("event = %+v", event)
		}
		want := []uvim.UserIdentity{{Type: "lark.open_id", ID: "ou_sender", Scope: "app", Source: uvim.IdentitySourceLookup}, {Type: "lark.user_id", ID: "staff", Source: uvim.IdentitySourceLookup}, {Type: "lark.union_id", ID: "union", Source: uvim.IdentitySourceLookup}}
		if !reflect.DeepEqual(event.User.Identities, want) {
			t.Fatalf("profile/cache identities=%+v", event.User.Identities)
		}
		event.User.Identities[0].ID = "caller-mutation"
	}
	direct := uvim.Event{Channel: uvim.Channel{ID: "oc_direct", Type: uvim.ChannelDirect}, User: uvim.User{ID: "ou_sender"}}
	provider.enrichEventDisplayNames(context.Background(), &direct)
	direct = direct.Sanitized()
	if direct.Channel.Name != "张三" || direct.User.DisplayName != "张三" {
		t.Fatalf("direct event = %+v", direct)
	}
	if tokenRequests != 1 || chatRequests != 1 || userRequests != 1 {
		t.Fatalf("requests token=%d chat=%d user=%d", tokenRequests, chatRequests, userRequests)
	}
}

func TestDecodePayloadPreservesIdentityNamespacesAndScopes(t *testing.T) {
	raw := []byte(`{"header":{"event_id":"evt","event_type":"im.message.receive_v1","app_id":"app","tenant_key":"tenant"},"event":{"sender":{"sender_type":"user","sender_id":{"open_id":"open","user_id":"staff","union_id":"union"}},"message":{"message_id":"m","chat_id":"chat","chat_type":"p2p","message_type":"text","content":"{\"text\":\"hi\"}"}}}`)
	want := []uvim.UserIdentity{{Type: "lark.open_id", ID: "open", Scope: "app", Source: uvim.IdentitySourceCallback}, {Type: "lark.user_id", ID: "staff", Scope: "tenant", Source: uvim.IdentitySourceCallback}, {Type: "lark.union_id", ID: "union", Source: uvim.IdentitySourceCallback}}
	for _, tt := range []struct{ senderType, kind string }{{"user", ""}, {"bot", uvim.UserKindBot}} {
		t.Run(tt.senderType, func(t *testing.T) {
			payload := bytes.Replace(raw, []byte(`"sender_type":"user"`), []byte(`"sender_type":"`+tt.senderType+`"`), 1)
			event, ok, err := DecodePayload(payload, DecoderConfig{Connector: "main"})
			if err != nil || !ok {
				t.Fatalf("decode ok=%v err=%v", ok, err)
			}
			if event.User.ID != "open" || event.User.Kind != tt.kind || !reflect.DeepEqual(event.User.Identities, want) || event.Referrer.Target.ID != "chat" {
				t.Fatalf("event user=%+v target=%+v, want kind=%q", event.User, event.Referrer.Target, tt.kind)
			}
		})
	}
}

func TestLarkProfileLookupUsesExplicitIDTypeAndIsolatesCache(t *testing.T) {
	requests := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
			return
		}
		idType := req.URL.Query().Get("user_id_type")
		requests[idType]++
		// Identical opaque strings in different namespaces are separate lookups.
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"user": map[string]any{"name": idType, idType: "same", "open_id": "open-" + idType}}})
	}))
	defer server.Close()
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for _, idType := range []string{"user_id", "union_id", "user_id"} {
		event := uvim.Event{User: uvim.User{ID: "same", Identities: []uvim.UserIdentity{{Type: "lark." + idType, ID: "same", Scope: "issuer", Source: uvim.IdentitySourceCallback}}}}
		provider.enrichEventDisplayNames(context.Background(), &event)
		if event.User.DisplayName != idType || event.User.ID != "same" || event.User.Identities[0].Scope != "issuer" || len(event.User.Identities) != 2 {
			t.Fatalf("user=%+v", event.User)
		}
	}
	if requests["user_id"] != 1 || requests["union_id"] != 1 || requests["open_id"] != 0 {
		t.Fatalf("requests=%v", requests)
	}
}

func TestEnrichEventDisplayNamesRetriesAfterLarkLookupFails(t *testing.T) {
	requests := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
			return
		}
		requests[req.URL.Path]++
		if requests[req.URL.Path] == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 999, "msg": "temporary failure"})
			return
		}
		switch req.URL.Path {
		case "/open-apis/im/v1/chats/oc_chat":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"name": "恢复群"}})
		case "/open-apis/contact/v3/users/ou_sender":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"user": map[string]any{"name": "恢复用户"}}})
		default:
			t.Errorf("unexpected path %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	event := uvim.Event{Channel: uvim.Channel{ID: "oc_chat", Type: uvim.ChannelGroup}, User: uvim.User{ID: "ou_sender"}}
	provider.enrichEventDisplayNames(context.Background(), &event)
	if event.Channel.ID != "oc_chat" || event.User.ID != "ou_sender" || event.Channel.Name != "" || event.User.DisplayName != "" {
		t.Fatalf("event after temporary failure = %+v", event)
	}
	provider.enrichEventDisplayNames(context.Background(), &event)
	if event.Channel.Name != "恢复群" || event.User.DisplayName != "恢复用户" {
		t.Fatalf("event after recovery = %+v", event)
	}
	for path, count := range requests {
		if count != 2 {
			t.Fatalf("requests[%q] = %d, want 2", path, count)
		}
	}
}

func TestDecodePayloadFileResource(t *testing.T) {
	event := map[string]any{
		"schema": "2.0",
		"header": map[string]any{
			"event_id":   "evt-1",
			"event_type": "im.message.receive_v1",
		},
		"event": map[string]any{
			"sender": map[string]any{
				"sender_id": map[string]any{"open_id": "ou_sender"},
			},
			"message": map[string]any{
				"message_id":   "om_msg",
				"chat_id":      "oc_chat",
				"chat_type":    "p2p",
				"message_type": "file",
				"content":      `{"file_key":"file_v3_abc","file_name":"log.txt"}`,
			},
		},
	}
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := DecodePayload(raw, DecoderConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("ok = false")
	}
	if len(got.Message.Resources) != 1 {
		t.Fatalf("resources = %+v", got.Message.Resources)
	}
	ref := got.Message.Resources[0]
	if ref.Kind != uvim.ElementFile || ref.Key != "file_v3_abc" || ref.Name != "log.txt" {
		t.Fatalf("resource = %+v", ref)
	}
	if ref.Metadata["message_id"] != "om_msg" {
		t.Fatalf("metadata = %+v", ref.Metadata)
	}
}

func TestDecodePayloadCoversAdditionalMessageTypes(t *testing.T) {
	tests := []struct {
		name        string
		messageType string
		content     string
		wantText    string
		wantKind    string
		wantKey     string
	}{
		{name: "sticker", messageType: "sticker", content: `{"file_key":"sticker-1"}`, wantText: "[Sticker]"},
		{name: "interactive", messageType: "interactive", content: `{}`, wantText: "[Interactive card]"},
		{name: "shared chat", messageType: "share_chat", content: `{"chat_id":"chat-1"}`, wantText: "[Shared chat: chat-1]"},
		{name: "shared user", messageType: "share_user", content: `{"user_id":"user-1"}`, wantText: "[Shared user: user-1]"},
		{name: "system", messageType: "system", content: `{}`, wantText: "[System message]"},
		{name: "forwarded", messageType: "merge_forward", content: `{}`, wantText: "[forwarded messages]"},
		{name: "unknown", messageType: "future_type", content: `{}`, wantText: "[Unsupported message: future_type]"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := json.Marshal(map[string]any{
				"header": map[string]any{"event_id": "evt-1", "event_type": "im.message.receive_v1"},
				"event": map[string]any{"message": map[string]any{
					"message_id": "msg-1", "chat_id": "chat-1", "chat_type": "p2p",
					"message_type": tt.messageType, "content": tt.content,
				}},
			})
			if err != nil {
				t.Fatal(err)
			}
			got, ok, err := DecodePayload(raw, DecoderConfig{})
			if err != nil || !ok {
				t.Fatalf("decode ok=%t err=%v", ok, err)
			}
			if got.Message.Text != tt.wantText {
				t.Fatalf("text = %q, want %q", got.Message.Text, tt.wantText)
			}
			if tt.wantKind == "" {
				return
			}
			if len(got.Message.Resources) != 1 || got.Message.Resources[0].Kind != tt.wantKind || got.Message.Resources[0].Key != tt.wantKey {
				t.Fatalf("resources = %+v", got.Message.Resources)
			}
		})
	}
}

func TestFrameRoundTrip(t *testing.T) {
	in := &wsFrame{SeqID: 1, Service: 2, Method: frameMethodData, Headers: []frameHeader{{Key: "message_id", Value: "m1"}}, Payload: []byte("payload")}
	out, err := unmarshalFrame(in.marshal())
	if err != nil {
		t.Fatal(err)
	}
	if out.SeqID != 1 || out.Service != 2 || out.Method != frameMethodData || string(out.Payload) != "payload" {
		t.Fatalf("frame = %+v", out)
	}
	if out.headerValue("message_id") != "m1" {
		t.Fatalf("headers = %+v", out.Headers)
	}
}

func TestSendResourceUploadsThenReplies(t *testing.T) {
	const title = "企业 AI 工作产品｜Jarvis 有何不同"
	for _, tc := range []struct {
		name, fileName, mimeType, text, suffix string
	}{
		{"existing suffix", title + ".pdf", "text/plain", "", ".pdf"},
		{"inferred suffix with caption", title, "application/pdf", "file summary", ".pdf"},
		{"unknown MIME with caption", title, "", "file summary", ".bin"},
		{"trailing dot", title + ".", "application/pdf", "", ".pdf"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := tc.text
			store := &uvim.ResourceStore{Dir: t.TempDir()}
			ref, err := store.Save(context.Background(), bytes.NewBufferString("report"), uvim.ResourceRef{Kind: uvim.ElementFile, Name: tc.fileName, MIME: tc.mimeType})
			if err != nil {
				t.Fatal(err)
			}
			var sentBody map[string]any
			var operations []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case "/open-apis/im/v1/files":
					http.Redirect(w, req, "/native-upload", http.StatusTemporaryRedirect)
				case "/native-upload":
					operations = append(operations, "upload")
					if err := req.ParseMultipartForm(1 << 20); err != nil {
						t.Error(err)
					}
					if got := req.FormValue("file_name"); got != title+tc.suffix {
						t.Errorf("file_name = %q, want %q", got, title+tc.suffix)
						http.Error(w, "invalid file_name", http.StatusBadRequest)
						return
					}
					file, header, err := req.FormFile("file")
					if err != nil {
						t.Error(err)
					} else {
						defer file.Close()
						var data bytes.Buffer
						_, _ = data.ReadFrom(file)
						if header.Filename != title+tc.suffix || data.String() != "report" || req.FormValue("file_type") != "stream" {
							t.Errorf("upload filename=%q data=%q type=%q", header.Filename, data.String(), req.FormValue("file_type"))
						}
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"file_key": "file-1"}})
				case "/open-apis/im/v1/messages/om_in/reply":
					if err := json.NewDecoder(req.Body).Decode(&sentBody); err != nil {
						t.Error(err)
					}
					operations = append(operations, sentBody["msg_type"].(string))
					if sentBody["msg_type"] == "text" {
						var content map[string]string
						if err := json.Unmarshal([]byte(sentBody["content"].(string)), &content); err != nil {
							t.Error(err)
						}
						if content["text"] != "file summary" {
							t.Errorf("text content = %v", content)
						}
						_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"message_id": "om_text"}})
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"message_id": "om_out"}})
				default:
					t.Errorf("unexpected path %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL, ResourceStore: store})
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Send(context.Background(), uvim.OutboundMessage{Text: text, Resources: []uvim.ResourceRef{ref}, Referrer: uvim.Referrer{MessageID: "om_in"}})
			if err != nil {
				t.Fatal(err)
			}
			wantOperations := []string{"upload", "file"}
			if text != "" {
				wantOperations = []string{"text", "upload", "file"}
				if !reflect.DeepEqual(result.MessageIDs, []string{"om_text", "om_out"}) {
					t.Errorf("message IDs = %v", result.MessageIDs)
				}
			}
			if !reflect.DeepEqual(operations, wantOperations) {
				t.Errorf("operations = %v, want %v", operations, wantOperations)
			}
			if result.MessageID != "om_out" || sentBody["msg_type"] != uvim.ElementFile {
				t.Fatalf("result=%+v body=%+v", result, sentBody)
			}
			var content map[string]string
			if err := json.Unmarshal([]byte(sentBody["content"].(string)), &content); err != nil {
				t.Fatal(err)
			}
			if content["file_key"] != "file-1" || len(content) != 1 {
				t.Fatalf("content = %+v", content)
			}
		})
	}
}

func TestLargeResourceReachesProviderSizePolicy(t *testing.T) {
	store := &uvim.ResourceStore{Dir: t.TempDir()}
	data := bytes.Repeat([]byte("x"), 30*1024*1024+1)
	ref, err := store.Save(context.Background(), bytes.NewReader(data), uvim.ResourceRef{Kind: uvim.ElementFile, Name: "large.bin"})
	if err != nil {
		t.Fatal(err)
	}
	uploaded := int64(0)
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
			return
		}
		if req.URL.Path != "/open-apis/im/v1/files" {
			t.Errorf("unexpected path %q", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		reader, err := req.MultipartReader()
		if err != nil {
			t.Error(err)
			return
		}
		for {
			part, err := reader.NextPart()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Error(err)
				return
			}
			if part.FormName() == "file" {
				uploaded, err = io.Copy(io.Discard, part)
				if err != nil {
					t.Error(err)
				}
			}
			part.Close()
		}
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	}))
	defer api.Close()
	p, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: api.URL, ResourceStore: store})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Send(context.Background(), uvim.OutboundMessage{ChannelID: "chat", Resources: []uvim.ResourceRef{ref}})
	failure, ok := uvim.ProviderSendFailure(err)
	if uploaded != int64(len(data)) || !ok || failure.Category != uvim.SendFailurePayloadTooLarge || failure.HTTPStatus != http.StatusRequestEntityTooLarge {
		t.Fatalf("uploaded=%d failure=%+v err=%v", uploaded, failure, err)
	}
}

func TestSendResourceMarksMissingUploadKeyForPrivateLogs(t *testing.T) {
	store := &uvim.ResourceStore{Dir: t.TempDir()}
	ref, err := store.Save(context.Background(), bytes.NewBufferString("report"), uvim.ResourceRef{Kind: uvim.ElementFile, Name: "report.txt", MIME: "text/plain"})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/files":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{}})
		default:
			t.Errorf("unexpected path %s", req.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL, ResourceStore: store})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.Send(context.Background(), uvim.OutboundMessage{Resources: []uvim.ResourceRef{ref}, Referrer: uvim.Referrer{MessageID: "om_in"}})
	if err == nil {
		t.Fatal("Send() error = nil")
	}
	if got := uvim.ProviderSendErrorLogDetail(err); got != "lark upload: response key missing" {
		t.Fatalf("private log detail = %q", got)
	}
	if got := uvim.ProviderSendErrorDetail(err); got != "" {
		t.Fatalf("public detail = %q", got)
	}
}

func TestSendImageUsesImageUpload(t *testing.T) {
	store := &uvim.ResourceStore{Dir: t.TempDir()}
	ref, err := store.Save(context.Background(), bytes.NewReader([]byte("png")), uvim.ResourceRef{Kind: uvim.ElementImage, Name: "chart.png", MIME: "image/png"})
	if err != nil {
		t.Fatal(err)
	}
	var sentType string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/images":
			if err := req.ParseMultipartForm(1 << 20); err != nil {
				t.Error(err)
			}
			if req.FormValue("image_type") != "message" {
				t.Errorf("image_type = %q", req.FormValue("image_type"))
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"image_key": "img-1"}})
		case "/open-apis/im/v1/messages":
			var body map[string]any
			_ = json.NewDecoder(req.Body).Decode(&body)
			sentType, _ = body["msg_type"].(string)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"message_id": "om_out"}})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL, ResourceStore: store})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.Send(context.Background(), uvim.OutboundMessage{ChannelID: "oc_chat", Resources: []uvim.ResourceRef{ref}})
	if err != nil {
		t.Fatal(err)
	}
	if sentType != uvim.ElementImage {
		t.Fatalf("msg_type = %q", sentType)
	}
}

func TestSendTextRoutesRecipientsAndReplies(t *testing.T) {
	for _, tt := range []struct {
		name                    string
		message                 uvim.OutboundMessage
		path, idType, recipient string
		text                    string
	}{
		{"user open id", uvim.OutboundMessage{Target: &uvim.OutboundTarget{ID: "ou_user", Kind: uvim.TargetUser}}, "/open-apis/im/v1/messages", "open_id", "ou_user", ""},
		{"conversation", uvim.OutboundMessage{Target: &uvim.OutboundTarget{ID: "oc_chat", Kind: uvim.TargetConversation}}, "/open-apis/im/v1/messages", "chat_id", "oc_chat", ""},
		{"legacy direct channel", uvim.OutboundMessage{ChannelID: "oc_chat", ChannelType: uvim.ChannelDirect}, "/open-apis/im/v1/messages", "chat_id", "oc_chat", ""},
		{"reply", uvim.OutboundMessage{Referrer: uvim.Referrer{MessageID: "om_original"}}, "/open-apis/im/v1/messages/om_original/reply", "", "", ""},
		{"preserve outer whitespace", uvim.OutboundMessage{ChannelID: "oc_chat"}, "/open-apis/im/v1/messages", "chat_id", "oc_chat", "    first\n    second\n"},
		{"20 KiB text", uvim.OutboundMessage{ChannelID: "oc_chat"}, "/open-apis/im/v1/messages", "chat_id", "oc_chat", strings.Repeat("x", 20*1024)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			text := tt.text
			if text == "" {
				text = "# 结论\n**完成**"
			}
			var sends int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != http.MethodPost {
					t.Errorf("method = %s", req.Method)
				}
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					var credentials map[string]string
					if err := json.NewDecoder(req.Body).Decode(&credentials); err != nil {
						t.Error(err)
					}
					if credentials["app_id"] != "app" || credentials["app_secret"] != "secret" {
						t.Errorf("credentials = %v", credentials)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case tt.path:
					sends++
					if req.Header.Get("Authorization") != "Bearer token" || req.URL.Query().Get("receive_id_type") != tt.idType {
						t.Errorf("auth/query = %v %s", req.Header, req.URL.RawQuery)
					}
					var body map[string]string
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					if body["msg_type"] != "text" || body["receive_id"] != tt.recipient {
						t.Errorf("body = %v", body)
					}
					var content map[string]string
					if err := json.Unmarshal([]byte(body["content"]), &content); err != nil {
						t.Error(err)
					}
					if content["text"] != text {
						t.Errorf("content = %v", content)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"message_id": "om_sent"}})
				default:
					t.Errorf("unexpected path %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			tt.message.Text = text
			result, err := provider.Send(t.Context(), tt.message)
			if err != nil {
				t.Fatal(err)
			}
			if sends != 1 || result.MessageID != "om_sent" || result.Provider != "lark" || result.Time.IsZero() {
				t.Fatalf("sends=%d result=%+v", sends, result)
			}
		})
	}
}

func TestSendPublicationLocatorIsBestEffortAndOptIn(t *testing.T) {
	for _, tt := range []struct {
		name           string
		requestLocator bool
		wantLookups    int
	}{
		{"lookup failure preserves successful send", true, 1},
		{"ordinary send does not perform lookup", false, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var sends, lookups int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case "/open-apis/im/v1/messages":
					sends++
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"message_id": "om_sent"}})
				case "/open-apis/im/v1/messages/om_sent":
					lookups++
					http.Error(w, "lookup unavailable", http.StatusServiceUnavailable)
				default:
					t.Errorf("unexpected route %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Send(t.Context(), uvim.OutboundMessage{
				Target: &uvim.OutboundTarget{ID: "ou_recipient", Kind: uvim.TargetUser}, Text: "notification",
				RequestPublicationLocator: tt.requestLocator,
			})
			if err != nil || result.MessageID != "om_sent" || len(result.Publications) != 0 {
				t.Fatalf("result=%+v err=%v", result, err)
			}
			if sends != 1 || lookups != tt.wantLookups {
				t.Fatalf("sends=%d lookups=%d", sends, lookups)
			}
		})
	}
}

func TestCapabilitiesAdvertiseNativeMetadataVersions(t *testing.T) {
	provider, err := New(Config{AppID: "app", AppSecret: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if got := provider.Capabilities().PublicationLocatorVersion; got != uvim.PublicationLocatorVersionV1 {
		t.Fatalf("publication locator capability = %q", got)
	}
	if got := provider.Capabilities().ConversationWindowVersion; got != uvim.ConversationWindowVersionV1 {
		t.Fatalf("conversation window capability = %q", got)
	}
}

func TestSendPublicationLocatorRequiresVerifiedNativeMessage(t *testing.T) {
	base := func() map[string]any {
		return map[string]any{
			"message_id": "om_sent", "chat_id": "oc_verified", "msg_type": "text",
			"sender": map[string]string{"id": "app", "id_type": "app_id", "sender_type": "app"},
		}
	}
	for _, tt := range []struct {
		name string
		item map[string]any
	}{
		{"exact message is absent", func() map[string]any { item := base(); item["message_id"] = "om_other"; return item }()},
		{"deleted message", func() map[string]any { item := base(); item["deleted"] = true; return item }()},
		{"foreign app", func() map[string]any {
			item := base()
			item["sender"] = map[string]string{"id": "other", "id_type": "app_id", "sender_type": "app"}
			return item
		}()},
		{"missing conversation", func() map[string]any { item := base(); item["chat_id"] = ""; return item }()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var sends, lookups int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case "/open-apis/im/v1/messages":
					sends++
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"message_id": "om_sent"}})
				case "/open-apis/im/v1/messages/om_sent":
					lookups++
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": []map[string]any{tt.item}}})
				default:
					t.Errorf("unexpected route %s", req.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Send(t.Context(), uvim.OutboundMessage{
				Target: &uvim.OutboundTarget{ID: "ou_recipient", Kind: uvim.TargetUser}, Text: "notification", RequestPublicationLocator: true,
			})
			if err != nil || result.MessageID != "om_sent" || len(result.Publications) != 0 || sends != 1 || lookups != 1 {
				t.Fatalf("result=%+v err=%v sends=%d lookups=%d", result, err, sends, lookups)
			}
		})
	}
}

func TestSendBusinessFailureExposesOnlyNormalizedFacts(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/messages":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 230020, "msg": "access_token=secret"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.Send(context.Background(), uvim.OutboundMessage{ChannelID: "oc_chat", Text: "hello"})
	if err == nil {
		t.Fatal("Send() error = nil")
	}
	failure, ok := uvim.ProviderSendFailure(err)
	if !ok || failure.Category != uvim.SendFailureProviderRejected || failure.Retryable || failure.DeliveryState != uvim.DeliveryRejected || failure.ProviderCode != "230020" {
		t.Fatalf("failure = %+v, ok=%v", failure, ok)
	}
	if got := uvim.ProviderSendErrorDetail(err); got != "" {
		t.Fatalf("public detail leaked provider message: %q", got)
	}
	if got := uvim.ProviderSendErrorLogDetail(err); got != "provider rejected request: code 230020" {
		t.Fatalf("private log detail = %q", got)
	}
}

func TestUpdateChecksNativeMessageOwnerAndConversation(t *testing.T) {
	for _, tc := range []struct {
		name             string
		change           func(*messageIdentity, *uvim.MessageUpdate)
		wantGET, wantPUT int
	}{
		{"conversation", nil, 1, 1},
		{"reference proof", func(_ *messageIdentity, m *uvim.MessageUpdate) {
			m.Target = nil
			m.Referrer = uvim.Referrer{MessageID: "om_in"}
		}, 2, 1},
		{"foreign app", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.Sender.ID = "other-app" }, 1, 0},
		{"user sender", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.Sender.Type = "user" }, 1, 0},
		{"wrong sender namespace", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.Sender.Kind = "open_id" }, 1, 0},
		{"wrong chat", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.ChatID = "oc_other" }, 1, 0},
		{"wrong thread", func(i *messageIdentity, m *uvim.MessageUpdate) {
			i.ThreadID = "thread-other"
			m.Referrer.ThreadID = "thread-expected"
		}, 1, 0},
		{"wrong message", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.ID = "om_other" }, 1, 0},
		{"deleted", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.Deleted = true }, 1, 0},
		{"nontext", func(i *messageIdentity, _ *uvim.MessageUpdate) { i.Type = "file" }, 1, 0},
		{"conflicting chat proof", func(_ *messageIdentity, m *uvim.MessageUpdate) { m.Referrer.ChannelID = "oc_other" }, 0, 0},
		{"shadowed referrer target", func(_ *messageIdentity, m *uvim.MessageUpdate) {
			m.Referrer.Target = &uvim.OutboundTarget{ID: "oc_other", Kind: uvim.TargetConversation}
		}, 0, 0},
		{"wrong connector", func(_ *messageIdentity, m *uvim.MessageUpdate) { m.Connector = "other" }, 0, 0},
		{"user target is not chat proof", func(_ *messageIdentity, m *uvim.MessageUpdate) {
			m.Target = &uvim.OutboundTarget{ID: "ou_user", Kind: uvim.TargetUser}
		}, 0, 0},
		{"20 KiB text", func(_ *messageIdentity, m *uvim.MessageUpdate) { m.Text = strings.Repeat("\\\"\nx", 5*1024) }, 1, 1},
		{"resource update", func(_ *messageIdentity, m *uvim.MessageUpdate) {
			m.Resources = []uvim.ResourceRef{{Kind: uvim.ElementFile}}
		}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := messageIdentity{ID: "om_out", ChatID: "oc_expected", Type: "text"}
			message.Sender.ID, message.Sender.Kind, message.Sender.Type = "app", "app_id", "app"
			update := uvim.MessageUpdate{OutboundMessage: uvim.OutboundMessage{Provider: "lark", Connector: "main", Target: &uvim.OutboundTarget{ID: "oc_expected", Kind: uvim.TargetConversation}, Text: "# 更新\n完整正文"}, MessageID: "om_out"}
			if tc.change != nil {
				tc.change(&message, &update)
			}
			gets, puts := 0, 0
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
					json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
					return
				}
				if req.Header.Get("Authorization") != "Bearer token" {
					t.Errorf("authorization = %q", req.Header.Get("Authorization"))
				}
				switch req.Method {
				case http.MethodGet:
					gets++
					item := message
					if req.URL.Path == "/open-apis/im/v1/messages/om_in" {
						item.ID, item.ChatID = "om_in", "oc_expected"
					} else if req.URL.Path != "/open-apis/im/v1/messages/om_out" {
						t.Errorf("GET path = %s", req.URL.Path)
					}
					json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": []messageIdentity{item}}})
				case http.MethodPut:
					puts++
					var body map[string]string
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					var content map[string]string
					if err := json.Unmarshal([]byte(body["content"]), &content); err != nil {
						t.Error(err)
					}
					if req.URL.Path != "/open-apis/im/v1/messages/om_out" || body["msg_type"] != "text" || content["text"] != update.Text || !strings.HasPrefix(req.Header.Get("Content-Type"), "application/json") {
						t.Errorf("PUT = %s %v %v", req.URL.Path, body, content)
					}
					json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"message_id": "om_out"}})
				default:
					t.Errorf("unexpected method %s", req.Method)
					w.WriteHeader(400)
				}
			}))
			defer api.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", ConnectorID: "main", BaseURL: api.URL})
			if err != nil {
				t.Fatal(err)
			}
			result, err := provider.Update(t.Context(), update)
			if gets != tc.wantGET || puts != tc.wantPUT {
				t.Fatalf("GET=%d PUT=%d err=%v", gets, puts, err)
			}
			if tc.wantPUT == 1 {
				if err != nil || result.MessageID != "om_out" || result.Provider != "lark" || result.Connector != "main" || result.Time.IsZero() {
					t.Fatalf("result=%+v err=%v", result, err)
				}
			} else {
				failure, ok := uvim.ProviderSendFailure(err)
				if !ok || failure.DeliveryState != uvim.DeliveryNotAttempted || result.MessageID != "" {
					t.Fatalf("failure=%+v result=%+v err=%v", failure, result, err)
				}
				if tc.name == "foreign app" && failure.Category != uvim.SendFailurePermission {
					t.Fatalf("foreign app failure=%+v", failure)
				}
			}
		})
	}
}

func TestUpdatePreservesFailureBoundaryAndRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		lookup                bool
		status                int
		body, category, state string
		retry                 bool
	}{
		{"lookup rate limit", true, 429, `{"code":230020,"msg":"token=secret"}`, uvim.SendFailureRateLimited, uvim.DeliveryNotAttempted, true},
		{"update rate limit", false, 429, `{"code":230020,"msg":"token=secret"}`, uvim.SendFailureRateLimited, uvim.DeliveryRejected, true},
		{"update server failure", false, 503, `{"code":500,"msg":"token=secret"}`, uvim.SendFailureProviderUnavailable, uvim.DeliveryUnknown, true},
		{"business rejection", false, 200, `{"code":230001,"msg":"token=secret"}`, uvim.SendFailureProviderRejected, uvim.DeliveryRejected, false},
		{"wrong receipt", false, 200, `{"code":0,"data":{"message_id":"om_foreign"}}`, uvim.SendFailureUnknown, uvim.DeliveryUnknown, false},
		{"missing code", false, 200, `{}`, uvim.SendFailureUnknown, uvim.DeliveryUnknown, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			puts := 0
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal" {
					io.WriteString(w, `{"code":0,"tenant_access_token":"token","expire":3600}`)
					return
				}
				if req.Method == http.MethodGet && !tc.lookup {
					io.WriteString(w, `{"code":0,"data":{"items":[{"message_id":"om_out","chat_id":"oc_chat","msg_type":"text","sender":{"id":"app","id_type":"app_id","sender_type":"app"}}]}}`)
					return
				}
				if req.Method == http.MethodPut {
					puts++
				}
				w.Header().Set("Retry-After", "3")
				w.Header().Set("X-Request-Id", "req-update")
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			defer api.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: api.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, err = provider.Update(t.Context(), uvim.MessageUpdate{OutboundMessage: uvim.OutboundMessage{Provider: "lark", Connector: "lark", ChannelID: "oc_chat", Text: "replacement"}, MessageID: "om_out"})
			failure, ok := uvim.ProviderSendFailure(err)
			if !ok || failure.Category != tc.category || failure.DeliveryState != tc.state || failure.Retryable != tc.retry {
				t.Fatalf("failure=%+v err=%v", failure, err)
			}
			if tc.status != 200 && (failure.HTTPStatus != tc.status || failure.RetryAfterSeconds != 3 || failure.RequestID != "req-update") {
				t.Fatalf("HTTP failure=%+v", failure)
			}
			if tc.lookup && puts != 0 || !tc.lookup && puts != 1 {
				t.Fatalf("PUT count=%d", puts)
			}
			if strings.Contains(uvim.ProviderSendErrorDetail(err), "secret") || strings.Contains(uvim.ProviderSendErrorLogDetail(err), "secret") {
				t.Fatal("provider response leaked")
			}
		})
	}
}

// Explicit live-provider qualification. It uses only HTTP Send/Update/GET and
// never starts Run, so an existing bot WebSocket connection is not replaced.
func TestLiveTextUpdateRoundTrip(t *testing.T) {
	if os.Getenv("UV_LARK_LIVE_UPDATE") != "1" {
		t.Skip("set UV_LARK_LIVE_UPDATE=1 and explicit test-app credentials/chat to qualify native editing")
	}
	appID, secret, chatID := os.Getenv("UV_LARK_APP_ID"), os.Getenv("UV_LARK_APP_SECRET"), os.Getenv("UV_LARK_LIVE_CHAT_ID")
	if appID == "" || secret == "" || chatID == "" {
		t.Fatal("explicit live test app_id, app_secret and chat_id are required")
	}
	provider, err := New(Config{AppID: appID, AppSecret: secret, ConnectorID: os.Getenv("UV_LARK_CONNECTOR_ID"), Region: os.Getenv("UV_LARK_REGION"), BaseURL: os.Getenv("UV_LARK_BASE_URL")})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	marker := "uv-im-connector native update " + time.Now().UTC().Format(time.RFC3339Nano)
	message := uvim.OutboundMessage{Provider: "lark", Connector: provider.ConnectorID(), Target: &uvim.OutboundTarget{ID: chatID, Kind: uvim.TargetConversation}, Text: marker + " initial"}
	created, err := provider.Send(ctx, message)
	if err != nil || created.MessageID == "" {
		t.Fatalf("native create receipt=%+v failure=%s", created, uvim.ProviderSendErrorLogDetail(err))
	}
	t.Logf("native message_id=%s connector=%s", created.MessageID, provider.ConnectorID())
	message.Text = marker + " replacement\n完整正文"
	updated, err := provider.Update(ctx, uvim.MessageUpdate{OutboundMessage: message, MessageID: created.MessageID})
	if err != nil || updated.MessageID != created.MessageID {
		t.Fatalf("native update receipt=%+v failure=%s", updated, uvim.ProviderSendErrorLogDetail(err))
	}
	token, err := provider.tenantAccessToken(ctx)
	if err != nil {
		t.Fatal("native readback authentication failed")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, provider.baseURL()+"/open-apis/im/v1/messages/"+url.PathEscape(created.MessageID), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	raw, err := provider.doJSON(req, "lark live readback")
	if err != nil {
		t.Fatalf("native readback failed: %s", uvim.ProviderSendErrorLogDetail(err))
	}
	var response struct {
		Code int `json:"code"`
		Data struct {
			Items []quotedMessageItem `json:"items"`
		} `json:"data"`
	}
	if json.Unmarshal(raw, &response) != nil || response.Code != 0 || len(response.Data.Items) != 1 {
		t.Fatal("native readback did not return one successful message")
	}
	item := response.Data.Items[0]
	var content struct {
		Text string `json:"text"`
	}
	if json.Unmarshal([]byte(item.Body.Content), &content) != nil || item.ID != created.MessageID || item.ChatID != chatID || item.Type != "text" || content.Text != message.Text {
		t.Fatal("native exact message/chat/text readback mismatch")
	}
}

func TestSendMarksDecodeFailureForPrivateLogs(t *testing.T) {
	for _, tc := range []struct{ name, raw, log string }{
		{"malformed JSON", `{"code":`, "decode lark send response: unexpected end of JSON input"},
		{"missing message receipt", `{"code":0,"data":{}}`, "lark send: response missing message ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.URL.Path {
				case "/open-apis/auth/v3/tenant_access_token/internal":
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
				case "/open-apis/im/v1/messages":
					_, _ = w.Write([]byte(tc.raw))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			_, err = provider.Send(context.Background(), uvim.OutboundMessage{ChannelID: "oc_chat", Text: "hello"})
			if err == nil {
				t.Fatal("Send() error = nil")
			}
			failure, ok := uvim.ProviderSendFailure(err)
			if !ok || failure.DeliveryState != uvim.DeliveryUnknown || failure.Retryable {
				t.Fatalf("unattested failure=%+v", failure)
			}
			if got := uvim.ProviderSendErrorDetail(err); got != "" {
				t.Fatalf("public detail = %q", got)
			}
			if got := uvim.ProviderSendErrorLogDetail(err); got != tc.log {
				t.Fatalf("private log detail = %q", got)
			}
		})
	}
}

func TestSendMarksHTTPFailureForPrivateLogs(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/open-apis/auth/v3/tenant_access_token/internal":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "token", "expire": 3600})
		case "/open-apis/im/v1/messages":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`{"error":"access_token=secret"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	provider, err := New(Config{AppID: "app", AppSecret: "secret", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.Send(context.Background(), uvim.OutboundMessage{ChannelID: "oc_chat", Text: "hello"})
	if err == nil {
		t.Fatal("Send() error = nil")
	}
	if got := uvim.ProviderSendErrorDetail(err); got != "" {
		t.Fatalf("public detail = %q", got)
	}
	if got := uvim.ProviderSendErrorLogDetail(err); got != "lark send: http 502" {
		t.Fatalf("private log detail = %q", got)
	}
}

func TestDoJSONPreservesStatusAndBodyReadCause(t *testing.T) {
	tests := []struct {
		name       string
		statusCode int
		readErr    error
		want       string
	}{
		{
			name:       "bad gateway before unreadable body",
			statusCode: http.StatusBadGateway,
			readErr:    errors.New("access_token=secret"),
			want:       "lark send: http 502",
		},
		{
			name:       "successful status with reset body",
			statusCode: http.StatusOK,
			readErr:    &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
			want:       "lark send: read response: read tcp: connection reset",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			provider, err := New(Config{
				AppID:     "app",
				AppSecret: "secret",
				HTTPClient: &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tt.statusCode,
						Body:       io.NopCloser(errorReader{err: tt.readErr}),
						Header:     make(http.Header),
					}, nil
				})},
			})
			if err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://api.example.test/private?access_token=secret", nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = provider.doJSON(req, "lark send")
			if err == nil {
				t.Fatal("doJSON() error = nil")
			}
			if got := uvim.ProviderSendErrorLogDetail(err); got != tt.want {
				t.Fatalf("private log detail = %q, want %q", got, tt.want)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

func TestProactiveSendRejectsNonOpenIDUserTarget(t *testing.T) {
	provider, err := New(Config{AppID: "app", AppSecret: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = provider.Send(context.Background(), uvim.OutboundMessage{
		Target: &uvim.OutboundTarget{ID: "user_123", Kind: uvim.TargetUser},
		Text:   "hello",
	})
	if err == nil || err.Error() != "lark send: user target id must be an Open ID" {
		t.Fatalf("Send() error = %v", err)
	}
}
