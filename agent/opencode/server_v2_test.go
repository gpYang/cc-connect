package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestOpenCodeV2ServerProtocol(t *testing.T) {
	pw, err := randomServerPassword()
	if err != nil {
		t.Fatal(err)
	}
	var waits, modelChanges atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != opencodeServerUser || password != pw {
			t.Errorf("missing or invalid Basic Auth for %s", r.URL.Path)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		var body map[string]any
		if r.Method != http.MethodGet {
			_ = json.NewDecoder(r.Body).Decode(&body)
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /api/info":
			fmt.Fprint(w, `{"version":"2.4.3"}`)
		case "POST /api/session":
			location, _ := body["location"].(map[string]any)
			if location["directory"] != "/repo" {
				t.Errorf("wrong location: %v", location)
			}
			if rules, ok := body["permissions"].([]any); !ok || len(rules) == 0 || rules[0].(map[string]any)["effect"] == nil {
				t.Errorf("wrong permissions: %v", body["permissions"])
			}
			fmt.Fprint(w, `{"data":{"id":"ses_fixture"}}`)
		case "GET /api/session/ses_fixture":
			if modelChanges.Load() == 0 {
				fmt.Fprint(w, `{"data":{"id":"ses_fixture"}}`)
			} else {
				fmt.Fprint(w, `{"data":{"id":"ses_fixture","model":{"providerID":"demo","id":"test","variant":"high"}}}`)
			}
		case "POST /api/session/ses_fixture/model":
			modelChanges.Add(1)
			model, _ := body["model"].(map[string]any)
			if model["providerID"] != "demo" || model["id"] != "test" || model["variant"] != "high" {
				t.Errorf("wrong model: %v", model)
			}
			w.WriteHeader(http.StatusNoContent)
		case "POST /api/session/ses_fixture/prompt":
			if body["text"] != "hello" || body["delivery"] != "steer" {
				t.Errorf("wrong prompt: %v", body)
			}
			files, _ := body["files"].([]any)
			if len(files) != 1 || files[0].(map[string]any)["uri"] != "data:image/png;base64,YQ==" {
				t.Errorf("wrong files: %v", files)
			}
			fmt.Fprint(w, `{"data":{"id":"msg_fixture"}}`)
		case "POST /api/experimental/session/ses_fixture/wait":
			waits.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case "GET /api/session/active":
			if waits.Load() == 1 {
				fmt.Fprint(w, `{"data":{"ses_fixture":{}}}`)
			} else {
				fmt.Fprint(w, `{"data":{}}`)
			}
		case "GET /api/session/ses_fixture/message":
			if r.URL.Query().Get("order") != "desc" || r.URL.Query().Get("limit") != "200" {
				t.Errorf("wrong history query: %v", r.URL.Query())
			}
			fmt.Fprint(w, `{"data":[{"id":"msg_assistant","type":"assistant","time":{"created":2},"model":{"providerID":"demo","id":"test"},"content":[{"type":"text","text":"answer"}]},{"id":"msg_user","type":"user","time":{"created":1},"text":"hello"}],"cursor":{}}`)
		case "GET /api/event":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
		case "POST /api/session/ses_fixture/interrupt":
			if r.URL.Query().Get("resume") != "false" {
				t.Errorf("interrupt must not resume: %v", r.URL.Query())
			}
			w.WriteHeader(http.StatusNoContent)
		case "POST /api/session/ses_fixture/compact":
			w.WriteHeader(http.StatusNoContent)
		case "PATCH /api/session/ses_fixture":
			if _, ok := body["permissions"].([]any); !ok {
				t.Errorf("wrong permission patch: %v", body)
			}
			w.WriteHeader(http.StatusNoContent)
		case "POST /api/session/ses_fixture/permission/per_fixture/reply":
			if body["decision"] != "once" {
				t.Errorf("wrong permission reply: %v", body)
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer s.Close()
	srv := &opencodeServer{baseURL: s.URL, password: pw}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.detectV2(ctx); err != nil || !srv.v2 {
		t.Fatalf("detect v2 server: v2=%v err=%v", srv.v2, err)
	}
	id, err := srv.createSession(ctx, "/repo", "", "yolo")
	if err != nil || id != "ses_fixture" {
		t.Fatalf("create v2 session: id=%q err=%v", id, err)
	}
	session := &serverSession{}
	parts := []map[string]any{{"type": "text", "text": "hello"}, {"type": "file", "filename": "a.png", "url": "data:image/png;base64,YQ=="}}
	if err := srv.sendV2Message(ctx, id, parts, "", "demo/test#high", session.submitV2Turn); err != nil {
		t.Fatal(err)
	}
	if got := waits.Load(); got != 2 {
		t.Fatalf("wait ended while session was still active: %d calls", got)
	}
	if err := srv.sendV2Message(ctx, id, parts, "", "demo/test#high", session.submitV2Turn); err != nil {
		t.Fatal(err)
	}
	if got := modelChanges.Load(); got != 1 {
		t.Fatalf("reconfigured an unchanged model: %d calls", got)
	}
	if err := srv.updateSessionPermissions(ctx, id, "/repo", yoloPermissionRuleset()); err != nil {
		t.Fatal(err)
	}
	if err := srv.replyPermission(ctx, id, "per_fixture", "once"); err != nil {
		t.Fatal(err)
	}
	msgs, err := srv.listMessages(ctx, id, "/repo")
	if err != nil || len(msgs) != 2 || msgs[0]["info"].(map[string]any)["role"] != "user" || msgs[1]["parts"].([]any)[0].(map[string]any)["text"] != "answer" {
		t.Fatalf("bad normalized history: %v, %v", msgs, err)
	}
	stream, err := srv.events(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if err := srv.abortSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := session.compactV2Turn(ctx, srv, id); err != nil {
		t.Fatal(err)
	}
}

func TestOpenCodeV2HeadlessFormAndCompactionFailure(t *testing.T) {
	var canceled atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/api/session/ses_test/form/form_test" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		canceled.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer h.Close()
	s := &serverSession{
		inner:     &opencodeSession{ctx: context.Background(), events: make(chan core.Event, 2)},
		srv:       &opencodeServer{baseURL: h.URL, v2: true},
		sessionID: "ses_test",
		mode:      "yolo",
	}
	s.turnInFlight.Store(true)
	s.handleServerEvent([]byte(`{"type":"form.created","data":{"form":{"sessionID":"ses_other","id":"form_other"}}}`))
	s.handleServerEvent([]byte(`{"type":"form.created","data":{"form":{"sessionID":"ses_test","id":"form_test"}}}`))
	if got := canceled.Load(); got != 1 {
		t.Fatalf("canceled %d forms, want only the active session's form", got)
	}
	s.handleServerEvent([]byte(`{"type":"session.compaction.failed","data":{"sessionID":"ses_test","error":{"message":"compaction rejected"}}}`))
	events := collectEvents(t, s.Events(), 1, time.Second)
	if events[0].Type != core.EventError || events[0].Error == nil {
		t.Fatalf("compaction failure did not reach the bridge: %+v", events[0])
	}
}

func TestOpenCodeV2ProbeDoesNotMaskAuthenticationFailure(t *testing.T) {
	for _, tc := range []struct {
		name, mediaType, body string
		status                int
		wantErr               bool
	}{
		{"v1 UI fallback", "text/html; charset=utf-8", "<html></html>", http.StatusOK, false},
		{"missing info", "text/plain", "not found", http.StatusNotFound, false},
		{"unauthenticated", "application/json", `{}`, http.StatusUnauthorized, true},
		{"malformed v2 info", "application/json", `{}`, http.StatusOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.mediaType)
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer h.Close()
			srv := &opencodeServer{baseURL: h.URL}
			if err := srv.detectV2(t.Context()); (err != nil) != tc.wantErr || srv.v2 {
				t.Fatalf("v2=%v err=%v want error=%v", srv.v2, err, tc.wantErr)
			}
		})
	}
}

func TestOpenCodeV2RecoversWhenTerminalAndTextEventsAreMissing(t *testing.T) {
	var historyReads atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/event":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"type\":\"server.connected\",\"data\":{}}\n\n")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "POST /api/session/ses_recover/prompt", "POST /api/experimental/session/ses_recover/wait":
			w.WriteHeader(http.StatusNoContent)
		case "GET /api/session/active":
			writeJSONResponse(w, map[string]any{"data": map[string]any{}})
		case "GET /api/session/ses_recover/message":
			if historyReads.Add(1) == 1 {
				writeJSONResponse(w, map[string]any{"data": []any{}})
				return
			}
			fmt.Fprintf(w, `{"data":[{"id":"idle_current","type":"idle","time":{"created":%[1]d},"outcome":"succeeded"},{"id":"msg_current","type":"assistant","time":{"created":%[1]d},"content":[{"type":"text","text":"recovered answer"}],"finish":"stop"},{"id":"msg_old","type":"assistant","time":{"created":1},"content":[{"type":"text","text":"old answer"}]}]}`, time.Now().UnixMilli())
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer h.Close()
	s, err := newServerSessionOn(t.Context(), &opencodeServer{baseURL: h.URL, v2: true}, opencodeServeConfig{workDir: t.TempDir()}, "", "default", "", "ses_recover")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Send("fixture prompt", "", nil, nil); err != nil {
		t.Fatal(err)
	}
	events := collectEvents(t, s.Events(), 2, 5*time.Second)
	if events[0].Type != core.EventText || events[0].Content != "recovered answer" || events[1].Type != core.EventResult {
		t.Fatalf("unexpected recovery events: %+v", events)
	}
	s.handleServerEvent([]byte(`{"type":"session.execution.succeeded","data":{"sessionID":"ses_recover"}}`))
	assertNoEvents(t, s.Events(), 100*time.Millisecond)
}

func TestOpenCodeV2MissingTerminal(t *testing.T) {
	for _, tc := range []struct {
		name, idle, want string
		kind             core.EventType
	}{
		{"succeeded", `{"id":"idle","type":"idle","time":{"created":102},"outcome":"succeeded"}`, "answer", core.EventResult},
		{"failed", `{"id":"idle","type":"idle","time":{"created":102},"outcome":"failed","error":{"message":"provider rejected prompt"}}`, "provider rejected prompt", core.EventError},
		{"interrupted", `{"id":"idle","type":"idle","time":{"created":102},"outcome":"interrupted"}`, "OpenCode execution interrupted", core.EventError},
		{"old terminal", `{"id":"idle","type":"idle","time":{"created":99},"outcome":"succeeded"}`, "without a recorded execution outcome", core.EventError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"data":[%s,{"id":"msg","type":"assistant","time":{"created":101},"content":[{"type":"reasoning","text":"fixture thought longer than the answer"},{"type":"text","text":"answer"}],"finish":"stop"}]}`, tc.idle)
			}))
			defer h.Close()
			s := &serverSession{
				inner: &opencodeSession{ctx: context.Background(), events: make(chan core.Event, 16)},
				srv:   &opencodeServer{baseURL: h.URL, v2: true}, sessionID: "ses_test",
				assistantMsgs: map[string]struct{}{}, msgTurn: map[string]int64{}, partText: map[string]int{}, seenParts: map[string]struct{}{},
			}
			gen := s.beginTurn()
			s.turnInFlight.Store(true)
			s.turnMessageFloor.Store(100)
			// A reasoning event before a disconnect must not swallow text ordinal 0
			// or be emitted again by the history replay.
			s.handleServerEvent([]byte(`{"type":"session.reasoning.ended","data":{"sessionID":"ses_test","assistantMessageID":"msg","ordinal":0,"text":"fixture thought longer than the answer"}}`))
			s.finishTurnRequest(gen)
			s.ensureTurnResult(gen)
			s.ensureTurnResult(gen)
			var endings, thought, answer int
			for len(s.Events()) > 0 {
				e := <-s.Events()
				if strings.Contains(e.Content, "fixture thought") {
					thought++
				}
				if strings.Contains(e.Content, "answer") && !strings.Contains(e.Content, "fixture thought") {
					answer++
				}
				if e.Type != core.EventResult && e.Type != core.EventError {
					continue
				}
				endings++
				if e.Type != tc.kind || (tc.kind == core.EventError && (e.Error == nil || !strings.Contains(e.Error.Error(), tc.want))) {
					t.Fatalf("terminal event = %+v, want %v containing %q", e, tc.kind, tc.want)
				}
			}
			if endings != 1 || (tc.kind == core.EventResult && answer != 1) || thought != 1 {
				t.Fatalf("got %d endings, %d answers and %d thoughts", endings, answer, thought)
			}
		})
	}
}

func TestOpenCodeV2BackgroundHistory(t *testing.T) {
	var phase atomic.Int32
	observed := make(chan int32, 16)
	const spawn = `{"id":"spawn","type":"assistant","time":{"created":101},"content":[{"type":"tool","name":"subagent","state":{"status":"completed","metadata":{"sessionID":"ses_child","status":"running"}}}]}`
	const firstIdle = `{"id":"initial","type":"idle","time":{"created":102},"outcome":"succeeded"}`
	const delivered = `{"id":"older-id","type":"synthetic","time":{"created":105},"metadata":{"source":"subagent","childID":"ses_child","state":"completed"}}`
	const finalAnswer = `{"id":"answer","type":"assistant","time":{"created":106},"content":[{"type":"text","text":"recovered final answer"}],"finish":"stop"}`
	const finalIdle = `{"id":"final","type":"idle","time":{"created":107},"outcome":"succeeded"}`
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /api/experimental/session/ses_parent/wait":
			w.WriteHeader(http.StatusNoContent)
		case "GET /api/session/active":
			fmt.Fprint(w, `{"data":{"ses_unrelated":{"type":"running"}}}`)
		case "GET /api/session/ses_parent/message":
			switch r.URL.Query().Get("cursor") {
			case "":
				p := phase.Load()
				latest := firstIdle
				if p >= 1 {
					latest = delivered + "," + latest
				}
				if p >= 2 {
					latest = finalIdle + "," + finalAnswer + "," + latest
				}
				fmt.Fprintf(w, `{"data":[%s],"cursor":{"next":"earlier"}}`, latest)
				observed <- p
			case "earlier":
				if r.URL.Query().Has("order") {
					t.Error("cannot combine order and cursor")
				}
				fmt.Fprintf(w, `{"data":[%s],"cursor":{}}`, spawn)
			default:
				t.Errorf("unexpected cursor: %s", r.URL.RawQuery)
			}
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer h.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := &serverSession{
		inner: &opencodeSession{ctx: ctx, events: make(chan core.Event, 16)},
		srv:   &opencodeServer{baseURL: h.URL, v2: true}, sessionID: "ses_parent",
		assistantMsgs: map[string]struct{}{}, msgTurn: map[string]int64{}, partText: map[string]int{}, seenParts: map[string]struct{}{},
	}
	gen := s.beginTurn()
	s.turnInFlight.Store(true)
	s.turnMessageFloor.Store(100)
	done := make(chan error, 1)
	go func() { done <- s.waitV2Background(ctx, s.srv, s.sessionID, gen) }()
	for want := int32(0); want < 2; want++ {
		for p := int32(-1); p < want; {
			select {
			case p = <-observed:
			case err := <-done:
				t.Fatalf("settled before phase %d: %v", want, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		phase.Store(want + 1)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// No SSE arrived: the persisted parent reply must still be delivered.
	s.ensureTurnResult(gen)
	var text string
	for len(s.Events()) > 0 {
		e := <-s.Events()
		if e.Type == core.EventText || e.Type == core.EventResult {
			text += e.Content
		}
	}
	if !strings.Contains(text, "recovered final answer") || !s.inner.resultSent.Load() {
		t.Fatalf("missing recovered result: %q", text)
	}
}

func TestOpenCodeV2StopBeforePromptIsQueued(t *testing.T) {
	configuring, finishConfig := make(chan struct{}), make(chan struct{})
	var prompts, interrupts atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/session/ses_test":
			if r.Method != http.MethodGet {
				t.Errorf("unexpected model configuration: %s", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			close(configuring)
			<-finishConfig
			fmt.Fprint(w, `{"data":{"id":"ses_test","model":{"id":"test","providerID":"demo","variant":"default"}}}`)
		case "/api/session/ses_test/interrupt":
			interrupts.Add(1)
			if r.URL.Query().Get("resume") != "false" {
				t.Error("interrupt would resume pending input")
			}
		case "/api/session/ses_test/prompt":
			prompts.Add(1)
		case "/api/session/ses_test/model":
			t.Error("implicit variant was reconfigured instead of treating default as equivalent")
			w.WriteHeader(http.StatusBadRequest)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
		}
	}))
	defer h.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &serverSession{inner: &opencodeSession{ctx: ctx, cancel: cancel, events: make(chan core.Event, 4)}, srv: &opencodeServer{v2: true, baseURL: h.URL}, sessionID: "ses_test", sseCancel: func() {}}
	s.turnInFlight.Store(true)
	done := make(chan error, 1)
	go func() {
		done <- s.srv.sendV2Message(context.Background(), s.sessionID, nil, "", "demo/test", s.submitV2Turn)
	}()
	select {
	case <-configuring:
	case <-time.After(3 * time.Second):
		close(finishConfig)
		t.Fatal("no configuration request")
	}
	err := s.Close()
	close(finishConfig)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("send error = %v, want canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("send did not return")
	}
	if prompts.Load() != 0 || interrupts.Load() != 1 {
		t.Fatalf("got %d prompts and %d interrupts", prompts.Load(), interrupts.Load())
	}
}

func TestOpenCodeV2ReconnectPermissions(t *testing.T) {
	var approvals atomic.Int32
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/session/ses_test/permission":
			fmt.Fprint(w, `{"data":[{"id":"per_test","sessionID":"ses_test","action":"write","resources":["fixture.txt"]},{"id":"per_other","sessionID":"ses_other"}]}`)
		case "POST /api/session/ses_test/permission/per_test/reply":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["decision"] != "once" {
				t.Errorf("reply changed persistent policy: %v", body)
			}
			approvals.Add(1)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer h.Close()
	for _, mode := range []string{"default", "yolo"} {
		s := &serverSession{inner: &opencodeSession{ctx: context.Background(), events: make(chan core.Event, 4)}, srv: &opencodeServer{v2: true, baseURL: h.URL}, sessionID: "ses_test", mode: mode}
		s.turnInFlight.Store(true)
		s.resyncV2Permissions(s.inner.ctx, s.srv, s.sessionID)
		s.handleServerEvent([]byte(`{"type":"permission.asked","data":{"id":"per_test","sessionID":"ses_test","action":"write","resources":["fixture.txt"]}}`))
		if mode == "default" {
			e := collectEvents(t, s.Events(), 1, time.Second)[0]
			if e.Type != core.EventPermissionRequest || e.RequestID != "per_test" || e.ToolInput != "fixture.txt" {
				t.Fatalf("unexpected permission: %+v", e)
			}
		}
		if len(s.Events()) != 0 {
			t.Fatal("duplicate permission event")
		}
	}
	if approvals.Load() != 1 {
		t.Fatalf("expected one approval, got %d", approvals.Load())
	}
}

func TestOpenCodeV2ToolFileOutput(t *testing.T) {
	part := v2ToolPart("msg", "call", "fixture", "completed", map[string]any{
		"content": []any{
			map[string]any{"type": "text", "text": "generated"},
			map[string]any{"type": "file", "name": "output.txt", "uri": "data:text/plain,ignored"},
			map[string]any{"type": "file", "uri": "file:///tmp/fixture.txt"},
			map[string]any{"type": "file", "uri": "data:image/png;base64,YQ=="},
		},
	})
	if got := part["state"].(map[string]any)["output"]; got != "generated\noutput.txt\nfile:///tmp/fixture.txt\n[file]" {
		t.Fatalf("unexpected tool file output: %q", got)
	}
}
