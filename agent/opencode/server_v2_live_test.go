package opencode

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// Run with a real v2 binary in a loopback-only network namespace. The mock
// provider below replaces the upstream model; no credentials are required.
func TestOpenCodeV2LiveServer(t *testing.T) {
	bin := os.Getenv("CC_TEST_OPENCODE_V2")
	if bin == "" {
		t.Skip("set CC_TEST_OPENCODE_V2 to a local OpenCode v2 binary")
	}
	var compactions atomic.Int32
	requests := make(chan string, 32)
	release := make(chan struct{})
	releaseBlock := sync.OnceFunc(func() { close(release) })
	childStarted, parentInterim := make(chan struct{}), make(chan struct{})
	stopStarted, stopInterim, stopCanceled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	markStopStarted := sync.OnceFunc(func() { close(stopStarted) })
	markStopInterim := sync.OnceFunc(func() { close(stopInterim) })
	markStopCanceled := sync.OnceFunc(func() { close(stopCanceled) })
	childRelease := make(chan struct{})
	markChildStarted := sync.OnceFunc(func() { close(childStarted) })
	markParentInterim := sync.OnceFunc(func() { close(parentInterim) })
	releaseChild := sync.OnceFunc(func() { close(childRelease) })
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "POST" || req.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, req)
			return
		}
		var body struct {
			Messages []struct {
				Role    string
				Content json.RawMessage
			}
			Tools []json.RawMessage
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || len(body.Messages) == 0 {
			t.Errorf("bad model request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		last := body.Messages[len(body.Messages)-1]
		input := string(last.Content)
		isChild := last.Role == "user" && strings.Contains(input, "BACKGROUND_CHILD_FIXTURE")
		isCompaction, isStop := false, false
		for _, msg := range body.Messages {
			text := string(msg.Content)
			isCompaction = isCompaction || strings.Contains(text, "<template>") && strings.Contains(text, "## Work State")
			isStop = isStop || text == `"SPAWN_STOP_FIXTURE"`
		}
		if isCompaction {
			compactions.Add(1)
		} else if len(body.Tools) > 0 {
			requests <- input // Ignore auxiliary requests such as title generation.
		}
		w.Header().Set("Content-Type", "text/event-stream")
		chunkDelta := func(delta map[string]any, finish any) {
			x := map[string]any{"id": "chatcmpl-fixture", "object": "chat.completion.chunk", "created": 1700000000, "model": "local-test",
				"choices": []any{map[string]any{"index": 0, "finish_reason": finish, "delta": delta}}}
			if finish != nil {
				x["usage"] = map[string]int{"prompt_tokens": 10, "completion_tokens": 2, "total_tokens": 12}
			}
			b, _ := json.Marshal(x)
			fmt.Fprintf(w, "data: %s\n\n", b)
			w.(http.Flusher).Flush()
		}
		chunk := func(text string, finish any) { chunkDelta(map[string]any{"content": text}, finish) }
		if (input == `"SPAWN_BACKGROUND_FIXTURE"` || input == `"SPAWN_STOP_FIXTURE"`) && len(body.Tools) > 0 {
			childPrompt := "BACKGROUND_CHILD_FIXTURE"
			if input == `"SPAWN_STOP_FIXTURE"` {
				childPrompt = "STOP_CHILD_FIXTURE"
			}
			chunkDelta(map[string]any{"tool_calls": []any{map[string]any{
				"index": 0, "id": "call_child_fixture", "type": "function", "function": map[string]any{
					"name": "subagent", "arguments": fmt.Sprintf(`{"agent":"general","description":%q,"prompt":%q}`, childPrompt, childPrompt),
				},
			}}}, nil)
			chunkDelta(map[string]any{}, "tool_calls")
			io.WriteString(w, "data: [DONE]\n\n")
			return
		}
		answer := "ordinary-reply"
		switch {
		case isCompaction:
			answer = `## Objective
- Verify the local conversation.

## Requirements
- Use the synthetic model.

## Decisions
- (none)

## Work State
### Completed
- Initial and steered replies.

### Active
- (none)

### Blocked
- (none)

## Next Move
1. Continue the conversation.

## Relevant Files
- (none)

## Important Context
- (none)`
		case strings.Contains(input, "BLOCK"):
			chunk("working-", nil)
			select {
			case <-release:
			case <-req.Context().Done():
				return
			}
			answer = "done"
		case strings.Contains(input, "SUPPLEMENT"):
			answer = "supplement-reply"
		case strings.Contains(input, "ABORT"):
			chunk("abort-partial", nil)
			<-req.Context().Done()
			return
		case strings.Contains(input, "<background-result") && strings.Contains(input, "fixture-child-result") && len(body.Tools) > 0:
			answer = "parent-final-after-child"
		case isStop && last.Role == "user" && strings.Contains(input, "<background-result") && len(body.Tools) > 0:
			<-req.Context().Done()
			return
		case last.Role == "user" && strings.Contains(input, "STOP_CHILD_FIXTURE") && len(body.Tools) > 0:
			chunk("stoppable-child", nil)
			markStopStarted()
			<-req.Context().Done()
			markStopCanceled()
			return
		case isChild && len(body.Tools) > 0:
			markChildStarted()
			select {
			case <-childRelease:
			case <-req.Context().Done():
				return
			}
			answer = "fixture-child-result"
		case last.Role == "tool" && strings.Contains(input, "background") && len(body.Tools) > 0:
			answer = "parent-intermediate"
			if isStop {
				defer markStopInterim()
			} else {
				defer markParentInterim()
			}
		}
		if input == `"FIRST"` && len(body.Tools) > 0 {
			chunkDelta(map[string]any{"reasoning_content": "reasoning fixture longer than the answer"}, nil)
		}
		chunk(answer, nil)
		chunk("", "stop")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer mock.Close()
	defer releaseBlock()
	defer releaseChild()

	home, work := t.TempDir(), t.TempDir()
	config := map[string]any{
		"model": "localmock/local-test", "update": "disable", "share": "disabled", "automations": false, "snapshots": false,
		"providers": map[string]any{"localmock": map[string]any{
			"package": "@opencode/ai/providers/openai-compatible", "env": []string{"LOCAL_MOCK_KEY"},
			"settings": map[string]any{"baseURL": mock.URL + "/v1", "apiKey": "synthetic-local-key"},
			"models":   map[string]any{"local-test": map[string]any{"type": "chat", "limit": map[string]int{"context": 1000000, "output": 512}}},
		}},
	}
	configJSON, _ := json.Marshal(config)
	if err := os.WriteFile(filepath.Join(home, "opencode.json"), configJSON, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := opencodeServeConfig{cmd: bin, workDir: work, extraEnv: []string{
		"HOME=" + home, "XDG_CONFIG_HOME=" + home, "XDG_DATA_HOME=" + home, "XDG_CACHE_HOME=" + home,
		"XDG_STATE_HOME=" + home, "OPENCODE_CONFIG_DIR=" + home, "LOCAL_MOCK_KEY=synthetic-local-key",
		"TMPDIR=" + home, "XDG_DATA_DIRS=" + home, "XDG_CONFIG_DIRS=" + home,
		"OPENCODE_DISABLE_CLAUDE_CODE=1", "OPENCODE_DISABLE_CLAUDE_CODE_SKILLS=1", "OPENCODE_DISABLE_PROJECT_CONFIG=1",
		"OPENCODE_DISABLE_AUTOUPDATE=1", "OPENCODE_DISABLE_MODELS_FETCH=1", "OPENCODE_DISABLE_FREE_MODELS=1",
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	t.Cleanup(stopAllOpencodeServers)
	newSession := func(id string) *serverSession {
		s, err := newServerSession(ctx, cfg, "localmock/local-test", "yolo", "", id)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s
	}
	send := func(s *serverSession, text string) {
		if err := s.Send(text, "", nil, nil); err != nil {
			t.Fatalf("send %q: %v", text, err)
		}
	}
	waitRequest := func(want string) {
		select {
		case got := <-requests:
			if !strings.Contains(got, want) {
				t.Fatalf("model received %q, want %q", got, want)
			}
		case <-ctx.Done():
			t.Fatalf("model did not receive %q", want)
		}
	}
	waitAnswer := func(s *serverSession, want string) core.Event {
		var text strings.Builder
		for {
			select {
			case got := <-s.Events():
				switch got.Type {
				case core.EventText:
					text.WriteString(got.Content)
				case core.EventError:
					t.Fatalf("turn failed: %v", got.Error)
				case core.EventResult:
					text.WriteString(got.Content)
					if !strings.Contains(text.String(), want) {
						t.Fatalf("got %q, want %q", text.String(), want)
					}
					return got
				}
			case <-ctx.Done():
				t.Fatalf("no result; partial text %q", text.String())
			}
		}
	}
	s := newSession("")
	send(s, "FIRST")
	waitAnswer(s, "ordinary-reply")
	waitRequest("FIRST")
	id := s.CurrentSessionID()
	if id == "" {
		t.Fatal("no v2 session ID")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = newSession(id)
	send(s, "BLOCK")
	waitRequest("BLOCK")
	send(s, "SUPPLEMENT")
	releaseBlock()
	waitRequest("SUPPLEMENT")
	waitAnswer(s, "supplement-reply")
	if s.CurrentSessionID() != id {
		t.Fatal("resumed turn replaced the v2 session")
	}
	send(s, "/compact")
	waitAnswer(s, "")
	if got := compactions.Load(); got != 1 {
		t.Fatalf("expected one native compaction model request, got %d", got)
	}
	send(s, "ABORT")
	waitRequest("ABORT")
	if err := s.server().abortSession(ctx, id); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case got := <-s.Events():
			if got.Type == core.EventResult {
				t.Fatal("external interruption was reported as success")
			}
			if got.Type != core.EventError {
				continue
			}
			if got.Error == nil || !strings.Contains(got.Error.Error(), "interrupted") {
				t.Fatalf("unexpected interruption result: %v", got.Error)
			}
		case <-ctx.Done():
			t.Fatal("no terminal event after external interruption")
		}
		break
	}

	childParent := newSession("")
	send(childParent, "SPAWN_BACKGROUND_FIXTURE")
	select {
	case <-childStarted:
	case <-ctx.Done():
		t.Fatal("no background child model request")
	}
	select {
	case <-parentInterim:
	case <-ctx.Done():
		t.Fatal("no parent model response before the child completed")
	}
	// The real server reports the parent's first execution as finished while
	// the child is still blocked. That is not the end of the bridge turn.
	if err := childParent.server().waitV2Turn(ctx, childParent.CurrentSessionID()); err != nil {
		t.Fatal(err)
	}
	releaseChild()
	waitAnswer(childParent, "parent-final-after-child")

	stopped := newSession("")
	send(stopped, "SPAWN_STOP_FIXTURE")
	for _, started := range []<-chan struct{}{stopStarted, stopInterim} {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("stop fixture did not reach the background wait")
		}
	}
	srv, stoppedID := stopped.server(), stopped.CurrentSessionID()
	if err := srv.waitV2Turn(ctx, stoppedID); err != nil {
		t.Fatal(err)
	}
	if err := stopped.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-stopCanceled:
	case <-ctx.Done():
		t.Fatal("closing the parent did not cancel its child")
	}
	stopCtx, stopCancel := context.WithTimeout(ctx, 2*time.Second)
	defer stopCancel()
	if err := srv.waitV2Turn(stopCtx, stoppedID); err != nil {
		t.Fatalf("parent continued executing after /stop: %v", err)
	}
}
