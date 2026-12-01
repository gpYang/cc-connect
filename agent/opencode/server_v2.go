package opencode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

// V1 can return the Web UI with a 200 for an unknown GET. Only the v2 JSON
// info endpoint is evidence that the subprocess speaks the v2 protocol.
func (srv *opencodeServer) detectV2(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, streamReadyTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.baseURL+"/api/info", nil)
	if err != nil {
		return err
	}
	req.SetBasicAuth(opencodeServerUser, srv.password)
	res, err := opencodeHTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	mediaType, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusMethodNotAllowed ||
		(res.StatusCode == http.StatusOK && mediaType == "text/html") {
		return nil
	}
	if res.StatusCode != http.StatusOK || mediaType != "application/json" {
		return fmt.Errorf("GET /api/info: HTTP %d (%s)", res.StatusCode, mediaType)
	}
	var info struct{ Version string }
	if err := json.NewDecoder(io.LimitReader(res.Body, 64<<10)).Decode(&info); err != nil {
		return err
	}
	if !strings.HasPrefix(strings.TrimPrefix(info.Version, "v"), "2.") {
		return fmt.Errorf("unsupported API version %q", info.Version)
	}
	srv.v2 = true
	return nil
}

func v2Permissions(rules []map[string]any) []map[string]any {
	out := make([]map[string]any, 0, len(rules)+4)
	for _, rule := range rules {
		action := rule["permission"]
		out = append(out, map[string]any{"action": action, "resource": rule["pattern"], "effect": rule["action"]})
		switch action {
		case "question":
			out = append(out, map[string]any{"action": "form", "resource": rule["pattern"], "effect": rule["action"]})
		case "bash":
			out = append(out, map[string]any{"action": "shell", "resource": rule["pattern"], "effect": rule["action"]})
		case "task":
			out = append(out, map[string]any{"action": "subagent", "resource": rule["pattern"], "effect": rule["action"]})
		case "edit":
			out = append(out, map[string]any{"action": "write", "resource": rule["pattern"], "effect": rule["action"]})
		}
	}
	return out
}

func v2SessionPath(sessionID string) string { return "/api/session/" + url.PathEscape(sessionID) }

func (srv *opencodeServer) createV2Session(ctx context.Context, directory, agent, mode string) (string, error) {
	body := map[string]any{}
	if directory != "" {
		body["location"] = map[string]string{"directory": directory}
	}
	if agent != "" {
		body["agent"] = agent
	}
	if mode == "yolo" {
		body["permissions"] = v2Permissions(yoloPermissionRuleset())
	}
	var out struct {
		Data struct{ ID string }
	}
	if err := srv.do(ctx, http.MethodPost, "/api/session", body, &out); err != nil {
		return "", err
	}
	if out.Data.ID == "" {
		return "", errors.New("opencode server: create session returned no id")
	}
	return out.Data.ID, nil
}

// submitV2Turn orders the short enqueue request against /stop, not the wait
// for model execution. Close can interrupt a queued prompt, and configuration
// that finishes after Close cannot queue a new prompt.
func (s *serverSession) submitV2Turn(ctx context.Context, submit func(context.Context) error) error {
	s.v2SubmitMu.Lock()
	defer s.v2SubmitMu.Unlock()
	if s.closing.Load() || s.abortedTurn.Load() {
		return context.Canceled
	}
	ctx, cancel := context.WithTimeout(ctx, streamReadyTimeout)
	defer cancel()
	return submit(ctx)
}

func (srv *opencodeServer) sendV2Message(ctx context.Context, sessionID string, parts []map[string]any, agent, model string, submit func(context.Context, func(context.Context) error) error) error {
	path := v2SessionPath(sessionID)
	if err := srv.configureV2Session(ctx, path, agent, model); err != nil {
		return err
	}
	body := map[string]any{"text": "", "delivery": "steer"}
	var files []map[string]any
	for _, part := range parts {
		switch part["type"] {
		case "text":
			body["text"] = part["text"]
		case "file":
			file := map[string]any{"uri": part["url"]}
			if name, _ := part["filename"].(string); name != "" {
				file["name"] = name
			}
			files = append(files, file)
		}
	}
	if len(files) > 0 {
		body["files"] = files
	}
	if err := submit(ctx, func(ctx context.Context) error {
		return srv.do(ctx, http.MethodPost, path+"/prompt", body, nil)
	}); err != nil {
		return err
	}
	return srv.waitV2Turn(ctx, sessionID)
}

func (s *serverSession) compactV2Turn(ctx context.Context, srv *opencodeServer, sid string) error {
	if err := srv.configureV2Session(ctx, v2SessionPath(sid), "", s.model); err != nil {
		return err
	}
	if err := s.submitV2Turn(ctx, func(ctx context.Context) error {
		return srv.do(ctx, http.MethodPost, v2SessionPath(sid)+"/compact", map[string]any{}, nil)
	}); err != nil {
		return err
	}
	return srv.waitV2Turn(ctx, sid)
}

type v2ModelRef struct {
	ProviderID string `json:"providerID"`
	ID         string `json:"id"`
	Variant    string `json:"variant,omitempty"`
}

func parseV2ModelRef(model string) v2ModelRef {
	provider, name, _ := strings.Cut(strings.TrimSpace(model), "/")
	id, variant, _ := strings.Cut(name, "#")
	if provider == "" || id == "" {
		return v2ModelRef{}
	}
	return v2ModelRef{ProviderID: provider, ID: id, Variant: strings.TrimSpace(variant)}
}

// The v2 agent/model endpoints change session state, rather than annotating a
// prompt. Do not post a change again when a supplement joins an active turn.
func (srv *opencodeServer) configureV2Session(ctx context.Context, path, agent, model string) error {
	m := parseV2ModelRef(model)
	if agent == "" && m.ID == "" {
		return nil
	}
	var current struct {
		Data struct {
			Agent string
			Model v2ModelRef
		}
	}
	if err := srv.do(ctx, http.MethodGet, path, nil, &current); err != nil {
		return err
	}
	if agent != "" && agent != current.Data.Agent {
		if err := srv.do(ctx, http.MethodPost, path+"/agent", map[string]any{"agent": agent}, nil); err != nil {
			return err
		}
	}
	// OpenCode reports an implicit variant as "default" after the first step.
	if current.Data.Model.Variant == "default" && m.Variant == "" {
		current.Data.Model.Variant = ""
	}
	if m.ID != "" && m != current.Data.Model {
		return srv.do(ctx, http.MethodPost, path+"/model", map[string]any{"model": m}, nil)
	}
	return nil
}

// Prompt/compact return on enqueue in v2. Keep the turn and its subprocess
// lease alive until the loop finishes, as the blocking v1 message endpoint did.
func (srv *opencodeServer) waitV2Turn(ctx context.Context, sessionID string) error {
	path := "/api/experimental/session/" + url.PathEscape(sessionID) + "/wait"
	for {
		if err := srv.do(ctx, http.MethodPost, path, nil, nil); err != nil {
			return err
		}
		// A steer can race with a wait completing. Confirm idle before falling
		// back to history replay when no terminal event reached the bridge.
		var status struct{ Data map[string]json.RawMessage }
		if err := srv.do(ctx, http.MethodGet, "/api/session/active", nil, &status); err != nil {
			slog.Debug("opencode server: active session check failed after wait", "error", err)
			return nil
		}
		if _, active := status.Data[sessionID]; !active {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (srv *opencodeServer) listV2Messages(ctx context.Context, sessionID string, limit int) ([]map[string]any, error) {
	q := url.Values{"order": {"desc"}}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var response struct{ Data []map[string]any }
	if err := srv.do(ctx, http.MethodGet, v2SessionPath(sessionID)+"/message?"+q.Encode(), nil, &response); err != nil {
		return nil, err
	}
	out := make([]map[string]any, 0, len(response.Data))
	for i := len(response.Data) - 1; i >= 0; i-- {
		m := response.Data[i]
		id, _ := m["id"].(string)
		role, _ := m["type"].(string)
		info := map[string]any{"id": id, "role": role, "time": m["time"]}
		parts := []any{}
		if role == "assistant" {
			if model, ok := m["model"].(map[string]any); ok {
				info["providerID"], info["modelID"] = model["providerID"], model["id"]
			}
			content, _ := m["content"].([]any)
			ordinals := map[string]int{}
			for _, raw := range content {
				part, _ := raw.(map[string]any)
				kind, _ := part["type"].(string)
				switch kind {
				case "text", "reasoning":
					parts = append(parts, v2TextPart(id, ordinals[kind], kind, part["text"]))
					ordinals[kind]++
				case "tool":
					if state, ok := part["state"].(map[string]any); ok {
						parts = append(parts, v2ToolPart(id, part["id"], part["name"], state["status"], state))
					}
				}
			}
			if finish, ok := m["finish"].(string); ok {
				parts = append(parts, v2StepPart(id, finish, m["tokens"]))
			}
		} else if role == "idle" {
			info["outcome"], info["error"] = m["outcome"], m["error"]
		}
		out = append(out, map[string]any{"info": info, "parts": parts})
	}
	return out, nil
}

func v2TextPart(messageID string, ordinal any, kind string, text any) map[string]any {
	return map[string]any{"id": fmt.Sprintf("%s:%s:%v", messageID, kind, ordinal), "messageID": messageID, "type": kind, "text": text}
}

func v2StepPart(messageID, reason string, tokens any) map[string]any {
	return map[string]any{"id": messageID + ":step", "messageID": messageID, "type": "step-finish", "reason": reason, "tokens": tokens}
}

func v2ToolPart(messageID string, id, name, status any, source map[string]any) map[string]any {
	var output []string
	if items, ok := source["content"].([]any); ok {
		for _, item := range items {
			part, _ := item.(map[string]any)
			var text string
			switch part["type"] {
			case "text":
				text, _ = part["text"].(string)
			case "file":
				text, _ = part["name"].(string)
				if text == "" {
					text, _ = part["uri"].(string)
					if text == "" || strings.HasPrefix(text, "data:") {
						text = "[file]"
					}
				}
			}
			if text != "" {
				output = append(output, text)
			}
		}
	}
	state := map[string]any{"status": status, "input": source["input"], "output": strings.Join(output, "\n")}
	if failure, ok := source["error"].(map[string]any); ok {
		state["error"] = failure["message"]
	}
	callID := fmt.Sprintf("%s:%v", messageID, id)
	return map[string]any{"id": fmt.Sprintf("%s:%v", callID, status), "callID": callID, "messageID": messageID, "type": "tool", "tool": name, "state": state}
}

func (s *serverSession) handleV2Event(kind string, data map[string]any, created float64) {
	sid, _ := data["sessionID"].(string)
	var formID string
	if kind == "form.created" {
		form, _ := data["form"].(map[string]any)
		formID, _ = form["id"].(string)
		if sid == "" {
			sid, _ = form["sessionID"].(string)
		}
	}
	if sid == "" || !s.matchesSession(sid) || !s.turnInFlight.Load() || s.inner.resultSent.Load() ||
		(created != 0 && int64(created) < s.turnMessageFloor.Load()) {
		return
	}
	gen := s.currentTurnGen()
	s.lastSessionEvent.Store(time.Now().UnixNano())
	mid, _ := data["assistantMessageID"].(string)
	switch kind {
	case "session.step.started":
		s.innerMu.Lock()
		s.innerSend(func() { s.inner.handleStepStart(map[string]any{"sessionID": sid}) })
		s.innerMu.Unlock()
	case "session.text.ended", "session.reasoning.ended":
		if mid == "" {
			return
		}
		s.msgMu.Lock()
		s.assistantMsgs[mid] = struct{}{}
		s.msgMu.Unlock()
		partKind := "text"
		if kind == "session.reasoning.ended" {
			partKind = "reasoning"
		}
		s.replayPart(v2TextPart(mid, data["ordinal"], partKind, data["text"]))
	case "session.step.ended":
		reason, _ := data["finish"].(string)
		s.dispatchPart(v2StepPart(mid, reason, data["tokens"]))
	case "session.tool.input.started":
		id, _ := data["id"].(string)
		s.v2ToolNames.Store(mid+":"+id, data["name"])
	case "session.tool.called", "session.tool.success", "session.tool.failed":
		id, _ := data["id"].(string)
		key := mid + ":" + id
		name, _ := s.v2ToolNames.Load(key)
		if kind != "session.tool.called" {
			s.v2ToolNames.Delete(key)
		}
		status := "running"
		if kind == "session.tool.success" {
			status = "completed"
		} else if kind == "session.tool.failed" {
			status = "error"
		}
		s.replayPart(v2ToolPart(mid, id, name, status, data))
	case "permission.asked":
		s.handleV2Permission(s.liveServer(), sid, data)
	case "form.created":
		if srv := s.liveServer(); s.mode == "yolo" && formID != "" && srv != nil {
			path := v2SessionPath(sid) + "/form/" + url.PathEscape(formID)
			if err := srv.do(s.inner.ctx, http.MethodDelete, path, nil, nil); err != nil {
				slog.Warn("opencode server session: cancel form failed", "session", sid, "form", formID, "error", err)
			}
		}
	case "session.compaction.ended":
		if data["tokens"] != nil {
			s.dispatchPart(v2StepPart(fmt.Sprintf("compaction:%v", data["inputID"]), "compaction", data["tokens"]))
		}
	case "session.compaction.failed", "session.execution.failed":
		s.finishV2Turn(gen, "failed", data["error"])
	case "session.execution.succeeded":
		s.finishV2Turn(gen, "succeeded", nil)
	case "session.execution.interrupted":
		s.finishV2Turn(gen, "interrupted", nil)
	}
}

func (s *serverSession) finishV2Turn(gen int64, outcome string, failure any) {
	s.innerMu.Lock()
	defer s.innerMu.Unlock()
	s.finishV2TurnLocked(gen, outcome, failure)
}

func (s *serverSession) finishV2TurnLocked(gen int64, outcome string, failure any) {
	if gen != s.currentTurnGen() || s.inner.resultSent.Load() || s.abortedTurn.Load() || s.closing.Load() {
		return
	}
	if outcome == "succeeded" {
		s.flushFinalAnswerLocked(gen)
		return
	}
	if !s.inner.resultSent.CompareAndSwap(false, true) {
		return
	}
	s.turnInFlight.Store(false)
	if failure == nil {
		switch outcome {
		case "failed", "interrupted":
			failure = "OpenCode execution " + outcome
		default:
			failure = "OpenCode finished without a recorded execution outcome"
		}
	}
	s.innerSend(func() { s.inner.handleError(map[string]any{"error": failure}) })
}

func (s *serverSession) resyncV2Permissions(ctx context.Context, srv *opencodeServer, sid string) {
	gen := s.currentTurnGen()
	var pending struct{ Data []map[string]any }
	if err := srv.do(ctx, http.MethodGet, v2SessionPath(sid)+"/permission", nil, &pending); err != nil {
		slog.Debug("opencode server session: pending permission resync failed", "error", err)
		return
	}
	if gen != s.currentTurnGen() || !s.matchesSession(sid) {
		return
	}
	for _, req := range pending.Data {
		if requestSession, _ := req["sessionID"].(string); requestSession == "" || requestSession == sid {
			s.handleV2Permission(srv, sid, req)
		}
	}
}

func (s *serverSession) handleV2Permission(srv *opencodeServer, sid string, req map[string]any) {
	id, _ := req["id"].(string)
	if id == "" || !s.turnInFlight.Load() || s.inner.resultSent.Load() || s.closing.Load() {
		return
	}
	if _, seen := s.v2PermissionsSeen.LoadOrStore(id, struct{}{}); seen {
		return
	}
	if s.mode == "yolo" {
		// "always" changes project-wide policy, not just this yolo session.
		if srv == nil {
			s.v2PermissionsSeen.Delete(id)
			return
		}
		ctx, cancel := context.WithTimeout(s.inner.ctx, streamReadyTimeout)
		defer cancel()
		if err := srv.replyPermission(ctx, sid, id, "once"); err != nil {
			s.v2PermissionsSeen.Delete(id)
			slog.Warn("opencode server session: v2 auto-approve failed", "request", id, "error", err)
		}
		return
	}
	action, _ := req["action"].(string)
	s.sendEvent(core.Event{
		Type: core.EventPermissionRequest, RequestID: id, SessionID: sid,
		ToolName: action, ToolInput: strings.Join(stringList(req["resources"]), ", "), ToolInputRaw: req,
	})
}
