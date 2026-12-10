/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package httpcommand

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type ctxKey struct{}

func TestNewHandlerPassesBodyAndRequestContextToListener(t *testing.T) {
	var gotMsg string
	var gotValue any
	handler := NewHandler(slog.New(slog.DiscardHandler), func(ctx context.Context, msg []byte) error {
		gotMsg = string(msg)
		gotValue = ctx.Value(ctxKey{})
		return nil
	})

	request := httptest.NewRequestWithContext(context.WithValue(context.Background(), ctxKey{}, "from-request"), http.MethodPost, "/any/route", strings.NewReader(`{"cmd":1}`))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if gotMsg != `{"cmd":1}` {
		t.Errorf("listener got body %q", gotMsg)
	}
	if gotValue != "from-request" {
		t.Errorf("listener context does not carry the request context value, got %v", gotValue)
	}
}

func TestNewHandlerAnswersBadRequestWithListenerError(t *testing.T) {
	handler := NewHandler(slog.New(slog.DiscardHandler), func(ctx context.Context, msg []byte) error {
		return errors.New("device unreachable")
	})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/commands", strings.NewReader("{}")))

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if !strings.Contains(recorder.Body.String(), "device unreachable") {
		t.Errorf("body %q does not contain the listener error", recorder.Body.String())
	}
}

func TestNewHandlerRejectsMethodsOtherThanPost(t *testing.T) {
	called := false
	handler := NewHandler(slog.New(slog.DiscardHandler), func(ctx context.Context, msg []byte) error {
		called = true
		return nil
	})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/commands", nil))

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusMethodNotAllowed)
	}
	if recorder.Header().Get("Allow") != http.MethodPost {
		t.Errorf("Allow header = %q, want %q", recorder.Header().Get("Allow"), http.MethodPost)
	}
	if called {
		t.Error("listener was called for a GET request")
	}
}
