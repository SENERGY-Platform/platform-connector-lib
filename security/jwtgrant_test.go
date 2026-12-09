package security

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/SENERGY-Platform/platform-connector-lib/model"
)

func newTestAssertionKeyPem(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}

func TestJWTGrant(t *testing.T) {
	// unsigned token, payload {"sub":"test-user-id"}
	accessToken := "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJzdWIiOiJ0ZXN0LXVzZXItaWQifQ."
	var mux sync.Mutex
	var forms []map[string]string
	keycloak := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		mux.Lock()
		forms = append(forms, map[string]string{"path": r.URL.Path, "grant_type": r.PostForm.Get("grant_type"), "client_id": r.PostForm.Get("client_id"), "assertion": r.PostForm.Get("assertion")})
		mux.Unlock()
		_, _ = w.Write([]byte(`{"access_token":"` + accessToken + `","expires_in":300,"token_type":"Bearer"}`))
	}))
	t.Cleanup(keycloak.Close)

	s, err := New(keycloak.URL, "test-client", "test-client-secret", "", "", 0, 0, 0, nil, 0, 0,
		slog.New(slog.NewTextHandler(io.Discard, nil)), WithJWTGrant(newTestAssertionKeyPem(t)))
	if err != nil {
		t.Fatal(err)
	}

	for _, call := range []func() (JwtToken, error){
		func() (JwtToken, error) { return s.ExchangeUserToken("test-user-id", model.RemoteInfo{}) },
		func() (JwtToken, error) { return s.GetCachedUserToken("test-user-id", model.RemoteInfo{}) },
	} {
		token, err := call()
		if err != nil {
			t.Fatal(err)
		}
		if token != JwtToken("Bearer "+accessToken) {
			t.Errorf("unexpected token %q", token)
		}
	}

	mux.Lock()
	defer mux.Unlock()
	if len(forms) != 1 {
		t.Fatalf("expected one request to keycloak (second call cached), got %d", len(forms))
	}
	if forms[0]["grant_type"] != "urn:ietf:params:oauth:grant-type:jwt-bearer" || forms[0]["client_id"] != "test-client" {
		t.Fatalf("unexpected grant request %v", forms[0])
	}
	parts := strings.Split(forms[0]["assertion"], ".")
	if len(parts) != 3 {
		t.Fatalf("unexpected assertion %q", forms[0]["assertion"])
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		t.Fatal(err)
	}
	if claims["sub"] != "test-user-id" || claims["iss"] != "https://jwt-grant.invalid/test-client" {
		t.Errorf("unexpected assertion claims %v", claims)
	}
}

func TestJWTGrantConfigErrors(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, err := New("http://keycloak.test", "c", "s", "", "", 0, 0, 0, nil, 0, 0, logger, WithJWTGrant("invalid")); err == nil {
		t.Error("expected error for invalid keys")
	}
	for _, empty := range []string{"", " \n"} {
		s, err := New("http://keycloak.test", "c", "s", "", "", 0, 0, 0, nil, 0, 0, logger, WithJWTGrant(empty))
		if err != nil {
			t.Fatal(err)
		}
		if s.jwtGrant != nil {
			t.Errorf("expected legacy token exchange for keys %q", empty)
		}
	}
}

func TestJWTGrantRejectedIsBadLogin(t *testing.T) {
	status := http.StatusBadRequest
	keycloak := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"User not found"}`))
	}))
	t.Cleanup(keycloak.Close)
	s, err := New(keycloak.URL, "test-client", "test-client-secret", "", "", 0, 0, 0, nil, 0, 0,
		slog.New(slog.NewTextHandler(io.Discard, nil)), WithJWTGrant(newTestAssertionKeyPem(t)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ExchangeUserToken("unknown-user", model.RemoteInfo{}); !errors.Is(err, ErrBadLogin) {
		t.Errorf("expected ErrBadLogin for a rejected grant, got %v", err)
	}
	status = http.StatusBadGateway
	if _, err := s.ExchangeUserToken("unknown-user", model.RemoteInfo{}); err == nil || errors.Is(err, ErrBadLogin) {
		t.Errorf("expected a server error that is not ErrBadLogin, got %v", err)
	}
}
