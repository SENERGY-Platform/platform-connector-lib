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
	"github.com/SENERGY-Platform/service-commons/pkg/cache"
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
		func() (JwtToken, error) {
			return s.ExchangeUserToken("3a9d4b2c-5e6f-4a71-8b92-a3b4c5d6e7f8", model.RemoteInfo{})
		},
		func() (JwtToken, error) {
			return s.GetCachedUserToken("3a9d4b2c-5e6f-4a71-8b92-a3b4c5d6e7f8", model.RemoteInfo{})
		},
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
	if claims["sub"] != "3a9d4b2c-5e6f-4a71-8b92-a3b4c5d6e7f8" || claims["iss"] != "https://jwt-grant.invalid/test-client" {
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
	if _, err := s.ExchangeUserToken("0e5c1f7a-2b3d-4c8e-9f10-112233445566", model.RemoteInfo{}); !errors.Is(err, ErrBadLogin) {
		t.Errorf("expected ErrBadLogin for a rejected grant, got %v", err)
	}
	status = http.StatusBadGateway
	if _, err := s.ExchangeUserToken("0e5c1f7a-2b3d-4c8e-9f10-112233445566", model.RemoteInfo{}); err == nil || errors.Is(err, ErrBadLogin) {
		t.Errorf("expected a server error that is not ErrBadLogin, got %v", err)
	}
}

func TestJWTGrantResolvesUsername(t *testing.T) {
	const userid = "6f1c2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b"
	var mux sync.Mutex
	var lookups []string
	var subjects []string
	keycloak := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux.Lock()
		defer mux.Unlock()
		switch r.URL.Path {
		case "/auth/admin/realms/master/users":
			username := r.URL.Query().Get("username")
			lookups = append(lookups, username)
			if r.URL.Query().Get("exact") != "true" {
				t.Errorf("expected an exact username search, got %v", r.URL.RawQuery)
			}
			if username == "inregvalve" || username == "0123456789abcdef0123456789abcdef" {
				// the search is a prefix search, the exact match is picked from the results
				_, _ = w.Write([]byte(`[{"id":"other","username":"inregvalve2"},{"id":"` + userid + `","username":"` + username + `"}]`))
				return
			}
			_, _ = w.Write([]byte(`[]`))
		case "/auth/realms/master/protocol/openid-connect/token":
			_ = r.ParseForm()
			if r.PostForm.Get("grant_type") == "urn:ietf:params:oauth:grant-type:jwt-bearer" {
				parts := strings.Split(r.PostForm.Get("assertion"), ".")
				payload, _ := base64.RawURLEncoding.DecodeString(parts[1])
				var claims map[string]any
				_ = json.Unmarshal(payload, &claims)
				sub, _ := claims["sub"].(string)
				subjects = append(subjects, sub)
				if sub != userid {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"error":"invalid_request","error_description":"User not found"}`))
					return
				}
			}
			_, _ = w.Write([]byte(`{"access_token":"eyJhbGciOiJub25lIn0.e30.","expires_in":300,"token_type":"Bearer"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(keycloak.Close)
	s, err := New(keycloak.URL, "test-client", "test-client-secret", "", "", 0, 0, 0, nil, 0, 0,
		slog.New(slog.NewTextHandler(io.Discard, nil)), WithJWTGrant(newTestAssertionKeyPem(t)))
	if err != nil {
		t.Fatal(err)
	}

	s.cache, err = cache.New(cache.Config{})
	if err != nil {
		t.Fatal(err)
	}

	for _, subject := range []string{"inregvalve", "InRegValve", strings.ToUpper(userid), "0123456789abcdef0123456789abcdef"} {
		if _, err := s.ExchangeUserToken(subject, model.RemoteInfo{}); err != nil {
			t.Errorf("subject %q: %v", subject, err)
		}
	}
	if _, err := s.ExchangeUserToken("unknown", model.RemoteInfo{}); !errors.Is(err, ErrBadLogin) {
		t.Errorf("expected ErrBadLogin for an unknown username, got %v", err)
	}

	mux.Lock()
	defer mux.Unlock()
	// the second spelling of inregvalve comes from the cache
	if strings.Join(lookups, ",") != "inregvalve,0123456789abcdef0123456789abcdef,unknown" {
		t.Errorf("expected one lookup per lower-case username, got %v", lookups)
	}
	for _, sub := range subjects {
		if sub != userid {
			t.Errorf("expected every assertion for %s, got %q", userid, sub)
		}
	}
}
