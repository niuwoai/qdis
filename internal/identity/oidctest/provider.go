// Package oidctest 提供仅供测试导入的本地 TLS 身份源，每个实例使用独立签名密钥。
package oidctest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-jose/go-jose/v4"
	"golang.org/x/oauth2"
)

type Provider struct {
	URL          string
	Client       *http.Client
	ClientID     string
	ClientSecret string
}

// Options 在响应编码或声明签名前注入异常场景。
type Options struct {
	Discovery func(map[string]any)
	Claims    func(map[string]any)
	Token     func(map[string]any)
}

// New 自动注册清理。将 Client 通过 oidc.ClientContext 传入 identity.New。
func New(t *testing.T, groups []string) *Provider {
	t.Helper()
	return NewWithOptions(t, groups, Options{})
}

type grant struct {
	nonce, challenge, redirect string
}

func NewWithOptions(t *testing.T, groups []string, opts Options) *Provider {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwk := jose.JSONWebKey{Key: key, KeyID: rand.Text(), Use: "sig", Algorithm: string(jose.ES256)}
	signer, err := jose.NewSigner(jose.SigningKey{Algorithm: jose.ES256, Key: jwk}, nil)
	if err != nil {
		t.Fatal(err)
	}
	groups = slices.Clone(groups)
	var mu sync.Mutex
	codes := make(map[string]grant)
	mux := http.NewServeMux()
	s := httptest.NewUnstartedServer(mux)
	p := &Provider{URL: "https://" + s.Listener.Addr().String(), ClientID: "test-client", ClientSecret: rand.Text()}
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		metadata := map[string]any{
			"issuer": p.URL, "authorization_endpoint": p.URL + "/authorize",
			"token_endpoint": p.URL + "/token", "jwks_uri": p.URL + "/keys",
			"id_token_signing_alg_values_supported": []string{jwk.Algorithm},
			"code_challenge_methods_supported":      []string{"S256"},
			"token_endpoint_auth_methods_supported": []string{"client_secret_basic"},
		}
		if opts.Discovery != nil {
			opts.Discovery(metadata)
		}
		respond(t, w, metadata)
	})
	mux.HandleFunc("GET /keys", func(w http.ResponseWriter, r *http.Request) {
		respond(t, w, jose.JSONWebKeySet{Keys: []jose.JSONWebKey{jwk.Public()}})
	})
	mux.HandleFunc("GET /authorize", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		callback, err := url.Parse(q.Get("redirect_uri"))
		if err != nil || callback.Scheme != "https" || callback.Hostname() == "" || callback.User != nil ||
			q.Get("client_id") != p.ClientID || q.Get("response_type") != "code" || q.Get("state") == "" || q.Get("nonce") == "" ||
			!slices.Contains(strings.Fields(q.Get("scope")), "openid") || q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		code := rand.Text()
		mu.Lock()
		codes[code] = grant{nonce: q.Get("nonce"), challenge: q.Get("code_challenge"), redirect: q.Get("redirect_uri")}
		mu.Unlock()
		params := callback.Query()
		params.Set("code", code)
		params.Set("state", q.Get("state"))
		callback.RawQuery = params.Encode()
		http.Redirect(w, r, callback.String(), http.StatusFound)
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		id, secret, basic := r.BasicAuth()
		if !basic {
			id, secret = r.PostFormValue("client_id"), r.PostFormValue("client_secret")
		}
		if id != p.ClientID || secret != p.ClientSecret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		code := r.PostFormValue("code")
		mu.Lock()
		g, found := codes[code]
		delete(codes, code)
		mu.Unlock()
		if !found || r.PostFormValue("grant_type") != "authorization_code" || r.PostFormValue("redirect_uri") != g.redirect ||
			oauth2.S256ChallengeFromVerifier(r.PostFormValue("code_verifier")) != g.challenge {
			http.Error(w, "invalid grant", http.StatusBadRequest)
			return
		}
		now := time.Now()
		claims := map[string]any{
			"iss": p.URL, "sub": "test-subject", "aud": p.ClientID, "nonce": g.nonce,
			"iat": now.Unix(), "exp": now.Add(15 * time.Minute).Unix(),
		}
		if groups != nil {
			claims["groups"] = slices.Clone(groups)
		}
		if opts.Claims != nil {
			opts.Claims(claims)
		}
		raw, err := sign(signer, claims)
		if err != nil {
			t.Errorf("sign OIDC test token: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		tokens := map[string]any{"access_token": rand.Text(), "token_type": "Bearer", "id_token": raw}
		if opts.Token != nil {
			opts.Token(tokens)
		}
		respond(t, w, tokens)
	})
	s.StartTLS()
	t.Cleanup(s.Close)
	p.Client = s.Client()
	return p
}

func sign(signer jose.Signer, claims map[string]any) (string, error) {
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	jws, err := signer.Sign(payload)
	if err != nil {
		return "", err
	}
	return jws.CompactSerialize()
}

func respond(t *testing.T, w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		t.Errorf("encode OIDC test response: %v", err)
	}
}
