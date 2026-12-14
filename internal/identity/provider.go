// Package identity 验证 OIDC 身份断言。浏览器会话、state 及权限映射由调用方管理。
package identity

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

const (
	requestTimeout = 8 * time.Second
	maxTokenAge    = 5 * time.Minute // 与控制台一次登录的有效期一致。
	clockSkew      = time.Minute
)

var (
	validVerifier = regexp.MustCompile(`^[A-Za-z0-9._~-]{43,128}$`)
	validScope    = regexp.MustCompile(`^[\x21\x23-\x5B\x5D-\x7E]+$`)
	errToken      = errors.New("identity: invalid OIDC ID token")
)

type Config struct {
	Issuer, ClientID, ClientSecret, RedirectURL, GroupClaim string
	Scopes                                                  []string // openid 以外的额外范围。
}

type Principal struct {
	ID      string
	Groups  []string
	Expires time.Time
}

type Provider struct {
	issuer, groupClaim string
	client             *http.Client
	oauth              oauth2.Config
	verifier           *oidc.IDTokenVerifier
}

func httpsURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "#\\ \t\r\n")
}

// New 发现身份源并复用验签密钥缓存。可通过 oidc.ClientContext 注入测试 TLS 传输。
func New(ctx context.Context, c Config) (*Provider, error) {
	if !httpsURL(c.Issuer) || strings.Contains(c.Issuer, "?") || !httpsURL(c.RedirectURL) ||
		strings.TrimSpace(c.ClientID) == "" || strings.TrimSpace(c.ClientSecret) == "" {
		return nil, errors.New("identity: invalid OIDC issuer, callback or client configuration")
	}
	scopes := []string{oidc.ScopeOpenID}
	for _, scope := range c.Scopes {
		if !validScope.MatchString(scope) {
			return nil, errors.New("identity: invalid OIDC scope")
		}
		if !slices.Contains(scopes, scope) {
			scopes = append(scopes, scope)
		}
	}

	// 后端请求不跟随重定向，避免降级到 HTTP 或向其他端点转发授权码及客户端凭据。
	client := &http.Client{
		Timeout:       requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if custom, _ := ctx.Value(oauth2.HTTPClient).(*http.Client); custom != nil {
		client.Transport = custom.Transport
		if custom.Timeout > 0 && custom.Timeout < client.Timeout {
			client.Timeout = custom.Timeout
		}
	}
	provider, err := oidc.NewProvider(oidc.ClientContext(ctx, client), c.Issuer)
	if err != nil {
		return nil, errors.New("identity: OIDC discovery failed")
	}
	var metadata struct {
		Issuer      string   `json:"issuer"`
		Keys        string   `json:"jwks_uri"`
		PKCE        []string `json:"code_challenge_methods_supported"`
		AuthMethods []string `json:"token_endpoint_auth_methods_supported"`
	}
	endpoint := provider.Endpoint()
	if provider.Claims(&metadata) != nil || metadata.Issuer != c.Issuer || !httpsURL(endpoint.AuthURL) ||
		!httpsURL(endpoint.TokenURL) || !httpsURL(metadata.Keys) || (metadata.PKCE != nil && !slices.Contains(metadata.PKCE, "S256")) {
		return nil, errors.New("identity: invalid OIDC discovery metadata")
	}
	// 显式指定认证方式，换码失败时不以另一种方式重发一次性授权码。
	endpoint.AuthStyle = oauth2.AuthStyleInHeader
	if metadata.AuthMethods != nil && !slices.Contains(metadata.AuthMethods, "client_secret_basic") {
		if !slices.Contains(metadata.AuthMethods, "client_secret_post") {
			return nil, errors.New("identity: unsupported OIDC client authentication")
		}
		endpoint.AuthStyle = oauth2.AuthStyleInParams
	}
	return &Provider{
		issuer: c.Issuer, groupClaim: c.GroupClaim, client: client,
		oauth: oauth2.Config{
			ClientID: c.ClientID, ClientSecret: c.ClientSecret, RedirectURL: c.RedirectURL,
			Endpoint: endpoint, Scopes: scopes,
		},
		verifier: provider.Verifier(&oidc.Config{ClientID: c.ClientID}),
	}, nil
}

// LoginURL 接受调用方为本次登录生成的随机值，参数无效时返回空串。
func (p *Provider) LoginURL(state, nonce, verifier string) string {
	if state == "" || nonce == "" || !validVerifier.MatchString(verifier) {
		return ""
	}
	return p.oauth.AuthCodeURL(state, oidc.Nonce(nonce), oauth2.S256ChallengeOption(verifier))
}

// Exchange 不向上层暴露上游响应、令牌、授权码或原始声明。
func (p *Provider) Exchange(ctx context.Context, code, nonce, verifier string) (Principal, error) {
	if code == "" || nonce == "" || !validVerifier.MatchString(verifier) {
		return Principal{}, errors.New("identity: invalid OIDC exchange parameters")
	}
	ctx, cancel := context.WithTimeout(oidc.ClientContext(ctx, p.client), requestTimeout)
	defer cancel()
	tokens, err := p.oauth.Exchange(ctx, code, oauth2.VerifierOption(verifier))
	if err != nil {
		return Principal{}, errors.New("identity: OIDC code exchange failed")
	}
	raw, _ := tokens.Extra("id_token").(string)
	token, err := p.verifier.Verify(ctx, raw)
	if err != nil || ctx.Err() != nil || token.Issuer != p.issuer || strings.TrimSpace(token.Subject) == "" ||
		subtle.ConstantTimeCompare([]byte(token.Nonce), []byte(nonce)) != 1 {
		return Principal{}, errToken
	}
	now := time.Now()
	if !token.Expiry.After(now) || !token.IssuedAt.Before(token.Expiry) || token.IssuedAt.After(now.Add(clockSkew)) ||
		token.IssuedAt.Before(now.Add(-maxTokenAge-clockSkew)) {
		return Principal{}, errToken
	}
	var claims map[string]any
	if token.Claims(&claims) != nil || claims["iss"] != p.issuer || claims["sub"] != token.Subject ||
		claims["nonce"] != token.Nonce || claims["aud"] == nil || slices.Contains(token.Audience, "") {
		return Principal{}, errToken
	}
	// OIDC 的 NumericDate 必须是 JSON 数字，不能接受带引号的时间戳。
	_, iatOK := claims["iat"].(float64)
	_, expOK := claims["exp"].(float64)
	if !iatOK || !expOK {
		return Principal{}, errToken
	}
	if azp, present := claims["azp"]; (present || len(token.Audience) > 1) && azp != p.oauth.ClientID {
		return Principal{}, errToken
	}

	sum := sha256.Sum256([]byte(token.Issuer + "\x00" + token.Subject))
	return Principal{ID: hex.EncodeToString(sum[:]), Groups: groupsFrom(claims, p.groupClaim), Expires: token.Expiry}, nil
}

// 只按顶层字段名精确读取。数组中有非字符串元素时整组失效，避免部分授权。
func groupsFrom(claims map[string]any, key string) []string {
	values, ok := claims[key].([]any)
	if key == "" || !ok {
		return nil
	}
	groups := make([]string, 0, len(values))
	for _, value := range values {
		group, ok := value.(string)
		if !ok || group == "" {
			return nil
		}
		groups = append(groups, group)
	}
	return groups
}
