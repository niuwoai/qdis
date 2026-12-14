package console

import (
	"context"
	"crypto/subtle"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"time"

	"qlite-redis/internal/logger"
)

const consentCookie = loginCookie + "-request"

var (
	challengePattern = regexp.MustCompile(`^[A-Za-z0-9_-]{43}$`)
	verifierPattern  = regexp.MustCompile(`^[A-Za-z0-9._~-]{43,128}$`)
)

type request struct {
	client                    Client
	state, challenge, browser string
	expires                   time.Time
}

type code struct {
	client                      Client
	session, cluster, challenge string
	expires                     time.Time
}

type grant struct {
	id, session, cluster, owner string
	client                      Client
	expires, used, window       time.Time
	calls                       int
	ctx                         context.Context
	cancel                      context.CancelFunc
}

func (s *Server) metadata(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == protectedPath {
		respond(w, http.StatusOK, map[string]any{
			"resource": s.origin + resourcePath, "authorization_servers": []string{s.origin},
			"scopes_supported": []string{scope}, "bearer_methods_supported": []string{"header"},
		})
		return
	}
	respond(w, http.StatusOK, map[string]any{
		"issuer": s.origin, "authorization_endpoint": s.origin + "/oauth/authorize", "token_endpoint": s.origin + "/oauth/token",
		"response_types_supported": []string{"code"}, "grant_types_supported": []string{"authorization_code"},
		"code_challenge_methods_supported": []string{"S256"}, "token_endpoint_auth_methods_supported": []string{"none"},
		"scopes_supported": []string{scope}, "authorization_response_iss_parameter_supported": true,
	})
}

func oauthError(w http.ResponseWriter, status int, reason string) {
	respond(w, status, map[string]string{"error": reason})
}

func singleValues(values url.Values) bool {
	for _, v := range values {
		if len(v) != 1 {
			return false
		}
	}
	return true
}

// 仅接受预登记的公共客户端。参数无效时绝不重定向到请求提供的地址。
func (s *Server) authorize(w http.ResponseWriter, r *http.Request) {
	v, err := url.ParseQuery(r.URL.RawQuery)
	client, ok := s.clients[v.Get("client_id")]
	if err != nil || !singleValues(v) || !ok || client.Redirect != v.Get("redirect_uri") ||
		v.Get("response_type") != "code" || v.Get("resource") != s.origin+resourcePath ||
		v.Get("code_challenge_method") != "S256" || !challengePattern.MatchString(v.Get("code_challenge")) ||
		v.Get("state") == "" || len(v.Get("state")) > 1024 {
		oauthError(w, http.StatusBadRequest, "invalid_request")
		return
	}
	if v.Has("scope") && v.Get("scope") != scope {
		oauthError(w, http.StatusBadRequest, "invalid_scope")
		return
	}
	id, browser := randomID(), randomID()
	s.mu.Lock()
	s.expireLocked()
	if len(s.pending) >= maxEntries {
		s.mu.Unlock()
		oauthError(w, http.StatusTooManyRequests, "temporarily_unavailable")
		return
	}
	s.pending[id] = request{client: client, state: v.Get("state"), challenge: v.Get("code_challenge"), browser: digest(browser), expires: s.now().Add(consentTTL)}
	s.mu.Unlock()
	cookie(w, consentCookie, browser, consentTTL)
	http.Redirect(w, r, consolePath+"?request="+id, http.StatusSeeOther)
}

func (s *Server) pendingValidLocked(r *http.Request, id string) bool {
	p, ok := s.pending[id]
	return ok && s.now().Before(p.expires) && p.browser == cookieKey(r, consentCookie)
}

func (s *Server) consentLocked(r *http.Request, d decision, key string, u *session) (int, string) {
	if d.Allow == nil {
		return http.StatusBadRequest, ""
	}
	if !s.pendingValidLocked(r, d.Request) {
		return http.StatusGone, ""
	}
	p := s.pending[d.Request]
	q := url.Values{"state": {p.state}, "iss": {s.origin}}
	if *d.Allow {
		if !slices.Contains(u.clusters, d.Cluster) || !s.enabled[d.Cluster] {
			return http.StatusForbidden, ""
		}
		if len(s.codes) >= maxEntries {
			return http.StatusTooManyRequests, ""
		}
		value := randomID()
		s.codes[digest(value)] = code{client: p.client, session: key, cluster: d.Cluster, challenge: p.challenge, expires: minTime(s.now().Add(codeTTL), u.expires)}
		q.Set("code", value)
	} else {
		q.Set("error", "access_denied")
	}
	delete(s.pending, d.Request)
	logger.Info("console_consent", "actor", u.owner[:12], "client", p.client.ID, "allowed", *d.Allow)
	return http.StatusOK, p.client.Redirect + "?" + q.Encode()
}

func (s *Server) token(w http.ResponseWriter, r *http.Request) {
	if r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" || !contentType(r, "application/x-www-form-urlencoded") || r.ParseForm() != nil || !singleValues(r.PostForm) {
		oauthError(w, http.StatusBadRequest, "invalid_request")
		return
	}
	v := r.PostForm
	if v.Get("grant_type") != "authorization_code" {
		oauthError(w, http.StatusBadRequest, "unsupported_grant_type")
		return
	}
	if v.Get("resource") != s.origin+resourcePath || (v.Has("scope") && v.Get("scope") != scope) {
		oauthError(w, http.StatusBadRequest, "invalid_target")
		return
	}
	token, lifetime, reason := s.redeem(v)
	if reason != "" {
		oauthError(w, http.StatusBadRequest, reason)
		return
	}
	respond(w, http.StatusOK, map[string]any{"access_token": token, "token_type": "Bearer", "scope": scope, "expires_in": int(lifetime.Seconds())})
}

func (s *Server) redeem(v url.Values) (string, time.Duration, string) {
	key := digest(v.Get("code"))
	verifier := v.Get("code_verifier")
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked()
	c, ok := s.codes[key]
	delete(s.codes, key)
	u := s.sessions[c.session]
	if !ok || u == nil || !s.enabled[c.cluster] || c.client.ID != v.Get("client_id") || c.client.Redirect != v.Get("redirect_uri") ||
		!verifierPattern.MatchString(verifier) || subtle.ConstantTimeCompare([]byte(c.challenge), []byte(digest(verifier))) != 1 {
		return "", 0, "invalid_grant"
	}
	if len(s.grants) >= maxEntries {
		return "", 0, "temporarily_unavailable"
	}
	now := s.now()
	expires := minTime(now.Add(grantTTL), u.expires)
	if expires.Sub(now) < time.Second {
		return "", 0, "invalid_grant"
	}
	// 授权不保存原始 Bearer。用于 UI 撤销的 ID 也不能用作 Bearer。
	token := randomID()
	ctx, cancel := context.WithDeadline(context.Background(), expires)
	s.grants[digest(token)] = &grant{id: randomID(), session: c.session, cluster: c.cluster, owner: u.owner, client: c.client, expires: expires, ctx: ctx, cancel: cancel}
	logger.Info("mcp_grant", "actor", u.owner[:12], "client", c.client.ID, "cluster", c.cluster, "expires", expires)
	return token, expires.Sub(now), ""
}

type grantInfo struct {
	ID      string     `json:"id"`
	Client  string     `json:"client"`
	Owner   string     `json:"owner"`
	Expires time.Time  `json:"expires_at"`
	Used    *time.Time `json:"last_used_at,omitempty"`
}

func (s *Server) listLocked(cluster string) []grantInfo {
	list := []grantInfo{}
	for _, g := range s.grants {
		if cluster == g.cluster {
			info := grantInfo{ID: g.id, Client: g.client.Name, Owner: g.owner[:12], Expires: g.expires}
			if !g.used.IsZero() {
				used := g.used
				info.Used = &used
			}
			list = append(list, info)
		}
	}
	slices.SortFunc(list, func(a, b grantInfo) int { return a.Expires.Compare(b.Expires) })
	return list
}

func (s *Server) revokeLocked(key, reason string) {
	g := s.grants[key]
	delete(s.grants, key)
	g.cancel()
	logger.Info("mcp_revoke", "actor", g.owner[:12], "client", g.client.ID, "cluster", g.cluster, "reason", reason)
}

// Close 在关闭监听后终止仍在进行的采集，不保留任何可重新使用的授权。
func (s *Server) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.grants {
		s.revokeLocked(k, "shutdown")
	}
	s.closed = true
	clear(s.revokedAt)
	clear(s.enabled)
	clear(s.logins)
	clear(s.pending)
	clear(s.codes)
	clear(s.sessions)
}
