package console

import (
	"context"
	"crypto/subtle"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"time"

	"qlite-redis/config"
	"qlite-redis/internal/logger"
)

type login struct {
	state, nonce, verifier, pendingID string
	expires                           time.Time
}

type session struct {
	owner, csrf string
	clusters    []string
	expires     time.Time
}

func cookie(w http.ResponseWriter, name, value string, ttl time.Duration) {
	age := int(ttl.Seconds())
	if age <= 0 {
		age = -1
	}
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: age, HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
	})
}

func cookieKey(r *http.Request, name string) string {
	cookies := r.CookiesNamed(name)
	if len(cookies) != 1 || cookies[0].Value == "" {
		return ""
	}
	return digest(cookies[0].Value)
}

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	id := randomID()
	l := login{state: randomID(), nonce: randomID(), verifier: randomID(), pendingID: r.URL.Query().Get("request"), expires: s.now().Add(loginTTL)}
	s.mu.Lock()
	s.expireLocked()
	if l.pendingID != "" && !s.pendingValidLocked(r, l.pendingID) {
		s.mu.Unlock()
		w.WriteHeader(http.StatusGone)
		return
	}
	if len(s.logins) >= maxEntries {
		s.mu.Unlock()
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	s.logins[digest(id)] = l
	s.mu.Unlock()
	cookie(w, loginCookie, id, loginTTL)
	http.Redirect(w, r, s.identity.LoginURL(l.state, l.nonce, l.verifier), http.StatusSeeOther)
}

func (s *Server) callback(w http.ResponseWriter, r *http.Request) {
	key := cookieKey(r, loginCookie)
	q := r.URL.Query()
	s.mu.Lock()
	l, ok := s.logins[key]
	if ok {
		delete(s.logins, key)
	}
	s.mu.Unlock()
	cookie(w, loginCookie, "", 0)
	fail := func() {
		logger.Warn("console_login", "result", "denied")
		http.Redirect(w, r, consolePath+"?error=login", http.StatusSeeOther)
	}
	if !ok || !s.now().Before(l.expires) || q.Has("error") || len(q["code"]) != 1 || q.Get("code") == "" || len(q["state"]) != 1 || q.Get("state") != l.state {
		fail()
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), minTime(l.expires, s.now().Add(8*time.Second)))
	defer cancel()
	p, err := s.identity.Exchange(ctx, q.Get("code"), l.nonce, l.verifier)
	now := s.now()
	if err != nil || ctx.Err() != nil || p.ID == "" || !p.Expires.After(now.Add(time.Second)) {
		fail()
		return
	}
	allowed := []string{}
	for cluster, groups := range s.groups {
		if slices.ContainsFunc(p.Groups, func(g string) bool { return slices.Contains(groups, g) }) {
			allowed = append(allowed, cluster)
		}
	}
	slices.Sort(allowed)
	id := randomID()
	u := &session{owner: digest(p.ID), csrf: randomID(), clusters: allowed, expires: minTime(p.Expires, now.Add(sessionTTL))}
	s.mu.Lock()
	s.expireLocked()
	if s.closed || !s.now().Before(l.expires) || !l.expires.Add(-loginTTL).After(s.revokedAt[u.owner]) {
		s.mu.Unlock()
		fail()
		return
	}
	// 新身份断言只缩小其他浏览器的权限，不能扩大已有会话的范围。
	s.restrictLocked(u.owner, allowed)
	s.logoutLocked(cookieKey(r, sessionCookie))
	if len(s.sessions) >= maxEntries {
		s.mu.Unlock()
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	s.sessions[digest(id)] = u
	s.mu.Unlock()
	cookie(w, sessionCookie, id, u.expires.Sub(now))
	target := consolePath
	if l.pendingID != "" {
		target += "?request=" + url.QueryEscape(l.pendingID)
	}
	logger.Info("console_login", "actor", u.owner[:12], "result", "ok")
	http.Redirect(w, r, target, http.StatusSeeOther)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// RevokeSubject 可供可信身份源的停用通知调用。无外部通知时以会话上限约束权限窗口。
func (s *Server) RevokeSubject(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked()
	owner := digest(id)
	s.revokedAt[owner] = s.now()
	s.restrictLocked(owner, nil)
}

func (s *Server) restrictLocked(owner string, allowed []string) {
	for key, u := range s.sessions {
		if u.owner != owner {
			continue
		}
		if allowed == nil {
			s.logoutLocked(key)
			continue
		}
		keep := slices.DeleteFunc(slices.Clone(u.clusters), func(c string) bool { return !slices.Contains(allowed, c) })
		if len(keep) == len(u.clusters) {
			continue
		}
		// 请求可在锁外读取会话，替换整个对象以保留不可变快照。
		updated := *u
		updated.clusters = keep
		s.sessions[key] = &updated
		maps.DeleteFunc(s.codes, func(_ string, c code) bool { return c.session == key && !slices.Contains(keep, c.cluster) })
		for k, g := range s.grants {
			if g.session == key && !slices.Contains(keep, g.cluster) {
				s.revokeLocked(k, "group_removed")
			}
		}
	}
}

func (s *Server) logoutLocked(key string) {
	if _, ok := s.sessions[key]; !ok {
		return
	}
	delete(s.sessions, key)
	for k, c := range s.codes {
		if c.session == key {
			delete(s.codes, k)
		}
	}
	for k, g := range s.grants {
		if g.session == key {
			s.revokeLocked(k, "session_end")
		}
	}
}

func (s *Server) expireLocked() {
	now := s.now()
	maps.DeleteFunc(s.revokedAt, func(_ string, when time.Time) bool { return !now.Before(when.Add(loginTTL)) })
	maps.DeleteFunc(s.logins, func(_ string, l login) bool { return !now.Before(l.expires) })
	maps.DeleteFunc(s.pending, func(_ string, p request) bool { return !now.Before(p.expires) })
	maps.DeleteFunc(s.codes, func(_ string, c code) bool { return !now.Before(c.expires) })
	for k, g := range s.grants {
		if !now.Before(g.expires) {
			s.revokeLocked(k, "expired")
		}
	}
	for k, u := range s.sessions {
		if !now.Before(u.expires) {
			s.logoutLocked(k)
		}
	}
}

func (s *Server) admin(w http.ResponseWriter, r *http.Request) {
	key := cookieKey(r, sessionCookie)
	s.mu.Lock()
	s.expireLocked()
	u := s.sessions[key]
	s.mu.Unlock()
	if u == nil {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.adminGet(w, r, key, u)
	case http.MethodPost:
		if r.Header.Get("Origin") != s.origin || !contentType(r, "application/json") || subtle.ConstantTimeCompare([]byte(r.Header.Get("X-CSRF-Token")), []byte(u.csrf)) != 1 {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		s.adminPost(w, r, key, u)
	default:
		w.Header().Set("Allow", "GET, POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

type clusterAccess struct {
	ID      string `json:"id"`
	Enabled bool   `json:"enabled"`
}

func (s *Server) adminGet(w http.ResponseWriter, r *http.Request, key string, u *session) {
	cluster := r.URL.Query().Get("cluster")
	if r.URL.Path != "/admin/api/session" && !slices.Contains(u.clusters, cluster) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	switch r.URL.Path {
	case "/admin/api/session":
		id := r.URL.Query().Get("request")
		s.mu.Lock()
		if s.sessions[key] != u || !s.now().Before(u.expires) {
			s.mu.Unlock()
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		clusters := make([]clusterAccess, 0, len(u.clusters))
		for _, name := range u.clusters {
			clusters = append(clusters, clusterAccess{ID: name, Enabled: s.enabled[name]})
		}
		body := map[string]any{"version": config.Version, "clusters": clusters, "endpoint": s.origin + resourcePath, "csrf": u.csrf}
		if id != "" {
			if !s.pendingValidLocked(r, id) {
				s.mu.Unlock()
				w.WriteHeader(http.StatusGone)
				return
			}
			now := s.now()
			lifetime := minTime(u.expires, now.Add(grantTTL)).Sub(now)
			body["request"] = map[string]any{"id": id, "client": s.pending[id].client.Name, "expires_in": int(lifetime.Seconds())}
		}
		s.mu.Unlock()
		respond(w, http.StatusOK, body)
	case "/admin/api/grants":
		s.mu.Lock()
		if s.sessions[key] != u || !s.now().Before(u.expires) {
			s.mu.Unlock()
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		list := s.listLocked(cluster)
		s.mu.Unlock()
		respond(w, http.StatusOK, map[string]any{"grants": list})
	case "/admin/api/preview":
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		data, err := s.snapshot(ctx, cluster, "")
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		s.mu.Lock()
		valid := s.sessions[key] == u && s.now().Before(u.expires)
		s.mu.Unlock()
		if !valid {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		respond(w, http.StatusOK, data)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

type decision struct {
	Cluster string `json:"cluster"`
	Enabled *bool  `json:"enabled"`
	ID      string `json:"id"`
	Request string `json:"request"`
	Allow   *bool  `json:"allow"`
}

func (s *Server) adminPost(w http.ResponseWriter, r *http.Request, key string, u *session) {
	var d decision
	if !decode(r, &d) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	if s.sessions[key] != u || !s.now().Before(u.expires) {
		s.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	status, redirect := s.decideLocked(r, d, key, u)
	s.mu.Unlock()
	if status == http.StatusNoContent && r.URL.Path == "/admin/api/logout" {
		cookie(w, sessionCookie, "", 0)
	}
	if redirect != "" {
		cookie(w, consentCookie, "", 0)
		respond(w, status, map[string]string{"redirect": redirect})
		return
	}
	w.WriteHeader(status)
}

func (s *Server) decideLocked(r *http.Request, d decision, key string, u *session) (int, string) {
	if r.URL.Path == "/admin/api/logout" {
		s.logoutLocked(key)
		return http.StatusNoContent, ""
	}
	if r.URL.Path == "/admin/api/consent" {
		return s.consentLocked(r, d, key, u)
	}
	if !slices.Contains(u.clusters, d.Cluster) {
		return http.StatusForbidden, ""
	}
	switch r.URL.Path {
	case "/admin/api/access":
		if d.Enabled == nil {
			return http.StatusBadRequest, ""
		}
		s.enabled[d.Cluster] = *d.Enabled
		if !*d.Enabled {
			maps.DeleteFunc(s.codes, func(_ string, c code) bool { return c.cluster == d.Cluster })
			for k, g := range s.grants {
				if g.cluster == d.Cluster {
					s.revokeLocked(k, "disabled")
				}
			}
		}
		logger.Info("console_access", "actor", u.owner[:12], "cluster", d.Cluster, "enabled", *d.Enabled)
	case "/admin/api/revoke":
		for k, g := range s.grants {
			if g.cluster == d.Cluster && g.id == d.ID {
				s.revokeLocked(k, "manual")
				logger.Info("console_revoke", "actor", u.owner[:12], "cluster", d.Cluster)
				return http.StatusNoContent, ""
			}
		}
		return http.StatusNotFound, ""
	default:
		return http.StatusNotFound, ""
	}
	return http.StatusNoContent, ""
}
