package console

import (
	"context"
	"net/url"
	"slices"
	"testing"
	"time"
)

type revokeOnExchange struct {
	testIdentity
	s *Server
}

func (id revokeOnExchange) Exchange(ctx context.Context, code, nonce, verifier string) (Principal, error) {
	p, err := id.testIdentity.Exchange(ctx, code, nonce, verifier)
	id.s.RevokeSubject(p.ID)
	return p, err
}

func TestRevokeDuringExchange(t *testing.T) {
	b := newBrowser(t, []string{"ops"}, nil)
	b.server.identity = revokeOnExchange{b.id, b.server}
	h := b.get("/admin/login", 303, nil)
	u, err := url.Parse(h.Get("Location"))
	if err != nil {
		t.Fatal("invalid redirect")
	}
	b.get(callbackPath+"?code="+randomID()+"&state="+u.Query().Get("state"), 303, nil)
	b.get("/admin/api/session", 401, nil)
}

func TestPartialGroupRemoval(t *testing.T) {
	b := newBrowser(t, []string{"ops", "other"}, nil)
	token := b.grant()
	s := b.server
	s.mu.Lock()
	g := s.grants[digest(token)]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s.grants["second"] = &grant{session: g.session, cluster: "beta", owner: g.owner, ctx: ctx, cancel: cancel, expires: g.expires}
	s.codes["second"] = code{session: g.session, cluster: "beta", expires: g.expires}
	s.restrictLocked(g.owner, []string{"alpha"})
	_, exists := s.codes["second"]
	s.mu.Unlock()
	if exists || ctx.Err() == nil || g.ctx.Err() != nil {
		t.Fatal("group removal must invalidate only the lost cluster")
	}
	b.do("GET", resourcePath, "", token, 405, nil)
	b.get("/admin/api/preview?cluster=beta", 403, nil)
	var result struct{ Clusters []clusterAccess }
	b.get("/admin/api/session", 200, &result)
	if !slices.Equal(result.Clusters, []clusterAccess{{ID: "alpha", Enabled: true}}) {
		t.Fatal("unexpected surviving permissions")
	}
}

func TestExpiredGrantAndCode(t *testing.T) {
	for _, item := range []string{"grant", "code", "request", "session"} {
		t.Run(item, func(t *testing.T) {
			b := newBrowser(t, []string{"ops"}, nil)
			advance := func(delta time.Duration) {
				start := time.Now()
				b.server.mu.Lock()
				b.server.now = func() time.Time { return start.Add(delta + time.Second) }
				b.server.mu.Unlock()
			}
			switch item {
			case "grant":
				token := b.grant()
				advance(grantTTL)
				b.do("GET", resourcePath, "", token, 401, nil)
			case "code":
				v := b.approve()
				advance(codeTTL)
				b.do("POST", "/oauth/token", v.Encode(), "", 400, nil)
			case "request":
				b.begin(randomID())
				b.login()
				advance(consentTTL)
				b.get("/admin/api/session?request="+b.pending, 410, nil)
			case "session":
				b.login()
				advance(sessionTTL)
				b.get("/admin/api/session", 401, nil)
			}
		})
	}
}
