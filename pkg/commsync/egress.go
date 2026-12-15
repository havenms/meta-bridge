// mautrix-meta - A Matrix-Facebook Messenger and Instagram DM puppeting bridge.
// Copyright (C) 2026 CommSync
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package commsync

// Where each Meta request leaves from: always the person's own computer.
//
// Every request of a login goes through the link gateway, and a program on
// the person's computer makes it (github.com/havenms/bridge-linktransport).
// That covers the pages, the GraphQL and Lightspeed calls, the uploads, the
// WebSockets (the transport carries the upgrade), and every media file on a
// Meta CDN host. A CDN download from the bridge box would show Meta the same
// server address fetching the files of many people, so none leaves from
// it. The bridge has no direct pool, and no request falls back to one.
//
// A media download runs on one shared client (msgconv/mediadl). Its
// transport, ContextTransport, finds the link of the login in the context
// of each request, and refuses a request that names no login.
//
// This file is the only place that builds a transport. The test in
// transport_guard_test.go fails on any other.

import (
	"context"
	"net/http"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
)

// LinkTransport returns the transport for one sign-in. A sign-in with no
// credential, or a bridge with no gateway, gets a transport that refuses
// every request.
func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {
	return linktransport.New(gatewayURL, linkLogin)
}

// LinkHolder is a network client of one login that knows its link.
type LinkHolder interface {
	CommSyncLink() http.RoundTripper
}

type linkContextKey struct{}

// WithLink returns a context whose requests go through link.
func WithLink(ctx context.Context, link http.RoundTripper) context.Context {
	if link == nil {
		return ctx
	}
	return context.WithValue(ctx, linkContextKey{}, link)
}

// LinkFrom returns the link that WithLink put in ctx, or nil.
func LinkFrom(ctx context.Context) http.RoundTripper {
	link, _ := ctx.Value(linkContextKey{}).(http.RoundTripper)
	return link
}

// ContextTransport sends each request through the link of its login. It
// reads the link from the request context: first WithLink, then Resolve.
// A request with neither is refused with a link error, never sent direct.
type ContextTransport struct {
	// Resolve finds the link of a context that has no WithLink value, for
	// example from the login that the caller put in the context. Optional.
	Resolve func(ctx context.Context) http.RoundTripper
}

func (t *ContextTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	link := LinkFrom(ctx)
	if link == nil && t.Resolve != nil {
		link = t.Resolve(ctx)
	}
	if link == nil {
		link = linktransport.Refusing
	}
	return link.RoundTrip(req)
}

// NewLinkClient is an http.Client whose every request goes through link. A
// WebSocket library can dial with it: the transport carries the upgrade.
func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{Transport: link, Timeout: timeout}
}
