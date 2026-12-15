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

// Where each Meta request leaves from.
//
// A request that carries the session of the person goes through the link
// gateway, and a program on the person's own computer makes it
// (github.com/havenms/bridge-linktransport). That is every request to a
// Meta host: the pages, the GraphQL and Lightspeed calls, the uploads, and
// the WebSockets (the transport carries the upgrade).
//
// A media file on a Meta CDN host is different. Its URL is signed and
// carries no session, and the download sends no cookie
// (msgconv/mediadl/download.go). The bridge fetches those files itself, so
// a large video never crosses the person's home connection. Only the hosts
// of CDNSuffixes leave from the bridge; every other host goes through the
// link, and the link refuses a host that its manifest does not list.
//
// This file is the only place that builds a transport. The test in
// transport_guard_test.go fails on any other.

import (
	"errors"
	"net/http"
	"strings"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
)

// CDNSuffixes are the host suffixes of the signed media hosts of Meta. A
// request to one of them leaves from the bridge.
var CDNSuffixes = []string{".fbcdn.net", ".cdninstagram.com", ".fbsbx.com", ".whatsapp.net"}

// isDirectRequest is true for a request that leaves from the bridge: a GET or
// HEAD over https to a CDN host. An upload to a CDN host carries a token of
// the account, so it goes through the link.
func isDirectRequest(req *http.Request) bool {
	return req.URL != nil && req.URL.Scheme == "https" && IsCDNHost(req.URL.Hostname()) &&
		(req.Method == "" || req.Method == http.MethodGet || req.Method == http.MethodHead)
}

// IsCDNHost is true for a host under one of CDNSuffixes.
func IsCDNHost(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	for _, suffix := range CDNSuffixes {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}

// LinkTransport returns the transport for one sign-in. A sign-in with no
// credential, or a bridge with no gateway, gets a transport that refuses
// every request.
func LinkTransport(gatewayURL, linkLogin string) *linktransport.Transport {
	return linktransport.New(gatewayURL, linkLogin)
}

// ErrNotCDN is the error of a direct download from a host that is not a CDN
// host of Meta.
var ErrNotCDN = errors.New("commsync: only a download from a Meta CDN host can leave without the link")

// CDNTransport sends a GET or HEAD to a CDN host of Meta from the bridge,
// and refuses every other request. Base is the pool that makes the request.
type CDNTransport struct {
	Base http.RoundTripper
}

func (t *CDNTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !isDirectRequest(req) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, ErrNotCDN
	}
	return t.Base.RoundTrip(req)
}

// directPool is the one pool that reaches a CDN host without the link.
var directPool = func() http.RoundTripper {
	pool := http.DefaultTransport.(*http.Transport).Clone()
	pool.Proxy = nil
	pool.ResponseHeaderTimeout = time.Minute
	return pool
}()

// NewCDNTransport is a CDNTransport on the shared direct pool.
func NewCDNTransport() *CDNTransport {
	return &CDNTransport{Base: directPool}
}

// SplitTransport sends a CDN download from the bridge, and every other
// request through Link.
type SplitTransport struct {
	Link http.RoundTripper
	CDN  http.RoundTripper
}

func (t *SplitTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if isDirectRequest(req) {
		return t.CDN.RoundTrip(req)
	}
	return t.Link.RoundTrip(req)
}

// NewSplitClient is an http.Client for a client that fetches both kinds:
// the WhatsApp-protocol media of an end-to-end encrypted Messenger chat. It
// follows no redirect, so a CDN answer can never send the request to
// another host from the bridge.
func NewSplitClient(link http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{
		Transport: &SplitTransport{Link: link, CDN: NewCDNTransport()},
		Timeout:   timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NewLinkClient is an http.Client whose every request goes through link. A
// WebSocket library can dial with it: the transport carries the upgrade.
func NewLinkClient(link http.RoundTripper, timeout time.Duration) *http.Client {
	return &http.Client{Transport: link, Timeout: timeout}
}
