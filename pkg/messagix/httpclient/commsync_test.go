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

package httpclient

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	linktransport "github.com/havenms/bridge-linktransport"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"

	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
)

type fakeParent struct{ log zerolog.Logger }

func (fakeParent) GetPlatform() types.Platform  { return types.Instagram }
func (f fakeParent) GetLogger() *zerolog.Logger { return &f.log }
func (fakeParent) GetCookies() *cookies.Cookies { return &cookies.Cookies{} }
func (fakeParent) GetEndpoint(string) string    { return "https://www.instagram.com" }
func (fakeParent) IsAuthenticated() bool        { return true }

type recorder struct{ urls []string }

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.urls = append(r.urls, req.URL.String())
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}, Request: req}, nil
}

func newTestClient() *HTTPClient {
	return NewHTTPClient(fakeParent{zerolog.Nop()}, nil, exhttp.ClientSettings{})
}

func TestANewClientRefusesEveryRequest(t *testing.T) {
	c := newTestClient()
	for _, client := range []*http.Client{c.HTTP, c.uploadClient(), c.lsSyncClient(), c.GetWebsocketDialer().HTTPClient} {
		_, err := client.Get("https://www.instagram.com/")
		linkErr, ok := linktransport.AsError(err)
		if !ok || linkErr.Code != linktransport.CodeNoGateway {
			t.Fatalf("got %v; want the refusal of the link", err)
		}
	}
}

func TestEveryPoolUsesTheLink(t *testing.T) {
	c := newTestClient()
	link := &recorder{}
	c.SetLinkTransport(link, "lnk_northwind")
	check := func(stage string) {
		t.Helper()
		link.urls = nil
		for _, client := range []*http.Client{c.HTTP, c.uploadClient(), c.lsSyncClient(), c.GetWebsocketDialer().HTTPClient} {
			if _, err := client.Get("https://i.instagram.com/api/v1/"); err != nil {
				t.Fatalf("%s: %v", stage, err)
			}
		}
		if len(link.urls) != 4 {
			t.Fatalf("%s: the link carried %d of 4 requests", stage, len(link.urls))
		}
	}
	check("set")
	c.SetConfig(exhttp.ClientSettings{})
	check("after SetConfig")
	c.SetTransportOverride(&recorder{})
	check("after an override")
	c.SetTransportOverride(nil)
	check("after the override is cleared")
	if err := c.SetProxy("socks5://127.0.0.1:1080"); err != nil {
		t.Fatal(err)
	}
	check("after a proxy")
	c.SetInstagramNativeMode(true)
	check("after the native mode")
	if c.LinkLogin() != "lnk_northwind" {
		t.Fatal("the link credential is lost")
	}
	c.SetLinkTransport(nil, "")
	if _, err := c.HTTP.Get("https://www.instagram.com/"); !errors.As(err, new(*linktransport.Error)) {
		t.Fatalf("a nil link must refuse: %v", err)
	}
}
