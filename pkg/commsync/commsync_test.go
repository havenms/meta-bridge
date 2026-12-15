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

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type fakeStore struct {
	msgs   map[id.EventID]*database.Message
	logins map[networkid.UserLoginID]*database.UserLogin
}

func (f fakeStore) GetPartByMXID(_ context.Context, mxid id.EventID) (*database.Message, error) {
	return f.msgs[mxid], nil
}

func (f fakeStore) GetLoginByID(_ context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return f.logins[loginID], nil
}

const (
	hana  = id.UserID("@hana:northwind.example")
	other = id.UserID("@other:northwind.example")
)

func TestMessageDelivered(t *testing.T) {
	at := time.UnixMilli(1765800000000)
	store := fakeStore{
		msgs: map[id.EventID]*database.Message{
			"$taken":  {ID: "mid.1", SenderMXID: hana, Timestamp: at, Room: networkid.PortalKey{ID: "1", Receiver: "100"}},
			"$noid":   {SenderMXID: hana},
			"$theirs": {ID: "mid.2", SenderMXID: other},
			"$moved":  {ID: "mid.3", SenderMXID: hana, Room: networkid.PortalKey{ID: "2", Receiver: "200"}},
			"$orphan": {ID: "mid.4", SenderMXID: hana, Room: networkid.PortalKey{ID: "3", Receiver: "300"}},
		},
		logins: map[networkid.UserLoginID]*database.UserLogin{
			"100": {UserMXID: hana},
			"200": {UserMXID: other},
		},
	}
	cases := map[id.EventID]RespMessage{
		"$taken":   {Delivered: true, At: at.UnixMilli()},
		"$noid":    {},
		"$theirs":  {},
		"$moved":   {},
		"$orphan":  {Delivered: true},
		"$missing": {},
	}
	for evt, want := range cases {
		got, err := messageDelivered(context.Background(), store, hana, evt)
		if err != nil || got != want {
			t.Errorf("%s: got %+v, %v; want %+v", evt, got, err, want)
		}
	}
}

func TestForceSettings(t *testing.T) {
	cfg := &bridgeconfig.Config{}
	if !ForceMessageStatusEvents(cfg) || !cfg.Matrix.MessageStatusEvents || ForceMessageStatusEvents(cfg) {
		t.Fatal("message_status_events is not forced on once")
	}
	bc := &bridgeconfig.BridgeConfig{}
	bc.CleanupOnLogout.Enabled = true
	if !ForceNoLogoutCleanup(bc) || bc.CleanupOnLogout.Enabled || ForceNoLogoutCleanup(bc) {
		t.Fatal("cleanup_on_logout is not forced off once")
	}
	if ForceMessageStatusEvents(nil) || ForceNoLogoutCleanup(nil) {
		t.Fatal("a nil config changed")
	}
}

func TestTakeLinkLogin(t *testing.T) {
	fields := map[string]string{"c_user": "1", LinkLoginField: "lnk_northwind"}
	if got := TakeLinkLogin(fields); got != "lnk_northwind" {
		t.Fatalf("got %q", got)
	}
	if _, ok := fields[LinkLoginField]; ok || len(fields) != 1 {
		t.Fatalf("the credential stayed in the cookies: %v", fields)
	}
}

func linkErr(code string) error {
	_, err := linktransport.New("", "").RoundTrip(httptest.NewRequest(http.MethodGet, "https://www.facebook.com/", nil))
	if code == linktransport.CodeNoGateway {
		return err
	}
	return &linktransport.Error{Code: code}
}

func TestWrapSendError(t *testing.T) {
	plain := errors.New("meta said no")
	if WrapSendError(plain) != plain {
		t.Fatal("a plain error changed")
	}
	var status bridgev2.MessageStatus
	if !errors.As(WrapSendError(linkErr(linktransport.CodeDeviceOffline)), &status) {
		t.Fatal("not a message status")
	}
	if status.ErrorReason != LinkSendStatusDeviceOffline || !status.IsCertain || status.Status != event.MessageStatusFail ||
		!strings.Contains(status.Message, "CommSync Link unavailable") {
		t.Fatalf("offline: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeTunnelLost)), &status) {
		t.Fatal("not a message status")
	}
	if status.IsCertain || status.Status != event.MessageStatusFail || !strings.Contains(status.Message, "CommSync Link interrupted") {
		t.Fatalf("interrupted: %+v", status)
	}
	if !errors.As(WrapSendError(linkErr(linktransport.CodeNoGateway)), &status) || status.ErrorReason != event.MessageStatusNetworkError || !status.IsCertain {
		t.Fatalf("no gateway: %+v", status)
	}
}

func TestLinkUnavailable(t *testing.T) {
	if LinkUnavailable(errors.New("x")) != nil {
		t.Fatal("a plain error mapped")
	}
	var resp bridgev2.RespError
	if !errors.As(LinkUnavailable(linkErr(linktransport.CodeDeviceOffline)), &resp) {
		t.Fatal("not a RespError")
	}
	if resp.ErrCode != "COM.COMMSYNC.LINK_UNAVAILABLE" || resp.ExtraData[LinkErrorExtraField] != linktransport.CodeDeviceOffline {
		t.Fatalf("got %+v", resp)
	}
}

func TestValidateGatewayURL(t *testing.T) {
	if ValidateGatewayURL("") != nil || ValidateGatewayURL("http://127.0.0.1:8444") != nil {
		t.Fatal("a good value failed")
	}
	if ValidateGatewayURL("http://gateway.northwind.example:8444") == nil || ValidateGatewayURL("ftp://127.0.0.1") == nil {
		t.Fatal("a plain http gateway off loopback passed")
	}
}

func TestIsCDNHost(t *testing.T) {
	for host, want := range map[string]bool{
		"scontent-iad3-1.xx.fbcdn.net":    true,
		"instagram.fbom1-1.fna.fbcdn.net": true,
		"scontent.cdninstagram.com":       true,
		"cdn.fbsbx.com":                   true,
		"mmg.whatsapp.net":                true,
		"www.facebook.com":                false,
		"rupload.facebook.com":            false,
		"i.instagram.com":                 false,
		"fbcdn.net.northwind.example":     false,
		"evilfbcdn.net":                   false,
	} {
		if IsCDNHost(host) != want {
			t.Errorf("%s: want %v", host, want)
		}
	}
}

type recorder struct{ hosts []string }

func (r *recorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.hosts = append(r.hosts, req.URL.Host)
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
}

func TestSplitTransportRoutes(t *testing.T) {
	link, cdn := &recorder{}, &recorder{}
	split := &SplitTransport{Link: link, CDN: &CDNTransport{Base: cdn}}
	for _, raw := range []string{
		"https://scontent.xx.fbcdn.net/v/t1.jpg",
		"https://rupload.facebook.com/messenger_image/1",
		"http://scontent.xx.fbcdn.net/plain.jpg",
		"https://web.whatsapp.com/ws",
	} {
		u, _ := url.Parse(raw)
		if _, err := split.RoundTrip(&http.Request{URL: u, Header: http.Header{}}); err != nil {
			t.Fatal(err)
		}
	}
	upload, _ := url.Parse("https://mmg.whatsapp.net/wa-msgr/mms/image/token")
	if _, err := split.RoundTrip(&http.Request{Method: http.MethodPost, URL: upload, Header: http.Header{}}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(cdn.hosts, ",") != "scontent.xx.fbcdn.net" {
		t.Fatalf("direct hosts: %v", cdn.hosts)
	}
	if len(link.hosts) != 4 || link.hosts[3] != "mmg.whatsapp.net" {
		t.Fatalf("link hosts: %v", link.hosts)
	}
}

func TestCDNTransportRefusesOtherHosts(t *testing.T) {
	cdn := &recorder{}
	tr := &CDNTransport{Base: cdn}
	for _, raw := range []string{"https://www.facebook.com/", "http://scontent.xx.fbcdn.net/a", "https://i.instagram.com/api"} {
		u, _ := url.Parse(raw)
		if _, err := tr.RoundTrip(&http.Request{URL: u}); !errors.Is(err, ErrNotCDN) {
			t.Fatalf("%s: got %v", raw, err)
		}
	}
	if len(cdn.hosts) != 0 {
		t.Fatalf("a refused host left: %v", cdn.hosts)
	}
}

func TestSplitClientFollowsNoRedirect(t *testing.T) {
	client := NewSplitClient(&recorder{}, time.Second)
	if client.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("the split client follows a redirect")
	}
}
