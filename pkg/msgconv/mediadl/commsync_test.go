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

package mediadl

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	linktransport "github.com/havenms/bridge-linktransport"
	"go.mau.fi/util/exhttp"

	"go.mau.fi/mautrix-meta/pkg/commsync"
)

type fileLink struct {
	body  string
	hosts []string
}

func (f *fileLink) RoundTrip(req *http.Request) (*http.Response, error) {
	f.hosts = append(f.hosts, req.URL.Host)
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Length": {strconv.Itoa(len(f.body))}},
		ContentLength: int64(len(f.body)),
		Body:          io.NopCloser(strings.NewReader(f.body)),
		Request:       req,
	}, nil
}

// A Meta CDN file goes through the link of its login, and a download that
// names no login is refused: the bridge never fetches a file itself.
func TestCDNFilesGoThroughTheLink(t *testing.T) {
	SetHTTP(exhttp.ClientSettings{})
	files := []string{
		"https://scontent-iad3-1.xx.fbcdn.net/v/t39.jpg",
		"https://scontent.cdninstagram.com/v/t51.jpg",
		"https://cdn.fbsbx.com/v/t59.pdf",
		"https://mmg.whatsapp.net/v/t62.jpg",
	}
	for _, file := range files {
		_, _, err := DownloadMedia(context.Background(), "image/*", file, 1<<20)
		if linkErr, ok := linktransport.AsError(err); !ok || linkErr.Code != linktransport.CodeNoGateway {
			t.Fatalf("%s without a login: got %v; want the refusal of the link", file, err)
		}
	}
	link := &fileLink{body: "northwind"}
	ctx := commsync.WithLink(context.Background(), link)
	for _, file := range files {
		_, reader, err := DownloadMedia(ctx, "image/*", file, 1<<20)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		data, _ := io.ReadAll(reader)
		_ = reader.Close()
		if string(data) != "northwind" {
			t.Fatalf("%s: got %q", file, data)
		}
	}
	if len(link.hosts) != len(files) {
		t.Fatalf("the link carried %d of %d files", len(link.hosts), len(files))
	}
	if got, _ := DownloadAvatar(ctx, files[0]); string(got) != "northwind" {
		t.Fatal("an avatar did not come through the link")
	}
}

func TestSetProxyKeepsTheLink(t *testing.T) {
	SetHTTP(exhttp.ClientSettings{})
	SetProxy("socks5://127.0.0.1:1080")
	if _, ok := mediaHTTPClient.Transport.(*commsync.ContextTransport); !ok {
		t.Fatal("a proxy replaced the link")
	}
}
