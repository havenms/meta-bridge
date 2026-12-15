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
	"bufio"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// networkSite matches a line that can build or pick a network path: a
// client, a transport, a dialer, a proxy, or a pool of settings.
var networkSite = regexp.MustCompile(`req\.C\(\)|\.Compile\(\)|http\.DefaultClient|http\.DefaultTransport|http\.Client\{|http\.Transport\{|websocket\.Dial\(|whatsmeow\.NewClient\(|GetHTTPClientSettings\(|SetProxyAddress\(|SetSOCKSProxy\(|net\.Dial|tls\.Dial|DialContext|http\.(Get|Post|Head|PostForm)\(|NewHTTPClient\(|utls\.UClient\(`)

// devTools are main packages that neither bridge binary builds.
var devTools = []string{"cmd/dgwparse", "cmd/lscli", "pkg/messagix/bloks/cmd", "pkg/messagix/bloks/cmd_new"}

// knownSites are the network sites of the tree, each with why it cannot
// reach Meta except through the link (or, for a CDN download, from the
// bridge to a CDN host only). A new site fails the test until a person
// checks it and adds it here.
var knownSites = map[string]string{
	// The media downloader: the next line replaces the transport with
	// ContextTransport (the link of the login), and TestMediaUsesTheLink
	// checks it.
	"pkg/msgconv/mediadl/download.go|mediaHTTPClient = settings.WithGlobalTimeout(5 * time.Minute).Compile()": "link",
	// The encrypted-chat client: useLinkForE2EE sets all three of its pools
	// before Connect, and SetProxyAddress is never called.
	`pkg/messagix/e2ee-client.go|e2eeClient := whatsmeow.NewClient(c.device, waLog.Zerolog(c.Logger.With().Str("component", "whatsmeow").Logger()))`: "link",
	// Every messagix client: NewHTTPClient starts on linktransport.Refusing,
	// and SetConfig points every pool at the link (useLink).
	"pkg/messagix/client.go|cli.http = httpclient.NewHTTPClient(cli, cli.configs, cfg.ClientSettings)":                                                               "link",
	"pkg/instameow/client.go|c.http = httpclient.NewHTTPClient(c, c.configs, params.Settings)":                                                                       "link",
	"pkg/messagix/httpclient/http.go|func NewHTTPClient(cli Client, configs *Configs, settings exhttp.ClientSettings) *HTTPClient {":                                 "link",
	"pkg/messagix/httpclient/http.go|c.websocketClient = &http.Client{Transport: link, Timeout: WebsocketHandshakeTimeout}":                                          "link",
	"pkg/messagix/httpclient/http.go|wsClient := req.C().ImpersonateChrome()":                                                                                        "replaced by useLink",
	"pkg/messagix/httpclient/http.go|c.websocketClient = req.WithTransportOverride(c.HTTPSettings.WithGlobalTimeout(WebsocketHandshakeTimeout), wsClient).Compile()": "replaced by useLink",
	"pkg/messagix/httpclient/http.go|c.HTTP = req.WithTransportOverride(c.HTTPSettings, reqClient).Compile()":                                                        "replaced by useLink",
	"pkg/messagix/httpclient/http.go|c.uploadHTTP = req.WithTransportOverride(uploadSettings, uploadReqClient).Compile()":                                            "replaced by useLink",
	"pkg/messagix/httpclient/http.go|c.lsSyncHTTP = req.WithTransportOverride(lsSyncSettings, lsSyncReqClient).Compile()":                                            "replaced by useLink",
	"pkg/messagix/httpclient/http.go|reqClient := req.C()":                                                                                                           "replaced by useLink",
	"pkg/messagix/httpclient/http.go|uconn := utls.UClient(plainConn, &utls.Config{":                                                                                 "TLS of an owned pool that useLink replaces",
	// The socket dials with the client of GetWebsocketDialer: the link.
	"pkg/messagix/dgw/socket.go|wsConn, resp, dialErr := websocket.Dial(ctx, s.getConnURL(), &s.DialOpts)": "link",
	// Settings that only feed the pools above.
	"pkg/igconnector/client.go|Settings:          ic.Main.Bridge.GetHTTPClientSettings(),":            "settings",
	"pkg/igconnector/login.go|Settings:                  conn.Bridge.GetHTTPClientSettings(),":        "settings",
	"pkg/igconnector/login_native.go|Settings:                  conn.Bridge.GetHTTPClientSettings(),": "settings; a native client keeps the refusing transport",
	"pkg/igconnector/connector.go|cfg := ic.Bridge.GetHTTPClientSettings()":                           "settings",
	"pkg/connector/client.go|ClientSettings:            m.Bridge.GetHTTPClientSettings(),":            "settings",
	"pkg/connector/connector.go|cfg := m.Bridge.GetHTTPClientSettings()":                              "settings",
	// This package.
	"pkg/commsync/egress.go|return &http.Client{Transport: link, Timeout: timeout}":  "NewLinkClient",
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(filepath.Dir(wd))
}

// TestNoDirectPathToMeta fails on a network site that the table does not
// list, and on a listed site that is gone.
func TestNoDirectPathToMeta(t *testing.T) {
	root := repoRoot(t)
	found := map[string]bool{}
	for _, dir := range []string{"pkg", "cmd"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			if d.IsDir() {
				for _, tool := range devTools {
					if rel == tool {
						return filepath.SkipDir
					}
				}
				return nil
			}
			if !strings.HasSuffix(rel, ".go") || strings.HasSuffix(rel, "_test.go") {
				return nil
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			defer f.Close()
			scanner := bufio.NewScanner(f)
			scanner.Buffer(make([]byte, 1024*1024), 1024*1024)
			for scanner.Scan() {
				line := strings.TrimSpace(scanner.Text())
				if strings.HasPrefix(line, "//") || !networkSite.MatchString(line) {
					continue
				}
				key := rel + "|" + line
				found[key] = true
				if _, ok := knownSites[key]; !ok {
					t.Errorf("new network site: %s\n  %s\nCheck that it reaches Meta only through CommSync Link, then add it to knownSites.", rel, line)
				}
			}
			return scanner.Err()
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	for key := range knownSites {
		if !found[key] {
			t.Errorf("a listed network site is gone; remove it from knownSites: %s", key)
		}
	}
}

// TestMediaUsesTheLink: a Meta CDN file leaves from the person's computer,
// never from the bridge. The shared downloader and the encrypted-chat
// client both get the link, and no file keeps a CDN host list that could
// route around it.
func TestMediaUsesTheLink(t *testing.T) {
	root := repoRoot(t)
	read := func(rel string) string {
		data, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	if !strings.Contains(read("pkg/msgconv/mediadl/download.go"), "mediaHTTPClient.Transport = &commsync.ContextTransport{Resolve: linkOfLogin}") {
		t.Error("the media downloader does not use the link of its login")
	}
	if !strings.Contains(read("pkg/connector/commsync.go"), "cli.SetMediaHTTPClient(commsync.NewLinkClient(link,") {
		t.Error("the encrypted-chat media client does not use the link")
	}
	cdn := regexp.MustCompile(`(?i)CDNSuffixes|CDNTransport|directPool|SplitTransport`)
	err := filepath.WalkDir(filepath.Join(root, "pkg"), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		if loc := cdn.FindStringIndex(read(mustRel(t, root, path))); loc != nil {
			t.Errorf("%s: a direct path for CDN files is back", mustRel(t, root, path))
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func mustRel(t *testing.T, root, path string) string {
	t.Helper()
	rel, err := filepath.Rel(root, path)
	if err != nil {
		t.Fatal(err)
	}
	return rel
}
