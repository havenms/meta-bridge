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

package connector

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/commsync"
	"go.mau.fi/mautrix-meta/pkg/messagix/securehistory"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

// archive is a fake Messenger secure history of one encrypted chat. It
// pages like fetchEncryptedHistory: a page holds the messages before the
// cursor time, oldest first, and its cursor is the time of its oldest one.
type archive struct {
	mu       sync.Mutex
	messages []*bridgev2.BackfillMessage // oldest first
	pageSize int
}

func (a *archive) add(id string, at time.Time) {
	a.messages = append(a.messages, &bridgev2.BackfillMessage{ID: networkid.MessageID(id), Timestamp: at})
	sort.Slice(a.messages, func(i, j int) bool { return a.messages[i].Timestamp.Before(a.messages[j].Timestamp) })
}

func (a *archive) fetch(cursor string) *bridgev2.FetchMessagesResponse {
	a.mu.Lock()
	defer a.mu.Unlock()
	before := time.Now().Add(time.Minute).UnixMilli()
	if cursor != "" {
		before, _ = strconv.ParseInt(cursor, 10, 64)
	}
	end := sort.Search(len(a.messages), func(i int) bool { return a.messages[i].Timestamp.UnixMilli() >= before })
	start := max(0, end-a.pageSize)
	page := append([]*bridgev2.BackfillMessage(nil), a.messages[start:end]...)
	next := before
	if len(page) > 0 {
		next = page[0].Timestamp.UnixMilli()
	}
	return &bridgev2.FetchMessagesResponse{
		Messages: page,
		Cursor:   networkid.PaginationCursor(strconv.FormatInt(next, 10)),
		HasMore:  start > 0,
	}
}

// encryptedSource is the catch-up source of one encrypted chat, with the
// page turn of the real source (encryptedPageOf).
type encryptedSource struct {
	archive   *archive
	mu        sync.Mutex
	held      map[networkid.MessageID]int
	watermark time.Time
}

func (s *encryptedSource) Ready() bool { return true }

func (s *encryptedSource) ChangedChats(context.Context, time.Time) ([]commsync.Chat, error) {
	last := s.archive.messages[len(s.archive.messages)-1].Timestamp
	return []commsync.Chat{{Key: networkid.PortalKey{ID: "100089000000001"}, LastActivity: last}}, nil
}

func (s *encryptedSource) MessagesBefore(_ context.Context, _ commsync.Chat, cursor string) (commsync.Page, error) {
	return encryptedPageOf(s.archive.fetch(cursor)), nil
}

func (s *encryptedSource) Has(_ context.Context, _ commsync.Chat, id networkid.MessageID) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.held[id] > 0, nil
}

func (s *encryptedSource) Queue(_ context.Context, _ commsync.Chat, msgs []commsync.Message, _ func(commsync.Message) bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, msg := range msgs {
		if i > 0 && msg.Timestamp.Before(msgs[i-1].Timestamp) {
			return fmt.Errorf("queued out of order")
		}
		if _, ok := msg.Data.(*bridgev2.BackfillMessage); !ok {
			return fmt.Errorf("queued a message that is not an archive message")
		}
		s.held[msg.ID]++
	}
	return nil
}

func (s *encryptedSource) Watermark() time.Time { s.mu.Lock(); defer s.mu.Unlock(); return s.watermark }
func (s *encryptedSource) SaveWatermark(_ context.Context, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.watermark = at
	return nil
}
func (s *encryptedSource) SessionExpired(context.Context, error) {}
func (s *encryptedSource) HealthChanged(context.Context)         {}

func TestEncryptedPageIsNewestFirst(t *testing.T) {
	at := time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)
	page := encryptedPageOf(&bridgev2.FetchMessagesResponse{
		Messages: []*bridgev2.BackfillMessage{{ID: "a", Timestamp: at}, {ID: "b", Timestamp: at.Add(time.Minute)}},
		Cursor:   `{"timestamp":1}`,
		HasMore:  true,
	})
	if len(page.Messages) != 2 || page.Messages[0].ID != "b" || page.Messages[1].ID != "a" {
		t.Fatalf("got %+v", page.Messages)
	}
	if page.Next != `{"timestamp":1}` || !page.HasMore {
		t.Fatalf("the cursor changed: %+v", page)
	}
}

// TestEncryptedLongOffline: with the PIN set (a history device), the
// encrypted messages that arrive while the computer is offline come from
// the secure history, each exactly once. A message the socket already
// brought is not queued again, and the socket keeps the newest ones.
func TestEncryptedLongOffline(t *testing.T) {
	now := time.Now()
	watermark := now.Add(-3 * time.Hour)
	a := &archive{pageSize: catchUpPageSize}
	src := &encryptedSource{archive: a, held: map[networkid.MessageID]int{}, watermark: watermark}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("old-%d", i)
		a.add(id, watermark.Add(-time.Duration(30+i)*time.Minute))
		src.held[networkid.MessageID(id)] = 1
	}
	want := map[networkid.MessageID]bool{}
	for i := 0; i < 120; i++ {
		id := networkid.MessageID(fmt.Sprintf("offline-%d", i))
		a.add(string(id), watermark.Add(time.Duration(i+1)*80*time.Second))
		if i%11 == 0 {
			src.held[id] = 1 // the socket brought it before it went down
		}
		want[id] = true
	}
	a.add("young", now.Add(-30*time.Second))

	in := commsync.NewIncoming(src, zerolog.Nop())
	for pass := 0; pass < 2; pass++ {
		if err := in.Run(context.Background(), commsync.ReasonOnline); err != nil {
			t.Fatal(err)
		}
	}
	for id := range want {
		if src.held[id] != 1 {
			t.Errorf("%s: held %d times; want once", id, src.held[id])
		}
	}
	for i := 0; i < 10; i++ {
		if n := src.held[networkid.MessageID(fmt.Sprintf("old-%d", i))]; n != 1 {
			t.Errorf("old-%d: held %d times", i, n)
		}
	}
	if src.held["young"] != 0 {
		t.Error("the catch-up took a message that the socket owns")
	}
	if !src.Watermark().After(watermark) {
		t.Error("the watermark did not move")
	}
}

func TestSecureHistoryFact(t *testing.T) {
	connected := status.BridgeState{StateEvent: status.StateConnected}
	client := func(backfill bool, platform types.Platform, device *securehistory.Device) *MetaClient {
		main := &MetaConnector{}
		main.Config.E2EEBackfill = backfill
		return &MetaClient{Main: main, LoginMeta: &metaid.UserLoginMetadata{Platform: platform, HistoryDevice: device}}
	}
	fact := func(state status.BridgeState) (any, bool) {
		v, ok := state.Info[commsync.SecureHistoryInfoKey]
		return v, ok
	}

	if v, ok := fact(client(true, types.Messenger, nil).fillCommSyncState(connected)); !ok || v != false {
		t.Fatalf("a Messenger login without the PIN reports %v (%v), want false", v, ok)
	}
	withPIN := client(true, types.Messenger, &securehistory.Device{ID: "device-1"})
	if v, ok := fact(withPIN.fillCommSyncState(connected)); !ok || v != true {
		t.Fatalf("a Messenger login with the PIN reports %v (%v), want true", v, ok)
	}
	if _, ok := fact(client(false, types.Messenger, nil).fillCommSyncState(connected)); ok {
		t.Fatal("the fact is set while e2ee_backfill is off")
	}
	if _, ok := fact(client(true, types.Instagram, nil).fillCommSyncState(connected)); ok {
		t.Fatal("an Instagram login reports the Messenger fact")
	}
	bad := status.BridgeState{StateEvent: status.StateBadCredentials}
	if _, ok := fact(withPIN.fillCommSyncState(bad)); ok {
		t.Fatal("a state that is not connected reports the fact")
	}
}
