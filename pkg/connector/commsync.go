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

// The CommSync hooks of the Messenger connector. pkg/commsync holds the
// shared code; this file adapts it to messagix.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/commsync"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

// MetaLinkUnavailable is the bridge state error of a connect that the link
// could not carry: the computer of the person is offline.
const MetaLinkUnavailable status.BridgeStateErrorCode = "commsync-link-unavailable"

func init() {
	status.BridgeStateHumanErrors.Update(status.BridgeStateErrorMap{
		MetaLinkUnavailable: "The computer that connects this account to Meta is offline",
	})
}

// commsyncState is the CommSync part of a MetaClient.
type commsyncState struct {
	link     *commsync.Link
	incoming *commsync.Incoming

	encryptedWarned sync.Once
}

// HandleMatrixMessage sends a message, and gives a link error its CommSync
// send status.
func (m *MetaClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	resp, err := m.handleMatrixMessage(ctx, msg)
	return resp, commsync.WrapSendError(err)
}

// initCommSync makes the link and the catch-up of a loaded login, and
// starts the watch of the online edges.
func (m *MetaClient) initCommSync() {
	m.commsync.link = commsync.NewLink(m.Main.Config.LinkGatewayURL, m.LoginMeta.LinkLogin)
	m.commsync.incoming = commsync.NewIncoming(metaCatchUp{m}, m.UserLogin.Log)
	m.commsync.link.Watch(m.Main.Bridge.BackgroundCtx, func() { m.commsync.incoming.Trigger(commsync.ReasonOnline) })
}

// stopCommSync ends the catch-up and the watch.
func (m *MetaClient) stopCommSync() {
	m.commsync.incoming.Stop()
	m.commsync.link.Stop()
}

// useLink points a messagix client at the link of this login.
func (m *MetaClient) useLink() {
	if m.Client != nil {
		m.Client.GetHTTP().SetLinkTransport(m.commsync.link.Transport, m.LoginMeta.LinkLogin)
	}
}

// useLinkForE2EE points the WhatsApp-protocol client of the encrypted chats
// at the link. A media download from a Meta CDN host leaves from the bridge.
func (m *MetaClient) useLinkForE2EE(cli *whatsmeow.Client) {
	link := m.commsync.link.Transport
	cli.SetWebsocketHTTPClient(commsync.NewLinkClient(link, 0))
	cli.SetPreLoginHTTPClient(commsync.NewLinkClient(link, 0))
	cli.SetMediaHTTPClient(commsync.NewLinkClient(link, 5*time.Minute))
}

// streamUp starts the catch-up and records that the socket is connected.
func (m *MetaClient) streamUp() {
	m.commsync.incoming.Start(m.Main.Bridge.BackgroundCtx)
	m.commsync.incoming.StreamUp()
}

// fillCommSyncState adds the incoming health and, on Messenger, the
// secure history fact to a connected state.
func (m *MetaClient) fillCommSyncState(state status.BridgeState) status.BridgeState {
	if state.StateEvent != status.StateConnected {
		return state
	}
	if m.Main != nil && m.Main.Config.E2EEBackfill && m.LoginMeta != nil && m.LoginMeta.Platform.IsMessenger() {
		if state.Info == nil {
			state.Info = map[string]any{}
		}
		state.Info[commsync.SecureHistoryInfoKey] = m.canBackfillEncrypted()
	}
	if m.commsync.incoming == nil {
		return state
	}
	if info := m.commsync.incoming.Info(); info != nil {
		if state.Info == nil {
			state.Info = map[string]any{}
		}
		for key, value := range info {
			state.Info[key] = value
		}
	}
	return state
}

// metaChat is what the catch-up needs to page a Messenger chat.
type metaChat struct {
	threadKey  int64
	threadType table.ThreadType
}

// metaCatchUp is the catch-up source of a Messenger login.
type metaCatchUp struct{ m *MetaClient }

var _ commsync.Source = metaCatchUp{}

func (s metaCatchUp) Ready() bool {
	return s.m.Client != nil && s.m.connectWaiter.IsSet()
}

func (s metaCatchUp) Watermark() time.Time {
	if s.m.LoginMeta.SyncedUntilMS == 0 {
		return time.Time{}
	}
	return time.UnixMilli(s.m.LoginMeta.SyncedUntilMS)
}

func (s metaCatchUp) SaveWatermark(ctx context.Context, at time.Time) error {
	s.m.LoginMeta.SyncedUntilMS = at.UnixMilli()
	return s.m.UserLogin.Save(ctx)
}

func (s metaCatchUp) SessionExpired(ctx context.Context, err error) {
	zerolog.Ctx(ctx).Warn().Err(err).Msg("The catch-up found an expired Meta session")
	s.m.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: MetaCookieRemoved})
}

func (s metaCatchUp) HealthChanged(context.Context) {
	s.m.sendBridgeState(s.m.metaState)
}

// catchUpError marks the errors that mean an expired session.
func catchUpError(err error) error {
	if errors.Is(err, httpclient.ErrTokenInvalidated) || errors.Is(err, httpclient.ErrUserIDIsZero) {
		return fmt.Errorf("%w: %w", commsync.ErrSessionExpired, err)
	}
	return err
}

// threadListNewest is the reference time of the first page of the thread
// list, as upstream sends it.
const threadListNewest = 9999999999999

func (s metaCatchUp) ChangedChats(ctx context.Context, since time.Time) ([]commsync.Chat, error) {
	cli := s.m.Client
	if cli == nil {
		return nil, commsync.ErrNotReady
	}
	sinceMS := since.UnixMilli()
	seen := map[networkid.PortalKey]bool{}
	var chats []commsync.Chat
	for _, syncGroup := range []int64{1, 95} {
		for _, parent := range cli.ParentThreadKeys() {
			refKey, refTS := int64(0), int64(threadListNewest)
			for {
				tbl, err := cli.FetchThreadPage(ctx, syncGroup, parent, refKey, refTS)
				if err != nil {
					return nil, catchUpError(err)
				}
				if tbl == nil || len(tbl.LSDeleteThenInsertThread) == 0 {
					break
				}
				// The resync makes a room for a new chat, as the upstream
				// thread backfill does.
				s.m.parseAndQueueTable(ctx, tbl, false)
				minKey, minTS, reached := refKey, refTS, false
				for _, thread := range tbl.LSDeleteThenInsertThread {
					if thread.LastActivityTimestampMs < minTS || (thread.LastActivityTimestampMs == minTS && thread.ThreadKey < minKey) {
						minKey, minTS = thread.ThreadKey, thread.LastActivityTimestampMs
					}
					if thread.LastActivityTimestampMs < sinceMS {
						reached = true
						continue
					}
					key := s.m.makeFBPortalKey(thread.ThreadKey, thread.ThreadType)
					if seen[key] {
						continue
					}
					seen[key] = true
					chats = append(chats, commsync.Chat{
						Key:          key,
						LastActivity: time.UnixMilli(thread.LastActivityTimestampMs),
						Data:         &metaChat{threadKey: thread.ThreadKey, threadType: thread.ThreadType},
					})
				}
				hasMore := true
				for _, rng := range tbl.LSUpsertSyncGroupThreadsRange {
					if rng.ParentThreadKey == parent {
						hasMore = rng.HasMoreBefore
					}
				}
				if reached || !hasMore || (minKey == refKey && minTS == refTS) {
					break
				}
				refKey, refTS = minKey, minTS
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Second):
				}
			}
		}
	}
	return commsync.WaitForRooms(ctx, s.m.Main.Bridge, chats, commsync.RoomWait)
}

// catchUpPageSize is how many messages one page reads.
const catchUpPageSize = 50

func (s metaCatchUp) MessagesBefore(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	mc := chat.Data.(*metaChat)
	if mc.threadType.IsWhatsApp() {
		return s.encryptedPage(ctx, chat, cursor)
	}
	ts, msgID := time.Now().Add(time.Minute).UnixMilli(), ""
	if cursor != "" {
		rawTS, rawID, _ := strings.Cut(cursor, ":")
		parsed, err := strconv.ParseInt(rawTS, 10, 64)
		if err != nil {
			return commsync.Page{}, fmt.Errorf("invalid catch-up cursor: %w", err)
		}
		ts, msgID = parsed, rawID
	}
	upsert, err := s.m.collectHistory(ctx, mc.threadKey, ts, msgID, catchUpPageSize)
	if err != nil {
		return commsync.Page{}, catchUpError(err)
	}
	page := commsync.Page{HasMore: upsert.Range.HasMoreBefore}
	for _, msg := range upsert.Messages {
		page.Messages = append(page.Messages, commsync.Message{
			ID:        metaid.MakeFBMessageID(msg.MessageId),
			Timestamp: time.UnixMilli(msg.TimestampMs),
			Data:      msg,
		})
	}
	if upsert.Range.MinMessageId != "" {
		page.Next = fmt.Sprintf("%d:%s", upsert.Range.MinTimestampMs, upsert.Range.MinMessageId)
	}
	return page, nil
}

// encryptedPage reads an end-to-end encrypted chat from the Messenger
// secure history. Without a history device, the WhatsApp-protocol offline
// queue is the only source of the messages that the bridge missed.
func (s metaCatchUp) encryptedPage(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	if !s.m.canBackfillEncrypted() {
		s.m.commsync.encryptedWarned.Do(func() {
			zerolog.Ctx(ctx).Warn().Msg("No Messenger secure history device: the catch-up of encrypted chats relies on the offline queue of Meta")
		})
		return commsync.Page{}, nil
	}
	portal, err := s.m.Main.Bridge.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil || portal == nil {
		return commsync.Page{}, err
	}
	resp, err := s.m.FetchMessages(ctx, bridgev2.FetchMessagesParams{
		Portal: portal,
		Cursor: networkid.PaginationCursor(cursor),
		Count:  catchUpPageSize,
	})
	if err != nil || resp == nil {
		return commsync.Page{}, catchUpError(err)
	}
	return encryptedPageOf(resp), nil
}

// encryptedPageOf turns one backward page of the secure history (oldest
// first, as bridgev2 returns it) into a catch-up page (newest first). The
// cursor stays opaque: fetchMixedHistory reads its own cursor back.
func encryptedPageOf(resp *bridgev2.FetchMessagesResponse) commsync.Page {
	page := commsync.Page{HasMore: resp.HasMore, Next: string(resp.Cursor)}
	for i := len(resp.Messages) - 1; i >= 0; i-- {
		bm := resp.Messages[i]
		page.Messages = append(page.Messages, commsync.Message{ID: bm.ID, Timestamp: bm.Timestamp, Data: bm})
	}
	return page
}

func (s metaCatchUp) Has(ctx context.Context, chat commsync.Chat, id networkid.MessageID) (bool, error) {
	return commsync.HasMessage(ctx, s.m.Main.Bridge, chat.Key, id)
}

func (s metaCatchUp) Queue(ctx context.Context, chat commsync.Chat, msgs []commsync.Message, history func(commsync.Message) bool) error {
	portal, err := s.m.Main.Bridge.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil {
		return err
	} else if portal == nil {
		return fmt.Errorf("no portal for %s", chat.Key.ID)
	}
	var converted []*bridgev2.BackfillMessage
	upsert := &table.UpsertMessages{Range: &table.LSInsertNewMessageRange{ThreadKey: chat.Data.(*metaChat).threadKey}}
	for _, msg := range msgs {
		switch data := msg.Data.(type) {
		case *bridgev2.BackfillMessage:
			converted = append(converted, data)
		case *table.WrappedMessage:
			upsert.Messages = append(upsert.Messages, data)
		}
	}
	if len(upsert.Messages) > 0 {
		resp, err := s.m.wrapBackfillEvents(ctx, portal, upsert, nil, false)
		if err != nil {
			return err
		}
		converted = append(converted, resp.Messages...)
	}
	return commsync.QueueBackfilled(s.m.UserLogin, chat.Key, converted, func(at time.Time) bool {
		return history(commsync.Message{Timestamp: at})
	})
}

// collectHistory reads one page of a chat: the messages before the
// reference message (or the newest ones when msgID is empty). It uses the
// backfill collector of upstream, and keeps no state between pages.
func (m *MetaClient) collectHistory(ctx context.Context, threadID, ts int64, msgID string, count int) (*table.UpsertMessages, error) {
	var upsert *table.UpsertMessages
	if msgID != "" {
		upsert = &table.UpsertMessages{
			Range: &table.LSInsertNewMessageRange{
				ThreadKey:              threadID,
				MinTimestampMsTemplate: ts,
				MaxTimestampMsTemplate: ts,
				MinMessageId:           msgID,
				MaxMessageId:           msgID,
				MinTimestampMs:         ts,
				MaxTimestampMs:         ts,
				HasMoreBefore:          true,
				HasMoreAfter:           true,
			},
		}
	}
	done := make(chan struct{})
	collector := &BackfillCollector{UpsertMessages: upsert, MaxMessages: count, Done: sync.OnceFunc(func() { close(done) })}
	if !m.addBackfillCollector(threadID, collector) {
		return nil, fmt.Errorf("a backfill of thread %d runs already", threadID)
	}
	defer m.removeBackfillCollector(threadID, collector)
	if !m.requestMoreHistory(ctx, threadID, ts, msgID) {
		return nil, fmt.Errorf("failed to request the history of thread %d", threadID)
	}
	timer := time.NewTimer(BackfillTimeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		return nil, fmt.Errorf("timed out waiting for the history of thread %d", threadID)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	m.backfillLock.Lock()
	defer m.backfillLock.Unlock()
	if collector.UpsertMessages == nil || collector.Range == nil {
		return &table.UpsertMessages{Range: &table.LSInsertNewMessageRange{ThreadKey: threadID}}, nil
	}
	return collector.UpsertMessages, nil
}

// CommSyncLink is the link of this login (commsync.LinkHolder). A media
// download finds it through the login in its context.
func (m *MetaClient) CommSyncLink() http.RoundTripper {
	if m.commsync.link == nil {
		return nil
	}
	return m.commsync.link.Transport
}

// resendCommSyncState sends the connected state again after the PIN steps,
// so whoami reports the new secure history fact at once.
func (m *MetaClient) resendCommSyncState() {
	if m.UserLogin == nil || m.UserLogin.BridgeState.GetPrevUnsent().StateEvent != status.StateConnected {
		return
	}
	m.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
}
