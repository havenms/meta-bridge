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

package igconnector

// The CommSync hooks of the Instagram connector. pkg/commsync holds the
// shared code; this file adapts it to instameow.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/commsync"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/metaid"
)

// MetaLinkUnavailable is the bridge state error of a connect that the link
// could not carry: the computer of the person is offline.
const MetaLinkUnavailable status.BridgeStateErrorCode = "commsync-link-unavailable"

func init() {
	status.BridgeStateHumanErrors.Update(status.BridgeStateErrorMap{
		MetaLinkUnavailable: "The computer that connects this account to Instagram is offline",
	})
}

// commsyncState is the CommSync part of an IGClient.
type commsyncState struct {
	link      *commsync.Link
	incoming  *commsync.Incoming
	connected atomic.Bool
}

// HandleMatrixMessage sends a message, and gives a link error its CommSync
// send status.
func (ic *IGClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	resp, err := ic.handleMatrixMessage(ctx, msg)
	return resp, commsync.WrapSendError(err)
}

// FillBridgeState adds the incoming health to a connected state.
func (ic *IGClient) FillBridgeState(state status.BridgeState) status.BridgeState {
	if state.StateEvent != status.StateConnected || ic.commsync.incoming == nil {
		return state
	}
	if info := ic.commsync.incoming.Info(); info != nil {
		merged := make(map[string]any, len(state.Info)+len(info))
		for key, value := range state.Info {
			merged[key] = value
		}
		for key, value := range info {
			merged[key] = value
		}
		state.Info = merged
	}
	return state
}

var _ status.BridgeStateFiller = (*IGClient)(nil)

// initCommSync makes the link and the catch-up of a loaded login, and
// starts the watch of the online edges.
func (ic *IGClient) initCommSync() {
	ic.commsync.link = commsync.NewLink(ic.Main.Config.LinkGatewayURL, ic.LoginMeta.LinkLogin)
	ic.commsync.incoming = commsync.NewIncoming(igCatchUp{ic}, ic.UserLogin.Log)
	ic.commsync.link.Watch(ic.Main.Bridge.BackgroundCtx, func() { ic.commsync.incoming.Trigger(commsync.ReasonOnline) })
}

func (ic *IGClient) stopCommSync() {
	ic.commsync.connected.Store(false)
	ic.commsync.incoming.Stop()
	ic.commsync.link.Stop()
}

func (ic *IGClient) useLink() {
	if ic.Client != nil {
		ic.Client.GetHTTP().SetLinkTransport(ic.commsync.link.Transport, ic.LoginMeta.LinkLogin)
	}
}

func (ic *IGClient) streamUp() {
	ic.commsync.connected.Store(true)
	ic.commsync.incoming.Start(ic.Main.Bridge.BackgroundCtx)
	ic.commsync.incoming.StreamUp()
}

func (ic *IGClient) streamDown() {
	ic.commsync.connected.Store(false)
	ic.commsync.incoming.StreamDown()
}

// igCatchUp is the catch-up source of an Instagram login.
type igCatchUp struct{ ic *IGClient }

var _ commsync.Source = igCatchUp{}

func (s igCatchUp) Ready() bool {
	return s.ic.Client != nil && s.ic.commsync.connected.Load()
}

func (s igCatchUp) Watermark() time.Time {
	if s.ic.LoginMeta.SyncedUntilMS == 0 {
		return time.Time{}
	}
	return time.UnixMilli(s.ic.LoginMeta.SyncedUntilMS)
}

func (s igCatchUp) SaveWatermark(ctx context.Context, at time.Time) error {
	s.ic.LoginMeta.SyncedUntilMS = at.UnixMilli()
	return s.ic.UserLogin.Save(ctx)
}

func (s igCatchUp) SessionExpired(ctx context.Context, err error) {
	zerolog.Ctx(ctx).Warn().Err(err).Msg("The catch-up found an expired Instagram session")
	s.ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateBadCredentials, Error: MetaCookieRemoved})
}

func (s igCatchUp) HealthChanged(context.Context) {
	if s.ic.commsync.connected.Load() {
		s.ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
	}
}

func catchUpError(err error) error {
	if errors.Is(err, httpclient.ErrTokenInvalidated) {
		return fmt.Errorf("%w: %w", commsync.ErrSessionExpired, err)
	}
	return err
}

// catchUpFolders are the chat list folders that a pass reads. Upstream
// syncs INBOX only; a pass also reads the message requests.
var catchUpFolders = []string{"INBOX", "PENDING"}

func (s igCatchUp) ChangedChats(ctx context.Context, since time.Time) ([]commsync.Chat, error) {
	cli := s.ic.Client
	if cli == nil {
		return nil, commsync.ErrNotReady
	}
	viewer := metaid.ParseUserLoginID(s.ic.UserLogin.ID)
	seen := map[networkid.PortalKey]bool{}
	var chats []commsync.Chat
	for _, folder := range catchUpFolders {
		cursor := ""
		for page := 0; ; page++ {
			if page > 0 {
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(time.Second):
				}
			}
			var threads slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]]
			if page == 0 && folder == "INBOX" {
				resp, err := cli.GetMailbox(ctx)
				if err != nil {
					return nil, catchUpError(err)
				} else if resp.Mailbox == nil {
					return nil, fmt.Errorf("the inbox response has no mailbox")
				}
				threads = resp.Mailbox.ThreadsByFolder
			} else {
				resp, err := cli.PaginateMailbox(ctx, slidetypes.MakePaginateMailboxRequest(viewer, cursor, folder, nil))
				if err != nil && (resp == nil || resp.Mailbox == nil) {
					if folder != "INBOX" && page == 0 {
						zerolog.Ctx(ctx).Warn().Err(err).Str("folder", folder).Msg("Failed to read a chat list folder; the catch-up leaves it out")
						break
					}
					return nil, catchUpError(err)
				} else if resp.Mailbox == nil {
					break
				}
				threads = resp.Mailbox.ThreadsByFolder
			}
			reached := false
			for _, edge := range threads.Edges {
				thread := edge.Node.AsIGDirectThread
				if thread == nil || thread.Users == nil {
					continue
				}
				if thread.LastActivityTimestampMS.Before(since) {
					// A pinned chat sits at the top whatever its age, so only
					// an unpinned old chat ends the list.
					if thread.IsPin == nil || !*thread.IsPin {
						reached = true
					}
					continue
				}
				if err := s.ic.saveThreadMappings(ctx, thread); err != nil {
					return nil, err
				}
				evt := s.ic.wrapChatResync(thread, false, "commsync_catch_up")
				evt.CreatePortal = true
				if res := s.ic.UserLogin.QueueRemoteEvent(evt); !res.Success {
					return nil, fmt.Errorf("failed to queue a chat resync: %w", res.Error)
				}
				if seen[evt.PortalKey] {
					continue
				}
				seen[evt.PortalKey] = true
				chats = append(chats, commsync.Chat{Key: evt.PortalKey, LastActivity: thread.LastActivityTimestampMS.Time, Data: thread})
			}
			next := threads.PageInfo.EndCursor
			if reached || !threads.PageInfo.HasNextPage || next == "" || next == cursor {
				break
			}
			cursor = next
		}
	}
	return commsync.WaitForRooms(ctx, s.ic.Main.Bridge, chats, commsync.RoomWait)
}

func (s igCatchUp) MessagesBefore(ctx context.Context, chat commsync.Chat, cursor string) (commsync.Page, error) {
	thread := chat.Data.(*slidetypes.ThreadInfo)
	req := &slidetypes.PaginateMessagesRequest{ThreadID: thread.ID, FirstN: 20, InitialMessagePageCount: 20}
	if cursor != "" {
		req.AfterCursor = &cursor
	}
	resp, err := s.ic.Client.PaginateMessages(ctx, req)
	if err != nil {
		return commsync.Page{}, catchUpError(err)
	}
	return igPageOf(resp), nil
}

// igPageOf is the catch-up page of one PaginateMessages answer. A chat that
// ChangedChats listed can be gone when it is paged (a deleted chat, or a
// declined request): the answer then has no thread or no messages, and the
// page is empty, so the chat has nothing to catch up.
func igPageOf(resp *slidetypes.PaginateMessagesResponse) commsync.Page {
	if resp == nil || resp.ThreadInfo.AsIGDirectThread == nil || resp.ThreadInfo.AsIGDirectThread.Messages == nil {
		return commsync.Page{}
	}
	msgs := resp.ThreadInfo.AsIGDirectThread.Messages
	page := commsync.Page{HasMore: msgs.PageInfo.HasNextPage, Next: msgs.PageInfo.EndCursor}
	for _, edge := range msgs.Edges {
		if edge.Node == nil {
			continue
		}
		page.Messages = append(page.Messages, commsync.Message{
			ID:        metaid.MakeFBMessageID(edge.Node.ID),
			Timestamp: edge.Node.TimestampMS.Time,
			Data:      edge,
		})
	}
	return page
}

func (s igCatchUp) Has(ctx context.Context, chat commsync.Chat, id networkid.MessageID) (bool, error) {
	return commsync.HasMessage(ctx, s.ic.Main.Bridge, chat.Key, id)
}

func (s igCatchUp) Queue(ctx context.Context, chat commsync.Chat, msgs []commsync.Message, history func(commsync.Message) bool) error {
	portal, err := s.ic.Main.Bridge.GetExistingPortalByKey(ctx, chat.Key)
	if err != nil {
		return err
	} else if portal == nil {
		return fmt.Errorf("no portal for %s", chat.Key.ID)
	}
	nodes := make([]slidetypes.Node[*slidetypes.Message], 0, len(msgs))
	// wrapBackfillMessages wants the newest first, as Instagram sends them.
	for i := len(msgs) - 1; i >= 0; i-- {
		nodes = append(nodes, msgs[i].Data.(slidetypes.Node[*slidetypes.Message]))
	}
	converted, complete := s.ic.wrapBackfillMessages(ctx, portal, nodes)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	err = commsync.QueueBackfilled(s.ic.UserLogin, chat.Key, converted, func(at time.Time) bool {
		return history(commsync.Message{Timestamp: at})
	})
	if complete != nil {
		complete()
	}
	return err
}

// CommSyncLink is the link of this login (commsync.LinkHolder). A media
// download finds it through the login in its context.
func (ic *IGClient) CommSyncLink() http.RoundTripper {
	if ic.commsync.link == nil {
		return nil
	}
	return ic.commsync.link.Transport
}
