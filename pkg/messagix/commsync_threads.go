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

package messagix

import (
	"context"
	"fmt"
	"slices"

	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

// FetchThreadPage reads one page of the thread list of a sync group: the
// threads older than the reference thread, newest first. The CommSync
// catch-up pages the list with it. It changes no paging state of the
// client, unlike FetchMoreThreads.
func (c *Client) FetchThreadPage(ctx context.Context, syncGroup, parentThreadKey, referenceThreadKey, referenceActivityMs int64) (*table.LSTable, error) {
	if c == nil {
		return nil, ErrClientIsNil
	}
	tskm := c.newTaskManager()
	tskm.AddNewTask(&socket.FetchThreadsTask{
		IsAfter:                    0,
		ParentThreadKey:            parentThreadKey,
		ReferenceThreadKey:         referenceThreadKey,
		ReferenceActivityTimestamp: referenceActivityMs,
		AdditionalPagesToFetch:     0,
		Cursor:                     c.syncManager.GetCursor(syncGroup),
		SyncGroup:                  int(syncGroup),
	})
	payload, err := tskm.FinalizePayload()
	if err != nil {
		return nil, err
	}
	resp, err := c.makeLSRequest(ctx, payload, 3)
	if err != nil {
		return nil, err
	}
	tbl, err := resp.Parse(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to parse response: %w", err)
	}
	c.PostHandlePublishResponse(tbl)
	return tbl, nil
}

// ParentThreadKeys are the thread list folders that the client syncs.
func (c *Client) ParentThreadKeys() []int64 {
	if c == nil || c.configs == nil {
		return []int64{-1}
	}
	ptks := slices.Clone(c.configs.ParentThreadKeys)
	if !slices.Contains(ptks, -1) {
		ptks = append(ptks, -1)
	}
	return ptks
}
