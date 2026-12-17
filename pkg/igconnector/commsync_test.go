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

import (
	"testing"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
)

// TestPageOfAGoneThread: a chat that ChangedChats listed can be gone when
// the catch-up pages it. Each missing part of the answer gives an empty
// page, never a panic.
func TestPageOfAGoneThread(t *testing.T) {
	for name, resp := range map[string]*slidetypes.PaginateMessagesResponse{
		"no answer":   nil,
		"no thread":   {},
		"no messages": {ThreadInfo: slidetypes.AsThread[slidetypes.MessagesOnlyThread]{AsIGDirectThread: &slidetypes.MessagesOnlyThread{ID: "t1"}}},
	} {
		page := igPageOf(resp)
		if len(page.Messages) != 0 || page.HasMore || page.Next != "" {
			t.Errorf("%s: got %+v; want an empty page", name, page)
		}
	}
}

func TestPageOfAThread(t *testing.T) {
	resp := &slidetypes.PaginateMessagesResponse{ThreadInfo: slidetypes.AsThread[slidetypes.MessagesOnlyThread]{
		AsIGDirectThread: &slidetypes.MessagesOnlyThread{ID: "t1", Messages: &slidetypes.SlideMessages{
			Edges: []slidetypes.Node[*slidetypes.Message]{
				{Node: &slidetypes.Message{ID: "m2"}},
				{Node: nil},
				{Node: &slidetypes.Message{ID: "m1"}},
			},
			PageInfo: slidetypes.PageInfo{EndCursor: "c1", HasNextPage: true},
		}},
	}}
	page := igPageOf(resp)
	if len(page.Messages) != 2 || !page.HasMore || page.Next != "c1" {
		t.Fatalf("got %+v", page)
	}
}
