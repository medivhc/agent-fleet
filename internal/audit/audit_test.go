package audit

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/medivhc/agent-fleet/internal/domain"
	"github.com/medivhc/agent-fleet/internal/testutil"
)

func TestRecorderAppendListVerify(t *testing.T) {
	ctx := context.Background()
	db := testutil.NewDB(t)
	clk := testutil.NewFakeClock(time.Unix(1_700_000_000, 0).UTC())
	rec := New(db, clk)
	taskID := domain.TaskID("tsk_1")
	nodeID := domain.NodeID("node-a")

	if err := rec.Append(ctx, Event{Actor: "alice", Action: "task.create", TaskID: &taskID, Detail: json.RawMessage(`{"z":1,"a":2}`)}); err != nil {
		t.Fatalf("Append create: %v", err)
	}
	clk.Advance(time.Second)
	if err := rec.Append(ctx, Event{Actor: "bob", Action: "node.drain", NodeID: &nodeID, Detail: json.RawMessage(`{"reason":"maint"}`)}); err != nil {
		t.Fatalf("Append drain: %v", err)
	}

	events, cursor, err := rec.List(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || cursor != 2 {
		t.Fatalf("list len=%d cursor=%d", len(events), cursor)
	}
	if events[0].Seq != 1 || events[0].PrevHash != "" || len(events[0].Hash) != 64 {
		t.Fatalf("event0 = %+v", events[0])
	}
	if !events[0].TS.Equal(time.Unix(1_700_000_000, 0).UTC()) {
		t.Fatalf("event0 ts = %v", events[0].TS)
	}
	if events[1].PrevHash != events[0].Hash || events[1].Action != "node.drain" ||
		events[1].NodeID == nil || *events[1].NodeID != nodeID {
		t.Fatalf("event1 = %+v", events[1])
	}
	page, cursor, err := rec.List(ctx, 1, 10)
	if err != nil || len(page) != 1 || page[0].Seq != 2 || cursor != 2 {
		t.Fatalf("after=1 len=%d cursor=%d err=%v", len(page), cursor, err)
	}

	res, err := rec.Verify(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !res.OK || res.Events != 2 || res.HeadHash != events[1].Hash || res.BrokenSeq != 0 {
		t.Fatalf("verify = %+v", res)
	}
}

func TestRecorderWithoutStoreErrors(t *testing.T) {
	rec := New(nil, nil)
	if err := rec.Append(context.Background(), Event{Action: "x"}); err == nil {
		t.Fatal("Append with nil store succeeded")
	}
	if _, _, err := rec.List(context.Background(), 0, 10); err == nil {
		t.Fatal("List with nil store succeeded")
	}
	if _, err := rec.Verify(context.Background()); err == nil {
		t.Fatal("Verify with nil store succeeded")
	}
}
