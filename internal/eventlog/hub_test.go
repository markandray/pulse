package eventlog

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/markandray/pulse/internal/hub"
)

type checkpoint struct {
	boards  []*hub.Board
	offsets map[int32]int64
}

// checkpoints is a hub.Store that hands every checkpoint to the test.
type checkpoints chan checkpoint

func (checkpoints) Load(context.Context, string) (*hub.Board, error) { return nil, nil }
func (checkpoints) Save(context.Context, *hub.Board) error           { return nil }
func (c checkpoints) SaveCheckpoint(_ context.Context, boards []*hub.Board, offsets map[int32]int64) error {
	c <- checkpoint{boards, offsets}
	return nil
}

// startInstance wires a hub to Kafka the way cmd/server does and returns its
// WebSocket URL once replay is complete.
func startInstance(t *testing.T, topic string, from checkpoint, store hub.Store) string {
	t.Helper()
	l := open(t, topic)
	h := hub.New()
	h.SetEventLog(l)
	h.Restore(from.boards, from.offsets)
	if store != nil {
		h.EnablePersistence(store, 10*time.Millisecond)
	}
	go h.Run()

	ctx, cancel := context.WithCancel(bg)
	done := make(chan error, 1)
	go func() { done <- l.Consume(ctx, from.offsets, h.DeliverCtx) }()
	srv := httptest.NewServer(http.HandlerFunc(h.ServeWS))
	t.Cleanup(func() {
		srv.Close()
		cancel()
		if err := <-done; err != nil {
			t.Errorf("consume: %v", err)
		}
		ctx, cancel := context.WithTimeout(bg, 5*time.Second)
		defer cancel()
		if err := h.Shutdown(ctx); err != nil {
			t.Errorf("hub shutdown: %v", err)
		}
	})
	next(t, l.Ready())
	return "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?room=r1"
}

type client struct {
	t *testing.T
	c *websocket.Conn
}

type frame struct {
	Type   string      `json:"type"`
	Seq    uint64      `json:"seq"`
	ID     string      `json:"id"`
	Shape  *hub.Shape  `json:"shape"`
	Shapes []hub.Shape `json:"shapes"`
}

// join connects to an instance and returns the board it was sent.
func join(t *testing.T, url string) (client, uint64, map[string]hub.Shape) {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := client{t, conn}
	f := c.read()
	if f.Type != "snapshot" {
		t.Fatalf("first frame is %q, want a snapshot", f.Type)
	}
	shapes := map[string]hub.Shape{}
	for _, s := range f.Shapes {
		shapes[s.ID] = s
	}
	return c, f.Seq, shapes
}

func (c client) read() frame {
	c.t.Helper()
	c.c.SetReadDeadline(time.Now().Add(patience))
	var f frame
	if err := c.c.ReadJSON(&f); err != nil {
		c.t.Fatalf("read: %v", err)
	}
	return f
}

func (c client) send(e hub.Event) {
	c.t.Helper()
	if err := c.c.WriteJSON(e); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

func rect(id string) hub.Event {
	return hub.Event{Type: "add", Shape: &hub.Shape{ID: id, Kind: "rect", W: 10, H: 10}}
}

// TestInstancesAgreeOnARealLog checks with Kafka what the hub's cluster tests
// check on a simulated log, then restarts from a checkpoint.
func TestInstancesAgreeOnARealLog(t *testing.T) {
	t.Parallel()
	topic := newTopic(t)
	saved := make(checkpoints, 1024)
	url1 := startInstance(t, topic, checkpoint{}, saved)
	url2 := startInstance(t, topic, checkpoint{}, nil)
	c1, _, _ := join(t, url1)
	c2, _, _ := join(t, url2)

	// agree reads n events from both clients and requires the same ones, in
	// the same order, with the same consecutive seqs.
	seq := uint64(0)
	agree := func(n int) {
		t.Helper()
		for range n {
			seq++
			f1, _ := json.Marshal(c1.read())
			f2, _ := json.Marshal(c2.read())
			var f frame
			json.Unmarshal(f1, &f)
			if string(f1) != string(f2) || f.Seq != seq {
				t.Fatalf("at seq %d the instances sent\n1: %s\n2: %s", seq, f1, f2)
			}
		}
	}

	// Clients on different instances draw at the same time.
	for _, id := range []string{"1", "2", "3", "4", "5"} {
		c1.send(rect("a" + id))
		c2.send(rect("b" + id))
	}
	agree(10)

	// Take a checkpoint that already holds those ten events.
	var mid checkpoint
	for len(mid.boards) == 0 || mid.boards[0].Seq < seq {
		mid = next(t, saved)
	}

	c1.send(hub.Event{Type: "move", ID: "b1", X: 7, Y: 8})
	c1.send(hub.Event{Type: "delete", ID: "a1"})
	c1.send(rect("a6"))
	agree(3)

	// An instance that restarts from the checkpoint, and one that replays the
	// whole log, both end up with the board the running instance has.
	_, wantSeq, want := join(t, url1)
	if wantSeq != seq || len(want) != 10 || want["b1"].X != 7 {
		t.Fatalf("running instance has seq %d and shapes %v", wantSeq, slices.Sorted(maps.Keys(want)))
	}
	for name, from := range map[string]checkpoint{"checkpoint": mid, "empty": {}} {
		_, gotSeq, got := join(t, startInstance(t, topic, from, nil))
		if gotSeq != wantSeq || !maps.Equal(got, want) {
			t.Errorf("restart from %s: seq %d with %v, want seq %d with %v", name,
				gotSeq, slices.Sorted(maps.Keys(got)), wantSeq, slices.Sorted(maps.Keys(want)))
		}
	}
}
