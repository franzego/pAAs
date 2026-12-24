package logs

import (
	"fmt"
	"testing"
)

func TestHub_ReplayLiveAndClose(t *testing.T) {
	h := NewHub()

	// Publish before any subscriber attaches (simulates late-joining SSE client).
	h.PublishLog("dep-1", "clone", "cloning repo")
	h.PublishLog("dep-1", "build", "building image")

	// Subscribe from beginning: should replay 1 & 2, then receive live 3 & done.
	history, ch, closed, unsub := h.Subscribe("dep-1", 0)
	defer unsub()

	if closed {
		t.Fatal("expected stream to be open")
	}
	if len(history) != 2 || history[0].ID != 1 || history[1].ID != 2 {
		t.Fatalf("unexpected history: %+v", history)
	}

	h.PublishStatus("dep-1", "cutover", "live", "app.localhost", "routing live")
	h.Close("dep-1", "live", "app.localhost", "")

	var live []Event
	for ev := range ch {
		live = append(live, ev)
	}
	if len(live) != 2 {
		t.Fatalf("got %d live events, want 2: %+v", len(live), live)
	}
	if live[0].ID != 3 || live[0].Type != "status" {
		t.Fatalf("unexpected live[0]: %+v", live[0])
	}
	if live[1].ID != 4 || live[1].Type != "done" || live[1].Status != "live" {
		t.Fatalf("unexpected live[1]: %+v", live[1])
	}

	// Reconnecting with Last-Event-ID=2 on a closed stream replays only 3 & 4 and signals closed.
	replay, ch2, closed2, unsub2 := h.Subscribe("dep-1", 2)
	defer unsub2()
	if !closed2 || ch2 != nil {
		t.Fatalf("expected closed stream on reconnect, closed=%v ch=%v", closed2, ch2)
	}
	if len(replay) != 2 || replay[0].ID != 3 || replay[1].ID != 4 {
		t.Fatalf("unexpected reconnect replay: %+v", replay)
	}
}

func TestLineWriter_SplitsNewlinesAndCarriageReturns(t *testing.T) {
	h := NewHub()
	w := h.Writer("dep-2", "clone")

	_, _ = fmt.Fprint(w, "line 1\nprogress 50%\rprogress 100%\r\ntrailing")
	w.Flush()
	h.Close("dep-2", "live", "", "")

	history, _, _, unsub := h.Subscribe("dep-2", 0)
	defer unsub()

	want := []string{"line 1", "progress 50%", "progress 100%", "trailing"}
	if len(history) != len(want)+1 { // +1 for "done"
		t.Fatalf("got %d events, want %d: %+v", len(history), len(want)+1, history)
	}
	for i, wLine := range want {
		if history[i].Message != wLine {
			t.Errorf("history[%d].Message = %q, want %q", i, history[i].Message, wLine)
		}
	}
}
