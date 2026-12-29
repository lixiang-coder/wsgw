package httpadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync"
	"testing"
	"wsgw/test/e2e/app/internal/config"
	"wsgw/test/e2e/app/internal/conntrack"
	"wsgw/test/e2e/app/pgks/dto"

	"github.com/gin-gonic/gin"
)

func TestPushMessageIsolatesRecipients(t *testing.T) {
	ctx := context.Background()
	connections, err := conntrack.NewWsgwConnectionTracker(ctx, config.ConnectionTrackingConfig{Type: config.ConnectionTrackingInMemory})
	if err != nil {
		t.Fatal(err)
	}
	var recipients []string
	for i := range 24 {
		user := fmt.Sprintf("user-%d", i)
		recipients = append(recipients, user)
		for _, device := range []string{"phone", "tablet"} {
			if err := connections.AddConnection(ctx, user, user+"-"+device); err != nil {
				t.Fatal(err)
			}
		}
	}

	var mu sync.Mutex
	seen := make(map[string]int)
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg dto.E2EMessage
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		device := path.Base(r.URL.Path)
		user := strings.TrimSuffix(strings.TrimSuffix(device, "-phone"), "-tablet")
		if msg.Destination != device || !slices.Equal(msg.Recipients, []string{user}) || msg.SentAt == "" {
			t.Errorf("wrong delivery to %s: %+v", device, msg)
		}
		mu.Lock()
		seen[device]++
		mu.Unlock()
		if strings.HasSuffix(device, "-tablet") {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer gateway.Close()

	h := APIHandler{wsConnections: connections, wsgwUrl: gateway.URL, httpClient: *gateway.Client()}
	msg := dto.E2EMessage{Recipients: slices.Clone(recipients), TraceData: map[string]string{"original": "value"}}
	status, err := h.pushMessage(ctx, &msg)
	if status != http.StatusInternalServerError || err == nil || strings.Count(err.Error(), "502") != len(recipients) {
		t.Fatalf("expected one failure per tablet, got %d, %v", status, err)
	}
	if !slices.Equal(msg.Recipients, recipients) || msg.SentAt != "" || msg.Destination != "" || msg.TraceData["original"] != "value" {
		t.Errorf("input was modified: %+v", msg)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, user := range recipients {
		for _, device := range []string{"phone", "tablet"} {
			if got := seen[user+"-"+device]; got != 1 {
				t.Errorf("%s-%s received %d messages, want 1", user, device, got)
			}
		}
	}
}

func TestPushInBulkKeepsEarlierFailure(t *testing.T) {
	connections, err := conntrack.NewWsgwConnectionTracker(context.Background(), config.ConnectionTrackingConfig{Type: config.ConnectionTrackingInMemory})
	if err != nil {
		t.Fatal(err)
	}
	h := APIHandler{wsConnections: connections, metrics: newAPIHandlerMetrics()}
	recorder := httptest.NewRecorder()
	g, _ := gin.CreateTestContext(recorder)
	g.Request = httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`[{"recipients":["offline"]},{"recipients":[]}]`))
	h.pushInBulk()(g)
	g.Writer.WriteHeaderNow()
	if recorder.Code != http.StatusNotFound {
		t.Errorf("got %d, want 404 for the offline recipient", recorder.Code)
	}
}
