//go:build integration

package kafka_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/analytics/report"
)

// A consumer group that joins while its topic does not exist yet must pick the
// topic up once it appears, without a restart (ADR 0021). Two consumers stand
// for the two NewReader sites of the package: a domain consumer built by
// newConsumer (the outbound-shipping one; the eleven others differ only in
// topic and handlers, and a unit test pins that none of them builds a reader
// at construction) and the analytics projector's consumer
// (NewAnalyticsConsumer). Both start BEFORE their topics exist; the topics and
// one valid event each appear afterwards; both events must be applied. See the
// helpers file for why the broker has auto-creation off and a bootstrapped
// coordinator.

// recorder is the analytics projection: it records the applied event ids.
type recorder struct {
	mu  sync.Mutex
	ids map[string]bool
}

func (r *recorder) Apply(_ context.Context, e report.Event) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ids == nil {
		r.ids = map[string]bool{}
	}
	r.ids[e.EventID] = true
	return true, nil
}

func (r *recorder) has(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ids[id]
}

const lateAnalyticsTopic = "warehouse.exception-management.analytics"

func TestConsumersPickUpTopicsCreatedAfterStart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	brokers := startBrokerNoAutoCreate(ctx, t)
	bootstrapGroupCoordinator(ctx, t, brokers)
	w := newPGWorld(t)

	// The domain consumer over the real Postgres wiring.
	runConsumer(t, kafka.NewOutboundShippingExceptionsConsumer(brokers, theGroup("late-outbound"), w.consume, itLogger(t)))
	// The analytics projector's consumer.
	proj := &recorder{}
	runConsumer(t, kafka.NewAnalyticsConsumer(brokers, lateAnalyticsTopic, theGroup("late-analytics"), proj, itLogger(t)))

	// No createTopic here on purpose: neither topic may exist when its
	// consumer starts. The group joins succeed (the coordinator is up) and
	// assign nothing.
	time.Sleep(3 * time.Second)

	const src, site = "/warehouse/outbound-shipping", "SITE-1"
	pkg := itID("pkg-late")
	createTopic(t, brokers, kafka.OutboundShippingTopic)
	publishOne(ctx, t, brokers, kafka.OutboundShippingTopic, produced(t, itID("ev-late"), src, kafka.TypePackageMissedLoad, pkg,
		`{"package_id":"`+pkg+`","load_id":"load-late","site_id":"`+site+`","cutoff":"2026-11-06T16:00:00Z","detected_at":"2026-11-06T16:00:00Z","version":2}`))
	const analyticsID = "ev-late-analytics"
	createTopic(t, brokers, lateAnalyticsTopic)
	publishOne(ctx, t, brokers, lateAnalyticsTopic, []byte(`{"specversion":"1.0","id":"`+analyticsID+`","source":"/warehouse/exception-management","type":"com.warehouse.wes.exception-management.exceptioncase.ExceptionTriaged","subject":"case-late","time":"2026-10-21T09:41:00Z","datacontenttype":"application/json","data":{"case_id":"case-late","severity":"MEDIUM","queue":"ps-expedite","actor":"ops-amy","at":"2026-10-21T09:41:00Z"}}`))

	deadline := time.Now().Add(60 * time.Second)
	waitUntil := func(what string, cond func() bool) {
		for time.Now().Before(deadline) {
			if cond() {
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
		if !cond() {
			t.Errorf("%s picked its topic up after it appeared: not processed within 60s", what)
		}
	}
	waitUntil("outbound-shipping consumer", func() bool {
		_, err := w.lookupCase(t, kafka.TypePackageMissedLoad, pkg, site)
		return err == nil
	})
	waitUntil("analytics consumer", func() bool { return proj.has(analyticsID) })
}
