//go:build integration

package kafka_test

import (
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
	"github.com/claudioed/exception-management/internal/testing/kafkatest"
)

// TestMaterialFlowControl_RealKafkaAndPostgres (ADR 0016): the consumer on a
// real broker and database, the policies from MIGRATION 0007 (not from the
// test): a held container opens ONE HIGH case in wcs-operations (30 min); a
// SUBSYSTEM_FAULT and a TIMEOUT failure open MEDIUM cases (60 min); a
// CLARIFICATION and a CANCELLED failure, an unknown MFC type and a legacy
// flat message open nothing and are committed past.
func TestMaterialFlowControl_RealKafkaAndPostgres(t *testing.T) {
	w := newPGWorld(t)
	topic := kafkatest.Topic(t, kafka.MaterialFlowControlTopic)
	const src = "/warehouse/material-flow-control"
	box, faulted, timedOut, cleared, cancelled, sentinel := itID("TOTE"), itID("to"), itID("to"), itID("to"), itID("to"), itID("TOTE")
	clar := func(c string) string {
		return `{"container_id":"` + c + `","reason":"NO_READ","detected_at_location":"WH1-RCV-DEC1","sent_at":"2026-11-20T08:00:00Z"}`
	}
	failed := func(order, reason string) string {
		return `{"transport_order_id":"` + order + `","transport_request_id":"r-` + order + `","container_id":"TOTE-2","purpose":"PUTAWAY","reason":"` + reason + `","failed_at":"2026-11-20T08:00:00Z"}`
	}
	kafkatest.Produce(t, topic, keyed("k",
		produced(t, "m-1", src, kafka.TypeContainerSentToClarification, box, clar(box)),
		produced(t, "m-2", src, kafka.TypeContainerSentToClarification, box, clar(box)),
		produced(t, "m-3", src, kafka.TypeTransportFailed, faulted, failed(faulted, "SUBSYSTEM_FAULT")),
		produced(t, "m-4", src, kafka.TypeTransportFailed, timedOut, failed(timedOut, "TIMEOUT")),
		produced(t, "m-5", src, kafka.TypeTransportFailed, cleared, failed(cleared, "CLARIFICATION")),
		produced(t, "m-6", src, kafka.TypeTransportFailed, cancelled, failed(cancelled, "CANCELLED")),
		produced(t, "m-7", src, "com.warehouse.wes.material-flow-control.transportorder.TransportCompleted", faulted, `{"transport_order_id":"`+faulted+`"}`),
		[]byte(legacyFlat),
		produced(t, "m-8", src, kafka.TypeContainerSentToClarification, sentinel, clar(sentinel)),
	)...)

	group := theGroup("mfc-exceptions")
	runConsumer(t, kafka.NewMaterialFlowControlExceptionsConsumerForTopic(kafkatest.Brokers(t), topic, group, w.consume, itLogger(t)))
	eventually(t, "the sentinel case to open", func() bool {
		_, err := w.lookupCase(t, kafka.TypeContainerSentToClarification, sentinel, "")
		return err == nil
	})
	assertCommittedPast(t, group, topic, 9)

	held := w.openCase(t, kafka.TypeContainerSentToClarification, box, "")
	if string(held.Severity()) != "HIGH" || held.Queue() != "wcs-operations" || held.SLAMinutes() != 30 || held.Occurrence() != 2 {
		t.Fatalf("clarification case = %s %s sla=%d occ=%d, want HIGH wcs-operations 30 occurrence 2", held.Severity(), held.Queue(), held.SLAMinutes(), held.Occurrence())
	}
	for _, order := range []string{faulted, timedOut} {
		tc, err := w.lookupCase(t, kafka.TypeTransportFailed, order, "")
		if err != nil || string(tc.Severity()) != "MEDIUM" || tc.Queue() != "wcs-operations" || tc.SLAMinutes() != 60 {
			t.Fatalf("transport case %s = %v %v, want MEDIUM wcs-operations 60", order, tc, err)
		}
	}
	for _, order := range []string{cleared, cancelled} {
		if _, err := w.lookupCase(t, kafka.TypeTransportFailed, order, ""); err == nil {
			t.Fatalf("order %s opened a case, want none", order)
		}
	}
	// box, sentinel, faulted, timedOut.
	if n := w.countTable("exception_cases"); n != 4 {
		t.Fatalf("cases = %d, want 4", n)
	}
}
