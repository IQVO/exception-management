package kafka_test

// Event consumer contract tests (E1-E4) for the asrs-control edge (ADR
// 0020). The contract is the PINNED copy of asrs-control's
// apis/asyncapi.yaml (testdata/asrs-control.asyncapi.yaml, registered in
// contracts/pinned.json), scoped to the two position-block types.

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
)

const pinnedAsrsControlSpec = "testdata/asrs-control.asyncapi.yaml"

func TestPinnedAsyncAPICoversSubscriptions_AsrsControl(t *testing.T) {
	documented := loadPinnedAsyncAPI(t, pinnedAsrsControlSpec).documentedTypes(t, kafka.AsrsControlTopic)
	for _, typ := range []string{kafka.TypeStoragePositionBlocked, kafka.TypeStoragePositionUnblocked} {
		if _, ok := documented[typ]; !ok {
			t.Errorf("pinned spec does not document %s on %s (documented: %v)", typ, kafka.AsrsControlTopic, documented)
		}
	}
}

// E2: the producer's Blocked example opens exactly one case under its
// block_id; a redelivery creates nothing more.
func TestGoldenEventsDecode_AsrsControl(t *testing.T) {
	assertGoldenFact(t, func(t *testing.T) (*consumeWorld, *kafka.Consumer) {
		w, handlers := asrsWorld(t)
		return w, contractConsumer("asrs contract", kafka.AsrsControlTopic, handlers)
	}, pinnedAsrsControlSpec, kafka.AsrsControlTopic, kafka.TypeStoragePositionBlocked, keyBy("block_id", ""))
}

// The fields the handlers read are required by the pinned schemas.
func TestPinnedFields_AsrsControl(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedAsrsControlSpec)
	for schema, tokens := range map[string][]string{
		"StoragePositionBlockedEvent":   {"block_id", "asrs_id", "storage_job_id", "reason", "blocked_at"},
		"StoragePositionUnblockedEvent": {"block_id", "asrs_id", "unblocked_at"},
	} {
		raw, ok := doc.Components.Schemas[schema]
		if !ok {
			t.Fatalf("pinned spec has no schema %s", schema)
		}
		text := strings.Join(flattenStrings(raw), " ")
		for _, tok := range tokens {
			if !strings.Contains(text, tok) {
				t.Errorf("schema %s lacks %q", schema, tok)
			}
		}
	}
}

// E3: every golden fixture carries the CloudEvents envelope.
func TestCloudEventsEnvelopeInvariants_AsrsControl(t *testing.T) {
	for _, typ := range []string{kafka.TypeStoragePositionBlocked, kafka.TypeStoragePositionUnblocked} {
		for _, ex := range goldenExamples(t, pinnedAsrsControlSpec, kafka.AsrsControlTopic, typ) {
			assertEnvelope(t, ex.Name, goldenJSON(t, ex.Payload), "asrs-control", eventNameOf(typ))
		}
	}
}

// E4: unknown data keys are tolerated; a Blocked that lost its block_id
// is the dead-lettered refusal.
func TestUnknownAttributesTolerated_AsrsControl(t *testing.T) {
	w, handlers := asrsWorld(t)
	c := contractConsumer("asrs contract", kafka.AsrsControlTopic, handlers)
	assertUnknownTolerance(t, c, w, pinnedAsrsControlSpec, kafka.AsrsControlTopic,
		kafka.TypeStoragePositionBlocked, keyBy("block_id", ""),
		func(data map[string]any) { data["block_id"] = "" })
}
