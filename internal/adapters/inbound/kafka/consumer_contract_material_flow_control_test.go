package kafka_test

// Event consumer contract tests (E1-E4) for the material-flow-control edge
// (ADR 0016). The contract is the PINNED copy of material-flow-control's
// apis/asyncapi.yaml (testdata/material-flow-control.asyncapi.yaml,
// registered in contracts/pinned.json). The tests are scoped to the TWO
// types this consumer declares and their fields, never to the size of
// MFC's catalogue: the producer adds types (area restrictions, faults)
// without breaking this file.

import (
	"strings"
	"testing"

	"github.com/claudioed/exception-management/internal/adapters/inbound/kafka"
)

const pinnedMaterialFlowControlSpec = "testdata/material-flow-control.asyncapi.yaml"

var mfcKeys = map[string]factKey{
	kafka.TypeContainerSentToClarification: keyBy("container_id", ""),
	kafka.TypeTransportFailed:              keyBy("transport_order_id", ""),
}

func TestPinnedAsyncAPICoversSubscriptions_MaterialFlowControl(t *testing.T) {
	documented := loadPinnedAsyncAPI(t, pinnedMaterialFlowControlSpec).documentedTypes(t, kafka.MaterialFlowControlTopic)
	for typ := range mfcKeys {
		if _, ok := documented[typ]; !ok {
			t.Errorf("pinned spec does not document %s on %s (documented: %v)", typ, kafka.MaterialFlowControlTopic, documented)
		}
	}
}

func TestGoldenEventsDecode_MaterialFlowControl(t *testing.T) {
	for typ, key := range mfcKeys {
		assertGoldenFact(t, func(t *testing.T) (*consumeWorld, *kafka.Consumer) {
			w, handlers := mfcWorld(t)
			return w, contractConsumer("mfc contract", kafka.MaterialFlowControlTopic, handlers)
		}, pinnedMaterialFlowControlSpec, kafka.MaterialFlowControlTopic, typ, key)
	}
}

// The fields and enums the handlers read exist in the pinned schemas.
func TestPinnedFieldsAndEnums_MaterialFlowControl(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMaterialFlowControlSpec)
	want := map[string][]string{
		"TransportFailedEvent":              {"container_id", "transport_order_id", "reason", "SUBSYSTEM_FAULT", "TIMEOUT", "CLARIFICATION", "CANCELLED"},
		"ContainerSentToClarificationEvent": {"container_id", "detected_at_location", "reason"},
	}
	for schema, tokens := range want {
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

func flattenStrings(v any) []string {
	switch x := v.(type) {
	case string:
		return []string{x}
	case []any:
		var out []string
		for _, e := range x {
			out = append(out, flattenStrings(e)...)
		}
		return out
	case map[string]any:
		var out []string
		for k, e := range x {
			out = append(out, k)
			out = append(out, flattenStrings(e)...)
		}
		return out
	}
	return nil
}

func TestCloudEventsEnvelopeInvariants_MaterialFlowControl(t *testing.T) {
	for typ := range mfcKeys {
		for _, ex := range goldenExamples(t, pinnedMaterialFlowControlSpec, kafka.MaterialFlowControlTopic, typ) {
			assertEnvelope(t, ex.Name, goldenJSON(t, ex.Payload), "material-flow-control", eventNameOf(typ))
		}
		assertEnvelopeRequired(t, pinnedMaterialFlowControlSpec, kafka.MaterialFlowControlTopic, typ)
	}
}

func TestUnknownAttributesTolerated_MaterialFlowControl(t *testing.T) {
	for typ, key := range mfcKeys {
		field := "container_id"
		if typ == kafka.TypeTransportFailed {
			field = "transport_order_id"
		}
		w, handlers := mfcWorld(t)
		c := contractConsumer("mfc contract", kafka.MaterialFlowControlTopic, handlers)
		assertUnknownTolerance(t, c, w, pinnedMaterialFlowControlSpec, kafka.MaterialFlowControlTopic, typ, key,
			func(data map[string]any) { data[field] = "" })
	}
}
