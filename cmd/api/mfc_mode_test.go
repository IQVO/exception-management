package main

import (
	"strings"
	"testing"
)

// Legacy unchanged (ADR 0016): with MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE
// unset the deployment boots exactly as before — the eleven pinned groups
// stay mandatory, the new group is NOT required and no material-flow-control
// consumer is wanted.
func TestMFCExceptionsMode_UnsetBootsTheElevenConsumers(t *testing.T) {
	setMandatoryEnv(t)
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "")
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP", "")
	cfg, err := loadBootConfig()
	if err != nil {
		t.Fatalf("mode unset must boot without the new group: %v", err)
	}
	if cfg.mfcExceptions {
		t.Fatal("mode unset must keep the consumer off")
	}
	if len(cfg.consumerGroups) != 11 || len(consumerGroupEnvs) != 11 {
		t.Fatalf("groups = %d / %d, want the eleven current ones", len(cfg.consumerGroups), len(consumerGroupEnvs))
	}
	if got := wcsConsumerCount(cfg); got != 0 {
		t.Fatalf("wcs consumers = %d, want 0", got)
	}
}

func TestMFCExceptionsMode_OffIsExplicitlyOff(t *testing.T) {
	setMandatoryEnv(t)
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "off")
	cfg, err := loadBootConfig()
	if err != nil || cfg.mfcExceptions {
		t.Fatalf("err = %v, on = %v, want off", err, cfg.mfcExceptions)
	}
}

func TestMFCExceptionsMode_OnRequiresItsGroup(t *testing.T) {
	setMandatoryEnv(t)
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "on")
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP", "")
	if _, err := loadBootConfig(); err == nil || !strings.Contains(err.Error(), "MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP") {
		t.Fatalf("err = %v, want it to name the group variable", err)
	}
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP", "exception-management-material-flow-control")
	cfg, err := loadBootConfig()
	if err != nil || !cfg.mfcExceptions {
		t.Fatalf("err = %v, on = %v, want on", err, cfg.mfcExceptions)
	}
	if got := wcsConsumerCount(cfg); got != 1 {
		t.Fatalf("wcs consumers = %d, want 1", got)
	}
}

func TestMFCExceptionsMode_UnknownValueFailsClosed(t *testing.T) {
	setMandatoryEnv(t)
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "maybe")
	if _, err := loadBootConfig(); err == nil || !strings.Contains(err.Error(), "MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE") {
		t.Fatalf("err = %v, want it to name the mode variable", err)
	}
}
