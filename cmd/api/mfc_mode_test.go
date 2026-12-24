package main

import (
	"strings"
	"testing"
)

// Legacy unchanged (ADR 0016): with MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE
// unset the deployment boots exactly as before — the twelve pinned groups
// stay mandatory, the new group is NOT required and no material-flow-control
// consumer is wanted.
func TestMFCExceptionsMode_UnsetBootsTheTwelveConsumers(t *testing.T) {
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
	if len(cfg.consumerGroups) != 12 || len(consumerGroupEnvs) != 12 {
		t.Fatalf("groups = %d / %d, want the twelve current ones", len(cfg.consumerGroups), len(consumerGroupEnvs))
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

// errCh holds one error per possible sender without blocking: every
// consumer buildConsumers starts (the twelve pinned ones, plus the
// opt-in material-flow-control one when on), the HTTP server and the
// outbox relay. An undersized channel blocks a dying goroutine and turns
// a clean stop into a drain-deadline WARN.
func TestErrChannelCapacityCoversEverySender(t *testing.T) {
	setMandatoryEnv(t)
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "")
	off, err := loadBootConfig()
	if err != nil {
		t.Fatal(err)
	}
	if got := errChannelCapacity(off); got != 12+2 {
		t.Errorf("capacity with the opt-in consumer off = %d, want 14", got)
	}
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_MODE", "on")
	t.Setenv("MATERIAL_FLOW_CONTROL_EXCEPTIONS_CONSUMER_GROUP", "g-mfc")
	on, err := loadBootConfig()
	if err != nil {
		t.Fatal(err)
	}
	if got := errChannelCapacity(on); got != 13+2 {
		t.Errorf("capacity with the opt-in consumer on = %d, want 15", got)
	}
}
