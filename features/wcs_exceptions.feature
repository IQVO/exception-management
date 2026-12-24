# wcs_exceptions.feature - material-flow-control's ContainerSentToClarification
# and TransportFailed (ADR 0016): one HIGH case per held container, one MEDIUM
# case per failed transport order for SUBSYSTEM_FAULT and TIMEOUT only; a
# CLARIFICATION or CANCELLED failure opens nothing. Driven through the real
# Kafka handlers, so the reason filter is the production one.
Feature: WCS facts open cases

  Background:
    Given the clock is 2026-11-20T09:00:00Z
    And a policy is declared for source type com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification with severity HIGH queue wcs-operations and sla 30 minutes
    And a policy is declared for source type com.warehouse.wes.material-flow-control.transportorder.TransportFailed with severity MEDIUM queue wcs-operations and sla 60 minutes

  Scenario: A held container opens a HIGH case for wcs-operations
    When a container clarification for container TOTE-4 with event id evt-1 arrives
    Then a new case is opened
    And the case severity is HIGH
    And the case queue is wcs-operations
    And the case sla is 30 minutes
    And the case occurrence is 1

  Scenario: The same container again touches its case
    When a container clarification for container TOTE-4 with event id evt-1 arrives
    And a container clarification for container TOTE-4 with event id evt-2 arrives
    Then no new case is opened
    And the case occurrence is 2

  Scenario Outline: A transport order that failed on a subsystem fault or a timeout opens a MEDIUM case
    When a transport failure with reason <reason> for order to-2 with event id evt-1 arrives
    Then a new case is opened
    And the case severity is MEDIUM
    And the case queue is wcs-operations
    And the case sla is 60 minutes

    Examples:
      | reason          |
      | SUBSYSTEM_FAULT |
      | TIMEOUT         |

  Scenario Outline: A clarification or a requested cancel is no new exception
    When a transport failure with reason <reason> for order to-2 with event id evt-1 arrives
    Then 0 cases are opened

    Examples:
      | reason        |
      | CLARIFICATION |
      | CANCELLED     |
