# manual_exceptions.feature — the narrow operator lane of ADR 0017 (Proposed:
# the owner confirms it before release). A person opens a case by hand through
# POST /exceptions under a manual source type only; the operator is recorded;
# a manual open never touches a case and never impersonates a producer.
Feature: An operator opens a case by hand

  Background:
    Given the clock is 2026-10-21T09:00:00Z
    And a policy is declared for source type com.warehouse.wes.exception-management.exceptioncase.ManualException with severity MEDIUM queue ps-manual and sla 120 minutes

  Scenario: The operator opens a case, recorded as the actor
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","siteId":"SIM1","note":"pallet split across two bins"}
    Then the response status is 201
    And the response header "Location" is "/exceptions/case-0001"
    And the response field "status" is OPEN
    And the response field "severity" is MEDIUM
    And the response field "queue" is ps-manual
    And the response field "auditTrail.0.action" is OPENED
    And the response field "auditTrail.0.actor" is ops-amy
    And the response field "sourcePayload.manual" is true
    And the response field "sourcePayload.opened_by" is ops-amy
    And the last ExceptionOpened event has Actor ops-amy

  Scenario: The opened case is an ordinary case that the lifecycle drives
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"pallet split across two bins"}
    Then the response status is 201
    When a POST request is sent to "/exceptions/case-0001/assignments" with key "asg-1" as ops-bob and the JSON body {"assignee":"ops-bob"}
    Then the response status is 200
    And the response field "status" is ASSIGNED

  Scenario: A retry with the same key replays the answer and opens nothing more
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"pallet split"}
    And a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"pallet split"}
    Then the response status is 201
    And the response header "Idempotency-Replayed" is "true"
    And the response field "caseId" is case-0001

  Scenario: A producer's type cannot be asserted by a person
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.fulfillment-execution.task.TaskCPTMissed","sourceSubject":"task-8a1f","note":"I saw it"}
    Then the response status is 422
    And the response problem is "manual-source-type-not-allowed"

  Scenario: The operator is required
    When a POST request is sent to "/exceptions" with key "man-1" and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"n"}
    Then the response status is 400
    And the response problem is "invalid-actor"

  Scenario: A case that already owns the key is never touched
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"first"}
    Then the response status is 201
    When a POST request is sent to "/exceptions" with key "man-2" as ops-bob and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.ManualException","sourceSubject":"bin-A-12","note":"second"}
    Then the response status is 409
    And the response problem is "exception-already-open"
    When a GET request is sent to "/exceptions/case-0001"
    Then the response field "occurrenceCount" is 1

  Scenario: A type outside the manual allow-list is refused
    When a POST request is sent to "/exceptions" with key "man-1" as ops-amy and the JSON body {"sourceType":"com.warehouse.wes.exception-management.exceptioncase.Unknown","sourceSubject":"x","note":"n"}
    Then the response status is 422
    And the response problem is "manual-source-type-not-allowed"
