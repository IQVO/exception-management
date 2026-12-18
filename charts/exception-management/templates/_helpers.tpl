{{/*
Expand the name of the chart.
*/}}
{{- define "exception-management.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "exception-management.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Chart name and version as used by the chart label.
*/}}
{{- define "exception-management.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "exception-management.labels" -}}
helm.sh/chart: {{ include "exception-management.chart" . }}
{{ include "exception-management.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels. The Deployment and the Service ALSO pin
app.kubernetes.io/component (api, mcp), so a Service never selects more than
the pods of one component (tests/test_service_selectors.py).
*/}}
{{- define "exception-management.selectorLabels" -}}
app.kubernetes.io/name: {{ include "exception-management.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "exception-management.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "exception-management.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the Secret holding DATABASE_URL: the operator's own
(database.existingSecret) or the one this chart creates from database.url.
*/}}
{{- define "exception-management.databaseSecretName" -}}
{{- if .Values.database.existingSecret }}
{{- .Values.database.existingSecret }}
{{- else }}
{{- include "exception-management.fullname" . }}-database
{{- end }}
{{- end }}

{{/*
Image reference.
*/}}
{{- define "exception-management.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end }}

{{/*
Fully qualified name of the optional mcp component. It is its own workload
with its own app.kubernetes.io/component label; the api Service never
selects it (tests/test_service_selectors.py).
*/}}
{{- define "exception-management.mcpFullname" -}}
{{- include "exception-management.fullname" . }}-mcp
{{- end }}

{{/*
Fully qualified name of the optional a2a component (the read-only Agent2Agent
agent, cmd/a2a, ADR 0007). It is its own workload with its own
app.kubernetes.io/component label; the api Service never selects it
(tests/test_service_selectors.py).
*/}}
{{- define "exception-management.a2aFullname" -}}
{{- include "exception-management.fullname" . }}-a2a
{{- end }}

{{/* agents.colocate (warehouse-infra ADR 0012): "true" iff colocate, mcp and a2a are all on; else empty. */}}
{{- define "exception-management.agentsColocated" -}}
{{- if and (.Values.agents | default dict).colocate .Values.mcp.enabled .Values.a2a.enabled }}true{{ end -}}
{{- end }}

{{- define "exception-management.agentsFullname" -}}
{{- printf "%s-agents" (include "exception-management.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified name of the optional frontend component (the exceptions_mfe
Module Federation remote served by nginx). It is its own workload with its
own app.kubernetes.io/component label; the api Service never selects it
(tests/test_service_selectors.py).
*/}}
{{- define "exception-management.frontendFullname" -}}
{{- include "exception-management.fullname" . }}-frontend
{{- end }}

{{/*
Fully qualified names of the analytics components (ADR 0013): the projector
(the ONLY writer of the analytical database) and the read-only reports
binary. Each is its own workload with its own app.kubernetes.io/component
label; a Service never selects more than one of them
(tests/test_service_selectors.py).
*/}}
{{- define "exception-management.analyticsProjectorFullname" -}}
{{- include "exception-management.fullname" . }}-projector
{{- end }}

{{- define "exception-management.analyticsReportsFullname" -}}
{{- include "exception-management.fullname" . }}-reports
{{- end }}

{{/*
Name of the Secret holding ANALYTICS_DATABASE_URL: the operator's own
(analytics.existingSecret) or the one this chart creates from analytics.url
(analytics-secret.yaml).
*/}}
{{- define "exception-management.analyticsSecretName" -}}
{{- if .Values.analytics.existingSecret -}}
{{- .Values.analytics.existingSecret -}}
{{- else -}}
{{- include "exception-management.fullname" . }}-analytics
{{- end -}}
{{- end }}

{{/*
Analytics guard (ADR 0013): the projector and reports binaries exit at boot
without ANALYTICS_DATABASE_URL, and the projector without KAFKA_BROKERS
(always required by this chart) and ANALYTICS_CONSUMER_GROUP (no default).
Refuse them at render time, only while analytics is on, naming the value.
*/}}
{{- define "exception-management.requireAnalyticsConfig" -}}
{{- if not (or .Values.analytics.url .Values.analytics.existingSecret) -}}
{{- fail "analytics.enabled is true but neither analytics.url nor analytics.existingSecret is set: the projector and reports binaries exit at boot without ANALYTICS_DATABASE_URL (ADR 0013)." -}}
{{- end -}}
{{- $_ := required "analytics.enabled is true but analytics.consumerGroup is empty: the projector exits at boot without ANALYTICS_CONSUMER_GROUP, a stable Kafka group id (ADR 0013)." .Values.analytics.consumerGroup -}}
{{- end -}}

{{/*
MANDATORY: real Postgres is the only runtime. The binary exits at boot
without DATABASE_URL, so a render without a database source is never a
deployable state: surface it at render time, naming the values.
*/}}
{{- define "exception-management.requireDatabase" -}}
{{- if not (or .Values.database.url .Values.database.existingSecret) -}}
{{- fail "exception-management requires database.url or database.existingSecret to be set (DATABASE_URL): the service runs on real Postgres only and exits at boot without it." -}}
{{- end -}}
{{- end -}}

{{/*
MANDATORY: real Kafka is the only runtime. The binary exits at boot
without KAFKA_BROKERS; there is no default broker.
*/}}
{{- define "exception-management.requireKafka" -}}
{{- $_ := required "exception-management requires kafka.brokers to be set (KAFKA_BROKERS, comma-separated): the service runs on real Kafka only and exits at boot without it." .Values.kafka.brokers -}}
{{- end -}}

{{/*
MANDATORY: the eight fact consumers and the correlation consumer always run, each under its STABLE group id
read from the environment (cmd/api loadBootConfig exits at boot without one;
the names are pinned in .claude/rules/integration-events.md). The group ids
live in values (config.*ConsumerGroup), never in a template literal.
*/}}
{{- define "exception-management.requireConsumerGroups" -}}
{{- $_ := required "exception-management requires config.fulfillmentExceptionsConsumerGroup to be set (FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.fulfillmentExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.workPlanningExceptionsConsumerGroup to be set (WORK_PLANNING_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.workPlanningExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.networkFulfillmentExceptionsConsumerGroup to be set (NETWORK_FULFILLMENT_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.networkFulfillmentExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.orderCorrelationConsumerGroup to be set (ORDER_CORRELATION_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.orderCorrelationConsumerGroup -}}
{{- $_ := required "exception-management requires config.inventoryExceptionsConsumerGroup to be set (INVENTORY_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.inventoryExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.heldStockExceptionsConsumerGroup to be set (HELD_STOCK_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.heldStockExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.returnsExceptionsConsumerGroup to be set (RETURNS_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.returnsExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.cartonDiscrepancyConsumerGroup to be set (CARTON_DISCREPANCY_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.cartonDiscrepancyConsumerGroup -}}
{{- $_ := required "exception-management requires config.yardManagementExceptionsConsumerGroup to be set (YARD_MANAGEMENT_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.yardManagementExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.dockSchedulingExceptionsConsumerGroup to be set (DOCK_SCHEDULING_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.dockSchedulingExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.outboundShippingExceptionsConsumerGroup to be set (OUTBOUND_SHIPPING_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.outboundShippingExceptionsConsumerGroup -}}
{{- $_ := required "exception-management requires config.asrsControlExceptionsConsumerGroup to be set (ASRS_CONTROL_EXCEPTIONS_CONSUMER_GROUP): a stable Kafka group id; the binary exits at boot without it." .Values.config.asrsControlExceptionsConsumerGroup -}}
{{- end -}}

{{/*
Shutdown is sequential in the worst case: SHUTDOWN_DRAIN_DELAY (default 5s) +
HTTP drain (10s) + outbox relay drain (10s) + inbound consumers drain (15s) +
consumer Close (5s) = 45s. A shorter grace period gets the pod SIGKILLed
mid-drain.
*/}}
{{- define "exception-management.requireGracePeriod" -}}
{{- if lt (int .Values.terminationGracePeriodSeconds) 45 -}}
{{- fail (printf "terminationGracePeriodSeconds is %v — want at least 45: SHUTDOWN_DRAIN_DELAY (5s default) + 10s HTTP drain + 10s outbox relay drain + 15s inbound consumer drain + 5s consumer Close." .Values.terminationGracePeriodSeconds) -}}
{{- end -}}
{{- end -}}

{{/*
This service has no modes at all (real Postgres and real Kafka are the only
runtime), so a *_MODE variable must never be injected through extraEnv — not
on the api, not on the mcp component and not on the analytics components.
*/}}
{{- define "exception-management.requireNoModeEnv" -}}
{{- range .Values.extraEnv -}}
{{- if hasSuffix "_MODE" (toString .name) -}}
{{- fail (printf "extraEnv sets %s — the *_MODE variables do not exist: this service has no modes, real Postgres and real Kafka are the only runtime." .name) -}}
{{- end -}}
{{- end -}}
{{- range .Values.mcp.extraEnv -}}
{{- if hasSuffix "_MODE" (toString .name) -}}
{{- fail (printf "mcp.extraEnv sets %s — the *_MODE variables do not exist: this service has no modes, real Postgres and real Kafka are the only runtime." .name) -}}
{{- end -}}
{{- end -}}
{{- range .Values.a2a.extraEnv -}}
{{- if hasSuffix "_MODE" (toString .name) -}}
{{- fail (printf "a2a.extraEnv sets %s — the *_MODE variables do not exist: this service has no modes, real Postgres and real Kafka are the only runtime." .name) -}}
{{- end -}}
{{- end -}}
{{- range .Values.analytics.projector.extraEnv -}}
{{- if hasSuffix "_MODE" (toString .name) -}}
{{- fail (printf "analytics.projector.extraEnv sets %s — the *_MODE variables do not exist: this service has no modes, real Postgres and real Kafka are the only runtime." .name) -}}
{{- end -}}
{{- end -}}
{{- range .Values.analytics.reports.extraEnv -}}
{{- if hasSuffix "_MODE" (toString .name) -}}
{{- fail (printf "analytics.reports.extraEnv sets %s — the *_MODE variables do not exist: this service has no modes, real Postgres and real Kafka are the only runtime." .name) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The observability env every component that runs a binary renders (ADR 0014):
ENVIRONMENT and SERVICE_VERSION always, OTEL_EXPORTER_OTLP_ENDPOINT and
OTEL_SERVICE_NAME while otel.enabled. Call with
(dict "root" . "suffix" "-mcp"): the suffix is appended to otel.serviceName
(empty for the api). SERVICE_VERSION is otel.serviceVersion, else image.tag,
else the chart's appVersion.
*/}}
{{- define "exception-management.otelEnv" -}}
- name: ENVIRONMENT
  value: {{ .root.Values.environment | quote }}
- name: SERVICE_VERSION
  value: {{ .root.Values.otel.serviceVersion | default .root.Values.image.tag | default .root.Chart.AppVersion | quote }}
{{- if .root.Values.otel.enabled }}
- name: OTEL_EXPORTER_OTLP_ENDPOINT
  value: {{ .root.Values.otel.endpoint | quote }}
- name: OTEL_SERVICE_NAME
  value: {{ printf "%s%s" .root.Values.otel.serviceName .suffix | quote }}
{{- end }}
{{- end -}}

{{/*
The four observability variables belong to the chart (environment and otel.*):
an extraEnv entry of any component naming one would render a duplicate env
entry that silently wins or loses depending on the order, so it is refused.
*/}}
{{- define "exception-management.requireNoOtelEnvOverride" -}}
{{- $owned := list "ENVIRONMENT" "SERVICE_VERSION" "OTEL_EXPORTER_OTLP_ENDPOINT" "OTEL_SERVICE_NAME" -}}
{{- $lists := dict "extraEnv" .Values.extraEnv "mcp.extraEnv" .Values.mcp.extraEnv "a2a.extraEnv" .Values.a2a.extraEnv "analytics.projector.extraEnv" .Values.analytics.projector.extraEnv "analytics.reports.extraEnv" .Values.analytics.reports.extraEnv -}}
{{- range $path, $envs := $lists -}}
{{- range $envs -}}
{{- if has (toString .name) $owned -}}
{{- fail (printf "%s sets %s, which the chart owns: set environment, otel.enabled, otel.endpoint, otel.serviceName or otel.serviceVersion instead." $path .name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Comma-joined names of this chart's enabled KongPlugins, for the
konghq.com/plugins annotation on the HTTPRoutes this chart renders
(httproute.yaml, mcp-route.yaml, a2a-route.yaml). Empty string (annotation omitted) when
none are enabled.
*/}}
{{- define "exception-management.kongPluginNames" -}}
{{- $names := list -}}
{{- range $name, $cfg := .Values.kongPlugins -}}
{{- if $cfg.enabled -}}
{{- $names = append $names (printf "%s-%s" (include "exception-management.fullname" $) $name) -}}
{{- end -}}
{{- end -}}
{{- join "," $names -}}
{{- end -}}
