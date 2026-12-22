{{/*
Expand the name of the chart.
*/}}
{{- define "surgewave.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "surgewave.fullname" -}}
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
Create chart name and version as used by the chart label.
*/}}
{{- define "surgewave.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "surgewave.labels" -}}
helm.sh/chart: {{ include "surgewave.chart" . }}
{{ include "surgewave.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels for broker
*/}}
{{- define "surgewave.selectorLabels" -}}
app.kubernetes.io/name: {{ include "surgewave.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: broker
{{- end }}

{{/*
Selector labels for Control UI
*/}}
{{- define "surgewave.control.selectorLabels" -}}
app.kubernetes.io/name: {{ include "surgewave.name" . }}-control
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: control-ui
{{- end }}

{{/*
Control UI labels
*/}}
{{- define "surgewave.control.labels" -}}
helm.sh/chart: {{ include "surgewave.chart" . }}
{{ include "surgewave.control.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "surgewave.serviceAccountName" -}}
{{- include "surgewave.fullname" . }}
{{- end }}

{{/*
The DNS suffix of the broker pods: every pod is <pod>.<this>, the name it tells clients and
the other brokers (Surgewave:Host).
*/}}
{{- define "surgewave.podDomain" -}}
{{- printf "%s-headless.%s.svc.%s" (include "surgewave.fullname" .) .Release.Namespace .Values.clusterDomain -}}
{{- end }}

{{/*
The brokers of the cluster, Surgewave:ClusterNodes.
Format: <broker-id>:<pod-fqdn>:<client-port>:<replication-port>
The broker id is the pod's ordinal.
*/}}
{{- define "surgewave.clusterNodes" -}}
{{- $fullname := include "surgewave.fullname" . -}}
{{- $domain := include "surgewave.podDomain" . -}}
{{- $clientPort := int .Values.broker.ports.kafka -}}
{{- $replicationPort := int .Values.broker.ports.replication -}}
{{- $nodes := list -}}
{{- range $i := until (int .Values.broker.replicaCount) -}}
{{- $nodes = append $nodes (printf "%d:%s-%d.%s:%d:%d" $i $fullname $i $domain $clientPort $replicationPort) -}}
{{- end -}}
{{- join "," $nodes -}}
{{- end }}

{{/*
How many brokers the cluster was formed with. The voters of the configuration are those of the
start; the metadata log names them from then on. A release that has other ones restarted into it has
two sets of voters, whose majorities need not share a broker: five instead of three let two old
brokers and three new ones each elect a leader. So an upgrade keeps those that are installed.
*/}}
{{- define "surgewave.initialVoters" -}}
{{- $replicas := int .Values.broker.replicaCount -}}
{{- $wanted := .Values.broker.initialVoters -}}
{{- $config := (lookup "v1" "ConfigMap" .Release.Namespace (printf "%s-config" (include "surgewave.fullname" .))) | default dict -}}
{{- $installed := "" -}}
{{- if $config.data -}}
{{- $voters := get $config.data "Surgewave__ControllerQuorumVoters" -}}
{{- $nodes := get $config.data "Surgewave__ClusterNodes" -}}
{{- $installed = ternary (len (splitList "," ($voters | default ""))) 1 (not (empty $voters)) -}}
{{- $brokers := ternary (len (splitList "," ($nodes | default ""))) 1 (not (empty $nodes)) -}}
{{- if and (lt $replicas $brokers) (not .Values.broker.confirmRemoval) -}}
{{- fail (printf "broker.replicaCount goes from %d to %d: move the partitions off the brokers that go and take their vote first, then set broker.confirmRemoval=true (Number of brokers in the chart's README)" $brokers $replicas) -}}
{{- end -}}
{{- if and $wanted (ne (int $wanted) $installed) -}}
{{- fail (printf "broker.initialVoters is %v, but the cluster was formed with %d brokers: it is never changed, a broker gets its vote with 'surgewave cluster raft add-voter'" $wanted $installed) -}}
{{- end -}}
{{- end -}}
{{- $wanted | default $installed | default $replicas -}}
{{- end }}

{{/*
The brokers that vote on metadata from the start, Surgewave:ControllerQuorumVoters.
Format: <broker-id>@<pod-fqdn>:<replication-port>
*/}}
{{- define "surgewave.controllerQuorumVoters" -}}
{{- $fullname := include "surgewave.fullname" . -}}
{{- $domain := include "surgewave.podDomain" . -}}
{{- $replicationPort := int .Values.broker.ports.replication -}}
{{- $voters := list -}}
{{- range $i := until (int (include "surgewave.initialVoters" .)) -}}
{{- $voters = append $voters (printf "%d@%s-%d.%s:%d" $i $fullname $i $domain $replicationPort) -}}
{{- end -}}
{{- join "," $voters -}}
{{- end }}

{{/*
Whether the brokers have the listener for clients outside the cluster: "true" or empty. With load
balancers it needs the addresses to tell, which a first installation may not know yet.
*/}}
{{- define "surgewave.externalListener" -}}
{{- with .Values.service.external -}}
{{- if .enabled -}}
{{- if not (has .type (list "LoadBalancer" "NodePort")) -}}
{{- fail (printf "service.external.type is %q: LoadBalancer or NodePort" .type) -}}
{{- end -}}
{{- if and .advertisedHosts (lt (len .advertisedHosts) (int $.Values.broker.replicaCount)) (not .advertisedHost) -}}
{{- fail (printf "service.external.advertisedHosts names %d brokers of %d, and there is no advertisedHost for the others" (len .advertisedHosts) (int $.Values.broker.replicaCount)) -}}
{{- end -}}
{{- if or (eq .type "NodePort") .advertisedHost .advertisedHosts -}}true{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
The scheme of the brokers' HTTP endpoints. Without a certificate the broker looks for the ASP.NET
Core development certificate, which no pod has, and does not start.
*/}}
{{- define "surgewave.httpScheme" -}}
{{- if .Values.security.tls.http.enabled -}}
{{- $_ := required "security.tls.http.enabled needs security.tls.certSecret, a Kubernetes TLS secret" .Values.security.tls.certSecret -}}
https
{{- else -}}
http
{{- end -}}
{{- end }}
