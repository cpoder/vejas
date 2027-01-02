{{- define "vejas.name" -}}
{{- if contains "vejas" .Release.Name }}{{ .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}{{ printf "%s-vejas" .Release.Name | trunc 63 | trimSuffix "-" }}{{ end }}
{{- end }}

{{- define "vejas.selector" -}}
app.kubernetes.io/name: vejas
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "vejas.labels" -}}
{{ include "vejas.selector" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "vejas.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default (printf "v%s" .Chart.AppVersion) }}
{{- end }}

{{/* What the schema cannot say in a sentence. */}}
{{- define "vejas.check" -}}
{{- if not .Values.bus.servers }}
{{- fail "bus.servers is empty. Write the address of your NATS server, for one installed as the release \"nats\": bus: {servers: [nats://nats:4222]}" }}
{{- end }}
{{- range .Values.bus.servers }}
{{- if contains "@" . }}
{{- fail "bus.servers takes no user or password. Write the address alone, and put the two in the Secret that bus.secret names (keys user and password)" }}
{{- end }}
{{- end }}
{{- if gt (int .Values.bus.copies) (len .Values.bus.servers) }}
{{- fail (printf "bus.copies is %d and bus.servers names %d. List %d servers of the bus in bus.servers, or set bus.copies to 1" (int .Values.bus.copies) (len .Values.bus.servers) (int .Values.bus.copies)) }}
{{- end }}
{{- $w := .Values.workspace }}
{{- $maps := or $w.flows $w.connectors $w.services $w.detects }}
{{- if not (or $maps $w.fromImage) }}
{{- fail "no workspace. Name the ConfigMap of your flows: workspace: {flows: flows-1}, made by kubectl create configmap flows-1 --from-file=flows/ (or the folder of your own image: workspace: {fromImage: /workspace})" }}
{{- end }}
{{- if and $maps $w.fromImage }}
{{- fail "workspace.fromImage takes the place of the ConfigMaps. Keep it, or keep flows, connectors, services and detects" }}
{{- end }}
{{- $tag := .Values.image.tag | default (printf "v%s" .Chart.AppVersion) }}
{{- if and (eq .Values.image.repository "ghcr.io/cpoder/vejas-runtime") (regexMatch "^v?[0-9]+\\.[0-9]+\\.[0-9]+$" $tag) }}
{{- if semverCompare "<0.11.0" (trimPrefix "v" $tag) }}
{{- fail (printf "this chart needs Vejas 0.11.0 or later, and the image is %s. Set image.tag to v0.11.0 or later" $tag) }}
{{- end }}
{{- end }}
{{- end }}

{{/* Half of the memory limit in bytes, or nothing when there is no limit that reads. */}}
{{- define "vejas.runsMaxBytes" -}}
{{- $m := dig "limits" "memory" "" .Values.resources | toString }}
{{- if regexMatch "^[0-9]+(Ki|Mi|Gi|k|M|G)?$" $m }}
{{- $units := dict "" 1 "k" 1000 "M" 1000000 "G" 1000000000 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 }}
{{- div (mul (regexFind "^[0-9]+" $m | int64) (get $units (regexFind "[A-Za-z]*$" $m) | int64)) 2 }}
{{- end }}
{{- end }}

{{/* NATS_URL: the user and the password go with the first server, and name them all. */}}
{{- define "vejas.natsUrl" -}}
{{- $servers := .Values.bus.servers }}
{{- $first := first $servers }}
{{- if .Values.bus.secret }}
{{- $scheme := regexFind "^[a-z]+://" $first | default "nats://" }}
{{- $first = printf "%s$(BUS_USER):$(BUS_PASSWORD)@%s" $scheme (regexReplaceAll "^[a-z]+://" $first "") }}
{{- end }}
{{- join "," (prepend (rest $servers) $first) }}
{{- end }}

{{/* The delay before a pod is killed: the time it goes on once the stop is asked, the time of the stop, as its environment gives the two, and 5 s more. 15 at least. */}}
{{- define "vejas.grace" -}}
{{- $secs := 5 }}
{{- range include "vejas.env" . | fromYamlArray }}
{{- if has .name (list "VEJAS_DRAIN_SECS" "VEJAS_STOP_SECS") }}{{ $secs = add $secs (dig "value" "0" . | int) }}{{ end }}
{{- end }}
{{- max 15 $secs }}
{{- end }}

{{- define "vejas.env" -}}
{{- $env := list }}
{{- if .Values.bus.secret }}
{{- range $name, $key := dict "BUS_USER" "user" "BUS_PASSWORD" "password" }}
{{- $env = append $env (dict "name" $name "valueFrom" (dict "secretKeyRef" (dict "name" $.Values.bus.secret "key" $key))) }}
{{- end }}
{{- end }}
{{- $plain := list
  (list "NATS_URL" (include "vejas.natsUrl" .))
  (list "VEJAS_ROOT" (.Values.workspace.fromImage | default "/workspace"))
  (list "VEJAS_HTTP_ADDR" "0.0.0.0:8686")
  (list "VEJAS_CLUSTER" "1")
  (list "VEJAS_REPLICAS" (toString .Values.bus.copies))
  (list "VEJAS_DRAIN_SECS" "3")
  (list "VEJAS_STOP_SECS" "5")
  (list "VEJAS_LOG_FORMAT" "json")
}}
{{- with include "vejas.runsMaxBytes" . }}
{{- $plain = append $plain (list "VEJAS_RUNS_MAX_BYTES" .) }}
{{- end }}
{{- if .Values.bus.caSecret }}
{{- $plain = append $plain (list "SSL_CERT_FILE" "/etc/vejas/bus-ca/ca.crt") }}
{{- end }}
{{- with .Values.environment }}
{{- $plain = append $plain (list "VEJAS_ENVIRONMENT" .) }}
{{- end }}
{{- if .Values.governed }}
{{- $plain = append $plain (list "VEJAS_REQUIRE_APPROVAL" "1") }}
{{- end }}
{{- if .Values.ingress.host }}
{{- /* every request comes from the ingress's own address */}}
{{- $plain = append $plain (list "VEJAS_HTTP_MAX_CONNECTIONS_PER_ADDRESS" "0") }}
{{- end }}
{{- range $plain }}
{{- $env = append $env (dict "name" (index . 0) "value" (index . 1)) }}
{{- end }}
{{- $env = append $env (dict "name" "VEJAS_INSTANCE" "valueFrom" (dict "fieldRef" (dict "fieldPath" "metadata.name"))) }}
{{- if .Values.hosts }}
{{- /* a scraper asks a pod by its address */}}
{{- $env = append $env (dict "name" "POD_IP" "valueFrom" (dict "fieldRef" (dict "fieldPath" "status.podIP"))) }}
{{- /* the ingress passes its host on, which would be refused left out */}}
{{- $names := prepend .Values.hosts "$(POD_IP)" }}
{{- with .Values.ingress.host }}{{ $names = append $names . }}{{ end }}
{{- $env = append $env (dict "name" "VEJAS_HOSTS" "value" (join "," (uniq $names))) }}
{{- end }}
{{- $tokens := list (list "VEJAS_TOKEN" false) (list "VEJAS_READ_TOKEN" true) }}
{{- if .Values.governed }}
{{- $tokens = concat $tokens (list (list "VEJAS_APPROVAL_TOKEN" false) (list "VEJAS_AGENT_TOKEN" true)) }}
{{- end }}
{{- range $tokens }}
{{- $ref := dict "name" $.Values.tokens.secret "key" (index . 0) }}
{{- if index . 1 }}{{ $_ := set $ref "optional" true }}{{ end }}
{{- $env = append $env (dict "name" (index . 0) "valueFrom" (dict "secretKeyRef" $ref)) }}
{{- end }}
{{- $theirs := list }}
{{- range .Values.env }}{{ $theirs = append $theirs .name }}{{ end }}
{{- $ours := list }}
{{- range $env }}{{ if not (has .name $theirs) }}{{ $ours = append $ours . }}{{ end }}{{ end }}
{{- toYaml (concat $ours .Values.env) }}
{{- end }}
