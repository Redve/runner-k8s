{{- define "runner-k8s.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "runner-k8s.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "runner-k8s.selectorLabels" -}}
app.kubernetes.io/name: {{ include "runner-k8s.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "runner-k8s.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "runner-k8s.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "runner-k8s.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "runner-k8s.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{- define "runner-k8s.secretName" -}}
{{- default (printf "%s-token" (include "runner-k8s.fullname" .)) .Values.forgejo.existingSecret -}}
{{- end -}}

{{- define "runner-k8s.image" -}}
{{- $tag := default .default .image.tag -}}
{{- if .image.digest -}}
{{- printf "%s@%s" .image.repository .image.digest -}}
{{- else -}}
{{- printf "%s:%s" .image.repository $tag -}}
{{- end -}}
{{- end -}}

{{/* Plugin profiles as runner config `plugins:` entries, options stringified. */}}
{{- define "runner-k8s.plugins" -}}
{{- $out := dict -}}
{{- range $name, $p := .Values.plugin.profiles -}}
{{- $opts := dict "namespace" $.Values.jobNamespace.name -}}
{{- range $k, $v := ($p.options | default dict) -}}
{{- if kindIs "map" $v -}}
{{- $_ := set $opts $k (toJson $v) -}}
{{- else -}}
{{- $_ := set $opts $k (toString $v) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $out $name (dict "address" "unix:///run/runner-k8s/plugin.sock" "options" $opts) -}}
{{- end -}}
{{- toYaml $out -}}
{{- end -}}

{{/* Every namespace job Pods may run in, comma-separated. */}}
{{- define "runner-k8s.jobNamespaces" -}}
{{- $ns := list .Values.jobNamespace.name -}}
{{- range $_, $p := .Values.plugin.profiles -}}
{{- with ($p.options | default dict).namespace -}}
{{- $ns = append $ns (toString .) -}}
{{- end -}}
{{- end -}}
{{- $ns = concat $ns .Values.extraJobNamespaces -}}
{{- $ns | uniq | sortAlpha | join "," -}}
{{- end -}}

{{/* Fail early on labels whose scheme has no plugin profile. */}}
{{- define "runner-k8s.validate" -}}
{{- if not .Values.forgejo.url -}}
{{- fail "forgejo.url is required" -}}
{{- end -}}
{{- if not .Values.forgejo.uuid -}}
{{- fail "forgejo.uuid is required" -}}
{{- end -}}
{{- if not .Values.plugin.image.repository -}}
{{- fail "plugin.image.repository is required" -}}
{{- end -}}
{{- if and (not .Values.forgejo.token) (not .Values.forgejo.existingSecret) -}}
{{- fail "set forgejo.existingSecret (recommended) or forgejo.token" -}}
{{- end -}}
{{- range .Values.runner.labels -}}
{{- $parts := splitList ":" . -}}
{{- if lt (len $parts) 3 -}}
{{- fail (printf "runner label %q: want <name>:<profile>://<image>" .) -}}
{{- end -}}
{{- $scheme := index $parts 1 -}}
{{- if not (hasKey $.Values.plugin.profiles $scheme) -}}
{{- fail (printf "runner label %q uses %q, which is not a key of plugin.profiles" . $scheme) -}}
{{- end -}}
{{- end -}}
{{- end -}}
