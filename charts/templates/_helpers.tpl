{{- define "indexer.redisPasswordEnv" -}}
{{- if .Values.redis.password }}
- name: REDIS_PASSWORD
  value: {{ .Values.redis.password | quote }}
{{- else if and .Values.redis.passwordSecret .Values.redis.passwordSecret.name }}
- name: REDIS_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ .Values.redis.passwordSecret.name }}
      key: {{ .Values.redis.passwordSecret.key }}
{{- end }}
{{- end -}}

{{- define "indexer.redisHasPassword" -}}
{{- if or .Values.redis.password (and .Values.redis.passwordSecret .Values.redis.passwordSecret.name) -}}true{{- end -}}
{{- end -}}

{{- define "indexer.redisUrl" -}}
{{- $root := index . 0 -}}
{{- $host := index . 1 -}}
{{- $auth := "" -}}
{{- if include "indexer.redisHasPassword" $root -}}
{{- $auth = printf "%s:$(REDIS_PASSWORD)@" ($root.Values.redis.username | default "") -}}
{{- end -}}
{{- $url := printf "redis://%s%s:%v" $auth $host ($root.Values.redis.port | default 6379) -}}
{{- if $root.Values.redis.db -}}
{{- $url = printf "%s/%v" $url $root.Values.redis.db -}}
{{- end -}}
{{- $url -}}
{{- end -}}

{{- define "indexer.jobRedisHost" -}}
{{- if .Values.redis.enabled -}}{{ .Values.name }}{{- else -}}{{ .Values.redis.host }}{{- end -}}
{{- end -}}

{{- define "indexer.jobDatabaseHost" -}}
{{- if .Values.database.enabled -}}{{ .Values.name }}{{- else -}}{{ .Values.database.host }}{{- end -}}
{{- end -}}
