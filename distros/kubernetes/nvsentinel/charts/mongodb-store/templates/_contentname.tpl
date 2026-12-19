{{- /* mongodb-store.contentName: "<base>-<hash>", a name that changes with the object's
       spec, for a Job that Argo CD syncs as a regular resource.

       A Job's spec is immutable. Under one fixed name, a changed spec has to
       be replaced (Replace=true,Force=true), and with Server-Side Apply on,
       Argo CD's Server-Side Diff dry-runs an apply against the existing Job
       before any replace and fails on spec.template ("field is immutable",
       argoproj/argo-cd#29348). Named by its spec, a changed Job is a new
       object: the sync creates it and prunes the old one, nothing is patched
       in place, and an unchanged spec keeps its name and its finished Job, so
       nothing runs again. A plain helm upgrade likewise creates the new Job
       and deletes the old one.

       The hash covers the spec parsed and serialized as JSON, so comments and
       formatting in the template do not count, and every field of the spec
       does: not only the pod template, since fields such as podFailurePolicy
       are immutable too. Metadata stays outside it and is patched in place.
       The base is cut to 54 characters, so the name fits the 63 a Job's
       job-name pod label allows.

       Takes a list: the base name, and the spec as rendered YAML. */}}
{{- define "mongodb-store.contentName" -}}
{{- $base := index . 0 -}}
{{- $parsed := index . 1 | fromYaml -}}
{{- if hasKey $parsed "Error" -}}
{{- fail (printf "mongodb-store.contentName: the spec of %s does not parse: %s" $base $parsed.Error) -}}
{{- end -}}
{{- printf "%s-%s" ($base | trunc 54 | trimSuffix "-") ($parsed | toJson | sha256sum | trunc 8) -}}
{{- end }}
