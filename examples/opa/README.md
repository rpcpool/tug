# Evaluate jobs with OPA

Tug can ask an Open Policy Agent (OPA) decision to allow or deny a Nomad job before registration. Tug also reports policy findings in deployment previews for jobs it would register. The decision applies to all projects served by the controller.

Set `TUG_OPA_DECISION_URL`, pass `tug controller --opa-decision-url`, or set the controller module's `opa_decision_url` to enable the check. An empty value disables it. Use a named OPA Data API decision such as `https://opa.example.com/v1/data/tug/placement/decision`. For an OPA sidecar that shares the controller network, use `http://127.0.0.1:8181/v1/data/tug/placement/decision`. Serve other endpoints over HTTPS. [OPA Data API](https://www.openpolicyagent.org/docs/rest-api)

The request has an `input` object with `version` (currently `1`), `project`, `region`, `namespace`, and `job`. The job contains its ID, name, type, node pool, datacenters, and groups. Each group contains its name, requested count, and tasks. Each task contains its name, driver, image reference, and declared CPU and memory fields when supplied. Tug sends this field list only. Task environment, driver credentials, templates, job metadata maps, current jobs, and plan responses stay in Tug.

Return an object with a Boolean `allow` field and an optional `messages` array of strings. OPA wraps that decision in the Data API `result` field. Make denial messages actionable and suitable for display to users with access to deployment results. Tug requests strict built-in error handling so a policy evaluation error blocks registration. A denial or an unavailable, undefined, or invalid decision also blocks registration.

The [example policy](policy.rego) denies jobs that use the `raw_exec` driver. Load it with OPA and point Tug at the `tug/placement/decision` Data API path.
