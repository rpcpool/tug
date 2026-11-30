#!/bin/sh
set -eu

nomad=${TUG_INTEGRATION_NOMAD_URL:-http://127.0.0.1:4646}
tug=${TUG_INTEGRATION_TUG_URL:-http://127.0.0.1:8080}
fixtures=${TUG_INTEGRATION_FIXTURES:-/integration/fixtures}
repo=${TUG_INTEGRATION_REPO:-/integration/repo}
app_repo="$repo/guestbook-app"
app_repo="$repo/guestbook-app"
apps=${TUG_INTEGRATION_APPS:-/integration/apps}
cache=${TUG_INTEGRATION_CACHE:-/integration/plan-cache}

get() {
    curl -fsS --max-time 5 "$1"
}

app_status() {
    get "$tug/api/v1/applications" |
        jq -ec '.[] | select(.namespace == "default" and .application == "guestbook")'
}

job_status() {
    get "$nomad/v1/job/guestbook"
}

diagnostics() {
    printf '\nTug status\n' >&2
    get "$tug/api/v1/applications" | jq . >&2 || :
    printf '\nNomad jobs and Guestbook allocations\n' >&2
    get "$nomad/v1/jobs" | jq . >&2 || :
    get "$nomad/v1/job/guestbook/allocations" | jq . >&2 || :
}

wait_for() {
    description=$1
    shift
    attempt=0
    until "$@" >/dev/null 2>&1; do
        attempt=$((attempt + 1))
        if [ "$attempt" -ge 90 ]; then
            printf 'Timed out waiting for %s\n' "$description" >&2
            diagnostics
            exit 1
        fi
        sleep 2
    done
    printf 'Verified %s\n' "$description"
}

nomad_ready() {
    get "$nomad/v1/status/leader" | jq -e 'type == "string" and length > 0' &&
    get "$nomad/v1/nodes" | jq -e 'any(.[]; .Status == "ready")'
}

publish_app() {
    revision=$1
    adoption=$2
    # The temporary filename has no app-spec suffix. Tug only sees complete specs.
    sed -e "s|/integration/repo|$repo|g" \
        -e "s/target_revision = \"HEAD\"/target_revision = \"$revision\"/" \
        -e "s/adopt       = false/adopt       = $adoption/" \
        "$fixtures/guestbook.app.hcl" > "$apps/guestbook.new"
    mv "$apps/guestbook.new" "$apps/guestbook.app.hcl"
}

commit() {
    git -C "$repo" -c user.name='Tug integration' -c user.email='integration@example.invalid' commit -qm "$1"
    git -C "$repo" rev-parse HEAD
}

unowned_refusal() {
    app_status | jq -e --arg rev "$unowned_revision" '
        .target_revision == $rev and
        (.message | contains("explicit sync_policy.adopt is required")) and
        ((.managed_resources // []) | length == 0)'
}

adopted_and_synced() {
    app_status | jq -e --arg rev "$adopted_revision" '
        .last_synced_revision == $rev and .sync_status == "Synced" and .health_status == "Healthy" and
        any(.managed_resources[]; .kind == "Job" and .name == "guestbook") and
        any(.hooks[]; .phase == "PreSync" and .name == "before" and .state == "Succeeded") and
        any(.hooks[]; .phase == "PostSync" and .name == "after" and .state == "Succeeded")'
}

empty_refusal() {
    app_status | jq -e --arg target "$empty_revision" --arg synced "$adopted_revision" '
        .target_revision == $target and .last_synced_revision == $synced and
        (.message | contains("empty manifest bundle")) and
        any(.managed_resources[]; .kind == "Job" and .name == "guestbook") and
        any(.orphaned_resources[]; .kind == "Job" and .name == "guestbook")'
}

verify_adopted_job() {
    job_status | jq -e --argjson index "$external_index" --arg rev "$adopted_revision" '
        .CreateIndex == $index and .Stop == false and .Status == "running" and
        .Meta["tug.app"] == "guestbook" and .Meta["tug.namespace"] == "default" and
        .Meta["tug.revision"] == $rev' >/dev/null
}

mkdir -p "$apps" "$repo" "$app_repo"
if [ ! -d "$repo/.git" ]; then
    git -C "$repo" init -q --initial-branch=main
fi
wait_for 'Nomad leader and ready client' nomad_ready
wait_for 'Tug readiness' get "$tug/readyz"

# Create the resource independently before declaring it in Tug.
jq -n --rawfile spec "$fixtures/guestbook.nomad.hcl" '{JobHCL: $spec, Canonicalize: true}' |
    curl -fsS --max-time 10 -X PUT -H 'Content-Type: application/json' --data-binary @- "$nomad/v1/jobs/parse" |
    jq -ec '{Job: ., EnforceIndex: true, JobModifyIndex: 0}' |
    curl -fsS --max-time 10 -X PUT -H 'Content-Type: application/json' --data-binary @- "$nomad/v1/jobs" >/dev/null
external_index=$(job_status | jq -er '.CreateIndex | select(. > 0)')

cp "$fixtures/guestbook.nomad.hcl" "$app_repo/"
git -C "$repo" add guestbook-app/guestbook.nomad.hcl
unowned_revision=$(commit 'Declare Guestbook')
publish_app "$unowned_revision" false
wait_for 'Tug refused the unowned Guestbook job' unowned_refusal
job_status | jq -e --argjson index "$external_index" '
    .CreateIndex == $index and .Meta["tug.app"] == null and .Stop == false' >/dev/null

cp "$fixtures/pre-sync-before.nomad.hcl" "$fixtures/post-sync-after.nomad.hcl" "$app_repo/"
git -C "$repo" add guestbook-app/pre-sync-before.nomad.hcl guestbook-app/post-sync-after.nomad.hcl
adopted_revision=$(commit 'Add Guestbook deployment hooks')
publish_app "$adopted_revision" true
wait_for 'Guestbook adoption and both deployment hooks' adopted_and_synced
verify_adopted_job
hook_ids=$(app_status | jq -r '.hooks[] | .job_id')
for hook_id in $hook_ids; do
    get "$nomad/v1/job/$hook_id/allocations" | jq -e 'any(.[]; .ClientStatus == "complete")' >/dev/null
done
hook_index() {
    hook_id=$(app_status | jq -er --arg phase "$1" '.hooks[] | select(.phase == $phase).job_id')
    get "$nomad/v1/job/$hook_id" | jq -er '.CreateIndex | select(. > 0)'
}
before_index=$(hook_index PreSync)
rollout_index=$(job_status | jq -er '.JobModifyIndex | select(. > 0)')
after_index=$(hook_index PostSync)
if [ "$before_index" -ge "$rollout_index" ] || [ "$rollout_index" -ge "$after_index" ]; then
    printf 'Unexpected Nomad write order: pre-sync %s, rollout %s, post-sync %s\n' \
        "$before_index" "$rollout_index" "$after_index" >&2
    diagnostics
    exit 1
fi

git -C "$repo" rm -q guestbook-app/guestbook.nomad.hcl guestbook-app/pre-sync-before.nomad.hcl guestbook-app/post-sync-after.nomad.hcl
mkdir -p "$app_repo"
touch "$app_repo/.keep"
git -C "$repo" add guestbook-app/.keep
empty_revision=$(commit 'Remove all workload manifests')
publish_app "$empty_revision" true
wait_for 'Tug refused the empty bundle and retained inventory' empty_refusal
verify_adopted_job

publish_app "$adopted_revision" true
wait_for 'Guestbook restored to Synced and Healthy' adopted_and_synced
verify_adopted_job

# Discover two sample Applications from Git directories for the dashboard.
for name in catalog-api catalog-worker; do
    mkdir -p "$repo/catalog/$name"
    pool=default
    if [ "$name" = catalog-worker ]; then pool=all; fi
    sed -e "s/\"guestbook\"/\"$name\"/g" -e "2i\    node_pool = \"$pool\"" \
        "$fixtures/guestbook.nomad.hcl" > "$repo/catalog/$name/$name.nomad.hcl"
    printf 'namespace "%s" {}\n' "$name" > "$repo/catalog/$name/$name.namespace.hcl"
    printf 'waves = {\n "Namespace/global/%s" = -1\n "Job/%s/%s" = 10\n}\n' \
        "$name" "$name" "$name" > "$repo/catalog/$name/waves.hcl"
done
git -C "$repo" add catalog
commit 'Add catalog samples for Git discovery' >/dev/null
sed "s|/integration/repo|$repo|g" "$fixtures/samples.appset.hcl" > "$apps/samples.new"
mv "$apps/samples.new" "$apps/samples.appset.hcl"

catalog_ready() {
    get "$tug/api/v1/applications" | jq -e '
        [.[] | select(.application_set == "samples" and .sync_status == "Synced" and .health_status == "Healthy")] as $apps |
        ($apps | length == 2) and
        any($apps[]; any(.managed_resources[]; .namespace == "catalog-api" and .node_pool == "default")) and
        any($apps[]; any(.managed_resources[]; .namespace == "catalog-worker" and .node_pool == "all"))'
}
wait_for 'Git ApplicationSet generated both catalog apps and reported their placement' catalog_ready

plan=$(tug diff --app "$apps" --cache-dir="$cache")
printf '%s\n' "$plan" | grep -Eq 'Job +catalog-worker/catalog-worker:.*wave=10,'
printf '%s\n' "$plan" | grep -Eq 'Namespace +global/catalog-worker:.*wave=-1,'
printf 'Verified resource waves from waves.hcl\n'

printf 'Tug integration check passed\n'
