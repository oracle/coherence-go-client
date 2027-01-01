# Preparing and publishing a Go release

Preparation uses an issue and a normal reviewed PR. Publishing a tag or GitHub
release is a separate action requiring release-owner approval.

## Prepare the candidate

1. Record the previous published tag, candidate version and exact source commit.
   Compare exported APIs and module requirements with pinned
   [gorelease](https://pkg.go.dev/golang.org/x/exp/cmd/gorelease). Review behavior
   changes separately; an API report cannot establish runtime compatibility.
2. Update the version in `Makefile` when necessary, the release notes and the
   migration/deployment documentation. Keep delivered client features separate
   from server proposals, source-only fixes and exact published qualifications.
3. Commit the candidate and run its external-consumer check:

   ```sh
   cd tools/releasecheck
   GOWORK=off go run -mod=readonly . -version v2.4.0 -ref HEAD -out /absolute/path/to/new-output
   ```

   The output directory must not already exist. The tool packages the committed
   repository using Go's module ZIP rules, serves it from a local file proxy,
   and tests a separate module with a fresh module cache, `GOWORK=off`, no
   `replace` directive and no toolchain download. It records the commit, tree,
   archive hash, selected module and compiler. Only this candidate module is
   excluded from checksum-database lookup; dependency verification stays enabled.
   The candidate version is local to that output directory. No tag is created
   and nothing is uploaded. This checks packaging and public API consumption,
   not server compatibility or availability on the public module proxy.
4. Run the required CI, request both maintainers, and obtain approval on the
   exact final head. If code changes after approval, refresh the affected
   qualification and request review again. Retain original failures and explain
   any narrowly justified unchanged-head job retry.
5. Merge only with green checks. Verify the merged tree matches the approved
   tree. Keep the release issue, PR, API report, consumer receipt and CI evidence
   together. Re-run the archive check at the merge commit before publication.

The `CI - Release candidate` workflow pins the API checker and runs this consumer
check on Go 1.26 and 1.27. The helper has its own module; it adds no production
dependency. Build caches can be removed after qualification; retain reports and
the candidate archive until publication is complete.

## Publish after approval

1. Confirm release-owner approval names the version and reviewed merge commit.
   Confirm the intended tag does not exist or already points to that exact
   approved commit; never move a published tag to repair a release.
2. Create the approved version tag and GitHub release, using the reviewed notes.
   Mark the preparation status as published with the exact tag/release link.
3. From a fresh external module and module cache, fetch the public version with
   the normal public proxy and checksum database, without local proxy overrides
   or `replace`. Verify module version, source provenance, minimum toolchain and
   public API smoke tests. Propagation delays are not proof of successful release.
4. Verify the GitHub release and tag by read-back and record the public consumer
   result. Report any publication failure explicitly; do not substitute a local
   build or silently republish a different tree under the same version.
