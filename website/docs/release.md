# Release Guide

The current published version is `0.2.1`. `release:check` fails when this line, or
the status line of either README, differs from `packages/sqs/package.json`.

1. Move the `Unreleased` entries of `CHANGELOG.md` under the new version.
2. Set the version in `packages/sqs/package.json`, in every `sample/*/package.json`,
   in both READMEs and on this page, and run `npm install`.
3. Run `npm run ci`, and merge the pull request once CI is green.
4. Push a lightweight `vX.Y.Z` tag on `main`. `release.yml` publishes to npm with
   provenance and creates the GitHub Release.
