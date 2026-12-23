# Security

## Report a vulnerability

Report it privately through GitHub: [Report a vulnerability](https://github.com/msl-armory/DynamoDbLite/security/advisories/new). Only the maintainers see the report. Don't open a public issue, pull request or discussion for it.

A useful report gives:

- what an attacker can do
- the package version
- the steps, or a test, that reproduce it

## What happens next

- You get an answer within 14 days that says whether we confirm the flaw.
- A confirmed critical flaw gets a new release within 7 days of confirmation.
- A confirmed flaw rated medium or high gets a new release within 60 days of the report.
- We publish a GitHub security advisory with the fix, and credit you unless you'd rather not be named.

Please don't disclose the flaw publicly until the fix is out.

## Supported versions

Only the latest release on [nuget.org](https://www.nuget.org/profiles/mlauter) gets security fixes.

## Release integrity

The [publish workflow](.github/workflows/dotnet.publish.yml) builds each package from this repository and publishes it to nuget.org, which signs every package it accepts. To check the signature on a package you downloaded, run `dotnet nuget verify <package>.nupkg`.

## Scope

In scope: everything in this repository, including its workflows, and the packages it publishes.

Out of scope: flaws in GitHub or in a dependency. Report those to their own projects, and tell us if DynamoDbLite needs a change because of one.

DynamoDbLite is for local development, tests and embedded use. It doesn't authenticate callers or enforce IAM policies, and it stores data unencrypted. Those are known limits, not vulnerabilities.
