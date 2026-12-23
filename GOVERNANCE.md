# Governance

DynamoDbLite has one maintainer, Mark Lauter ([@marklauter](https://github.com/marklauter)), who makes the project's decisions.

## How decisions are made

- Bugs and requests are [issues](https://github.com/msl-armory/DynamoDbLite/issues).
- A design change is agreed in its issue before the code is written. The maintainer decides, and gives the reasons there.
- Every change reaches `main` through a pull request. The maintainer decides whether it merges.

## Roles

- **Maintainer**: reviews and merges pull requests, triages issues, handles the reports that [SECURITY.md](SECURITY.md) describes, and enforces the [code of conduct](CODE_OF_CONDUCT.md).
- **Contributor**: anyone who opens an issue or a pull request, following [CONTRIBUTING.md](CONTRIBUTING.md).

The maintainer can invite a contributor with a record of accepted changes to become a maintainer.

## Releases

The maintainer publishes a GitHub release, and its tag sets the package version. The [publish workflow](.github/workflows/dotnet.publish.yml) then tests, packs and pushes to nuget.org.

The same workflow runs every Monday. If only Dependabot has changed what the package ships since the last release, it publishes a patch release by itself. Any other change waits for the maintainer.

## Continuity

The code, docs and history are public under the MIT License, so anyone can fork the project and continue it. The packages on nuget.org belong to the maintainer's account. Without access to it, a successor would have to publish under a new package name.
