# Systemathics fork

Upstream: https://github.com/nazarii-piontko/datafusion-sharp. This branch, `systemathics-df55-arrow23`, is based on upstream `main` after `v0.6.3` (2026-07-02).

## Differences from upstream

- DataFusion and datafusion-proto 55.2, Arrow 59.2 (Rust), the versions DataFusion 55.2 is built on. object_store stays 0.13, the line DataFusion 55.2 uses, so there is a single copy of each in the dependency graph.
- .NET `Apache.Arrow` 23.0.0 (upstream: 22.1.0), the version DuckDB.NET 2.x brings, so a process using both resolves one major. The Rust and .NET sides exchange batches through the Arrow C Data Interface, which does not tie their versions together.
- The native library allocates through mimalloc on every OS (`native/src/lib.rs`, `#[global_allocator]`). Windows' default heap hands large blocks (more than about 512 KB, such as the column buffers of 64K-row batches) to `VirtualAlloc`/`VirtualFree` on every allocation. glibc keeps and reuses that memory, so the default allocators give different performance on Windows and Linux. mimalloc keeps and reuses it on both.
- The packages are `Systemathics.DataFusionSharp` and `Systemathics.DataFusionSharp.Data`. Their own ids keep them apart from upstream's packages in a shared NuGet cache. The namespaces and the assembly names are unchanged.
- No macOS package: nobody runs it on a Mac, and GitHub's macOS arm64 runners were too scarce to pick up the build. The native libraries are linux-x64, linux-arm64, win-x64 and linux-musl-x64 (Alpine, which upstream does not ship: its glibc library needs ld-linux-x86-64.so.2, which Alpine has not), built in an Alpine container with the C runtime linked dynamically (native/.cargo/config.toml).
- The packages go to Nexus only (repository `systemathics`, the BuildSystem's `ReleaseSource`), and nowhere else: no nuget.org, no GitHub release. GitHub Actions builds and checks them but cannot push them: Nexus is on our private network. They are pushed from inside, from the release run's artifact. The SonarCloud job is gone (it needs upstream's token), as are the docs deployment to GitHub Pages and Dependabot.

## Releasing

1. Tag the commit `v<upstream version>-df<DataFusion major>.<n>`, for example `v0.7.0-df55.1`, and push the tag. MinVer takes the package version from the tag.
2. The `Release` workflow runs no tests (the CI workflow does, on every push to a `systemathics*` branch; the packages are tested in SNTR): it builds the four native libraries (linux-x64, linux-arm64, win-x64, linux-musl-x64), and packs. There is no package smoke test: it builds an app against the packages by id, which only resolves from a feed they are published to.
3. Before building, it checks the tag: its `df<N>` must be the major of the DataFusion locked in `native/Cargo.lock`, and the native builds use that lockfile (`--locked`). After packing, it checks that `Systemathics.DataFusionSharp` and `.Data` carry the tag's version and that the package holds the four native libraries: the csproj packs a runtime only when its library exists, so a missing one would otherwise go unnoticed.
4. Its artifact `nuget-package` (kept 30 days) holds both packages. Download it from the run, then push from inside the network, as `Publish-NugetPackages` does: `dotnet nuget push '*.nupkg' --source https://nexus3.systemathics.io/repository/systemathics --api-key $env:NUGET_API_KEY`. A version already on the feed fails the push: a tag is published once.

## Rebasing on a newer upstream

Rebase `systemathics-df55-arrow23` onto the new upstream tag, then release as `v<new version>-df<major>.1`.
