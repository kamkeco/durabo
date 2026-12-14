[package]
name = "durabo"
edition = "v0.13.3"
version = "0.1.0"

[dependencies]
ael = { path = ".gen/ael" }
packs = { path = ".gen/packs" }

[ael]
# Keep e2e/tests indexed as verifiers. Only the harness, probes, site and CI tooling are excluded.
ignore = ["e2e/fixtures/**", "e2e/workers/**", "e2e/support/**", "e2e/*.ts", "research/**", "site/**", "scripts/**"]
