# Palpo

This fork of the Matrix homeserver carries deployment-specific patches.
Work against the fork's default branch. Before touching upstream code,
read [the fork guide](docs/custom-fork.md) and account for the affected
paths and regression checks in [the patch ledger](.fork-kit.toml).

Start in the owning Cargo crate. Run `cargo test -p <package>` for focused
coverage and check the [testing guide](TESTING_GUIDE.md) for integration
work. Exercise protocol changes with disposable accounts and test data.
