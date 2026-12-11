//! The tasks of this repository. Each CI step runs one of them.

use crate::{SELF_CHECK, Step, Task};

/// The tasks, in the order of `cargo xtask list`.
pub const TASKS: &[Task] = &[
    Task {
        name: "fmt",
        about: "Check the format of each crate.",
        steps: &[Step::Cargo(&["fmt", "--all", "--check"])],
    },
    Task {
        name: "clippy",
        about: "Lint each target, the examples too. CI denies warnings through RUSTFLAGS.",
        steps: &[Step::Cargo(&["clippy", "--all-targets"])],
    },
    Task {
        name: "self-check",
        about: "Lint and test the xtask crate: the task table and the CI guards.",
        steps: SELF_CHECK,
    },
    Task {
        name: "doc",
        about: "Build the API docs with warnings denied.",
        steps: &[Step::CmdEnv(
            "warnings",
            &[("RUSTDOCFLAGS", "-D")],
            &["cargo", "doc", "--no-deps"],
        )],
    },
    Task {
        name: "msrv",
        about: "Check each target on the MSRV toolchain (1.97.0).",
        steps: &[Step::Toolchain("1.97.0", &["check", "--all-targets"])],
    },
    Task {
        name: "test",
        about: "Run the tests, then the README and API doc examples. The broker tests need KAFKA_BROKERS.",
        steps: &[
            Step::Cargo(&["test", "--all-targets"]),
            Step::Cargo(&["test", "--doc"]),
        ],
    },
    Task {
        name: "examples",
        about: "Run the example self-checks, with the memory broker, then with Kafka (KAFKA_BROKERS).",
        steps: &[
            Step::Cargo(&["run", "--example", "orders", "--", "--check", "--memory"]),
            Step::Cargo(&["run", "--example", "orders", "--", "--check"]),
        ],
    },
];

/// The tasks of `cargo xtask ci`, in the order of the CI jobs.
pub const CI: &[&str] = &[
    "fmt",
    "clippy",
    "self-check",
    "doc",
    "msrv",
    "test",
    "examples",
];

/// The tasks that only run locally. CI does not run them.
pub const LOCAL: &[&str] = &[];
