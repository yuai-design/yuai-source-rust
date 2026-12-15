# `yuai-source-rust`

Pure Rust source runtime (`YuaiHost`, `SourceBinding`) and typed `ContractSpec` codegen plugin (`yuai-codegen-rust`) for [Yuai](https://github.com/yuai-design/yuai).

Zero UI toolkit dependencies — bind your Rust queries, streams, and commands once and pair with any Rust target driver (such as [`yuai-target-gpui`](https://github.com/yuai-design/yuai-target-gpui)), server SSR, or headless tests.

## Codegen

```bash
yuai spec ./Main.yuai | cargo run --bin yuai-codegen-rust > src/contracts.rs
```

## Runtime Host

```rust
use std::collections::BTreeMap;
use yuai_source_rust::{Route, SourceBinding, Target, Value, YuaiHost};

let mut sources = BTreeMap::new();
sources.insert(
    "Todos".into(),
    SourceBinding::new().query("list", |_args| Ok(Value::List(vec![]))),
);

let host = YuaiHost::from_bundle_bytes(
    include_bytes!("../app.ybc"),
    Route::default(),
    Target::web_desktop(),
    sources,
)?;
```
