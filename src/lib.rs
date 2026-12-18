use std::collections::BTreeMap;
use std::sync::mpsc::{self, Receiver, Sender};
pub use yuai::codegen::{ContractSpec, TypeRef};
pub use yuai::ir::Bundle;
pub use yuai::protocol::{
    DemandKind, DemandOp, InputEvent, ListenerOp, OutputBatch, Patch, RenderedNode, Route, RouteOp,
    StreamDeliveryOp, Target,
};
pub use yuai::value::Value;
pub use yuai::vm::{RenderStats, Vm};
pub use yuai_bridge::{
    BridgeBatchRequest, BridgeBatchResponse, BridgeRequest, BridgeResponse, HandoffEnvelope,
    HandoffMode, StreamHub, WIRE_VERSION,
};

pub type QueryFn = Box<dyn Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync>;
pub type CommandFn = Box<dyn Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync>;
pub type LiveStreamFn =
    Box<dyn Fn(&BTreeMap<String, Value>, StreamSink) -> Result<SubscriptionGuard, String> + Send + Sync>;

/// Thread-safe push handle passed to `SourceBinding::stream_live` producers.
/// Calling `.replace`, `.append`, `.patch`, or `.delta` enqueues updates that
/// `YuaiHost::drain_streams()` delivers into the VM as `InputEvent::StreamDelta`.
#[derive(Clone)]
pub struct StreamSink {
    demand_id: String,
    tx: Sender<(String, StreamDeliveryOp, Value)>,
}

impl StreamSink {
    pub fn demand_id(&self) -> &str {
        &self.demand_id
    }

    pub fn send(&self, op: StreamDeliveryOp, value: Value) -> bool {
        self.tx.send((self.demand_id.clone(), op, value)).is_ok()
    }

    pub fn replace(&self, value: Value) -> bool {
        self.send(StreamDeliveryOp::Replace, value)
    }

    pub fn append(&self, value: Value) -> bool {
        self.send(StreamDeliveryOp::Append, value)
    }

    pub fn patch(&self, value: Value) -> bool {
        self.send(StreamDeliveryOp::Patch, value)
    }

    pub fn delta(&self, value: Value) -> bool {
        self.send(StreamDeliveryOp::Delta, value)
    }
}

/// RAII teardown guard returned by `SourceBinding::stream_live`.
/// Dropped automatically when the VM emits `DemandOp::Unsubscribe` or when `YuaiHost` is dropped.
pub struct SubscriptionGuard {
    on_drop: Option<Box<dyn FnOnce() + Send>>,
}

impl SubscriptionGuard {
    pub fn new<F>(on_drop: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        Self {
            on_drop: Some(Box::new(on_drop)),
        }
    }

    pub fn noop() -> Self {
        Self { on_drop: None }
    }
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        if let Some(f) = self.on_drop.take() {
            f();
        }
    }
}

/// External data source binding (queries, streams, commands) with zero UI toolkit coupling.
#[derive(Default)]
pub struct SourceBinding {
    pub queries: BTreeMap<String, QueryFn>,
    pub streams: BTreeMap<String, QueryFn>,
    pub live_streams: BTreeMap<String, LiveStreamFn>,
    pub commands: BTreeMap<String, CommandFn>,
}

impl SourceBinding {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn query<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.queries.insert(name.into(), Box::new(f));
        self
    }

    pub fn stream<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.streams.insert(name.into(), Box::new(f));
        self
    }

    /// Register a continuous push stream with a `StreamSink` and an RAII `SubscriptionGuard`
    /// that is dropped automatically when the VM emits `DemandOp::Unsubscribe`.
    pub fn stream_live<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>, StreamSink) -> Result<SubscriptionGuard, String>
            + Send
            + Sync
            + 'static,
    {
        self.live_streams.insert(name.into(), Box::new(f));
        self
    }

    pub fn command<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.commands.insert(name.into(), Box::new(f));
        self
    }
}

/// Validate that every source, query, stream, and command declared in `bundle` has a matching
/// handler registered in `sources`. Returns a list of missing bindings on failure.
pub fn validate_sources(
    bundle: &Bundle,
    sources: &BTreeMap<String, SourceBinding>,
) -> Result<(), Vec<String>> {
    let mut missing = Vec::new();
    for src in &bundle.sources {
        let Some(binding) = sources.get(&src.name) else {
            missing.push(format!("missing source `{}`", src.name));
            continue;
        };
        for q in &src.queries {
            if !binding.queries.contains_key(&q.name) {
                missing.push(format!("missing query `{}.{}`", src.name, q.name));
            }
        }
        for s in &src.streams {
            if !binding.live_streams.contains_key(&s.name)
                && !binding.streams.contains_key(&s.name)
                && !binding.queries.contains_key(&s.name)
            {
                missing.push(format!("missing stream `{}.{}`", src.name, s.name));
            }
        }
        for c in &src.commands {
            if !binding.commands.contains_key(&c.name) {
                missing.push(format!("missing command `{}.{}`", src.name, c.name));
            }
        }
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(missing)
    }
}

/// Generate idiomatic typed Rust structs and source traits from a Yuai `ContractSpec`.
pub fn generate_rust_traits(spec: &ContractSpec) -> String {
    fn map_ty(ty: &TypeRef) -> String {
        match ty {
            TypeRef::Primitive { name } => match name.as_str() {
                "String" | "ID" => "String".into(),
                "Int" => "i64".into(),
                "Float" => "f64".into(),
                "Bool" => "bool".into(),
                "Unit" => "()".into(),
                _ => "yuai::value::Value".into(),
            },
            TypeRef::Schema { name } => name.clone(),
            TypeRef::List { item } => format!("Vec<{}>", map_ty(item)),
            TypeRef::Map { key, value } => {
                format!("std::collections::BTreeMap<{}, {}>", map_ty(key), map_ty(value))
            }
            TypeRef::Option { item } => format!("Option<{}>", map_ty(item)),
            TypeRef::Result { ok, err } => format!("Result<{}, {}>", map_ty(ok), map_ty(err)),
            _ => "yuai::value::Value".into(),
        }
    }

    let mut out = String::from("// Generated by yuai-source-rust from ContractSpec\n\n");
    for schema in &spec.schemas {
        out.push_str("#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]\n");
        out.push_str(&format!("pub struct {} {{\n", schema.name));
        for field in &schema.fields {
            out.push_str(&format!("    pub {}: {},\n", field.name, map_ty(&field.ty)));
        }
        out.push_str("}\n\n");
    }
    for src in &spec.sources {
        out.push_str(&format!("pub trait {}Source: Send + Sync {{\n", src.name));
        for q in &src.queries {
            let params: Vec<String> = q
                .params
                .iter()
                .map(|p| format!("{}: {}", p.name, map_ty(&p.ty)))
                .collect();
            let args = if params.is_empty() {
                "&self".into()
            } else {
                format!("&self, {}", params.join(", "))
            };
            out.push_str(&format!(
                "    fn {}({}) -> Result<{}, String>;\n",
                q.name,
                args,
                map_ty(&q.returns)
            ));
        }
        for s in &src.streams {
            let params: Vec<String> = s
                .params
                .iter()
                .map(|p| format!("{}: {}", p.name, map_ty(&p.ty)))
                .collect();
            let args = if params.is_empty() {
                "&self, sink: yuai_source_rust::StreamSink".into()
            } else {
                format!(
                    "&self, {}, sink: yuai_source_rust::StreamSink",
                    params.join(", ")
                )
            };
            out.push_str(&format!(
                "    fn {}({}) -> Result<yuai_source_rust::SubscriptionGuard, String>;\n",
                s.name, args
            ));
        }
        for c in &src.commands {
            let params: Vec<String> = c
                .params
                .iter()
                .map(|p| format!("{}: {}", p.name, map_ty(&p.ty)))
                .collect();
            let args = if params.is_empty() {
                "&self".into()
            } else {
                format!("&self, {}", params.join(", "))
            };
            out.push_str(&format!(
                "    fn {}({}) -> {};\n",
                c.name,
                args,
                map_ty(&c.returns)
            ));
        }
        out.push_str("}\n\n");
    }
    out
}

/// Pure Rust source host driving a `yuai::vm::Vm` against registered external data sources.
/// Any Rust UI target driver (e.g. `yuai-target-gpui`, TUI, server SSR) wraps or borrows this host.
pub struct YuaiHost {
    pub vm: Vm,
    pub sources: BTreeMap<String, SourceBinding>,
    pub pending_routes: Vec<RouteOp>,
    active_streams: BTreeMap<String, SubscriptionGuard>,
    stream_tx: Sender<(String, StreamDeliveryOp, Value)>,
    stream_rx: Receiver<(String, StreamDeliveryOp, Value)>,
}

impl YuaiHost {
    pub fn new(
        bundle: Bundle,
        route: Route,
        target: Target,
        sources: BTreeMap<String, SourceBinding>,
    ) -> Self {
        let (vm, init_batch) = Vm::init_with_target(bundle, route, target);
        let (stream_tx, stream_rx) = mpsc::channel();
        let mut host = Self {
            vm,
            sources,
            pending_routes: Vec::new(),
            active_streams: BTreeMap::new(),
            stream_tx,
            stream_rx,
        };
        host.resolve_batch(init_batch);
        host
    }

    /// Like `YuaiHost::new`, but validates that every declared source, query, stream, and command
    /// in `bundle` is registered in `sources` before initializing the VM.
    pub fn new_checked(
        bundle: Bundle,
        route: Route,
        target: Target,
        sources: BTreeMap<String, SourceBinding>,
    ) -> Result<Self, Vec<String>> {
        validate_sources(&bundle, &sources)?;
        Ok(Self::new(bundle, route, target, sources))
    }

    pub fn from_bundle_bytes(
        bytes: &[u8],
        route: Route,
        target: Target,
        sources: BTreeMap<String, SourceBinding>,
    ) -> Result<Self, String> {
        let bundle = Bundle::from_bytes(bytes).map_err(|e| e.to_string())?;
        Ok(Self::new(bundle, route, target, sources))
    }

    pub fn dispatch(&mut self, event: InputEvent) -> OutputBatch {
        let first = self.vm.dispatch(event);
        self.resolve_batch(first)
    }

    pub fn send_user_event(&mut self, node_id: u32, event: impl Into<String>, payload: Value) -> OutputBatch {
        self.dispatch(InputEvent::UserEvent {
            node_id,
            event: event.into(),
            payload,
        })
    }

    pub fn send_host_event(&mut self, listener_id: impl Into<String>, payload: Value) -> OutputBatch {
        self.dispatch(InputEvent::HostEvent {
            listener_id: listener_id.into(),
            payload,
        })
    }

    pub fn push_stream_delta(
        &mut self,
        demand_id: impl Into<String>,
        op: StreamDeliveryOp,
        value: Value,
    ) -> OutputBatch {
        self.dispatch(InputEvent::StreamDelta {
            demand_id: demand_id.into(),
            op,
            value,
        })
    }

    /// Drain all queued `StreamSink` pushes into the VM and return the combined `OutputBatch`.
    pub fn drain_streams(&mut self) -> OutputBatch {
        let mut combined = OutputBatch::default();
        while let Ok((demand_id, op, value)) = self.stream_rx.try_recv() {
            let batch = self.push_stream_delta(demand_id, op, value);
            combined.patches.extend(batch.patches);
            combined.listeners.extend(batch.listeners);
            combined.routes.extend(batch.routes);
            combined.demands.extend(batch.demands);
            combined.commands.extend(batch.commands);
        }
        combined
    }

    /// Number of currently active `stream_live` subscriptions.
    pub fn active_stream_count(&self) -> usize {
        self.active_streams.len()
    }

    /// Push a `StreamDelta` to both the local VM and a `StreamHub`, returning `(OutputBatch, delivered_clients)`.
    pub fn push_stream_delta_to_hub(
        &mut self,
        hub: &StreamHub,
        demand_id: impl Into<String>,
        op: StreamDeliveryOp,
        value: Value,
    ) -> (OutputBatch, usize) {
        let demand_id = demand_id.into();
        let json_val = value.to_json();
        let batch = self.push_stream_delta(demand_id.clone(), op, value);
        let delivered = hub.push_stream_delta(demand_id, op, json_val);
        (batch, delivered)
    }

    /// Broadcast an `Invalidate` event for `demands` to all clients subscribed to `hub`.
    pub fn invalidate(&self, hub: &StreamHub, demands: Vec<String>) -> usize {
        hub.invalidate(demands)
    }

    pub fn set_target(&mut self, target: Target) -> OutputBatch {
        self.dispatch(InputEvent::TargetChanged { target })
    }

    pub fn navigate(&mut self, route: Route) -> OutputBatch {
        self.dispatch(InputEvent::RouteChanged { route })
    }

    pub fn rendered(&self) -> &[RenderedNode] {
        &self.vm.rendered
    }

    pub fn stats(&self) -> &RenderStats {
        &self.vm.stats
    }

    pub fn snapshot(&self) -> Result<Vec<u8>, String> {
        self.vm.snapshot().map_err(|e| e.to_string())
    }

    /// Snapshot the live VM, sign it with `secret`, and return a `yuai-wire/v1` `HandoffEnvelope`.
    pub fn handoff(
        &self,
        secret: &[u8],
        bundle_url: impl Into<String>,
        bridge_url: impl Into<String>,
        mode: HandoffMode,
    ) -> Result<HandoffEnvelope, String> {
        HandoffEnvelope::from_vm(&self.vm, secret, bundle_url, bridge_url, mode)
    }

    /// Execute an incoming `yuai-wire/v1` Source Bridge batch against this host's registered sources.
    pub fn handle_bridge_batch(&self, batch: &BridgeBatchRequest) -> BridgeBatchResponse {
        handle_bridge_requests(&self.sources, &batch.requests)
    }

    fn resolve_batch(&mut self, initial: OutputBatch) -> OutputBatch {
        let mut combined = OutputBatch::default();
        let mut current = initial;

        for _ in 0..8 {
            combined.patches.extend(current.patches.drain(..));
            combined.listeners.extend(current.listeners.drain(..));
            self.pending_routes.extend(current.routes.iter().cloned());
            combined.routes.extend(current.routes.drain(..));

            let mut next_commands = Vec::new();
            let mut next_demands = Vec::new();
            let mut progressed = false;

            // 1. Execute outbound commands
            for cmd in current.commands.drain(..) {
                let (ok, value) = match self
                    .sources
                    .get(&cmd.source)
                    .and_then(|s| s.commands.get(&cmd.command))
                {
                    Some(handler) => match handler(&cmd.args) {
                        Ok(v) => (true, v),
                        Err(e) => (false, Value::String(e)),
                    },
                    None => (
                        false,
                        Value::String(format!("Unbound command {}.{}", cmd.source, cmd.command)),
                    ),
                };
                let step = self.vm.dispatch(InputEvent::CommandResult {
                    command_id: cmd.command_id,
                    ok,
                    value,
                });
                combined.patches.extend(step.patches);
                combined.listeners.extend(step.listeners);
                self.pending_routes.extend(step.routes.iter().cloned());
                combined.routes.extend(step.routes);
                next_commands.extend(step.commands);
                next_demands.extend(step.demands);
                progressed = true;
            }

            // 2. Fulfill newly subscribed or refreshed demands
            for op in current.demands.drain(..) {
                let (demand_id, is_stream, source, query, args) = match op {
                    DemandOp::Subscribe {
                        demand_id,
                        kind,
                        source,
                        query,
                        args,
                    } => (demand_id, kind == DemandKind::Stream, source, query, args),
                    DemandOp::Refresh {
                        demand_id,
                        source,
                        query,
                        args,
                        ..
                    } => (demand_id, false, source, query, args),
                    DemandOp::Unsubscribe { demand_id } => {
                        self.active_streams.remove(&demand_id);
                        continue;
                    }
                };
                if is_stream {
                    if let Some(live_fn) = self
                        .sources
                        .get(&source)
                        .and_then(|s| s.live_streams.get(&query))
                    {
                        let sink = StreamSink {
                            demand_id: demand_id.clone(),
                            tx: self.stream_tx.clone(),
                        };
                        match live_fn(&args, sink) {
                            Ok(guard) => {
                                self.active_streams.insert(demand_id, guard);
                            }
                            Err(e) => {
                                let step = self.vm.dispatch(InputEvent::DataResult {
                                    demand_id,
                                    ok: false,
                                    value: Value::String(e),
                                });
                                combined.patches.extend(step.patches);
                                combined.listeners.extend(step.listeners);
                                self.pending_routes.extend(step.routes.iter().cloned());
                                combined.routes.extend(step.routes);
                                next_commands.extend(step.commands);
                                next_demands.extend(step.demands);
                                progressed = true;
                            }
                        }
                        continue;
                    }
                }
                let handler = self.sources.get(&source).and_then(|s| {
                    if is_stream {
                        s.streams.get(&query).or_else(|| s.queries.get(&query))
                    } else {
                        s.queries.get(&query)
                    }
                });
                if let Some(h) = handler {
                    let (ok, value) = match h(&args) {
                        Ok(v) => (true, v),
                        Err(e) => (false, Value::String(e)),
                    };
                    let step = self.vm.dispatch(InputEvent::DataResult {
                        demand_id,
                        ok,
                        value,
                    });
                    combined.patches.extend(step.patches);
                    combined.listeners.extend(step.listeners);
                    self.pending_routes.extend(step.routes.iter().cloned());
                    combined.routes.extend(step.routes);
                    next_commands.extend(step.commands);
                    next_demands.extend(step.demands);
                    progressed = true;
                }
            }

            if !progressed {
                break;
            }
            current.commands = next_commands;
            current.demands = next_demands;
        }

        combined
    }
}

/// Execute a slice of `yuai-wire/v1` `BridgeRequest` items against registered `SourceBinding`s.
pub fn handle_bridge_requests(
    sources: &BTreeMap<String, SourceBinding>,
    requests: &[BridgeRequest],
) -> BridgeBatchResponse {
    let mut responses = Vec::with_capacity(requests.len());

    for req in requests {
        match req {
            BridgeRequest::Subscribe {
                demand_id,
                source,
                query,
                args,
            }
            | BridgeRequest::Refresh {
                demand_id,
                source,
                query,
                args,
            } => {
                let val_args: BTreeMap<String, Value> = args
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::from_json(v)))
                    .collect();
                let handler = sources
                    .get(source)
                    .and_then(|s| s.queries.get(query).or_else(|| s.streams.get(query)));
                let (ok, value) = match handler {
                    Some(h) => match h(&val_args) {
                        Ok(v) => (true, v.to_json()),
                        Err(e) => (false, serde_json::Value::String(e)),
                    },
                    None => (
                        false,
                        serde_json::Value::String(format!("Unbound query {source}.{query}")),
                    ),
                };
                responses.push(BridgeResponse::DataResult {
                    demand_id: demand_id.clone(),
                    ok,
                    value,
                });
            }
            BridgeRequest::Unsubscribe { .. } => {}
            BridgeRequest::Command {
                command_id,
                source,
                command,
                args,
            } => {
                let val_args: BTreeMap<String, Value> = args
                    .iter()
                    .map(|(k, v)| (k.clone(), Value::from_json(v)))
                    .collect();
                let handler = sources.get(source).and_then(|s| s.commands.get(command));
                let (ok, value) = match handler {
                    Some(h) => match h(&val_args) {
                        Ok(v) => (true, v.to_json()),
                        Err(e) => (false, serde_json::Value::String(e)),
                    },
                    None => (
                        false,
                        serde_json::Value::String(format!("Unbound command {source}.{command}")),
                    ),
                };
                responses.push(BridgeResponse::CommandResult {
                    command_id: *command_id,
                    ok,
                    value,
                });
            }
        }
    }

    BridgeBatchResponse { responses }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[test]
    fn handoff_and_bridge_batch_roundtrip() {
        let src = r##"
use generic.*
source Greeter {
  query greeting(name: String) : String
  command rename(next: String) : Result(String, String) invalidates [greeting]
}

component Main {
  signal greeting => Greeter.greeting(name: "World")
  signal rename = Greeter.rename

  render {
    <Column>
      {when greeting {
        Pending => <Text>"loading"</Text>
        Ready(msg) => <Text>"#{msg}"</Text>
      }}
      <Button onClick={rename(next: "Yuai")}>"Rename"</Button>
    </Column>
  }
}
"##;
        let bundle = yuai::compile(src).expect("compile");
        let prefix = Arc::new(Mutex::new("Hello".to_string()));
        let p_q = Arc::clone(&prefix);
        let p_c = Arc::clone(&prefix);

        let mut sources = BTreeMap::new();
        sources.insert(
            "Greeter".to_string(),
            SourceBinding::new()
                .query("greeting", move |args| {
                    let name = match args.get("name") {
                        Some(Value::String(s)) => s.clone(),
                        _ => String::new(),
                    };
                    Ok(Value::String(format!("{} {}", p_q.lock().unwrap(), name)))
                })
                .command("rename", move |args| {
                    let next = match args.get("next") {
                        Some(Value::String(s)) => s.clone(),
                        _ => String::new(),
                    };
                    *p_c.lock().unwrap() = format!("Hi {next}");
                    Ok(Value::String(format!("renamed:{next}")))
                }),
        );

        let host = YuaiHost::new(bundle.clone(), Route::default(), Target::default(), sources);
        let secret = b"rust-host-secret";
        let envelope = host
            .handoff(secret, "/assets/app.ybc", "/_yuai/bridge", HandoffMode::Hydrate)
            .expect("handoff");

        assert_eq!(envelope.version, WIRE_VERSION);
        assert_eq!(envelope.bundle_url, "/assets/app.ybc");
        assert_eq!(envelope.bridge_url, "/_yuai/bridge");
        assert_eq!(envelope.mode, HandoffMode::Hydrate);

        // Verify signed restore (server) and client restore
        let _verified_vm = envelope.restore_vm(bundle.clone(), secret).expect("restore_vm");
        let _client_vm = envelope.restore_vm_client(bundle).expect("restore_vm_client");

        // Exercise Source Bridge batch
        let mut q_args = BTreeMap::new();
        q_args.insert("name".to_string(), serde_json::json!("World"));
        let mut c_args = BTreeMap::new();
        c_args.insert("next".to_string(), serde_json::json!("Yuai"));

        let req = BridgeBatchRequest {
            requests: vec![
                BridgeRequest::Subscribe {
                    demand_id: "d1".into(),
                    source: "Greeter".into(),
                    query: "greeting".into(),
                    args: q_args.clone(),
                },
                BridgeRequest::Command {
                    command_id: 7,
                    source: "Greeter".into(),
                    command: "rename".into(),
                    args: c_args,
                },
                BridgeRequest::Refresh {
                    demand_id: "d1".into(),
                    source: "Greeter".into(),
                    query: "greeting".into(),
                    args: q_args,
                },
                BridgeRequest::Unsubscribe {
                    demand_id: "d1".into(),
                },
            ],
        };

        let res = host.handle_bridge_batch(&req);
        assert_eq!(res.responses.len(), 3);
        assert_eq!(
            res.responses[0],
            BridgeResponse::DataResult {
                demand_id: "d1".into(),
                ok: true,
                value: serde_json::json!("Hello World"),
            }
        );
        assert_eq!(
            res.responses[1],
            BridgeResponse::CommandResult {
                command_id: 7,
                ok: true,
                value: serde_json::json!("renamed:Yuai"),
            }
        );
        assert_eq!(
            res.responses[2],
            BridgeResponse::DataResult {
                demand_id: "d1".into(),
                ok: true,
                value: serde_json::json!("Hi Yuai World"),
            }
        );
    }

    #[test]
    fn stream_hub_push_and_invalidate() {
        let src = r##"
use generic.*
source Feed {
  stream items() : List(String)
}

component Main {
  signal items => Feed.items()

  render {
    <Column>
      {when items {
        Pending => <Text>"loading"</Text>
        Ready(xs) => <Text>"count:#{xs.length()}"</Text>
      }}
    </Column>
  }
}
"##;
        let bundle = yuai::compile(src).expect("compile");
        let mut sources = BTreeMap::new();
        sources.insert(
            "Feed".to_string(),
            SourceBinding::new().stream("items", |_| Ok(Value::List(vec![Value::String("a".into())]))),
        );
        let mut host = YuaiHost::new(bundle, Route::default(), Target::default(), sources);
        let hub = StreamHub::new();
        let (_id, rx) = hub.register_client();

        let (_batch, delivered) = host.push_stream_delta_to_hub(
            &hub,
            "d_items",
            StreamDeliveryOp::Append,
            Value::String("b".into()),
        );
        assert_eq!(delivered, 1);

        let delta = rx.try_recv().expect("delta");
        assert!(delta.to_sse_frame().starts_with("event: yuai\ndata: "));
        assert_eq!(
            delta,
            BridgeResponse::StreamDelta {
                demand_id: "d_items".into(),
                op: StreamDeliveryOp::Append,
                value: serde_json::json!("b"),
            }
        );

        let inv_delivered = host.invalidate(&hub, vec!["d_items".into()]);
        assert_eq!(inv_delivered, 1);
        let inv = rx.try_recv().expect("invalidate");
        assert_eq!(
            inv,
            BridgeResponse::Invalidate {
                demands: vec!["d_items".into()],
            }
        );
    }

    #[test]
    fn stream_live_teardown_validate_sources_and_rust_codegen() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let src = r#"
type Task { id: ID, title: String }

use generic.*
source Board {
  query list() : List(Task)
  stream ticks() : Int
  command add(title: String) : Result(Unit, String) invalidates [list]
}

component Main {
  signal live = true
  signal ticks => Board.ticks()
  signal list => Board.list()
  render {
    <Column>
      <Button onClick={live = !live}>"Toggle"</Button>
      {when list { Ready(items) => <Text>"count:#{items.len}"</Text> }}
      {if live {
        {when ticks {
          Pending => <Text>"ticks:pending"</Text>
          Ready(t) => <Text>"ticks:#{t}"</Text>
        }}
      } else {
        <Text>"ticks:off"</Text>
      }}
    </Column>
  }
}
"#;
        let bundle = yuai::compiler::compile(src).expect("compile");

        // 1. validate_sources fails fast on incomplete bindings
        let empty = BTreeMap::new();
        let err = validate_sources(&bundle, &empty).expect_err("must report missing Board");
        assert!(err.iter().any(|m| m.contains("Board")), "{err:?}");

        // 2. stream_live pushes via StreamSink and drops SubscriptionGuard on Unsubscribe
        let stopped = Arc::new(AtomicBool::new(false));
        let stopped_clone = stopped.clone();
        let mut sources = BTreeMap::new();
        sources.insert(
            "Board".into(),
            SourceBinding::new()
                .query("list", |_| Ok(Value::List(vec![])))
                .command("add", |_| Ok(Value::Null))
                .stream_live("ticks", move |_args, sink| {
                    sink.replace(Value::Int(7));
                    let flag = stopped_clone.clone();
                    Ok(SubscriptionGuard::new(move || {
                        flag.store(true, Ordering::SeqCst);
                    }))
                }),
        );

        let mut host = YuaiHost::new_checked(bundle.clone(), Route::default(), Target::default(), sources)
            .expect("validated host");
        assert_eq!(host.active_stream_count(), 1);
        let _ = host.drain_streams();
        assert!(yuai::html::render_nodes_html(host.rendered()).contains("ticks:7"));

        // Click Toggle -> live = false -> Unsubscribe drops SubscriptionGuard!
        let btn_id = find_first_tag_id(host.rendered(), "Button").expect("toggle button");
        let _ = host.send_user_event(btn_id, "click", Value::Null);
        assert_eq!(host.active_stream_count(), 0);
        assert!(stopped.load(Ordering::SeqCst), "SubscriptionGuard must run on Unsubscribe");

        // 3. generate_rust_traits emits typed structs and trait methods
        let spec = yuai::codegen::build_contract_spec(&bundle);
        let rs = generate_rust_traits(&spec);
        assert!(rs.contains("pub struct Task"), "{rs}");
        assert!(rs.contains("pub trait BoardSource"), "{rs}");
        assert!(rs.contains("fn ticks(&self, sink: yuai_source_rust::StreamSink)"), "{rs}");
        assert!(rs.contains("fn add(&self, title: String)"), "{rs}");
    }

    fn find_first_tag_id(nodes: &[RenderedNode], tag: &str) -> Option<u32> {
        for n in nodes {
            if let RenderedNode::Element { id, tag: t, children, .. } = n {
                if t == tag {
                    return Some(*id);
                }
                if let Some(found) = find_first_tag_id(children, tag) {
                    return Some(found);
                }
            }
        }
        None
    }
}
