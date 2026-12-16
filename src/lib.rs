use std::collections::BTreeMap;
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

/// External data source binding (queries, streams, commands) with zero UI toolkit coupling.
#[derive(Default)]
pub struct SourceBinding {
    pub queries: BTreeMap<String, QueryFn>,
    pub streams: BTreeMap<String, QueryFn>,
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

    pub fn command<F>(mut self, name: impl Into<String>, f: F) -> Self
    where
        F: Fn(&BTreeMap<String, Value>) -> Result<Value, String> + Send + Sync + 'static,
    {
        self.commands.insert(name.into(), Box::new(f));
        self
    }
}

/// Pure Rust source host driving a `yuai::vm::Vm` against registered external data sources.
/// Any Rust UI target driver (e.g. `yuai-target-gpui`, TUI, server SSR) wraps or borrows this host.
pub struct YuaiHost {
    pub vm: Vm,
    pub sources: BTreeMap<String, SourceBinding>,
    pub pending_routes: Vec<RouteOp>,
}

impl YuaiHost {
    pub fn new(
        bundle: Bundle,
        route: Route,
        target: Target,
        sources: BTreeMap<String, SourceBinding>,
    ) -> Self {
        let (vm, init_batch) = Vm::init_with_target(bundle, route, target);
        let mut host = Self {
            vm,
            sources,
            pending_routes: Vec::new(),
        };
        host.resolve_batch(init_batch);
        host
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
                    } => (demand_id, false, source, query, args),
                    DemandOp::Unsubscribe { .. } => continue,
                };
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
}
