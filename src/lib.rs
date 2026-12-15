use std::collections::BTreeMap;
pub use yuai::ir::Bundle;
pub use yuai::protocol::{
    DemandKind, DemandOp, InputEvent, ListenerOp, OutputBatch, Patch, RenderedNode, Route, RouteOp,
    StreamDeliveryOp, Target,
};
pub use yuai::value::Value;
pub use yuai::vm::{RenderStats, Vm};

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
