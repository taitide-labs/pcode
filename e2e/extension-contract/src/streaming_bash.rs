use pcode_delta::{JsonObject, JsonValue};
use pcode_extension::{
    BoxFuture, ExtensionBundle, ExtensionError, ExtensionMetadata, HookContext, OutputRetain,
    OutputSkip, OutputWindow, ReplayPolicy, ToolControl, ToolDescriptor, ToolExecutionContext,
    ToolExecutionOutput, ToolHandler, ToolOutputLimits, ToolWrapContext,
};
use serde_json::json;
use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

#[derive(Debug, Default)]
struct FlagState {
    set: bool,
    wakers: Vec<Waker>,
}

#[derive(Debug, Clone, Default)]
struct AsyncFlag {
    state: Arc<Mutex<FlagState>>,
}

impl AsyncFlag {
    fn notify(&self) {
        if let Ok(mut guard) = self.state.lock() {
            guard.set = true;
            for waker in guard.wakers.drain(..) {
                waker.wake();
            }
        }
    }

    fn wait(&self) -> BoxFuture<'_, ()> {
        let state = Arc::clone(&self.state);
        Box::pin(poll_fn(move |cx| {
            let Ok(mut guard) = state.lock() else {
                return Poll::Ready(());
            };
            if guard.set {
                Poll::Ready(())
            } else {
                guard.wakers.push(cx.waker().clone());
                Poll::Pending
            }
        }))
    }
}

#[derive(Debug)]
pub struct StreamingBashExtension {
    max_bytes: usize,
    max_lines: usize,
    observed_window: Arc<Mutex<Option<OutputWindow>>>,
    started: AsyncFlag,
    cancelled: Arc<AtomicBool>,
}

impl StreamingBashExtension {
    #[must_use]
    pub fn new(max_bytes: usize, max_lines: usize) -> Self {
        Self {
            max_bytes,
            max_lines,
            observed_window: Arc::new(Mutex::new(None)),
            started: AsyncFlag::default(),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    #[must_use]
    pub fn observed_window(&self) -> Option<OutputWindow> {
        self.observed_window.lock().ok().and_then(|guard| *guard)
    }

    pub fn wait_started(&self) -> BoxFuture<'_, ()> {
        self.started.wait()
    }

    #[must_use]
    pub fn was_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

struct StreamingBashTool {
    max_bytes: usize,
    max_lines: usize,
    observed_window: Arc<Mutex<Option<OutputWindow>>>,
    started: AsyncFlag,
    cancelled: Arc<AtomicBool>,
}

impl ToolHandler for StreamingBashTool {
    fn descriptor(&self) -> ToolDescriptor {
        ToolDescriptor {
            name: "streaming_bash".to_owned(),
            description:
                "Simulated streaming shell tool honoring tail output window and CancelToken"
                    .to_owned(),
            parameters_schema: json!({
                "type": "object",
                "required": ["command"],
                "properties": {
                    "command": { "type": "string" },
                    "lines": {
                        "type": "array",
                        "items": { "type": "string" }
                    },
                    "waitForCancel": { "type": "boolean" },
                    "skipBytes": { "type": "integer" },
                    "skipLines": { "type": "integer" }
                }
            }),
            replay_policy: ReplayPolicy::Unsafe,
            output_limits: Some(ToolOutputLimits {
                max_bytes: Some(self.max_bytes),
                max_lines: Some(self.max_lines),
                retain: OutputRetain::Tail,
            }),
            ..ToolDescriptor::default()
        }
    }

    fn execute<'a>(
        &'a self,
        arguments: &'a JsonObject,
        ctx: &'a ToolExecutionContext<'a>,
    ) -> BoxFuture<'a, Result<ToolExecutionOutput, ExtensionError>> {
        let command = arguments
            .get("command")
            .and_then(JsonValue::as_str)
            .unwrap_or("")
            .to_owned();
        let lines: Vec<String> = arguments
            .get("lines")
            .and_then(JsonValue::as_array)
            .map_or_default(|arr| {
                arr.iter()
                    .filter_map(JsonValue::as_str)
                    .map(str::to_owned)
                    .collect()
            });
        let wait_for_cancel = arguments
            .get("waitForCancel")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        let skip_bytes = arguments
            .get("skipBytes")
            .and_then(JsonValue::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(0);
        let skip_lines = arguments
            .get("skipLines")
            .and_then(JsonValue::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(0);
        let observed_window = Arc::clone(&self.observed_window);
        let started = self.started.clone();
        let cancelled = Arc::clone(&self.cancelled);

        Box::pin(async move {
            let window = ctx.output_window().ok_or_else(|| {
                ExtensionError::execution("expected tail OutputWindow for streaming_bash")
            })?;
            if let Ok(mut guard) = observed_window.lock() {
                *guard = Some(window);
            }
            ctx.report_details(json!({
                "command": command,
                "windowMaxBytes": window.max_bytes,
                "windowMaxLines": window.max_lines,
                "phase": "streaming",
            }))
            .await?;

            let mut first_skip = (skip_bytes > 0 || skip_lines > 0).then_some(OutputSkip {
                bytes: skip_bytes,
                lines: skip_lines,
                ends_with_newline: true,
            });
            for line in lines {
                if ctx.cancel_token().is_cancelled() {
                    cancelled.store(true, Ordering::SeqCst);
                    return Err(ExtensionError::execution("streaming_bash cancelled"));
                }
                let mut chunk = line;
                if !chunk.ends_with('\n') {
                    chunk.push('\n');
                }
                ctx.report_output(chunk, first_skip.take()).await?;
            }

            started.notify();

            if wait_for_cancel {
                ctx.cancel_token().cancelled().await;
                cancelled.store(true, Ordering::SeqCst);
                return Err(ExtensionError::execution(
                    "streaming_bash cancelled via CancelToken",
                ));
            }

            Ok(ToolExecutionOutput::Result {
                output: None,
                structured_output: None,
                details: None,
                diagnostics: Vec::new(),
                usage: None,
                is_error: false,
                control: ToolControl::default(),
            })
        })
    }
}

impl ExtensionBundle for StreamingBashExtension {
    fn metadata(&self) -> ExtensionMetadata {
        ExtensionMetadata {
            name: "streaming-bash".to_owned(),
            version: 1,
        }
    }

    fn tools(&self) -> Vec<Arc<dyn ToolHandler>> {
        vec![Arc::new(StreamingBashTool {
            max_bytes: self.max_bytes,
            max_lines: self.max_lines,
            observed_window: Arc::clone(&self.observed_window),
            started: self.started.clone(),
            cancelled: Arc::clone(&self.cancelled),
        })]
    }
}
