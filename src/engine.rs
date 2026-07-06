use log::{error, info, warn};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::broadcast::{self, Sender};
use tokio::task::JoinSet;
use tokio_stream::StreamExt;

use crate::types::{BundleBuilder, Collector, Executor, Strategy};

/// Orchestrates the four-stage pipeline.
///
/// ```text
/// Collector ──E──▶ Strategy ──S──▶ BundleBuilder ──A──▶ Executor
/// ```
///
/// All wiring lives here: the engine owns the channels and connects the stages.
/// Components never hold each other's senders, so a strategy carries no
/// orchestration responsibility.
pub struct Engine<E, S, A> {
    collectors: Vec<Box<dyn Collector<E>>>,
    strategies: Vec<Box<dyn Strategy<E, S>>>,
    builders: Vec<Box<dyn BundleBuilder<S, A>>>,
    executors: Vec<Box<dyn Executor<A>>>,
}

impl<E, S, A> Engine<E, S, A> {
    pub fn new() -> Self {
        Self {
            collectors: vec![],
            strategies: vec![],
            builders: vec![],
            executors: vec![],
        }
    }
}

impl<E, S, A> Default for Engine<E, S, A> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E, S, A> Engine<E, S, A>
where
    E: Send + Clone + 'static,
    S: Send + Clone + 'static,
    A: Send + Clone + 'static,
{
    pub fn add_collector(&mut self, collector: Box<dyn Collector<E>>) {
        self.collectors.push(collector);
    }

    pub fn add_strategy(&mut self, strategy: Box<dyn Strategy<E, S>>) {
        self.strategies.push(strategy);
    }

    pub fn add_builder(&mut self, builder: Box<dyn BundleBuilder<S, A>>) {
        self.builders.push(builder);
    }

    pub fn add_executor(&mut self, executor: Box<dyn Executor<A>>) {
        self.executors.push(executor);
    }

    /// Spawns one task per component and wires the three channels between them.
    /// Returns the `JoinSet` of running tasks.
    pub async fn run(self) -> Result<JoinSet<()>, Box<dyn std::error::Error>> {
        let (event_sender, _): (Sender<E>, _) = broadcast::channel(512);
        let (signal_sender, _): (Sender<S>, _) = broadcast::channel(512);
        let (action_sender, _): (Sender<A>, _) = broadcast::channel(512);

        let mut set = JoinSet::new();

        // Executors: consume actions, send them out.
        for executor in self.executors {
            let mut action_receiver = action_sender.subscribe();
            set.spawn(async move {
                info!("starting executor...");
                loop {
                    match action_receiver.recv().await {
                        Ok(action) => {
                            if let Err(e) = executor.execute(action).await {
                                error!("error executing action: {}", e);
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            warn!("executor lagged, skipped {} actions", n)
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            });
        }

        // Builders: signal -> action.
        for builder in self.builders {
            let mut signal_receiver = signal_sender.subscribe();
            let action_sender = action_sender.clone();
            set.spawn(async move {
                info!("starting builder...");
                loop {
                    match signal_receiver.recv().await {
                        Ok(signal) => match builder.build(signal).await {
                            Ok(actions) => {
                                for action in actions {
                                    if let Err(e) = action_sender.send(action) {
                                        error!("error sending action: {}", e);
                                    }
                                }
                            }
                            Err(e) => error!("error building bundle: {}", e),
                        },
                        Err(RecvError::Lagged(n)) => {
                            warn!("builder lagged, skipped {} signals", n)
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            });
        }

        // Strategies: event -> signal.
        for mut strategy in self.strategies {
            let mut event_receiver = event_sender.subscribe();
            let signal_sender = signal_sender.clone();

            // Optional side channel: signals produced asynchronously (e.g. by a
            // background search task) rather than returned from process_event.
            if let Some(mut side_rx) = strategy.signal_stream() {
                let side_sender = signal_sender.clone();
                set.spawn(async move {
                    loop {
                        match side_rx.recv().await {
                            Ok(signal) => {
                                if let Err(e) = side_sender.send(signal) {
                                    error!("error forwarding async signal: {}", e);
                                }
                            }
                            Err(RecvError::Lagged(n)) => {
                                warn!("strategy side channel lagged, skipped {} signals", n)
                            }
                            Err(RecvError::Closed) => break,
                        }
                    }
                });
            }

            set.spawn(async move {
                if let Err(e) = strategy.sync_state().await {
                    error!("strategy sync_state failed, not starting it: {}", e);
                    return;
                }
                info!("starting strategy...");
                loop {
                    match event_receiver.recv().await {
                        Ok(event) => {
                            for signal in strategy.process_event(event).await {
                                if let Err(e) = signal_sender.send(signal) {
                                    error!("error sending signal: {}", e);
                                }
                            }
                        }
                        Err(RecvError::Lagged(n)) => {
                            warn!("strategy lagged, skipped {} events", n)
                        }
                        Err(RecvError::Closed) => break,
                    }
                }
            });
        }

        // Collectors: produce events.
        for collector in self.collectors {
            let event_sender = event_sender.clone();
            set.spawn(async move {
                info!("starting collector...");
                let mut event_stream = match collector.get_event_stream().await {
                    Ok(stream) => stream,
                    Err(e) => {
                        error!("error getting event stream: {}", e);
                        return;
                    }
                };
                while let Some(event) = event_stream.next().await {
                    if let Err(e) = event_sender.send(event) {
                        error!("error sending event: {}", e);
                    }
                }
            });
        }

        Ok(set)
    }
}
