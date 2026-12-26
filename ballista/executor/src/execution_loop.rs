// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Pull-based task execution loop for the executor.
//!
//! This module implements the polling mechanism where executors actively
//! request work from the scheduler, as opposed to push-based scheduling
//! where the scheduler sends tasks to executors.

use crate::cpu_bound_executor::DedicatedExecutor;
use crate::execution_engine::QueryStageExecutor;
use crate::executor::Executor;
use crate::executor_process::remove_job_data;
use crate::{TaskCompletionExtras, TaskExecutionTimes, as_task_status};
use ballista_core::JobId;

use backoff::ExponentialBackoff;
use backoff::backoff::Backoff;

use ballista_core::error::BallistaError;
use ballista_core::extension::SessionConfigHelperExt;
use ballista_core::serde::BallistaCodec;
use ballista_core::serde::protobuf::{
    PollWorkParams, PollWorkResult, ShuffleWritePartition, TaskDefinition, TaskStatus,
    scheduler_grpc_client::SchedulerGrpcClient,
};
use ballista_core::serde::scheduler::{ExecutorSpecification, TaskKey};
use ballista_core::utils::redact_key_value_pairs;
use ballista_core::vcore_permit::{LEND_AFTER, VcorePermit};
use datafusion::execution::context::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_proto::logical_plan::AsLogicalPlan;
use datafusion_proto::physical_plan::AsExecutionPlan;
use futures::FutureExt;
use log::{debug, error, info, trace, warn};
use std::any::Any;
use std::cell::LazyCell;
use std::convert::TryInto;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::oneshot::Sender as OneShotSender;
use tokio::sync::{Notify, Semaphore};
use tonic::codegen::{Body, Bytes, StdError};

/// Idle sleep between polls when polling is the only way to learn of new work.
const IDLE_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Idle sleep when a `poll_now_notify` wake-up is wired and the timer is only
/// a fallback. The Spice fork keeps this equal to `IDLE_POLL_INTERVAL` so
/// wiring `poll_now_notify` never slows the idle poll cadence.
const NOTIFIED_IDLE_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Number of consecutive failures before reducing log level from WARN to DEBUG.
const QUIET_AFTER_FAILURES: u32 = 5;

/// Maximum time the poll loop waits for a free vcore before polling the
/// scheduler anyway. `poll_work` is what keeps the executor alive under
/// pull-based scheduling, so a fully-busy executor must keep polling (reporting
/// zero free vcores) or the scheduler times it out and resets its tasks. Kept
/// well below the scheduler's executor timeout.
const HEARTBEAT_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Main execution loop that polls the scheduler for available tasks.
///
/// Runs indefinitely, periodically asking the scheduler for work. When tasks
/// are received they are executed concurrently and results are reported back
/// to the scheduler.
///
/// Concurrency is bounded by a semaphore. Pass `free_vcores` to supply your
/// own semaphore — useful for sharing a single concurrency limit across
/// multiple poll loops or for observing executor load from outside.
/// Pass `None` to have the loop create a semaphore sized to the executor's
/// configured vcore count.
///
/// `readiness`, when provided, receives the executor id once the first
/// `poll_work` call to the scheduler has been attempted, so an embedder can
/// wait for the executor to be wired up before submitting work.
///
/// A task holds one permit per vcore the scheduler charged for it
/// (`TaskDefinition::vcores_consumed`) until it finishes, so the free count
/// reported on each poll is the number of vcores not in use. The scheduler
/// sizes tasks to that count and, under pull-based scheduling, does not track
/// the executor's vcores in use itself. A task holding fewer permits than
/// vcores would let the executor take on more partitions than it has vcores.
///
/// `poll_now_notify`, when provided, wakes an idle poll loop immediately
/// (typically wired to the scheduler's `on_work_available` callback) instead
/// of waiting out the idle interval. A notification sent mid-poll is not
/// lost: `Notify` stores the permit and the next `notified().await` returns
/// immediately.
///
/// When the scheduler is unreachable the loop retries with exponential
/// backoff (100ms up to 30s) and, after `QUIET_AFTER_FAILURES` consecutive
/// failures, lowers the per-attempt log line from WARN to DEBUG.
///
/// **Shared semaphores**: when one semaphore is shared across loops that
/// connect to different schedulers, each scheduler independently sees the
/// current free capacity and may dispatch up to that many vcores' worth of
/// tasks. The semaphore still caps total concurrent execution — tasks that
/// cannot run immediately wait for capacity — but both schedulers may
/// over-commit relative to what the semaphore can actually admit at once. This
/// is intentional: the semaphore acts as an execution throttle, not a
/// reservation system.
///
/// **Semaphore sizing**: if the provided semaphore has more permits than the
/// executor's thread pool has threads, the partitions admitted beyond that will
/// queue behind running ones. The caller is responsible for sizing the
/// semaphore appropriately for their thread pool, and for eventually giving it
/// the vcores the executor registered with: a task may hold up to that many.
pub async fn poll_loop<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan, C>(
    mut scheduler: SchedulerGrpcClient<C>,
    executor: Arc<Executor>,
    codec: BallistaCodec<T, U>,
    readiness: Option<OneShotSender<String>>,
    poll_now_notify: Option<Arc<Notify>>,
    free_vcores: Option<Arc<Semaphore>>,
    health: crate::health::ExecutorHealth,
) -> Result<(), BallistaError>
where
    C: tonic::client::GrpcService<tonic::body::Body>,
    C::Error: Into<StdError>,
    C::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <C::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    let executor_specification: ExecutorSpecification = executor
        .metadata
        .specification
        .as_ref()
        .unwrap()
        .clone()
        .into();
    let free_vcores = free_vcores.unwrap_or_else(|| {
        Arc::new(Semaphore::new(executor_specification.vcores as usize))
    });
    // A caller may pass a semaphore with no permits yet and add them later:
    // Spice registers an executor that way and opens its vcores only once
    // object stores are bound. That cannot stall the loop, because it waits
    // for a permit only up to HEARTBEAT_POLL_INTERVAL and then polls anyway,
    // reporting `num_free_vcores: 0`; a closed semaphore ends it with an error.
    //
    // For the same reason a task's permits are capped by the vcores the
    // executor registered with, not by the permits available now.
    let total_vcores = executor_specification.vcores.max(1);

    let (task_status_sender, mut task_status_receiver) =
        std::sync::mpsc::channel::<TaskStatus>();
    info!("Starting poll work loop with scheduler");

    // poll_loop runs on the executor's I/O runtime; register it so pooled
    // shuffle-client transport tasks are polled there instead of on the
    // CPU-saturated dedicated pool the reducer tasks run on.
    ballista_core::execution_plans::set_shuffle_transport_runtime(
        tokio::runtime::Handle::current(),
    );

    let dedicated_executor =
        DedicatedExecutor::new("task_runner", executor_specification.vcores as usize);

    let report_ready = LazyCell::new(|| {
        if let Some(chan) = readiness {
            chan.send(executor.metadata.id.clone())
                .expect("Must send readiness")
        }
    });

    // Track consecutive scheduler connection failures for backoff and log suppression
    let mut consecutive_failures: u32 = 0;
    let mut backoff = ExponentialBackoff {
        initial_interval: Duration::from_millis(100),
        max_interval: Duration::from_secs(30),
        max_elapsed_time: None, // Never give up
        ..ExponentialBackoff::default()
    };

    // Task statuses are drained from the channel and handed to poll_work; if that
    // call fails the batch would otherwise be lost. A dropped completion leaves
    // its stage unfinished on the scheduler, its downstream stages never resolve,
    // and the job wedges. Carry undelivered statuses here and re-send them until a
    // poll_work succeeds. The scheduler tolerates a completion reported more than
    // once, so at-least-once delivery is safe.
    let mut pending_status: Vec<TaskStatus> = Vec::new();

    // Vcores of tasks bound by the scheduler that are still waiting for them.
    // They wait inside the task, never here, so a vcore taken back by a
    // resuming task cannot stall this loop (and with it the heartbeat).
    let queued = Arc::new(AtomicUsize::new(0));

    loop {
        // Wait for a vcore permit before asking for new work, but cap the wait
        // so a fully-busy executor still polls the scheduler periodically.
        // `poll_work` is what keeps the executor alive under pull-based
        // scheduling (the scheduler records a heartbeat on every poll; the
        // metrics heartbeats aren't relied on for liveness). If every
        // vcore is held by a task running longer than the scheduler's executor
        // timeout, blocking here indefinitely stops heartbeats, so the scheduler
        // wrongly marks this healthy-but-busy executor dead and resets its
        // in-flight tasks. On timeout we poll anyway below, reporting
        // `num_free_vcores: 0`, so liveness no longer depends on vcore
        // availability.
        match tokio::time::timeout(HEARTBEAT_POLL_INTERVAL, free_vcores.acquire()).await {
            // A vcore is free; release it so the bind below can claim it.
            Ok(Ok(permit)) => drop(permit),
            // Semaphore closed (executor shutting down).
            Ok(Err(_)) => {
                return Err(BallistaError::Internal(
                    "vcore semaphore closed".to_string(),
                ));
            }
            // No free vcore within the interval; poll anyway to stay alive.
            Err(_) => {}
        }

        let mut task_status: Vec<TaskStatus> = std::mem::take(&mut pending_status);
        task_status.extend(sample_tasks_status(&mut task_status_receiver).await);

        let poll_work_result: Result<tonic::Response<PollWorkResult>, tonic::Status> =
            scheduler
                .poll_work(PollWorkParams {
                    metadata: Some(executor.metadata.clone()),
                    num_free_vcores: free_slots(
                        &free_vcores,
                        queued.load(Ordering::Acquire),
                    ),
                    task_status: task_status.clone(),
                })
                .await;

        *report_ready;

        // Keeps track of whether we received task in last iteration
        // to avoid going in sleep mode between polling
        let active_job;

        match poll_work_result {
            Ok(result) => {
                // Reset backoff state on successful connection
                if consecutive_failures > 0 {
                    info!(
                        "Scheduler connection restored after {consecutive_failures} failed attempts"
                    );
                }
                consecutive_failures = 0;
                backoff.reset();
                health.mark_heartbeat_ok();

                let PollWorkResult {
                    tasks,
                    jobs_to_clean,
                } = result.into_inner();
                active_job = !tasks.is_empty();

                // Clean up any state related to the listed jobs
                for cleanup in jobs_to_clean {
                    let job_id: JobId = cleanup.job_id.clone().into();
                    let work_dir = executor.work_dir.clone();
                    let remove_stage_ids = cleanup.remove_stage_ids.clone();
                    executor.remove_pipelined_job_data(&job_id, &remove_stage_ids);

                    // In poll-based cleanup, removing job data is fire-and-forget.
                    // Failures here do not affect task execution and are only logged.
                    tokio::spawn(async move {
                        if let Err(e) =
                            remove_job_data(&work_dir, &job_id, &remove_stage_ids).await
                        {
                            error!("failed to remove job data {job_id}: {e}");
                        }
                    });
                }

                for task in tasks {
                    let task_status_sender = task_status_sender.clone();

                    // The task waits for its vcores before it runs; this loop
                    // never waits for them, because it is the heartbeat.
                    let count = task_permits(&task, total_vcores);
                    let slot = TaskSlot {
                        vcores: Arc::clone(&free_vcores),
                        count,
                        _queued: QueuedTask::new(&queued, count),
                    };

                    let start_exec_time = SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap()
                        .as_millis() as u64;

                    match run_received_task(
                        executor.clone(),
                        slot,
                        task_status_sender.clone(),
                        task.clone(),
                        &codec,
                        &dedicated_executor,
                    )
                    .await
                    {
                        Ok(_) => {}
                        Err(e) => {
                            //
                            // notifying scheduler about task failure
                            // as scheduler expects notification.
                            //

                            let task_key = TaskKey {
                                job_id: task.job_id.clone().into(),
                                stage_id: task.stage_id as usize,
                                task_id: task.task_id as usize,
                            };

                            warn!(
                                "Executor failed to run task: {task_key:?}, error: {e:?}"
                            );

                            let end_exec_time = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .unwrap()
                                .as_millis()
                                as u64;

                            let task_execution_times = TaskExecutionTimes {
                                launch_time: task.launch_time,
                                start_exec_time,
                                end_exec_time,
                            };

                            // TODO: MM should we re-try message?
                            if let Err(error) = task_status_sender.send(as_task_status(
                                Err(e),
                                executor.metadata.id.clone(),
                                task.task_attempt_num as usize,
                                task_key,
                                task_execution_times,
                                TaskCompletionExtras::default(),
                            )) {
                                warn!("failed to send task status: {error:?}");
                            };
                        }
                    }
                }
            }
            Err(error) => {
                // Preserve this poll's statuses so the next attempt re-delivers
                // them rather than losing the completions.
                pending_status = task_status;
                health.mark_heartbeat_failed();

                consecutive_failures = consecutive_failures.saturating_add(1);

                // Log at WARN level for first few failures, then reduce to DEBUG to avoid log spam
                if consecutive_failures <= QUIET_AFTER_FAILURES {
                    warn!(
                        "Executor poll work loop failed (attempt {consecutive_failures}). If this continues, the scheduler might be unavailable. Error: {error}"
                    );
                } else {
                    debug!(
                        "Executor poll work loop failed (attempt {consecutive_failures}). Error: {error}"
                    );
                }

                // Apply exponential backoff before retrying
                if let Some(duration) = backoff.next_backoff() {
                    tokio::time::sleep(duration).await;
                }
                continue;
            }
        }

        if !active_job {
            match &poll_now_notify {
                Some(notify) => {
                    tokio::select! {
                        () = tokio::time::sleep(NOTIFIED_IDLE_POLL_INTERVAL) => {}
                        () = notify.notified() => {
                            debug!("Received poll_now notification, polling immediately");
                        }
                    }
                }
                None => {
                    tokio::time::sleep(IDLE_POLL_INTERVAL).await;
                }
            }
        }
    }
}

/// Permits a task holds while it runs: one per vcore the scheduler charged for
/// it, so that the free count `poll_loop` reports is the vcores not in use.
///
/// At least 1, as a scheduler that predates `vcores_consumed` sends 0. At most
/// `total_vcores`: waiting for more permits than the semaphore holds never
/// ends, and the task would never run.
fn task_permits(task: &TaskDefinition, total_vcores: u32) -> u32 {
    let permits = task.vcores_consumed.clamp(1, total_vcores);
    if permits < task.vcores_consumed {
        warn!(
            "Task [TID {}/{}.{}/{}.{}] was charged {} vcores but the executor has {total_vcores}, holding {permits}",
            task.job_id,
            task.stage_id,
            task.stage_attempt_num,
            task.task_id,
            task.task_attempt_num,
            task.vcores_consumed,
        );
    }
    permits
}

/// Tries to get meaningful description from panic-error.
pub(crate) fn any_to_string(any: &Box<dyn Any + Send>) -> String {
    if let Some(s) = any.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = any.downcast_ref::<String>() {
        s.clone()
    } else if let Some(error) = any.downcast_ref::<Box<dyn Error + Send>>() {
        error.to_string()
    } else {
        "Unknown error occurred".to_string()
    }
}

/// Counts a task's vcores as bound but not yet acquired while alive.
struct QueuedTask {
    queued: Arc<AtomicUsize>,
    count: usize,
}

impl QueuedTask {
    fn new(queued: &Arc<AtomicUsize>, count: u32) -> Self {
        let count = count as usize;
        queued.fetch_add(count, Ordering::AcqRel);
        Self {
            queued: Arc::clone(queued),
            count,
        }
    }
}

impl Drop for QueuedTask {
    fn drop(&mut self) {
        self.queued.fetch_sub(self.count, Ordering::AcqRel);
    }
}

/// A task bound by the scheduler, waiting for its vcores before it runs.
struct TaskSlot {
    vcores: Arc<Semaphore>,
    count: u32,
    _queued: QueuedTask,
}

impl TaskSlot {
    /// Wait for the task's vcore, through `permit` so it can be lent while
    /// the task waits on remote I/O.
    async fn acquire(self, permit: Arc<VcorePermit>) -> Result<HeldSlot, BallistaError> {
        permit
            .acquire()
            .await
            .map_err(|_| BallistaError::Internal("vcore semaphore closed".to_string()))?;
        Ok(HeldSlot { permit })
    }
}

/// A running task's vcore, returned when dropped.
struct HeldSlot {
    permit: Arc<VcorePermit>,
}

impl Drop for HeldSlot {
    fn drop(&mut self) {
        // Close explicitly: streams or the task context may outlive the task
        // and keep the permit alive.
        self.permit.close();
    }
}

/// Vcores to advertise: free vcores, including those released by suspended
/// tasks, minus those bound tasks are still waiting for.
fn free_slots(vcores: &Semaphore, queued: usize) -> u32 {
    u32::try_from(vcores.available_permits().saturating_sub(queued)).unwrap_or(u32::MAX)
}

async fn run_received_task<T: 'static + AsLogicalPlan, U: 'static + AsExecutionPlan>(
    executor: Arc<Executor>,
    slot: TaskSlot,
    task_status_sender: Sender<TaskStatus>,
    task: TaskDefinition,
    codec: &BallistaCodec<T, U>,
    dedicated_executor: &DedicatedExecutor,
) -> Result<(), BallistaError> {
    let task_id = task.task_id;
    let task_attempt_num = task.task_attempt_num;
    let job_id: JobId = task.job_id.into();
    let stage_id = task.stage_id;
    let stage_attempt_num = task.stage_attempt_num;
    let task_launch_time = task.launch_time;
    let start_exec_time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let task_identity = format!(
        "TID {job_id}/{stage_id}.{stage_attempt_num}/{task_id}.{task_attempt_num}"
    );
    info!("Received task: [{task_identity}]");

    trace!(
        "Received task: [{}], task_properties: {:?}",
        task_identity,
        redact_key_value_pairs(&task.props)
    );
    let session_config = executor.produce_config();
    let session_config = session_config.update_from_key_value_pair(&task.props);

    let task_scalar_functions = executor.function_registry.scalar_functions.clone();
    let task_aggregate_functions = executor.function_registry.aggregate_functions.clone();
    let task_window_functions = executor.function_registry.window_functions.clone();
    let task_higher_order_functions =
        executor.function_registry.higher_order_functions.clone();

    let runtime = executor.produce_runtime_for_session(
        &task.session_id,
        &session_config,
        task.vcores_consumed,
    )?;

    // Lent only while all of the task waits on remote I/O marked with
    // `io_wait()`, and only if the application set `VcoreHook`.
    let permit =
        VcorePermit::with_count(Arc::clone(&slot.vcores), slot.count, LEND_AFTER);

    let session_id = task.session_id.clone();
    let task_context = Arc::new(TaskContext::new(
        Some(task_identity.clone()),
        session_id,
        session_config,
        task_scalar_functions,
        task_higher_order_functions,
        task_aggregate_functions,
        task_window_functions,
        runtime.clone(),
    ));

    let plan: Arc<dyn ExecutionPlan> =
        U::try_decode(task.plan.as_slice()).and_then(|proto| {
            proto.try_into_physical_plan(&task_context, codec.physical_extension_codec())
        })?;

    let global_output_partition_ids: Vec<usize> = task
        .global_output_partition_ids
        .iter()
        .map(|p| *p as usize)
        .collect();

    let query_stage_exec = executor.execution_engine.create_query_stage_exec(
        job_id.clone(),
        stage_id as usize,
        task_id as usize,
        global_output_partition_ids,
        plan,
        &executor.work_dir,
        task_context.session_config(),
    )?;
    dedicated_executor.spawn(async move {
        let key = TaskKey {
            job_id: job_id.clone(),
            stage_id: stage_id as usize,
            task_id: task_id as usize,
        };

        let (held, task_start, execution_result) = execute_task(
            &executor,
            key.clone(),
            Arc::clone(&query_stage_exec),
            task_context,
            slot,
            &permit,
        )
        .await;

        info!(
            "Finished task : [{task_identity}] in {:?}",
            task_start.elapsed()
        );
        debug!("Task statistics: [{task_identity}] {execution_result:?}");

        let mut plan_metrics = query_stage_exec.collect_plan_metrics();
        // The stage root's metrics carry the task's vcore counters.
        if let Some(root) = plan_metrics.first_mut() {
            permit.add_metrics(root, task_id as usize);
        }
        let operator_metrics = plan_metrics
            .into_iter()
            .map(|m| m.try_into())
            .collect::<Result<Vec<_>, BallistaError>>()
            .ok();
        let runtime_stats = query_stage_exec.collect_runtime_stats_reports();
        let column_stats = query_stage_exec.collect_column_stats();
        let runtime_filters = query_stage_exec.collect_runtime_filter_reports();
        // Collect only when the task otherwise succeeded: a failed task's
        // partial state is meaningless, and its own error is the useful one.
        // A collection failure fails the task — these are load-bearing for the
        // downstream stage's prefix merge, so continuing without them would
        // ship a wrong answer that nothing later detects.
        let (execution_result, window_state) = match execution_result {
            Ok(partitions) => match query_stage_exec.collect_window_state_reports() {
                Ok(reports) => (Ok(partitions), reports),
                Err(e) => (Err(e.into()), Vec::new()),
            },
            Err(e) => (Err(e), Vec::new()),
        };

        let end_exec_time = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64;

        let task_execution_times = TaskExecutionTimes {
            launch_time: task_launch_time,
            start_exec_time,
            end_exec_time,
        };

        let _ = task_status_sender.send(as_task_status(
            execution_result,
            executor.metadata.id.clone(),
            stage_attempt_num as usize,
            key,
            task_execution_times,
            TaskCompletionExtras {
                operator_metrics,
                runtime_stats,
                window_state,
                column_stats,
                runtime_filters,
            },
        ));

        // Release the vcore after the work is done
        drop(held);
    });

    Ok(())
}

/// Waits for the task's vcore, then runs its stage through `permit`, both
/// cancellable as the task. Returns the vcore, which the caller holds until
/// it has reported the task's status, and when the stage started.
async fn execute_task(
    executor: &Executor,
    key: TaskKey,
    query_stage_exec: Arc<dyn QueryStageExecutor>,
    task_context: Arc<TaskContext>,
    slot: TaskSlot,
    permit: &Arc<VcorePermit>,
) -> (
    Option<HeldSlot>,
    Instant,
    Result<Vec<ShuffleWritePartition>, BallistaError>,
) {
    use std::panic::AssertUnwindSafe;
    let task_start = Instant::now();
    let execution_result = AssertUnwindSafe(executor.execute_query_stage_on_vcore(
        key,
        query_stage_exec,
        task_context,
        permit,
        slot.acquire(Arc::clone(permit)),
    ))
    .catch_unwind()
    .await;
    match execution_result {
        Ok((held, result)) => (held, task_start, result),
        Err(r) => {
            error!("Error executing task: {:?}", any_to_string(&r));
            (
                None,
                task_start,
                Err(BallistaError::Internal(format!("{:#?}", any_to_string(&r)))),
            )
        }
    }
}

async fn sample_tasks_status(
    task_status_receiver: &mut Receiver<TaskStatus>,
) -> Vec<TaskStatus> {
    let mut task_status: Vec<TaskStatus> = vec![];

    loop {
        match task_status_receiver.try_recv() {
            Result::Ok(status) => {
                task_status.push(status);
            }
            Err(TryRecvError::Empty) => {
                break;
            }
            Err(TryRecvError::Disconnected) => {
                // Without the break this arm spins forever: try_recv keeps
                // returning Disconnected once all senders are dropped.
                error!("Task statuses channel disconnected");
                break;
            }
        }
    }

    task_status
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::TasksDrainedFuture;
    use ballista_core::serde::protobuf::ExecutorRegistration;
    use ballista_core::utils::default_config_producer;
    use ballista_core::vcore_permit::VcoreHook;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::common::runtime::{IoWaitExt, IoWaitHookError, set_io_wait_hook};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use std::fmt;

    /// A stage that waits on remote I/O forever, so its vcore is lent.
    #[derive(Debug)]
    struct RemoteWaitStage(EmptyExec);

    impl fmt::Display for RemoteWaitStage {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "RemoteWaitStage")
        }
    }

    #[async_trait::async_trait]
    impl QueryStageExecutor for RemoteWaitStage {
        async fn execute_query_stage(
            &self,
            _task_id: usize,
            _context: Arc<TaskContext>,
        ) -> datafusion::error::Result<Vec<ShuffleWritePartition>> {
            futures::future::pending::<()>().io_wait().await;
            Ok(Vec::new())
        }

        fn collect_plan_metrics(
            &self,
        ) -> Vec<datafusion::physical_plan::metrics::MetricsSet> {
            Vec::new()
        }

        fn plan(&self) -> &dyn ExecutionPlan {
            &self.0
        }
    }

    const LEND: Duration = Duration::from_millis(20);
    const UNWIND_WITHIN: Duration = Duration::from_secs(2);

    fn install_vcore_hook() {
        match set_io_wait_hook(&VcoreHook) {
            Ok(()) | Err(IoWaitHookError::AlreadySet) => {}
        }
    }

    fn one_vcore_executor(work_dir: &str) -> Arc<Executor> {
        let runtime = SessionContext::new().runtime_env();
        Arc::new(Executor::new_basic(
            ExecutorRegistration {
                id: "executor".to_string(),
                ..Default::default()
            },
            work_dir,
            Arc::new(move |_| Ok(Arc::clone(&runtime))),
            Arc::new(default_config_producer),
            1,
        ))
    }

    fn task_key() -> TaskKey {
        TaskKey {
            job_id: "job".into(),
            stage_id: 1,
            task_id: 0,
        }
    }

    /// Runs a [`RemoteWaitStage`] the way a task bound by the scheduler runs.
    fn spawn_task(
        executor: &Arc<Executor>,
        vcores: &Arc<Semaphore>,
        queued: &Arc<AtomicUsize>,
    ) -> tokio::task::JoinHandle<Result<Vec<ShuffleWritePartition>, BallistaError>> {
        let executor = Arc::clone(executor);
        let slot = slot(vcores, queued);
        let permit = VcorePermit::new(Arc::clone(vcores), LEND);
        tokio::spawn(async move {
            let (_held, _started, result) = execute_task(
                &executor,
                task_key(),
                Arc::new(RemoteWaitStage(EmptyExec::new(Arc::new(Schema::empty())))),
                SessionContext::new().task_ctx(),
                slot,
                &permit,
            )
            .await;
            result
        })
    }

    async fn until(within: Duration, mut condition: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if condition() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        condition()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_waiting_for_its_vcore_can_be_cancelled_and_is_drained() {
        let work_dir = tempfile::TempDir::new().expect("work dir");
        let executor = one_vcore_executor(work_dir.path().to_str().expect("path"));
        let vcores = Arc::new(Semaphore::new(1));
        let queued = Arc::new(AtomicUsize::new(0));
        let busy = Arc::clone(&vcores).acquire_owned().await.expect("vcore");

        let task = spawn_task(&executor, &vcores, &queued);
        assert!(
            until(UNWIND_WITHIN, || executor.active_task_count() == 1).await,
            "a task waiting for its vcore is not tracked by the executor"
        );
        let mut drained = std::pin::pin!(TasksDrainedFuture(Arc::clone(&executor)));
        assert!(futures::poll!(drained.as_mut()).is_pending());

        assert!(
            executor
                .cancel_task("job".into(), 1, 0)
                .await
                .expect("cancel")
        );
        let result = tokio::time::timeout(UNWIND_WITHIN, task)
            .await
            .expect("cancelled task unwinding while the vcore is busy")
            .expect("join");
        assert!(
            matches!(result, Err(BallistaError::Cancelled)),
            "{result:?}"
        );
        assert_eq!(executor.active_task_count(), 0);
        assert!(futures::poll!(drained.as_mut()).is_ready());
        assert_eq!(queued.load(Ordering::Acquire), 0);
        drop(busy);
        assert_eq!(vcores.available_permits(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_lent_task_unwinds_while_every_vcore_is_busy() {
        install_vcore_hook();
        let work_dir = tempfile::TempDir::new().expect("work dir");
        let executor = one_vcore_executor(work_dir.path().to_str().expect("path"));
        let vcores = Arc::new(Semaphore::new(1));
        let queued = Arc::new(AtomicUsize::new(0));

        let task = spawn_task(&executor, &vcores, &queued);
        assert!(
            until(UNWIND_WITHIN, || executor.active_task_count() == 1).await,
            "task never started"
        );
        assert!(
            until(UNWIND_WITHIN, || vcores.available_permits() == 1).await,
            "task waiting on remote I/O never lent its vcore"
        );
        // Another task takes the lent vcore.
        let busy = Arc::clone(&vcores).acquire_owned().await.expect("vcore");

        assert!(
            executor
                .cancel_task("job".into(), 1, 0)
                .await
                .expect("cancel")
        );
        let result = tokio::time::timeout(UNWIND_WITHIN, task)
            .await
            .expect("cancelled task unwinding while every vcore is busy")
            .expect("join");
        assert!(
            matches!(result, Err(BallistaError::Cancelled)),
            "{result:?}"
        );
        assert_eq!(executor.active_task_count(), 0);
        drop(busy);
        assert_eq!(vcores.available_permits(), 1);
    }

    fn slot(vcores: &Arc<Semaphore>, queued: &Arc<AtomicUsize>) -> TaskSlot {
        TaskSlot {
            vcores: Arc::clone(vcores),
            count: 1,
            _queued: QueuedTask::new(queued, 1),
        }
    }

    #[test]
    fn free_slots_excludes_tasks_waiting_for_a_vcore() {
        let vcores = Semaphore::new(4);
        assert_eq!(free_slots(&vcores, 1), 3);
        assert_eq!(free_slots(&vcores, 9), 0);
    }

    const HTTP_BUFFER_BYTES: usize = 128;

    /// Reads a real HTTP response while retaining a small, accounted buffer.
    #[derive(Debug)]
    struct HttpWaitStage {
        plan: EmptyExec,
        origin: std::net::SocketAddr,
        slow: bool,
    }

    impl fmt::Display for HttpWaitStage {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "HttpWaitStage")
        }
    }

    #[async_trait::async_trait]
    impl QueryStageExecutor for HttpWaitStage {
        async fn execute_query_stage(
            &self,
            _task_id: usize,
            context: Arc<TaskContext>,
        ) -> datafusion::error::Result<Vec<ShuffleWritePartition>> {
            use datafusion::execution::memory_pool::MemoryConsumer;
            use tokio::io::{AsyncReadExt, AsyncWriteExt};

            let buffer =
                MemoryConsumer::new("HTTP response").register(context.memory_pool());
            buffer.try_grow(HTTP_BUFFER_BYTES)?;
            let mut socket = tokio::net::TcpStream::connect(self.origin)
                .io_wait()
                .await?;
            let path = if self.slow { "slow" } else { "fast" };
            socket
                .write_all(format!("GET /{path} HTTP/1.0\r\n\r\n").as_bytes())
                .io_wait()
                .await?;
            let mut response = Vec::new();
            socket.read_to_end(&mut response).io_wait().await?;
            assert_eq!(response, b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok");
            Ok(Vec::new())
        }

        fn collect_plan_metrics(
            &self,
        ) -> Vec<datafusion::physical_plan::metrics::MetricsSet> {
            Vec::new()
        }

        fn plan(&self) -> &dyn ExecutionPlan {
            &self.plan
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_waits_beyond_twice_the_vcores_leave_capacity_for_another_task() {
        check_http_lending(false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_lending_with_task_pools_enforces_actual_aggregate_memory() {
        check_http_lending(true).await;
    }

    async fn check_http_lending(per_task_pools: bool) {
        use crate::executor_process::memory_pool_policy;
        use crate::runtime_cache::DefaultSessionRuntimeCache;
        use datafusion::execution::memory_pool::{
            GreedyMemoryPool, MemoryConsumer, MemoryPool,
        };
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::task::JoinSet;

        install_vcore_hook();
        const VCORES: usize = 2;
        const SLOW_TASKS: usize = 3 * VCORES;
        const MEMORY_LIMIT: usize = 1024 * 1024;
        const WITHIN: Duration = Duration::from_secs(5);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("HTTP origin");
        let origin = listener.local_addr().expect("origin address");
        let arrived = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&arrived);
        let (release, released) = tokio::sync::watch::channel(false);
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut released = released.clone();
                let count = Arc::clone(&count);
                connections.spawn(async move {
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(socket.read_u8().await.expect("request"));
                    }
                    if request.starts_with(b"GET /slow ") {
                        count.fetch_add(1, Ordering::SeqCst);
                        released.wait_for(|ready| *ready).await.expect("release");
                    }
                    socket
                        .write_all(b"HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\nok")
                        .await
                        .expect("response");
                });
            }
        });
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(MEMORY_LIMIT));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool))
            .build_arc()
            .expect("finite runtime");
        let base = Arc::clone(&runtime);
        let producer: ballista_core::RuntimeProducer =
            Arc::new(move |_| Ok(Arc::clone(&base)));
        let work_dir = tempfile::TempDir::new().expect("work dir");
        let mut executor = Executor::new_basic(
            ExecutorRegistration::default(),
            work_dir.path().to_str().expect("path"),
            Arc::clone(&producer),
            Arc::new(default_config_producer),
            VCORES,
        );
        if per_task_pools {
            executor = executor.with_session_runtime_cache(Some(Arc::new(
                DefaultSessionRuntimeCache::new(
                    producer,
                    memory_pool_policy(MEMORY_LIMIT as u64, VCORES).unwrap(),
                    4,
                ),
            )));
        }
        let executor = Arc::new(executor);
        let pressure_runtime = executor
            .produce_runtime_for_session(
                "pressure",
                &default_config_producer(),
                VCORES as u32,
            )
            .unwrap();
        let vcores = Arc::new(Semaphore::new(VCORES));
        let queued = Arc::new(AtomicUsize::new(0));
        let run = |task_id, slow| {
            let executor = Arc::clone(&executor);
            let runtime = executor
                .produce_runtime_for_session("http", &default_config_producer(), 1)
                .unwrap();
            let context =
                SessionContext::new_with_config_rt(default_config_producer(), runtime)
                    .task_ctx();
            let slot = slot(&vcores, &queued);
            let permit = VcorePermit::new(Arc::clone(&vcores), LEND);
            async move {
                let (_held, _, result) = execute_task(
                    &executor,
                    TaskKey {
                        task_id,
                        ..task_key()
                    },
                    Arc::new(HttpWaitStage {
                        plan: EmptyExec::new(Arc::new(Schema::empty())),
                        origin,
                        slow,
                    }),
                    context,
                    slot,
                    &permit,
                )
                .await;
                result
            }
        };
        let mut tasks = JoinSet::new();
        for task_id in 0..SLOW_TASKS {
            tasks.spawn(run(task_id, true));
        }
        let all_arrived =
            until(WITHIN, || arrived.load(Ordering::SeqCst) == SLOW_TASKS).await;
        let before_release = arrived.load(Ordering::SeqCst);
        let (over_budget, fast) = if all_arrived {
            // Exhaust the actual pool while the slow tasks retain their buffers.
            // A new task must fail its allocation, then leave capacity for a
            // subsequent task once memory is available again.
            let allocation = MemoryConsumer::new("remaining memory")
                .register(&pressure_runtime.memory_pool);
            allocation
                .try_grow(MEMORY_LIMIT - SLOW_TASKS * HTTP_BUFFER_BYTES)
                .unwrap();
            let over_budget = tokio::time::timeout(WITHIN, run(SLOW_TASKS, false)).await;
            drop(allocation);
            let fast = tokio::time::timeout(WITHIN, run(SLOW_TASKS + 1, false)).await;
            (Some(over_budget), Some(fast))
        } else {
            (None, None)
        };
        release.send(true).expect("release slow responses");
        while let Some(result) = tokio::time::timeout(WITHIN, tasks.join_next())
            .await
            .expect("slow tasks finish")
        {
            result.expect("task join").expect("HTTP task");
        }
        server.abort();
        assert!(
            all_arrived,
            "only {before_release}/{SLOW_TASKS} HTTP requests reached the origin with {VCORES} vcores"
        );
        let error = over_budget
            .expect("over-budget task attempted")
            .expect("over-budget task finishes")
            .expect_err("over-budget task must fail its allocation");
        assert!(matches!(
            error,
            BallistaError::DataFusionError(ref error)
                if matches!(error.as_ref(), datafusion::error::DataFusionError::ResourcesExhausted(_))
        ));
        fast.expect("fast task attempted")
            .expect("fast task runs before slow responses are released")
            .expect("fast HTTP task");
        assert_eq!(executor.active_task_count(), 0);
        assert_eq!(vcores.available_permits(), VCORES);
        assert_eq!(pool.reserved(), 0);
        let recovered =
            MemoryConsumer::new("recovered").register(&pressure_runtime.memory_pool);
        recovered
            .try_grow(MEMORY_LIMIT)
            .expect("all memory released");
    }

    #[tokio::test]
    async fn bound_task_waits_for_its_vcore_inside_the_task() {
        let vcores = Arc::new(Semaphore::new(1));
        let queued = Arc::new(AtomicUsize::new(0));
        let busy = Arc::clone(&vcores).acquire_owned().await.expect("permit");

        // Binding the task does not wait: it is counted as queued and waits
        // for the vcore in its own future.
        let permit = VcorePermit::new(Arc::clone(&vcores), LEND_AFTER);
        let waiting = tokio::spawn(slot(&vcores, &queued).acquire(permit));
        tokio::task::yield_now().await;
        assert_eq!(queued.load(Ordering::Acquire), 1);
        assert_eq!(free_slots(&vcores, queued.load(Ordering::Acquire)), 0);
        assert!(!waiting.is_finished());

        drop(busy);
        let held = waiting.await.expect("join").expect("slot");
        assert_eq!(queued.load(Ordering::Acquire), 0);
        assert_eq!(vcores.available_permits(), 0);
        drop(held);
        assert_eq!(vcores.available_permits(), 1);
    }

    #[tokio::test]
    async fn vcore_permit_is_acquired_before_the_task_runs_and_closed_after() {
        let vcores = Arc::new(Semaphore::new(1));
        let queued = Arc::new(AtomicUsize::new(0));
        let permit = VcorePermit::new(Arc::clone(&vcores), LEND_AFTER);
        let held = slot(&vcores, &queued)
            .acquire(Arc::clone(&permit))
            .await
            .expect("slot");
        assert!(permit.is_held());
        assert_eq!(vcores.available_permits(), 0);
        drop(held);
        assert!(!permit.is_held());
        assert_eq!(vcores.available_permits(), 1);
    }
}

#[cfg(test)]
mod permit_tests {
    use super::poll_loop;
    use crate::execution_engine::{ExecutionEngine, QueryStageExecutor};
    use crate::executor::Executor;
    use crate::health::ExecutorHealth;
    use crate::metrics::LoggingMetricsCollector;
    use crate::test_util::fresh_runtime_producer;
    use ballista_core::JobId;
    use ballista_core::registry::BallistaFunctionRegistry;
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::scheduler_grpc_client::SchedulerGrpcClient;
    use ballista_core::serde::protobuf::scheduler_grpc_server::{
        SchedulerGrpc, SchedulerGrpcServer,
    };
    use ballista_core::serde::protobuf::{
        CancelJobParams, CancelJobResult, CleanJobDataParams, CleanJobDataResult,
        CreateUpdateSessionParams, CreateUpdateSessionResult, ExecuteQueryParams,
        ExecuteQueryResult, ExecutorRegistration, ExecutorStoppedParams,
        ExecutorStoppedResult, GetCatalogParams, GetCatalogResult, GetJobMetricsParams,
        GetJobMetricsResult, GetJobStatusParams, GetJobStatusResult,
        GetRemoteFunctionsParams, GetRemoteFunctionsResult, HeartBeatParams,
        HeartBeatResult, PollWorkParams, PollWorkResult, RegisterExecutorParams,
        RegisterExecutorResult, RemoveSessionParams, RemoveSessionResult,
        ShuffleWritePartition, TaskDefinition, UpdateTaskStatusParams,
        UpdateTaskStatusResult,
    };
    use ballista_core::serde::scheduler::ExecutorSpecification;
    use ballista_core::utils::default_config_producer;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::error::Result;
    use datafusion::execution::context::TaskContext;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::metrics::MetricsSet;
    use datafusion::prelude::SessionConfig;
    use datafusion_proto::bytes::physical_plan_to_bytes;
    use parking_lot::Mutex;
    use std::fmt::{self, Display};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{Notify, Semaphore};
    use tonic::codegen::BoxStream;
    use tonic::{Request, Response, Status};

    /// Vcores of the executor under test.
    const VCORES: usize = 8;

    /// How long to wait for something the test expects to happen. Only
    /// reached when it doesn't.
    const TIMEOUT: Duration = Duration::from_secs(10);

    /// Execution engine whose tasks announce that they started and then run
    /// until released, so a test can look at the executor mid-task. It is its
    /// own query stage: the tasks it creates share its two signals.
    #[derive(Clone, Debug)]
    struct BlockingEngine {
        started: Arc<Notify>,
        release: Arc<Notify>,
        plan: EmptyExec,
    }

    impl Default for BlockingEngine {
        fn default() -> Self {
            Self {
                started: Arc::default(),
                release: Arc::default(),
                plan: EmptyExec::new(Arc::new(Schema::empty())),
            }
        }
    }

    impl ExecutionEngine for BlockingEngine {
        fn create_query_stage_exec(
            &self,
            _job_id: JobId,
            _stage_id: usize,
            _task_id: usize,
            _global_output_partition_ids: Vec<usize>,
            _plan: Arc<dyn ExecutionPlan>,
            _work_dir: &str,
            _config: &SessionConfig,
        ) -> Result<Arc<dyn QueryStageExecutor>> {
            Ok(Arc::new(self.clone()))
        }
    }

    impl Display for BlockingEngine {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "BlockingEngine")
        }
    }

    #[async_trait::async_trait]
    impl QueryStageExecutor for BlockingEngine {
        async fn execute_query_stage(
            &self,
            _task_id: usize,
            _context: Arc<TaskContext>,
        ) -> Result<Vec<ShuffleWritePartition>> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(vec![])
        }

        fn collect_plan_metrics(&self) -> Vec<MetricsSet> {
            vec![]
        }

        fn plan(&self) -> &dyn ExecutionPlan {
            &self.plan
        }
    }

    type GrpcResult<T> = std::result::Result<Response<T>, Status>;

    fn not_called<T>() -> GrpcResult<T> {
        Err(Status::unimplemented("not called by the poll loop"))
    }

    /// A scheduler that hands out one task on the first poll and nothing after.
    struct MockScheduler {
        task: Mutex<Option<TaskDefinition>>,
    }

    #[tonic::async_trait]
    impl SchedulerGrpc for MockScheduler {
        type ExecuteQueryPushStream = BoxStream<GetJobStatusResult>;

        async fn poll_work(
            &self,
            _: Request<PollWorkParams>,
        ) -> GrpcResult<PollWorkResult> {
            Ok(Response::new(PollWorkResult {
                tasks: self.task.lock().take().into_iter().collect(),
                jobs_to_clean: vec![],
            }))
        }

        async fn register_executor(
            &self,
            _: Request<RegisterExecutorParams>,
        ) -> GrpcResult<RegisterExecutorResult> {
            not_called()
        }

        async fn heart_beat_from_executor(
            &self,
            _: Request<HeartBeatParams>,
        ) -> GrpcResult<HeartBeatResult> {
            not_called()
        }

        async fn update_task_status(
            &self,
            _: Request<UpdateTaskStatusParams>,
        ) -> GrpcResult<UpdateTaskStatusResult> {
            not_called()
        }

        async fn create_update_session(
            &self,
            _: Request<CreateUpdateSessionParams>,
        ) -> GrpcResult<CreateUpdateSessionResult> {
            not_called()
        }

        async fn remove_session(
            &self,
            _: Request<RemoveSessionParams>,
        ) -> GrpcResult<RemoveSessionResult> {
            not_called()
        }

        async fn execute_query_push(
            &self,
            _: Request<ExecuteQueryParams>,
        ) -> GrpcResult<Self::ExecuteQueryPushStream> {
            not_called()
        }

        async fn execute_query(
            &self,
            _: Request<ExecuteQueryParams>,
        ) -> GrpcResult<ExecuteQueryResult> {
            not_called()
        }

        async fn get_job_status(
            &self,
            _: Request<GetJobStatusParams>,
        ) -> GrpcResult<GetJobStatusResult> {
            not_called()
        }

        async fn get_job_metrics(
            &self,
            _: Request<GetJobMetricsParams>,
        ) -> GrpcResult<GetJobMetricsResult> {
            not_called()
        }

        async fn get_catalog(
            &self,
            _: Request<GetCatalogParams>,
        ) -> GrpcResult<GetCatalogResult> {
            not_called()
        }

        async fn get_remote_functions(
            &self,
            _: Request<GetRemoteFunctionsParams>,
        ) -> GrpcResult<GetRemoteFunctionsResult> {
            not_called()
        }

        async fn executor_stopped(
            &self,
            _: Request<ExecutorStoppedParams>,
        ) -> GrpcResult<ExecutorStoppedResult> {
            not_called()
        }

        async fn cancel_job(
            &self,
            _: Request<CancelJobParams>,
        ) -> GrpcResult<CancelJobResult> {
            not_called()
        }

        async fn clean_job_data(
            &self,
            _: Request<CleanJobDataParams>,
        ) -> GrpcResult<CleanJobDataResult> {
            not_called()
        }
    }

    /// A task the scheduler charged `vcores_consumed` vcores for, with a plan
    /// the executor can decode.
    fn task_definition(vcores_consumed: u32) -> TaskDefinition {
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
        TaskDefinition {
            plan: physical_plan_to_bytes(plan)
                .expect("encoding the plan")
                .to_vec(),
            vcores_consumed,
            ..Default::default()
        }
    }

    /// Runs the poll loop of an idle `VCORES`-vcore executor against a scheduler
    /// that hands it one task charged `vcores_consumed` vcores, and asserts that
    /// `expected_free` vcores were free while that task ran. Also checks that
    /// the task gives them all back once it finishes.
    async fn assert_free_vcores_while_task_runs(
        vcores_consumed: usize,
        expected_free: usize,
    ) {
        let engine = BlockingEngine::default();
        let executor = Arc::new(Executor::new(
            ExecutorRegistration {
                id: "executor".to_string(),
                specification: Some(
                    ExecutorSpecification::default()
                        .with_vcores(VCORES as u32)
                        .into(),
                ),
                ..Default::default()
            },
            "",
            fresh_runtime_producer(),
            Arc::new(default_config_producer),
            Arc::new(BallistaFunctionRegistry::default()),
            Arc::new(LoggingMetricsCollector::default()),
            VCORES,
            Some(Arc::new(engine.clone())),
        ));

        let scheduler =
            SchedulerGrpcClient::new(SchedulerGrpcServer::new(MockScheduler {
                task: Mutex::new(Some(task_definition(vcores_consumed as u32))),
            }));
        let free_vcores = Arc::new(Semaphore::new(VCORES));
        crate::test_util::register_lasting_transport_runtime();
        let handle = tokio::spawn(poll_loop(
            scheduler,
            executor,
            BallistaCodec::default(),
            None,
            None,
            Some(free_vcores.clone()),
            ExecutorHealth::new(),
        ));

        tokio::time::timeout(TIMEOUT, engine.started.notified())
            .await
            .expect("the task never started; the poll loop is stuck acquiring vcores");
        let free_while_running = free_vcores.available_permits();

        engine.release.notify_one();
        // All the vcores can be taken at once only after the task gives its own back.
        let _all_back =
            tokio::time::timeout(TIMEOUT, free_vcores.acquire_many(VCORES as u32))
                .await
                .expect("the finished task never gave its vcores back")
                .unwrap();

        handle.abort();
        assert_eq!(
            free_while_running, expected_free,
            "vcores free while a task charged {vcores_consumed} runs on {VCORES} vcores"
        );
    }

    #[tokio::test]
    async fn multi_partition_task_holds_a_permit_per_partition() {
        // The scheduler fills an idle executor's free vcores with a single task.
        // If that task held one permit, the executor would report the rest as
        // free and be handed more work than it has vcores for.
        assert_free_vcores_while_task_runs(VCORES, 0).await;
        assert_free_vcores_while_task_runs(3, VCORES - 3).await;
    }

    #[tokio::test]
    async fn task_holds_at_least_one_permit() {
        // A collapse stage is charged one vcore however many partitions it packs,
        // and a scheduler that predates `vcores_consumed` sends 0.
        assert_free_vcores_while_task_runs(1, VCORES - 1).await;
        assert_free_vcores_while_task_runs(0, VCORES - 1).await;
    }

    #[tokio::test]
    async fn task_never_waits_for_more_permits_than_the_executor_has() {
        // Waiting for permits that don't exist would stall the loop for good,
        // and with it the executor's heartbeat.
        assert_free_vcores_while_task_runs(10 * VCORES, 0).await;
    }
}
