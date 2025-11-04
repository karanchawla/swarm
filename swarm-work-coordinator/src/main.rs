use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::{transport::Server, Request, Response, Status};
use swarm_proto::swarm::{WorkerStatus, WorkerAction, TaskAttemptId};
use swarm_proto::swarm::work_coordinator_server::{WorkCoordinator, WorkCoordinatorServer};
use swarm_proto::swarm::worker_action;

#[derive(Debug)]
pub struct WorkCoordinatorService {
    // Track if we've already assigned the task
    task_assigned: Arc<Mutex<bool>>,
}

impl Default for WorkCoordinatorService {
    fn default() -> Self {
        Self {
            task_assigned: Arc::new(Mutex::new(false)),
        }
    }
}

#[tonic::async_trait]
impl WorkCoordinator for WorkCoordinatorService {
    async fn get_worker_action(
        &self,
        request: Request<WorkerStatus>,
    ) -> Result<Response<WorkerAction>, Status> {
        let status = request.get_ref();

        // Print worker status for debugging
        if let Some(worker_id) = &status.worker_id {
            println!("Worker {}.{} status: {:?}",
                worker_id.pool_idx,
                worker_id.worker_idx,
                status.state);
        }

        // Simple state machine: assign task once, then exit
        let action = match &status.state {
            Some(swarm_proto::swarm::worker_status::State::Idle(_)) => {
                let mut assigned = self.task_assigned.lock().await;
                if !*assigned {
                    *assigned = true;
                    println!("Assigning hardcoded task to worker");

                    // Send a simple task: echo command
                    WorkerAction {
                        action: Some(worker_action::Action::StartTask(
                            worker_action::StartTask {
                                task_attempt_id: Some(TaskAttemptId {
                                    stage_idx: 0,
                                    task_idx: 0,
                                    attempt_idx: 0,
                                }),
                                command: vec!["echo".to_string(), "Hello from SWARM!".to_string()],
                                timeout_ms: 5000, // 5 second timeout
                            }
                        )),
                    }
                } else {
                    // No more work, tell worker to exit
                    WorkerAction {
                        action: Some(worker_action::Action::Exit(worker_action::Exit {})),
                    }
                }
            }
            Some(swarm_proto::swarm::worker_status::State::Running(_)) => {
                // Worker is running, no action needed (long-poll would wait here)
                WorkerAction { action: None }
            }
            Some(swarm_proto::swarm::worker_status::State::Finished(finished)) => {
                // Worker finished, print results and tell it to exit
                if let Some(result) = &finished.result {
                    println!("Task finished with exit code: {}, status: {:?}",
                        result.exit_code, result.status);
                    if !result.error_message.is_empty() {
                        println!("Error: {}", result.error_message);
                    }
                }

                WorkerAction {
                    action: Some(worker_action::Action::Exit(worker_action::Exit {})),
                }
            }
            None => {
                WorkerAction { action: None }
            }
        };

        Ok(Response::new(action))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "0.0.0.0:50051".parse()?;
    let coordinator = WorkCoordinatorService::default();

    println!("WorkCoordinator listening on {}", addr);

    Server::builder()
        .add_service(WorkCoordinatorServer::new(coordinator))
        .serve(addr)
        .await?;

    Ok(())
}
