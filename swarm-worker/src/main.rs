use std::process::Command;
use swarm_proto::swarm::{
    WorkerId, WorkerStatus, TaskAttemptId, TaskResult, ExitStatus,
    work_coordinator_client::WorkCoordinatorClient,
    worker_status, worker_action,
};

/// Worker's internal state
#[derive(Debug)]
enum WorkerState {
    Idle,
    Running {
        task_attempt_id: TaskAttemptId,
    },
    Finished {
        task_attempt_id: TaskAttemptId,
        result: TaskResult,
    },
}

/// Build WorkerStatus message from current state
fn build_worker_status(worker_id: &WorkerId, state: &WorkerState) -> WorkerStatus {
    let proto_state = match state {
        WorkerState::Idle => {
            worker_status::State::Idle(worker_status::Idle {})
        }
        WorkerState::Running { task_attempt_id } => {
            worker_status::State::Running(worker_status::Running {
                task_attempt_id: Some(task_attempt_id.clone()),
            })
        }
        WorkerState::Finished { task_attempt_id, result } => {
            worker_status::State::Finished(worker_status::Finished {
                task_attempt_id: Some(task_attempt_id.clone()),
                result: Some(result.clone()),
            })
        }
    };

    WorkerStatus {
        worker_id: Some(worker_id.clone()),
        state: Some(proto_state),
    }
}

/// Execute a task command and return the result
fn execute_task(task: worker_action::StartTask) -> TaskResult {
    println!("Executing task: {:?}", task.command);

    if task.command.is_empty() {
        return TaskResult {
            status: ExitStatus::Failed as i32,
            exit_code: -1,
            error_message: "No command provided".to_string(),
        };
    }

    // Execute the command
    let command_result = Command::new(&task.command[0])
        .args(&task.command[1..])
        .output();

    match command_result {
        Ok(output) => {
            let exit_code = output.status.code().unwrap_or(-1);
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);

            println!("Task output: {}", stdout);
            if !stderr.is_empty() {
                eprintln!("Task stderr: {}", stderr);
            }

            let status = if output.status.success() {
                ExitStatus::Success
            } else {
                ExitStatus::Failed
            };

            TaskResult {
                status: status as i32,
                exit_code,
                error_message: if status == ExitStatus::Success {
                    String::new()
                } else {
                    stderr.to_string()
                },
            }
        }
        Err(e) => {
            eprintln!("Failed to execute command: {}", e);
            TaskResult {
                status: ExitStatus::Failed as i32,
                exit_code: -1,
                error_message: format!("Failed to spawn process: {}", e),
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Connect to work coordinator
    let mut client = WorkCoordinatorClient::connect("http://127.0.0.1:50051").await?;

    // Initialize worker identity
    let worker_id = WorkerId {
        pool_idx: 0,
        worker_idx: 0,
        process_id: "worker-001".to_string(),
    };

    println!("Worker {}.{} starting up", worker_id.pool_idx, worker_id.worker_idx);

    // Initial state
    let mut state = WorkerState::Idle;

    // Main worker loop
    loop {
        // Build status message from current state
        let status = build_worker_status(&worker_id, &state);
        println!("Reporting state: {:?}", state);

        // Call server to get next action
        let response = client.get_worker_action(status).await?;
        let action = response.into_inner();

        // Process the action
        match action.action {
            Some(worker_action::Action::StartTask(task)) => {
                println!("Received StartTask action");

                // Update state to Running
                state = WorkerState::Running {
                    task_attempt_id: task.task_attempt_id.clone().unwrap(),
                };

                // Execute the task
                let result = execute_task(task.clone());

                // Update state to Finished
                state = WorkerState::Finished {
                    task_attempt_id: task.task_attempt_id.unwrap(),
                    result,
                };
            }
            Some(worker_action::Action::Stop(stop)) => {
                println!("Received Stop action (grace period: {}ms)", stop.grace_period_ms);
                // For now, just acknowledge - we'd handle graceful shutdown here
            }
            Some(worker_action::Action::ResetWorker(_)) => {
                println!("Received ResetWorker action");
                state = WorkerState::Idle;
            }
            Some(worker_action::Action::Exit(_)) => {
                println!("Received Exit action - shutting down");
                break;
            }
            None => {
                println!("Received empty action");
                // No action needed, continue loop
            }
        }
    }

    println!("Worker shutdown complete");
    Ok(())
}