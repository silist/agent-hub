use crate::config::WorkerConfig;
use agent_protocol::{DeployFinishedPayload, DispatchDeployPayload};
use std::process::Command;

pub fn execute_whitelisted_deploy(
    cfg: &WorkerConfig,
    req: &DispatchDeployPayload,
) -> DeployFinishedPayload {
    let Some(target_cfg) = cfg.deploy_targets.get(&req.target) else {
        return DeployFinishedPayload {
            run_id: req.run_id.clone(),
            task_id: req.task_id.clone(),
            target: req.target.clone(),
            status: "failed".to_string(),
            exit_code: 1,
            health_ok: false,
            log_tail: Some(format!("Deploy target '{}' is not in whitelist.", req.target)),
        };
    };

    if target_cfg.repo != req.repo {
        return DeployFinishedPayload {
            run_id: req.run_id.clone(),
            task_id: req.task_id.clone(),
            target: req.target.clone(),
            status: "failed".to_string(),
            exit_code: 1,
            health_ok: false,
            log_tail: Some(format!(
                "Repo mismatch: target '{}' is bound to '{}', got '{}'.",
                req.target, target_cfg.repo, req.repo
            )),
        };
    }

    // Strict branch name validation to avoid shell injection
    if !req
        .branch
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '-' | '_' | '.'))
    {
        return DeployFinishedPayload {
            run_id: req.run_id.clone(),
            task_id: req.task_id.clone(),
            target: req.target.clone(),
            status: "failed".to_string(),
            exit_code: 1,
            health_ok: false,
            log_tail: Some("Invalid branch name characters.".to_string()),
        };
    }

    let cmd = target_cfg.deploy_cmd.replace("{{branch}}", &req.branch);
    let deploy_out = Command::new("bash")
        .args(["-lc", &cmd])
        .current_dir(&target_cfg.deploy_dir)
        .output();

    let mut logs = String::new();
    let exit_code = match deploy_out {
        Ok(o) => {
            logs.push_str(&String::from_utf8_lossy(&o.stdout));
            logs.push_str(&String::from_utf8_lossy(&o.stderr));
            o.status.code().unwrap_or(1)
        }
        Err(e) => {
            logs.push_str(&format!("Failed to run deploy_cmd: {e}"));
            1
        }
    };

    let health_ok = if exit_code == 0 {
        if let Some(ref hcmd) = target_cfg.health_cmd {
            match Command::new("bash")
                .args(["-lc", hcmd])
                .current_dir(&target_cfg.deploy_dir)
                .output()
            {
                Ok(ho) => {
                    logs.push_str("\n--- health_cmd ---\n");
                    logs.push_str(&String::from_utf8_lossy(&ho.stdout));
                    logs.push_str(&String::from_utf8_lossy(&ho.stderr));
                    ho.status.success()
                }
                Err(e) => {
                    logs.push_str(&format!("\nhealth_cmd error: {e}"));
                    false
                }
            }
        } else {
            true
        }
    } else {
        false
    };

    let status = if exit_code == 0 && health_ok {
        "succeeded".to_string()
    } else {
        "failed".to_string()
    };

    DeployFinishedPayload {
        run_id: req.run_id.clone(),
        task_id: req.task_id.clone(),
        target: req.target.clone(),
        status,
        exit_code,
        health_ok,
        log_tail: Some(logs),
    }
}
