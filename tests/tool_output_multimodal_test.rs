mod common;

use base64::{Engine, engine::general_purpose::STANDARD};
use common::{gateway::Gateway, mock_today_server::Scenario};
use serde_json::{Value, json};

const PATH: &str = "/v1/responses";
const RED: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC";
const GREEN: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNg+M8AAAICAQB7CYF4AAAAAElFTkSuQmCC";

fn tools() -> Value {
    json!([
        {
            "type": "function",
            "name": "exec_command",
            "description": "Run a command",
            "parameters": {"type": "object"}
        },
        {
            "type": "custom",
            "name": "apply_patch",
            "description": "Apply a patch",
            "format": {"type": "text"}
        }
    ])
}

fn output_parts(label: &str, png: &str) -> Value {
    json!([
        {"type": "input_text", "text": format!("{label} before")},
        {
            "type": "input_image",
            "image_url": format!("data:image/png;base64,{png}")
        },
        {"type": "input_text", "text": format!("{label} after")}
    ])
}

fn assert_order(prompt: &str, before: &str, image: &str, after: &str) {
    let before = prompt
        .find(before)
        .unwrap_or_else(|| panic!("missing {before:?}: {prompt}"));
    let image = prompt
        .rfind(image)
        .unwrap_or_else(|| panic!("missing {image:?}: {prompt}"));
    let after = prompt
        .find(after)
        .unwrap_or_else(|| panic!("missing {after:?}: {prompt}"));
    assert!(
        before < image && image < after,
        "expected {before:?} < {image:?} < {after:?} in {prompt:?}"
    );
}

#[tokio::test]
async fn parallel_mixed_tool_outputs_keep_image_order_and_call_association() {
    let gateway = Gateway::start(Scenario::ToolLoop).await;
    let first: Value = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "input": "Inspect two things",
                "tools": tools(),
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    let calls = first["output"].as_array().unwrap();
    let function_call = calls
        .iter()
        .find(|item| item["type"] == "function_call")
        .unwrap();
    let custom_call = calls
        .iter()
        .find(|item| item["type"] == "custom_tool_call")
        .unwrap();

    // Submit the outputs in reverse call order to ensure each image stays with
    // its call_id rather than following an unrelated message-list position.
    let resumed: Value = gateway
        .post(
            PATH,
            json!({
                "model": "glm-5.3",
                "previous_response_id": first["id"],
                "tools": tools(),
                "input": [
                    {
                        "type": "custom_tool_call_output",
                        "call_id": custom_call["call_id"],
                        "output": output_parts("PATCH_RESULT", GREEN)
                    },
                    {
                        "type": "function_call_output",
                        "call_id": function_call["call_id"],
                        "output": output_parts("SHELL_RESULT", RED)
                    }
                ],
                "stream": false
            }),
        )
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(resumed["status"], "completed");

    let audit = gateway.mock.audit();
    assert_eq!(
        audit.requests.len(),
        2,
        "image outputs must rebuild the task"
    );
    let prompt = audit.requests[1].payload["body"]["parts"][0]["text"]
        .as_str()
        .unwrap();
    assert_order(
        prompt,
        "SHELL_RESULT before",
        "[Image 1]",
        "SHELL_RESULT after",
    );
    assert_order(
        prompt,
        "PATCH_RESULT before",
        "[Image 2]",
        "PATCH_RESULT after",
    );
    assert!(prompt.contains(&format!(
        "exec_command ({})",
        function_call["call_id"].as_str().unwrap()
    )));
    assert!(prompt.contains(&format!(
        "apply_patch ({})",
        custom_call["call_id"].as_str().unwrap()
    )));
    assert_eq!(audit.uploads.len(), 2);
    assert_eq!(
        audit.uploads[0].bytes.as_ref(),
        STANDARD.decode(RED).unwrap()
    );
    assert_eq!(
        audit.uploads[1].bytes.as_ref(),
        STANDARD.decode(GREEN).unwrap()
    );
    gateway.server.shutdown().await.unwrap();
}
