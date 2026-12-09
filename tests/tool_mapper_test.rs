use serde_json::{Value, json};
use today_codex_gateway::bridge::{
    NormalizedTool, ToolChoiceSpec, ToolKind, ToolReference,
    tool_mapper::{DESCRIPTION_PREFIX, ToolMapError, ToolMapper, clean_schema},
};

fn tool(name: &str, kind: ToolKind, parameters: Value) -> NormalizedTool {
    NormalizedTool {
        name: name.into(),
        namespace: None,
        kind,
        description: format!("Tool {name}"),
        parameters,
        format: None,
    }
}

#[test]
fn oversized_catalog_retains_workspace_essentials() {
    let names = [
        "apply_patch",
        "exec_command",
        "shell",
        "shell_command",
        "write_stdin",
    ];
    let mut tools: Vec<_> = names
        .into_iter()
        .map(|name| tool(name, ToolKind::Function, json!({})))
        .collect();
    tools.extend(
        (0..300).map(|index| tool(&format!("tool_{index:03}"), ToolKind::Function, json!({}))),
    );
    let mapper = ToolMapper::new(&tools, &ToolChoiceSpec::Auto, false).unwrap();
    assert_eq!(mapper.tools.len(), 256);
    assert_eq!(mapper.omitted_tools, 49);
    for name in names {
        assert!(
            mapper
                .tools
                .iter()
                .any(|tool| { tool.capability_id == mapper.capability_id(name).unwrap() })
        );
    }
}

#[test]
fn schema_is_cleaned_without_renaming_declared_properties() {
    let schema = json!({
        "$schema": "external", "$id": "external", "type": "array",
        "properties": {"$schema": {"type": "string"}, "config": {"$id": "another", "type": "object"}},
        "required": ["config"]
    });
    let cleaned = clean_schema(&schema);
    assert_eq!(cleaned["type"], "object");
    assert!(cleaned.get("$schema").is_none());
    assert!(cleaned.get("$id").is_none());
    assert_eq!(cleaned["properties"]["$schema"]["type"], "string");
    assert!(cleaned["properties"]["config"].get("$id").is_none());
    assert_eq!(
        clean_schema(&Value::Null),
        json!({"type": "object", "properties": {}})
    );
    let deep = (0..80).fold(
        json!({"const": "too deep"}),
        |schema, _| json!({"items": schema}),
    );
    assert!(!clean_schema(&deep).to_string().contains("too deep"));
}

#[test]
fn catalog_hash_and_collision_mapping_are_stable() {
    let first = tool(
        "a/b",
        ToolKind::Function,
        json!({"properties": {"x": {"type": "string"}, "y": {"type": "number"}}}),
    );
    let second = tool("a?b", ToolKind::Function, json!({}));
    let a = ToolMapper::new(
        &[first.clone(), second.clone()],
        &ToolChoiceSpec::Auto,
        false,
    )
    .unwrap();
    let b = ToolMapper::new(&[second, first], &ToolChoiceSpec::Auto, false).unwrap();
    assert_eq!(a.tools_hash, b.tools_hash);
    let one = a.capability_id("a/b").unwrap();
    let two = a.capability_id("a?b").unwrap();
    assert!(one.starts_with("codex__"));
    assert_ne!(one, two);
    assert_eq!(
        a.tool_call("call-a", one, json!({"x": "input"}))
            .unwrap()
            .name,
        "a/b"
    );
    assert_eq!(a.tool_call("call-b", two, json!({})).unwrap().name, "a?b");
    assert!(
        a.tools
            .iter()
            .all(|tool| tool.description.starts_with(DESCRIPTION_PREFIX))
    );
}

#[test]
fn allowed_tool_choice_preserves_kind_when_names_overlap_with_builtins() {
    let function = tool("web_search", ToolKind::Function, json!({}));
    let builtin = tool("web_search", ToolKind::WebSearch, Value::Null);

    let function_only = ToolMapper::new(
        &[function.clone(), builtin.clone()],
        &ToolChoiceSpec::Allowed {
            tools: vec![ToolReference {
                kind: ToolKind::Function,
                namespace: None,
                name: "web_search".into(),
            }],
            required: false,
        },
        true,
    )
    .unwrap();
    assert_eq!(function_only.tools.len(), 1);
    assert_eq!(function_only.tools[0].capability_id, "codex__web_search");
    assert!(!function_only.allow_cloud_web_search);

    let builtin_only = ToolMapper::new(
        &[function, builtin],
        &ToolChoiceSpec::Allowed {
            tools: vec![ToolReference {
                kind: ToolKind::WebSearch,
                namespace: None,
                name: "web_search".into(),
            }],
            required: false,
        },
        true,
    )
    .unwrap();
    assert!(builtin_only.tools.is_empty());
    assert!(builtin_only.allow_cloud_web_search);
}

#[test]
fn custom_patch_round_trips_byte_for_byte() {
    let mut patch = tool("apply_patch", ToolKind::Custom, Value::Null);
    patch.format = Some(json!({"type": "grammar", "definition": "start: PATCH"}));
    let mapper = ToolMapper::new(&[patch], &ToolChoiceSpec::Auto, false).unwrap();
    let schema = &mapper.tools[0].input_schema;
    assert_eq!(schema["required"], json!(["input"]));
    assert_eq!(schema["properties"]["input"]["type"], "string");
    assert!(
        schema["properties"]["input"]["description"]
            .as_str()
            .unwrap()
            .contains("start: PATCH")
    );
    let input = "*** Begin Patch\r\n+中文 \"literal\"\n*** End Patch\n";
    let item = mapper
        .tool_call("patch-id", "codex__apply_patch", json!({"input": input}))
        .unwrap();
    assert_eq!(item.kind, ToolKind::Custom);
    assert_eq!(item.arguments, input);
    assert!(matches!(
        mapper.tool_call("patch-id", "codex__apply_patch", json!({"input": 9})),
        Err(ToolMapError::InvalidArguments),
    ));
}

#[test]
fn tool_choice_local_shell_and_cloud_search_follow_policy() {
    let tools = [
        tool("local_shell", ToolKind::LocalShell, Value::Null),
        tool("web_search", ToolKind::WebSearch, Value::Null),
        tool("function", ToolKind::Function, Value::Null),
    ];
    let auto = ToolMapper::new(&tools, &ToolChoiceSpec::Auto, false).unwrap();
    assert_eq!(auto.tools.len(), 2);
    assert!(!auto.allow_cloud_web_search);
    let none = ToolMapper::new(&tools, &ToolChoiceSpec::None, true).unwrap();
    assert!(none.tools.is_empty() && !none.allow_cloud_web_search);
    let shell = ToolMapper::new(
        &tools,
        &ToolChoiceSpec::Named(ToolReference {
            kind: ToolKind::LocalShell,
            namespace: None,
            name: "local_shell".into(),
        }),
        false,
    )
    .unwrap();
    assert_eq!(
        shell.tools[0].input_schema["properties"]["command"]["items"]["type"],
        "string"
    );
    let cloud = ToolMapper::new(
        &tools,
        &ToolChoiceSpec::Named(ToolReference {
            kind: ToolKind::WebSearch,
            namespace: None,
            name: "web_search".into(),
        }),
        true,
    )
    .unwrap();
    assert!(cloud.tools.is_empty() && cloud.allow_cloud_web_search);
    let required = ToolMapper::new(&tools, &ToolChoiceSpec::Required, false).unwrap();
    assert_eq!(required.tools_hash, auto.tools_hash);
    assert!(matches!(
        ToolMapper::new(
            &tools,
            &ToolChoiceSpec::Named(ToolReference {
                kind: ToolKind::Function,
                namespace: None,
                name: "unknown".into(),
            }),
            true,
        ),
        Err(ToolMapError::UnknownTool),
    ));
}
