use std::sync::Arc;

use anyhow::Result;
use harmony_luau as luau;

use crate::plugins::executor::PluginExecutor;

fn manifest(id: &str, scopes: &[&str]) -> harmony_core::plugin::PluginManifest {
    harmony_core::plugin::PluginManifest {
        schema_version: 1,
        id: id.to_string(),
        name: format!("{id} Plugin"),
        version: semver::Version::new(1, 0, 0),
        host_requirement: semver::VersionReq::STAR,
        description: "Test manifest".to_string(),
        entrypoint: Some("init.luau".to_string()),
        scopes: scopes.iter().map(|scope| scope.to_string()).collect(),
        scope_reasons: Default::default(),
        scope_grants: Default::default(),
        dependencies: Default::default(),
    }
}

fn server_info() -> crate::plugins::server::ServerInfo {
    crate::plugins::server::ServerInfo {
        id: "settings-test".to_string(),
        name: "Lyra".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        commit_hash: "test".to_string(),
        port: 0,
        tls: false,
        published_url: None,
        setup: crate::services::setup::Status {
            account_required: true,
            setup_code_required: false,
            plugin_selection_required: true,
        },
    }
}

#[test]
fn declare_settings_registers_global_and_user_schemas() -> Result<()> {
    let _guard = futures::executor::block_on(crate::services::testing::runtime_test_lock());
    crate::plugins::testing::init_default_test_state()?;
    let mut db = lyra_db::test_db::new_test_db()?;
    let user = lyra_db::fixtures::test_user("settings-test")?;
    let user_public_id = user.id.clone();
    lyra_db::users::create(&mut db, &user)?;
    let db = lyra_db::DbAsync::new(db);

    let runtime = PluginExecutor::with_database(
        Arc::from(vec![manifest("demo", &["lyra.plugins"])]),
        server_info(),
        db,
    )?;
    runtime.run_plugin_source(
        "demo",
        "init.luau",
        format!(
            r#"
                local plugins = require("@lyra/plugins")

                executor_config = plugins.declare_settings({{
                    {{
                        id = "connection",
                        label = "Connection",
                        fields = {{
                            {{ kind = "string", key = "token", label = "Token", default = "global-token" }},
                            {{ kind = "bool", key = "enabled", label = "Enabled", default = true }},
                            {{
                                kind = "choice",
                                key = "mode",
                                label = "Mode",
                                default = "fast",
                                options = {{
                                    {{ value = "fast", label = "Fast" }},
                                    {{ value = "safe", label = "Safe" }},
                                }},
                            }},
                        }},
                    }},
                }})

                local user_settings = plugins.declare_user_settings({{
                    {{
                        id = "authentication",
                        label = "Authentication",
                        fields = {{
                            {{ kind = "string", key = "token", label = "API Token", default = "user-token" }},
                        }},
                    }},
                }})
                executor_user_config = user_settings:get({user_public_id:?})
            "#,
        )
        .into_bytes(),
    )?;

    let values = runtime.eval_plugin_source(
        "demo",
        "check.luau",
        &br#"
            return executor_config.token,
                executor_config.enabled,
                executor_config.mode,
                executor_user_config.token
        "#[..],
    )?;
    assert_eq!(
        values,
        vec![
            luau::Value::String(b"global-token".to_vec()),
            luau::Value::Boolean(true),
            luau::Value::String(b"fast".to_vec()),
            luau::Value::String(b"user-token".to_vec()),
        ]
    );

    let registry = futures::executor::block_on(super::settings_registry().read_owned());
    assert!(
        registry
            .get_schema("demo", super::SettingsScope::Global)
            .is_some()
    );
    assert!(
        registry
            .get_schema("demo", super::SettingsScope::User)
            .is_some()
    );
    Ok(())
}
