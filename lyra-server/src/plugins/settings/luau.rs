// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::services::plugin_scope::PluginId;
use std::collections::{
    HashMap,
    HashSet,
};

use harmony_core::UserDataBinding;
use harmony_luau as luau;

use super::{
    ChoiceOption,
    FieldDefinition,
    FieldGroupDefinition,
    FieldProps,
    Schema,
    SettingsScope,
    descriptors::SettingsConfig,
};
use crate::services::settings::plugins as plugin_settings_service;
use lyra_db::DbAsync;

#[harmony_macros::userdata(name = "UserSettingsAccessor")]
#[derive(Clone)]
pub(crate) struct UserSettingsAccessor {
    db: Option<DbAsync>,
    plugin_id: PluginId,
    schema: Schema,
}

#[harmony_macros::userdata_methods]
impl UserSettingsAccessor {
    #[harmony(
        description = "Returns validated settings for the user with this public id.",
        returns(SettingsConfig)
    )]
    fn get(
        &self,
        context: &luau::CallContext,
        user_id: String,
    ) -> luau::runtime::Result<luau::ScheduledFuture> {
        let caller = current_plugin_id(context)?;
        if caller != self.plugin_id {
            return Err(luau::Error::Runtime(format!(
                "user settings accessor for plugin '{}' must be used by the owning plugin",
                self.plugin_id
            )));
        }
        let accessor = self.clone();
        Ok(luau::ScheduledFuture::new(async move {
            let stored = load_user_stored_values(
                accessor.db.as_ref(),
                &user_id,
                &accessor.plugin_id,
                &accessor.schema,
            )
            .await?;
            build_config_table(&accessor.schema.groups, &stored)
        }))
    }
}

async fn load_stored_values(
    db: Option<&DbAsync>,
    plugin_id: &PluginId,
) -> luau::runtime::Result<HashMap<String, serde_json::Value>> {
    let Some(db) = db else {
        return Ok(HashMap::new());
    };
    db.read(|db| {
        plugin_settings_service::load_stored_values(db, plugin_id.as_str())
            .map_err(crate::plugins::runtime_error)
    })
}

async fn load_user_stored_values(
    db: Option<&DbAsync>,
    user_public_id: &str,
    plugin_id: &PluginId,
    schema: &Schema,
) -> luau::runtime::Result<HashMap<String, serde_json::Value>> {
    let db =
        db.ok_or_else(|| luau::Error::Runtime("plugin settings database is unavailable".into()))?;
    db.read(|db| {
        let user_db_id = lyra_db::users::find_db_id_by_public_id(db, user_public_id)?
            .ok_or_else(|| crate::plugins::runtime_error("user not found"))?;
        plugin_settings_service::load_validated_user_stored_values(
            db,
            user_db_id,
            plugin_id.as_str(),
            schema,
        )
        .map_err(crate::plugins::runtime_error)
    })
}

/// The plugin declaring settings, which must be the current run, and its database.
fn declaring_plugin(
    vm: &luau::Vm,
    context: &luau::CallContext,
) -> luau::runtime::Result<(PluginId, Option<DbAsync>)> {
    let plugin_id = crate::plugins::current_plugin(vm, context, "plugins.*")?;
    Ok((plugin_id, crate::plugins::db::get_optional(vm)?))
}

pub(crate) async fn declare_settings(
    groups: luau::Table,
    vm: luau::Vm,
    context: luau::CallContext,
) -> luau::runtime::Result<luau::OwnedTable> {
    let (plugin_id, db) = declaring_plugin(&vm, &context)?;
    let schema = Schema {
        groups: parse_groups(&groups)?,
    };
    let stored_values = load_stored_values(db.as_ref(), &plugin_id).await?;
    plugin_settings_service::validate_stored_values(plugin_id.as_str(), &schema, &stored_values)?;
    let config = build_config_table(&schema.groups, &stored_values)?;

    crate::plugins::state::VmScope::of(&vm)?
        .write_settings(&plugin_id)
        .await
        .register_schema(plugin_id, SettingsScope::Global, schema)?;

    Ok(config)
}

pub(crate) async fn declare_user_settings(
    groups: luau::Table,
    vm: luau::Vm,
    context: luau::CallContext,
) -> luau::runtime::Result<luau::UserData> {
    let (plugin_id, db) = declaring_plugin(&vm, &context)?;
    let schema = Schema {
        groups: parse_groups(&groups)?,
    };

    crate::plugins::state::VmScope::of(&vm)?
        .write_settings(&plugin_id)
        .await
        .register_schema(plugin_id.clone(), SettingsScope::User, schema.clone())?;

    UserSettingsAccessor::class().create(
        &vm,
        &context.origin,
        UserSettingsAccessor {
            db,
            plugin_id,
            schema,
        },
    )
}

fn current_plugin_id(context: &luau::CallContext) -> luau::runtime::Result<PluginId> {
    let Some(plugin_id) = context.origin.plugin.as_ref() else {
        return Err(luau::Error::Runtime(
            "plugins.* must be called from plugin Luau code".to_string(),
        ));
    };
    PluginId::new(plugin_id.clone()).map_err(crate::plugins::runtime_error)
}

/// The settings groups a plugin declares, in order, each with at least one setting, and no group
/// id or setting key declared twice.
fn parse_groups(groups: &luau::Table) -> luau::runtime::Result<Vec<FieldGroupDefinition>> {
    let mut parsed: Vec<FieldGroupDefinition> = Vec::new();
    let mut keys = HashSet::new();
    for group in groups.array_values()? {
        let luau::Value::Table(group) = group else {
            return Err(luau::Error::Runtime(
                "settings groups must be tables".to_string(),
            ));
        };
        let id = require_non_empty_string(required_string(&group, "id")?, "id")?;
        let label = require_non_empty_string(required_string(&group, "label")?, "label")?;
        if parsed.iter().any(|parsed| parsed.id == id) {
            return Err(luau::Error::Runtime(format!(
                "settings group '{id}' is already declared"
            )));
        }
        let luau::Value::Table(fields) = group.get("fields")? else {
            return Err(luau::Error::Runtime(format!(
                "settings group '{id}' requires a fields array"
            )));
        };
        let fields = fields
            .array_values()?
            .into_iter()
            .map(|field| {
                let luau::Value::Table(field) = field else {
                    return Err(luau::Error::Runtime(format!(
                        "settings group '{id}' fields must be tables"
                    )));
                };
                let field = parse_field(&field)?;
                if !keys.insert(field.key().to_string()) {
                    return Err(luau::Error::Runtime(format!(
                        "setting key '{}' is already declared",
                        field.key()
                    )));
                }
                Ok(field)
            })
            .collect::<luau::runtime::Result<Vec<_>>>()?;
        if fields.is_empty() {
            return Err(luau::Error::Runtime(format!(
                "settings group '{id}' must declare at least one setting"
            )));
        }
        parsed.push(FieldGroupDefinition { id, label, fields });
    }
    Ok(parsed)
}

/// One setting, of the kind its `kind` names.
fn parse_field(field: &luau::Table) -> luau::runtime::Result<FieldDefinition> {
    let key = require_non_empty_string(required_string(field, "key")?, "key")?;
    parse_field_of_kind(key.clone(), field).map_err(|error| match error {
        luau::Error::Runtime(message) => {
            luau::Error::Runtime(format!("setting '{key}': {message}"))
        }
        error => error,
    })
}

fn parse_field_of_kind(key: String, field: &luau::Table) -> luau::runtime::Result<FieldDefinition> {
    match required_string(field, "kind")?.as_str() {
        "string" => Ok(FieldDefinition::String {
            props: build_field_props(field, parse_string_default(field)?)?,
            key,
        }),
        "number" => parse_number_field(key, field),
        "bool" => Ok(FieldDefinition::Bool {
            props: build_field_props(field, parse_bool_default(field)?)?,
            key,
        }),
        "choice" => {
            let options = parse_choice_options(field)?;
            let default_value = parse_choice_default(field, &options)?;
            Ok(FieldDefinition::Choice {
                props: build_field_props(field, default_value)?,
                key,
                options,
            })
        }
        other => Err(luau::Error::Runtime(format!(
            "kind must be one of \"string\", \"number\", \"bool\", \"choice\", got {other:?}"
        ))),
    }
}

fn parse_number_field(key: String, field: &luau::Table) -> luau::runtime::Result<FieldDefinition> {
    let min = optional_number(field, "min")?;
    let max = optional_number(field, "max")?;
    if let (Some(min), Some(max)) = (min, max)
        && min > max
    {
        return Err(luau::Error::Runtime(
            "min must be less than or equal to max".to_string(),
        ));
    }
    let default_value = parse_number_default(field)?;
    if let Some(default) = default_value.as_ref().and_then(|value| value.as_f64()) {
        if let Some(min) = min
            && default < min
        {
            return Err(luau::Error::Runtime(
                "default value must be greater than or equal to min".to_string(),
            ));
        }
        if let Some(max) = max
            && default > max
        {
            return Err(luau::Error::Runtime(
                "default value must be less than or equal to max".to_string(),
            ));
        }
    }
    Ok(FieldDefinition::Number {
        key,
        props: build_field_props(field, default_value)?,
        min,
        max,
    })
}

fn require_non_empty_string(value: String, field_name: &str) -> luau::runtime::Result<String> {
    let value = value.trim().to_string();
    if value.is_empty() {
        return Err(luau::Error::Runtime(format!(
            "{field_name} must not be empty"
        )));
    }
    Ok(value)
}

fn build_field_props(
    props: &luau::Table,
    default_value: Option<serde_json::Value>,
) -> luau::runtime::Result<FieldProps> {
    Ok(FieldProps {
        label: require_non_empty_string(required_string(props, "label")?, "label")?,
        description: optional_string(props, "description")?,
        required: optional_bool(props, "required")?.unwrap_or(false),
        default_value,
    })
}

fn required_string(table: &luau::Table, key: &str) -> luau::runtime::Result<String> {
    match table.get(key)? {
        luau::Value::String(value) => {
            String::from_utf8(value).map_err(crate::plugins::runtime_error)
        }
        other => Err(luau::Error::Runtime(format!(
            "{key} must be a string, got {}",
            other.type_name()
        ))),
    }
}

fn optional_string(table: &luau::Table, key: &str) -> luau::runtime::Result<Option<String>> {
    match table.get(key)? {
        luau::Value::Nil => Ok(None),
        luau::Value::String(value) => String::from_utf8(value)
            .map(Some)
            .map_err(crate::plugins::runtime_error),
        other => Err(luau::Error::Runtime(format!(
            "{key} must be a string or nil, got {}",
            other.type_name()
        ))),
    }
}

fn optional_bool(table: &luau::Table, key: &str) -> luau::runtime::Result<Option<bool>> {
    match table.get(key)? {
        luau::Value::Nil => Ok(None),
        luau::Value::Boolean(value) => Ok(Some(value)),
        other => Err(luau::Error::Runtime(format!(
            "{key} must be a boolean or nil, got {}",
            other.type_name()
        ))),
    }
}

fn optional_number(table: &luau::Table, key: &str) -> luau::runtime::Result<Option<f64>> {
    match table.get(key)? {
        luau::Value::Nil => Ok(None),
        luau::Value::Integer(value) => Ok(Some(value as f64)),
        luau::Value::Number(value) => Ok(Some(value)),
        other => Err(luau::Error::Runtime(format!(
            "{key} must be a number or nil, got {}",
            other.type_name()
        ))),
    }
}

fn parse_string_default(props: &luau::Table) -> luau::runtime::Result<Option<serde_json::Value>> {
    match props.get("default")? {
        luau::Value::Nil => Ok(None),
        luau::Value::String(value) => String::from_utf8(value)
            .map(serde_json::Value::String)
            .map(Some)
            .map_err(crate::plugins::runtime_error),
        _ => Err(luau::Error::Runtime(
            "default value must be a string or nil".to_string(),
        )),
    }
}

fn parse_number_default(props: &luau::Table) -> luau::runtime::Result<Option<serde_json::Value>> {
    match props.get("default")? {
        luau::Value::Nil => Ok(None),
        luau::Value::Integer(value) => Ok(Some(serde_json::json!(value))),
        luau::Value::Number(value) => Ok(Some(serde_json::json!(value))),
        _ => Err(luau::Error::Runtime(
            "default value must be a number or nil".to_string(),
        )),
    }
}

fn parse_bool_default(props: &luau::Table) -> luau::runtime::Result<Option<serde_json::Value>> {
    match props.get("default")? {
        luau::Value::Nil => Ok(None),
        luau::Value::Boolean(value) => Ok(Some(serde_json::Value::Bool(value))),
        _ => Err(luau::Error::Runtime(
            "default value must be a boolean or nil".to_string(),
        )),
    }
}

fn parse_choice_options(props: &luau::Table) -> luau::runtime::Result<Vec<ChoiceOption>> {
    let luau::Value::Table(options_table) = props.get("options")? else {
        return Err(luau::Error::Runtime(
            "choice settings require an options array".to_string(),
        ));
    };
    let mut entries = options_table
        .pairs()?
        .into_iter()
        .filter_map(|(key, value)| Some((sequence_index(key)?, value)))
        .collect::<Vec<_>>();
    entries.sort_by_key(|(index, _)| *index);

    let mut options = Vec::with_capacity(entries.len());
    let mut seen_values = HashSet::new();
    for (_, value) in entries {
        let luau::Value::Table(option_table) = value else {
            return Err(luau::Error::Runtime(
                "choice options must be tables".to_string(),
            ));
        };
        let value = require_non_empty_string(required_string(&option_table, "value")?, "value")?;
        let label = require_non_empty_string(required_string(&option_table, "label")?, "label")?;
        if !seen_values.insert(value.clone()) {
            return Err(luau::Error::Runtime(format!(
                "choice option value '{value}' is already declared"
            )));
        }
        options.push(ChoiceOption {
            value,
            label,
            description: optional_string(&option_table, "description")?,
        });
    }

    if options.is_empty() {
        return Err(luau::Error::Runtime(
            "choice settings require at least one option".to_string(),
        ));
    }
    Ok(options)
}

fn parse_choice_default(
    props: &luau::Table,
    options: &[ChoiceOption],
) -> luau::runtime::Result<Option<serde_json::Value>> {
    match props.get("default")? {
        luau::Value::Nil => Ok(None),
        luau::Value::String(value) => {
            let value = String::from_utf8(value).map_err(crate::plugins::runtime_error)?;
            if !options.iter().any(|option| option.value == value) {
                return Err(luau::Error::Runtime(
                    "default value must match one of the declared choice options".to_string(),
                ));
            }
            Ok(Some(serde_json::Value::String(value)))
        }
        _ => Err(luau::Error::Runtime(
            "default value must be a string or nil".to_string(),
        )),
    }
}

fn primitive_value_for_field(
    field: &FieldDefinition,
    stored: Option<&serde_json::Value>,
) -> luau::runtime::Result<luau::Value> {
    if let Some(stored) = stored {
        field.validate_value(stored)?;
    }
    Ok(resolve_settings_value(stored, &field.props().default_value))
}

fn resolve_settings_value(
    stored: Option<&serde_json::Value>,
    default: &Option<serde_json::Value>,
) -> luau::Value {
    let value = stored
        .filter(|value| !value.is_null())
        .or_else(|| default.as_ref().filter(|value| !value.is_null()));

    match value {
        Some(serde_json::Value::Bool(value)) => luau::Value::Boolean(*value),
        Some(serde_json::Value::Number(value)) => {
            if let Some(value) = value.as_i64() {
                luau::Value::Integer(value)
            } else if let Some(value) = value.as_f64() {
                luau::Value::Number(value)
            } else {
                luau::Value::Nil
            }
        }
        Some(serde_json::Value::String(value)) => luau::Value::String(value.clone().into_bytes()),
        _ => luau::Value::Nil,
    }
}

fn build_config_table(
    groups: &[FieldGroupDefinition],
    stored_values: &HashMap<String, serde_json::Value>,
) -> luau::runtime::Result<luau::OwnedTable> {
    let mut config = luau::OwnedTable::new();
    for group in groups {
        for field in &group.fields {
            let value = primitive_value_for_field(field, stored_values.get(field.key()))?;
            config.set_field(field.key(), value);
        }
    }
    Ok(config)
}

fn sequence_index(value: luau::Value) -> Option<i64> {
    match value {
        luau::Value::Integer(value) if value > 0 => Some(value),
        luau::Value::Number(value) if value.is_finite() && value.fract() == 0.0 && value > 0.0 => {
            Some(value as i64)
        }
        _ => None,
    }
}
