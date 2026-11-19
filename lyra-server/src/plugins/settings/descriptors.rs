// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[cfg(feature = "docgen")]
use harmony_luau::{
    ClassDescriptor,
    DescribeInterface,
    DescribeUserData,
    FieldDescriptor,
    InterfaceDescriptor,
};
use harmony_luau::{
    DescribeTypeAlias,
    LuauType,
    LuauTypeInfo,
    TypeAliasDescriptor,
};

#[cfg(feature = "docgen")]
use super::luau::UserSettingsAccessor;

pub(crate) struct SettingsConfig;

impl LuauTypeInfo for SettingsConfig {
    fn luau_type() -> LuauType {
        LuauType::Map {
            key: Box::new(String::luau_type()),
            value: Box::new(LuauType::optional(LuauType::union(vec![
                String::luau_type(),
                f64::luau_type(),
                bool::luau_type(),
            ]))),
        }
    }
}

impl DescribeTypeAlias for SettingsConfig {
    fn type_alias_descriptor() -> TypeAliasDescriptor {
        TypeAliasDescriptor::new(
            "SettingsConfig",
            Self::luau_type(),
            Some("Each declared setting's value by key: its stored value, else its default."),
        )
    }
}

#[cfg(feature = "docgen")]
/// The settings groups a plugin declares, in the order they show.
pub(crate) struct SettingsGroups;

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsGroups {
    fn luau_type() -> LuauType {
        Vec::<SettingsGroup>::luau_type()
    }
}

#[cfg(feature = "docgen")]
pub(super) struct SettingsGroup;

#[cfg(feature = "docgen")]
/// A setting of any kind, as its `kind` tells.
pub(super) struct SettingsField;

#[cfg(feature = "docgen")]
pub(super) struct SettingsChoiceOption;

#[cfg(feature = "docgen")]
pub(super) struct SettingsStringField;

#[cfg(feature = "docgen")]
pub(super) struct SettingsNumberField;

#[cfg(feature = "docgen")]
pub(super) struct SettingsBoolField;

#[cfg(feature = "docgen")]
pub(super) struct SettingsChoiceField;

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsGroup {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsGroup")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsGroup {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new(
            "SettingsGroup",
            Some("A group of settings, shown together under its label."),
        );
        descriptor.fields.extend([
            FieldDescriptor {
                name: "id",
                ty: String::luau_type(),
                description: Some("Unique among the plugin's groups."),
            },
            FieldDescriptor {
                name: "label",
                ty: String::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "fields",
                ty: Vec::<SettingsField>::luau_type(),
                description: Some("At least one, in the order they show."),
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsField {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsField")
    }
}

#[cfg(feature = "docgen")]
impl DescribeTypeAlias for SettingsField {
    fn type_alias_descriptor() -> TypeAliasDescriptor {
        TypeAliasDescriptor::new(
            "SettingsField",
            LuauType::union(vec![
                SettingsStringField::luau_type(),
                SettingsNumberField::luau_type(),
                SettingsBoolField::luau_type(),
                SettingsChoiceField::luau_type(),
            ]),
            Some("A setting, of the kind its `kind` names."),
        )
    }
}
#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsChoiceOption {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsChoiceOption")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsChoiceOption {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new("SettingsChoiceOption", None);
        descriptor.fields.extend([
            FieldDescriptor {
                name: "value",
                ty: String::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "label",
                ty: String::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "description",
                ty: Option::<String>::luau_type(),
                description: None,
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
/// The fields every setting has, before those of its kind.
fn settings_common_fields(kind: &'static str) -> Vec<FieldDescriptor> {
    vec![
        FieldDescriptor {
            name: "kind",
            ty: LuauType::string_literal(kind),
            description: None,
        },
        FieldDescriptor {
            name: "key",
            ty: String::luau_type(),
            description: Some(
                "The setting's key in the config table, unique among the plugin's settings.",
            ),
        },
        FieldDescriptor {
            name: "label",
            ty: String::luau_type(),
            description: None,
        },
        FieldDescriptor {
            name: "description",
            ty: Option::<String>::luau_type(),
            description: None,
        },
    ]
}

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsStringField {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsStringField")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsStringField {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new("SettingsStringField", None);
        descriptor.fields.extend(settings_common_fields("string"));
        descriptor.fields.extend([
            FieldDescriptor {
                name: "default",
                ty: Option::<String>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "required",
                ty: Option::<bool>::luau_type(),
                description: None,
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsNumberField {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsNumberField")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsNumberField {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new("SettingsNumberField", None);
        descriptor.fields.extend(settings_common_fields("number"));
        descriptor.fields.extend([
            FieldDescriptor {
                name: "default",
                ty: Option::<f64>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "min",
                ty: Option::<f64>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "max",
                ty: Option::<f64>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "required",
                ty: Option::<bool>::luau_type(),
                description: None,
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsBoolField {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsBoolField")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsBoolField {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new("SettingsBoolField", None);
        descriptor.fields.extend(settings_common_fields("bool"));
        descriptor.fields.extend([
            FieldDescriptor {
                name: "default",
                ty: Option::<bool>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "required",
                ty: Option::<bool>::luau_type(),
                description: None,
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
impl LuauTypeInfo for SettingsChoiceField {
    fn luau_type() -> LuauType {
        LuauType::literal("SettingsChoiceField")
    }
}

#[cfg(feature = "docgen")]
impl DescribeInterface for SettingsChoiceField {
    fn interface_descriptor() -> InterfaceDescriptor {
        let mut descriptor = InterfaceDescriptor::new("SettingsChoiceField", None);
        descriptor.fields.extend(settings_common_fields("choice"));
        descriptor.fields.extend([
            FieldDescriptor {
                name: "default",
                ty: Option::<String>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "options",
                ty: Vec::<SettingsChoiceOption>::luau_type(),
                description: None,
            },
            FieldDescriptor {
                name: "required",
                ty: Option::<bool>::luau_type(),
                description: None,
            },
        ]);
        descriptor
    }
}

#[cfg(feature = "docgen")]
pub(crate) fn type_alias_descriptors() -> [TypeAliasDescriptor; 2] {
    [
        SettingsConfig::type_alias_descriptor(),
        SettingsField::type_alias_descriptor(),
    ]
}

#[cfg(feature = "docgen")]
pub(crate) fn interface_descriptors() -> [InterfaceDescriptor; 6] {
    [
        SettingsGroup::interface_descriptor(),
        SettingsChoiceOption::interface_descriptor(),
        SettingsStringField::interface_descriptor(),
        SettingsNumberField::interface_descriptor(),
        SettingsBoolField::interface_descriptor(),
        SettingsChoiceField::interface_descriptor(),
    ]
}

#[cfg(feature = "docgen")]
pub(crate) fn class_descriptors() -> [ClassDescriptor; 1] {
    [UserSettingsAccessor::class_descriptor()]
}
