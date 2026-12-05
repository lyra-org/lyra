// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::sync::Arc;

use harmony_luau::{
    self as luau,
    StringEnum,
};

#[harmony_macros::string_enum(description = "How a track is played.")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PlayMode {
    Shuffle,
    RepeatOne,
    #[harmony(rename = "xxh3_64")]
    Xxh364,
}

#[harmony_macros::string_enum(name = "Verb", rename_all = "UPPERCASE")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HttpVerb {
    Get,
    Delete,
    r#Type,
}

struct EnumModule;

#[harmony_macros::module(id = "demo/enums")]
impl EnumModule {
    fn echo(mode: PlayMode) -> PlayMode {
        mode
    }

    fn verb(verb: Option<HttpVerb>) -> &'static str {
        verb.map_or("none", |verb| verb.as_str())
    }
}

fn run(source: &str) -> luau::runtime::Result<Vec<luau::Value>> {
    let vm = luau::Vm::new()?;
    vm.open_standard_libraries(luau::StandardLibraries::all_supported())?;
    let table = harmony_core::luau::install_module(
        &vm,
        &luau::ChunkOrigin::default(),
        &EnumModule::module_spec(),
    )?;
    vm.set_global_table("enums", &table)?;
    vm.eval(
        Arc::<[u8]>::from(format!("return pcall(function() {source} end)").as_bytes()),
        luau::ChunkOrigin::default(),
    )
}

fn string(value: &str) -> luau::Value {
    luau::Value::String(value.as_bytes().to_vec())
}

#[test]
fn variants_are_spelled_by_rule_or_rename() {
    assert_eq!(PlayMode::VALUES, ["shuffle", "repeat_one", "xxh3_64"]);
    assert_eq!(PlayMode::RepeatOne.as_str(), "repeat_one");
    assert_eq!(PlayMode::from_str("xxh3_64"), Some(PlayMode::Xxh364));
    assert_eq!(PlayMode::from_str("RepeatOne"), None);
    assert_eq!(HttpVerb::VALUES, ["GET", "DELETE", "TYPE"]);
}

#[test]
fn values_cross_both_ways_as_strings() -> luau::runtime::Result<()> {
    assert_eq!(
        run("return enums.echo('repeat_one')")?,
        vec![luau::Value::Boolean(true), string("repeat_one")]
    );
    assert_eq!(
        run("return enums.verb('DELETE')")?,
        vec![luau::Value::Boolean(true), string("DELETE")]
    );
    assert_eq!(
        run("return enums.verb(nil)")?,
        vec![luau::Value::Boolean(true), string("none")]
    );
    assert_eq!(luau::Value::from(PlayMode::Shuffle), string("shuffle"));
    Ok(())
}
