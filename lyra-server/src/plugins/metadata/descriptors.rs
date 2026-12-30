// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use harmony_luau::{
    ClassDescriptor,
    DescribeInterface,
    DescribeModule,
    FieldDescriptor,
    FunctionParameter,
    InterfaceDescriptor,
    LuauType,
    LuauTypeInfo,
    MethodDescriptor,
    MethodKind,
    ParameterDescriptor,
    TypeAliasDescriptor,
    render_definition_file_with_support,
};

#[cfg(feature = "docgen")]
use super::MetadataModule;

#[cfg(feature = "docgen")]
pub(crate) fn render_luau_definition() -> std::result::Result<String, std::fmt::Error> {
    render_definition_file_with_support(
        &MetadataModule::module_descriptor(),
        &metadata_type_aliases(),
        &metadata_interfaces(),
        &metadata_classes(),
    )
}

#[cfg(feature = "docgen")]
fn metadata_type_aliases() -> Vec<TypeAliasDescriptor> {
    vec![
        alias(
            "JsonValue",
            ty("(boolean | number | string | { JsonValue } | { [string]: JsonValue })?"),
        ),
        alias(
            "MetadataLayerField",
            LuauType::union(
                lyra_db::MetadataField::ALL
                    .into_iter()
                    .filter(|field| field.is_layered())
                    .map(|field| LuauType::string_literal(field.as_str()))
                    .collect(),
            ),
        ),
        TypeAliasDescriptor::new(
            "ExternalIdsByScheme",
            map(string(), string()),
            Some(
                "Every provider's non-empty ids on an entity, keyed by scheme (e.g. `musicbrainz:release`, `isrc`), with a user-set value in place of a provider's. A provider reads its own ids under the schemes it registered. `require` paths name one as `external_ids.<scheme>`.",
            ),
        ),
        alias("ProviderCustomFieldMap", map(string(), ty("JsonValue"))),
        alias(
            "ProviderCustomFieldsByVersion",
            map(string(), ty("ProviderCustomFieldMap")),
        ),
        alias(
            "CustomFieldsByProvider",
            map(string(), ty("ProviderCustomFieldsByVersion")),
        ),
        <crate::plugins::types::LuauCoverUpdate as harmony_luau::DescribeTypeAlias>::type_alias_descriptor(),
        <crate::plugins::types::LuauEntityType as harmony_luau::DescribeTypeAlias>::type_alias_descriptor(),
        <crate::plugins::types::LuauArtistType as harmony_luau::DescribeTypeAlias>::type_alias_descriptor(),
        <crate::plugins::types::LuauArtistRelationType as harmony_luau::DescribeTypeAlias>::type_alias_descriptor(),
        <crate::plugins::types::LuauCreditType as harmony_luau::DescribeTypeAlias>::type_alias_descriptor(),
        alias("OptionValue", union([boolean(), string(), number()])),
        alias("ProviderSearchResult", map(string(), ty("JsonValue"))),
        alias(
            "ProviderSearchHandlerResult",
            opt(union([
                ty("ProviderSearchResult"),
                array(ty("ProviderSearchResult")),
            ])),
        ),
        alias(
            "ProviderSearchHandler",
            LuauType::function(
                vec![fn_param("query", string())],
                vec![ty("ProviderSearchHandlerResult")],
            ),
        ),
        alias(
            "ProviderCoverCandidate",
            union([
                string(),
                LuauType::object(vec![
                    field("url", opt(string())),
                    field("cover_url", opt(string())),
                    field("cover_image_url", opt(string())),
                    field("cover", opt(string())),
                    field("width", opt(number())),
                    field("height", opt(number())),
                ]),
            ]),
        ),
        alias(
            "ProviderCoverResult",
            union([
                ty("ProviderCoverCandidate"),
                LuauType::object(vec![
                    field("candidates", array(ty("ProviderCoverCandidate"))),
                    field("selected_index", opt(number())),
                ]),
            ]),
        ),
        alias(
            "ProviderCoverHandler",
            union([
                LuauType::function(
                    vec![fn_param("ctx", ty("ReleaseCoverContext"))],
                    vec![opt(ty("ProviderCoverResult"))],
                ),
                LuauType::function(
                    vec![fn_param("ctx", ty("ArtistCoverContext"))],
                    vec![opt(ty("ProviderCoverResult"))],
                ),
            ]),
        ),
        alias(
            "SimilarReleaseCandidate",
            union([
                LuauType::object(vec![field("external_id", ty("ExternalReleaseRef"))]),
                LuauType::object(vec![field("release_id", string())]),
            ]),
        ),
        alias(
            "SimilarReleasesHandler",
            LuauType::function(
                vec![fn_param("ctx", ty("SimilarReleaseContext"))],
                vec![opt(ty("SimilarReleasesResult"))],
            ),
        ),
        TypeAliasDescriptor::new(
            "ProviderLyricsHitResult",
            LuauType::object(vec![
                field("kind", LuauType::string_literal("hit")),
                field("candidates", array(ty("ProviderLyricsCandidate"))),
            ]),
            Some(
                "The service has lyrics that may be the track's: from one to `MAX_LYRICS_CANDIDATES` candidates, in any order. Lyra stores the one that fits the track best, or none.",
            ),
        ),
        TypeAliasDescriptor::new(
            "ProviderLyricsMissResult",
            LuauType::object(vec![
                field("kind", LuauType::string_literal("miss")),
                field("retry_after_ms", opt(number())),
            ]),
            Some("The service has no lyrics for the track. `retry_after_ms` is how long Lyra leaves the provider alone about it, in whole milliseconds with 0 for no wait; by default an hour, doubling to a day while lookups in a row find nothing usable."),
        ),
        TypeAliasDescriptor::new(
            "ProviderLyricsInstrumentalResult",
            LuauType::object(vec![
                field("kind", LuauType::string_literal("instrumental")),
                field("retry_after_ms", opt(number())),
            ]),
            Some("The service says the track has no words. `retry_after_ms` is how long Lyra leaves the provider alone about it, in whole milliseconds with 0 for no wait; by default a week."),
        ),
        TypeAliasDescriptor::new(
            "ProviderLyricsRateLimitedResult",
            LuauType::object(vec![
                field("kind", LuauType::string_literal("rate_limited")),
                field("retry_after_ms", opt(number())),
            ]),
            Some("The service refuses lookups for now, which says nothing about the track. Lyra stops calling the handler, for any track and for refreshes too, until `retry_after_ms` has passed: whole milliseconds, kept between a second and 30 days, by default a minute. It then looks up lyrics for the tracks that have none. Registering the handler again, as a plugin reload does, ends the pause. A `http.set_rate_limit` that retries a 429, as it does by default, can keep a handler waiting past its deadline instead: leave 429 out of `retry_on` to return this."),
        ),
        alias(
            "ProviderLyricsResult",
            union([
                ty("ProviderLyricsHitResult"),
                ty("ProviderLyricsMissResult"),
                ty("ProviderLyricsInstrumentalResult"),
                ty("ProviderLyricsRateLimitedResult"),
            ]),
        ),
        alias(
            "ProviderLyricsHandler",
            LuauType::function(
                vec![fn_param("ctx", ty("ProviderLyricsContext"))],
                vec![ty("ProviderLyricsResult")],
            ),
        ),
        alias(
            "ProviderRefreshContext",
            union([
                ty("ReleaseRefreshContext"),
                ty("ArtistRefreshContext"),
                ty("TrackRefreshContext"),
            ]),
        ),
        alias(
            "ProviderRefreshHandler",
            union([
                LuauType::function(
                    vec![fn_param("ctx", ty("ReleaseRefreshContext"))],
                    vec![ty("nil")],
                ),
                LuauType::function(
                    vec![fn_param("ctx", ty("ArtistRefreshContext"))],
                    vec![ty("nil")],
                ),
                LuauType::function(
                    vec![fn_param("ctx", ty("TrackRefreshContext"))],
                    vec![ty("nil")],
                ),
            ]),
        ),
        alias(
            "ProviderRefreshFilter",
            union([
                LuauType::function(
                    vec![fn_param("ctx", ty("ReleaseRefreshContext"))],
                    vec![boolean()],
                ),
                LuauType::function(
                    vec![fn_param("ctx", ty("ArtistRefreshContext"))],
                    vec![boolean()],
                ),
                LuauType::function(
                    vec![fn_param("ctx", ty("TrackRefreshContext"))],
                    vec![boolean()],
                ),
            ]),
        ),
    ]
}

#[cfg(feature = "docgen")]
fn metadata_interfaces() -> Vec<InterfaceDescriptor> {
    vec![
        interface(
            "EntityRefreshOptions",
            vec![
                described_field(
                    "covers",
                    opt(ty("CoverUpdate")),
                    "The cover to fetch for a release or artist once the providers answered. Default `missing`: only when none is set.",
                ),
                described_field(
                    "bypass_cover_cache",
                    opt(boolean()),
                    "Look the cover up again instead of using what earlier lookups cached. Raises with `covers` `skip`. Default `false`.",
                ),
                described_field(
                    "provider_options",
                    opt(map(string(), string())),
                    "Provider options, keyed `<provider_id>.<option>`; each provider receives only the options it declared. Default none.",
                ),
            ],
        ),
        interface(
            "EntityRefresh",
            vec![
                field(
                    "entity_type",
                    union([
                        LuauType::string_literal("release"),
                        LuauType::string_literal("artist"),
                        LuauType::string_literal("track"),
                    ]),
                ),
                described_field(
                    "provider_ids",
                    array(string()),
                    "The providers called, in the order they ran.",
                ),
            ],
        ),
        interface(
            "LayerCreditInput",
            vec![
                described_field("artist_id", string(), "The credited artist's id."),
                described_field(
                    "detail",
                    opt(string()),
                    "What the role covers, such as an instrument.",
                ),
            ],
        ),
        interface(
            "LayerRelationInput",
            vec![
                described_field("artist_id", string(), "The related artist's id."),
                described_field(
                    "attributes",
                    opt(string()),
                    "Free-form detail about the relation, such as a role.",
                ),
            ],
        ),
        interface(
            "MetadataIdRow",
            vec![
                field("provider_id", string()),
                field("id_type", string()),
                field("id_value", string()),
            ],
        ),
        interface(
            "ProviderOptions",
            vec![described_field(
                "display_name",
                opt(string()),
                "Human-readable provider name, e.g. for id links. Defaults to the provider id.",
            )],
        ),
        interface(
            "ProviderIdRegistration",
            vec![
                field("id_type", string()),
                field("entity", ty("EntityType")),
                field("unique", opt(boolean())),
                described_field(
                    "scheme",
                    string(),
                    "What the identifier is, independent of who stores it: lowercase `namespace:kind` (issuing site and its own term, e.g. `example:release`) or a bare standard name (e.g. `isrc`). An `id_type` registered for several entities must use the same scheme on each. A scheme belongs to the provider that registers it first; another provider registering it raises.",
                ),
                described_field(
                    "label",
                    opt(string()),
                    "Standalone display name of this id's links, shown without the provider beside it. Defaults to the provider's display name; set it when the links point to another site or must be told apart from the provider's other links on the same entity.",
                ),
            ],
        ),
        interface(
            "IdLinkLocale",
            vec![
                field("language", opt(string())),
                field("country", opt(string())),
            ],
        ),
        InterfaceDescriptor {
            name: "IdLinkContext",
            description: Some(
                "Passed to a `provider:id` generator function. Fields may be added. Results are cached per id and context while the plugin stays loaded, so a generator must depend only on these inputs.",
            ),
            fields: vec![
                field("entity", ty("EntityType")),
                field("id_type", string()),
                described_field(
                    "library",
                    ty("IdLinkLocale"),
                    "Locale of the request's library, else that of the entity's library with the lowest db id that the caller sees.",
                ),
                described_field(
                    "external_ids",
                    ty("ExternalIdsByScheme"),
                    "Every provider's ids on the same entity, keyed by scheme.",
                ),
            ],
        },
        crate::plugins::options::OptionConfig::interface_descriptor(),
        crate::plugins::options::OptionChoiceConfig::interface_descriptor(),
        interface(
            "ReleaseRefreshLookupHints",
            vec![
                field("artist_name", opt(string())),
                field("release_title", opt(string())),
                field("year", opt(number())),
            ],
        ),
        interface(
            "ReleaseRefreshArtist",
            vec![
                field("id", string()),
                field("artist_name", string()),
                field("sort_name", opt(string())),
                field("created_at_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
            ],
        ),
        interface(
            "ReleaseRefreshTrackArtist",
            vec![
                field("id", string()),
                field("artist_name", string()),
                field("created_at_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
            ],
        ),
        interface(
            "ReleaseRefreshTrack",
            vec![
                field("id", string()),
                field("track_title", string()),
                field("sort_title", opt(string())),
                field("disc", opt(number())),
                field("track", opt(number())),
                field("track_total", opt(number())),
                field("duration_ms", opt(number())),
                field("created_at_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
                field("artists", array(ty("ReleaseRefreshTrackArtist"))),
            ],
        ),
        interface(
            "ReleaseRefreshContext",
            vec![
                field("id", opt(string())),
                field("release_title", opt(string())),
                field("sort_title", opt(string())),
                field("release_date", opt(string())),
                field("description", opt(string())),
                field("locked", opt(boolean())),
                field("created_at_ms", opt(number())),
                field("file_created_at_ms", opt(number())),
                field("lookup_hints", opt(ty("ReleaseRefreshLookupHints"))),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
                field("artists", opt(array(ty("ReleaseRefreshArtist")))),
                field("tracks", opt(array(ty("ReleaseRefreshTrack")))),
                field("library_id", opt(string())),
                field("options", opt(map(string(), ty("OptionValue")))),
            ],
        ),
        interface(
            "ArtistRefreshContext",
            vec![
                field("id", opt(string())),
                field("artist_name", opt(string())),
                field("sort_name", opt(string())),
                field("artist_type", opt(string())),
                field("description", opt(string())),
                field("locked", opt(boolean())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
                field("options", opt(map(string(), ty("OptionValue")))),
            ],
        ),
        interface(
            "TrackRefreshRelease",
            vec![
                field("id", opt(string())),
                field("release_title", opt(string())),
                field("sort_title", opt(string())),
                field("release_date", opt(string())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
            ],
        ),
        interface(
            "TrackRefreshContext",
            vec![
                field("id", opt(string())),
                field("track_title", opt(string())),
                field("sort_title", opt(string())),
                field("year", opt(number())),
                field("disc", opt(number())),
                field("disc_total", opt(number())),
                field("track", opt(number())),
                field("track_total", opt(number())),
                field("duration_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "unmatched",
                    array(string()),
                    "The schemes whose provider searched and found no match, sorted.",
                ),
                described_field(
                    "user_set",
                    array(string()),
                    "The schemes whose value the user set, sorted. The host keeps a user-set value whatever a provider writes.",
                ),
                field("custom_fields", opt(ty("CustomFieldsByProvider"))),
                field("artists", opt(array(ty("ReleaseRefreshTrackArtist")))),
                field("releases", opt(array(ty("TrackRefreshRelease")))),
                field("options", opt(map(string(), ty("OptionValue")))),
            ],
        ),
        interface(
            "ProviderRequire",
            vec![
                field("all_of", opt(array(string()))),
                field("any_of", opt(array(string()))),
            ],
        ),
        interface(
            "ProviderCoverConfig",
            vec![
                field("timeout_ms", opt(number())),
                field("require", opt(ty("ProviderRequire"))),
            ],
        ),
        interface(
            "ProviderCoverOptions",
            vec![field("bypass_cache", opt(boolean()))],
        ),
        interface(
            "ProviderCoverLibrary",
            vec![
                field("id", string()),
                field("name", opt(string())),
                field("directory", opt(string())),
                field("language", opt(string())),
                field("country", opt(string())),
            ],
        ),
        interface(
            "ProviderCoverArtist",
            vec![
                field("id", string()),
                field("artist_name", opt(string())),
                field("sort_name", opt(string())),
                field("created_at_ms", opt(number())),
            ],
        ),
        interface(
            "ProviderCoverTrack",
            vec![
                field("id", string()),
                field("track_title", string()),
                field("sort_title", opt(string())),
                field("disc", opt(number())),
                field("track", opt(number())),
                field("track_total", opt(number())),
                field("duration_ms", opt(number())),
                field("created_at_ms", opt(number())),
            ],
        ),
        interface(
            "ReleaseCoverContext",
            vec![
                field("id", opt(string())),
                field("release_title", opt(string())),
                field("sort_title", opt(string())),
                field("release_date", opt(string())),
                field("tracks", opt(array(ty("ProviderCoverTrack")))),
                field("artists", opt(array(ty("ProviderCoverArtist")))),
                field("artist_names", opt(array(string()))),
                field("library", opt(ty("ProviderCoverLibrary"))),
                field("external_ids", ty("ExternalIdsByScheme")),
                field("cover_options", opt(ty("ProviderCoverOptions"))),
            ],
        ),
        interface(
            "ArtistCoverContext",
            vec![
                field("id", opt(string())),
                field("artist_name", opt(string())),
                field("sort_name", opt(string())),
                field("artist_type", opt(string())),
                field("description", opt(string())),
                field("locked", opt(boolean())),
                field("created_at_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                field("cover_options", opt(ty("ProviderCoverOptions"))),
            ],
        ),
        interface(
            "ExternalReleaseRef",
            vec![
                field("provider_id", string()),
                field("id_type", string()),
                field("id_value", string()),
            ],
        ),
        interface(
            "SimilarReleasesConfig",
            vec![
                described_field(
                    "timeout_ms",
                    opt(number()),
                    "Handler deadline in milliseconds. Defaults to 10000 and cannot exceed 10000.",
                ),
                field("require", opt(ty("ProviderRequire"))),
            ],
        ),
        interface(
            "SimilarReleaseContext",
            vec![
                field("id", string()),
                field("release_title", string()),
                field("sort_title", opt(string())),
                field("release_date", opt(string())),
                field("external_ids", ty("ExternalIdsByScheme")),
                field("artist_names", array(string())),
                field("genres", array(string())),
                field("limit", number()),
            ],
        ),
        interface(
            "SimilarReleasesResult",
            vec![field("candidates", array(ty("SimilarReleaseCandidate")))],
        ),
        interface(
            "ProviderLyricsConfig",
            vec![
                described_field(
                    "timeout_ms",
                    opt(number()),
                    "Handler deadline in whole milliseconds, more than 0. Defaults to 15000.",
                ),
                field("require", opt(ty("ProviderRequire"))),
            ],
        ),
        interface(
            "ProviderLyricsContext",
            vec![
                field("track_id", string()),
                field("track_name", string()),
                field("artist_name", string()),
                field("album_name", opt(string())),
                field("duration_ms", opt(number())),
                field("external_ids", ty("ExternalIdsByScheme")),
                described_field(
                    "force_refresh",
                    boolean(),
                    "Whether this lookup was asked for as a refresh. A handler that answers from a cache of its own must then ask its service.",
                ),
            ],
        ),
        interface(
            "ProviderLyricWordInput",
            vec![
                described_field(
                    "ts_ms",
                    number(),
                    "When the word starts, in whole milliseconds.",
                ),
                described_field(
                    "char_start",
                    number(),
                    "Where the word starts in the line's text, counted from 0 in Unicode code points as `utf8.len` counts them, not in bytes. Words are in order and don't overlap.",
                ),
                described_field(
                    "char_end",
                    number(),
                    "Where the word ends, counted the same way: the code point after its last one.",
                ),
            ],
        ),
        interface(
            "ProviderLyricLineInput",
            vec![
                described_field(
                    "ts_ms",
                    number(),
                    "When the line starts, in whole milliseconds. Lyrics with a time more than five seconds past the track's end are refused; an earlier one past the end moves to it.",
                ),
                field("text", string()),
                described_field(
                    "words",
                    array(ty("ProviderLyricWordInput")),
                    "The words' own times, or empty.",
                ),
            ],
        ),
        interface(
            "ProviderLyricsInput",
            vec![
                described_field(
                    "id",
                    string(),
                    "The service's ID of the lyrics; never blank.",
                ),
                described_field(
                    "language",
                    string(),
                    "The language to store: an ISO 639-3 code, or `und` when unknown.",
                ),
                described_field(
                    "plain_text",
                    string(),
                    "All the words. Lyrics with words neither here nor in `lines` are passed over.",
                ),
                described_field(
                    "lines",
                    array(ty("ProviderLyricLineInput")),
                    "The timed lines, or empty for lyrics without times.",
                ),
            ],
        ),
        interface(
            "ProviderLyricsCandidate",
            vec![
                field("lyrics", ty("ProviderLyricsInput")),
                described_field(
                    "title",
                    string(),
                    "The title the service has them under, compared with the track's.",
                ),
                described_field(
                    "artist",
                    string(),
                    "The artist the service has them under, compared with the track's.",
                ),
                described_field(
                    "duration_ms",
                    opt(number()),
                    "The length of the recording the lyrics are for, in whole milliseconds. One more than five seconds off the track's length is never chosen. Without a length, or for a track whose own is unknown, a candidate ranks below every one whose length matches, and only its words are stored, not their times.",
                ),
                described_field(
                    "language",
                    opt(string()),
                    "The language to choose by, compared with the one set for the track's library.",
                ),
            ],
        ),
        interface(
            "LayerOptions",
            vec![described_field(
                "replace",
                opt(boolean()),
                "Whether `save` replaces this provider's whole layer, so the fields, credit roles and relation types it leaves unset fall through to lower-priority sources, and a layer that sets none is removed. Defaults to false: `save` replaces only what it sets and keeps the rest as stored, and a save that sets none leaves the layer alone.",
            )],
        ),
        interface(
            "SetIdOptions",
            vec![described_field(
                "reassign",
                opt(boolean()),
                "Whether the value may replace the ones naming the entity under an ID type the provider declares unique, for a provider reading the entity's own record again, as when the record it names was merged into another. Defaults to false: a save naming none of them stores nothing and returns false.",
            )],
        ),
        interface(
            "EnsureArtistRequest",
            vec![
                field("id_type", string()),
                field("id_value", string()),
                field("artist_name", opt(string())),
                field("sort_name", opt(string())),
                field("artist_type", opt(ty("ArtistType"))),
                field("description", opt(string())),
                described_field(
                    "match_by_name",
                    opt(boolean()),
                    "Whether an artist going by `artist_name` may take the value when no artist holds it. Defaults to true; false, as for a name several of the provider's artists share where the request arises, gives the value an artist of its own.",
                ),
            ],
        ),
    ]
}

#[cfg(feature = "docgen")]
fn metadata_classes() -> Vec<ClassDescriptor> {
    vec![layer_class(), provider_class()]
}

#[cfg(feature = "docgen")]
fn layer_class() -> ClassDescriptor {
    let mut class = ClassDescriptor::new("Layer", None);
    class.methods.extend([
        method(
            "set_field",
            vec![
                param("name", ty("MetadataLayerField")),
                param("value", ty("JsonValue")),
            ],
            vec![],
        ),
        MethodDescriptor {
            description: Some("Sets the provider's value of `id_type` for this layer's entity; an empty value records that the provider found no match. A value of an ID type the provider declares unique is the entity's identity: when the entity already holds values of that type, the one in effect, which a user may have set, and those it kept from merged duplicates, a value that is none of them describes another entity, so the save stores nothing and returns false, unless `options.reassign` is set."),
            ..method(
                "set_id",
                vec![
                    param("id_type", string()),
                    param("id_value", string()),
                    param("options", opt(ty("SetIdOptions"))),
                ],
                vec![],
            )
        },
        MethodDescriptor {
            description: Some("Replaces this release or track layer's credits in `role`, in credit order. An artist holds a role once per detail. An empty list states the role as known to be empty, hiding lower-priority sources. A save keeps the provider's roles not set on it as stored, unless the layer was opened with `replace = true`, which lets them fall through to lower-priority sources."),
            ..method(
                "set_credits",
                vec![
                    param("role", ty("CreditType")),
                    param("credits", array(ty("LayerCreditInput"))),
                ],
                vec![],
            )
        },
        MethodDescriptor {
            description: Some("Replaces the artists related to this layer's artist by `relation_type`, such as a character's voice actors or a group's members. An empty list states the type as known to be empty, hiding lower-priority sources. A save keeps the provider's relation types not set on it as stored, unless the layer was opened with `replace = true`, which lets them fall through to lower-priority sources."),
            ..method(
                "set_relations",
                vec![
                    param("relation_type", ty("ArtistRelationType")),
                    param("relations", array(ty("LayerRelationInput"))),
                ],
                vec![],
            )
        },
        method(
            "set_custom_field",
            vec![
                param("version", string()),
                param("name", string()),
                param("value", ty("JsonValue")),
            ],
            vec![],
        ),
        method(
            "set_custom_fields",
            vec![param("version", string()), param("fields", ty("JsonValue"))],
            vec![],
        ),
        method(
            "clear_custom_fields",
            vec![param("version", string())],
            vec![],
        ),
        MethodDescriptor {
            description: Some("Saves what was set on the layer. Returns false when the entity doesn't take the identity the layer gives it: when a unique ID set on it names another entity than this one (see `set_id`), nothing is stored; when the artist type set on it conflicts with the scanned artist's, only its relations and custom fields are."),
            ..method("save", vec![], vec![boolean()])
        },
    ]);
    class
}

#[cfg(feature = "docgen")]
fn provider_class() -> ClassDescriptor {
    let mut class = ClassDescriptor::new("Provider", None);
    class.methods.extend([
        MethodDescriptor {
            description: Some(
                "Registers an ID type. `generator` builds its web link for the `links` include: an absolute http(s) URL template whose `{id}`, placed in its path, query or fragment, is replaced by the percent-encoded id, or a function returning an absolute http(s) URL, or nil for no link. Link functions run when links are read, with a small CPU budget and a short batch deadline; their results are cached per id and `IdLinkContext` until the plugin reloads, and using up the CPU budget pauses that function for a while.",
            ),
            ..method(
                "id",
                vec![
                    param("spec", ty("ProviderIdRegistration")),
                    param(
                        "generator",
                        opt(union([
                            string(),
                            LuauType::function(
                                vec![fn_param("id", string()), fn_param("ctx", ty("IdLinkContext"))],
                                vec![opt(string())],
                            ),
                        ])),
                    ),
                ],
                vec![],
            )
        },
        method(
            "search",
            vec![
                param("entity", ty("EntityType")),
                param("handler", ty("ProviderSearchHandler")),
            ],
            vec![],
        ),
        method(
            "cover",
            vec![
                param("entity", ty("EntityType")),
                param("config", ty("ProviderCoverConfig")),
                param("handler", ty("ProviderCoverHandler")),
            ],
            vec![],
        ),
        MethodDescriptor {
            description: Some("Registers the provider's lyrics lookup. A plugin with the `harmony.http` scope must call `http.set_rate_limit` for a domain first. The handler returns what the service has on every call: Lyra chooses among the candidates by language, title, artist, synced lines and length. After a miss, a hit without a usable candidate or an instrumental track it leaves the provider alone about the track for a while, unless the track's title, artist, album, length or stored IDs change. A refresh asks anyway, and its answer replaces the wait. A handler that fails or is rate limited neither starts a wait nor changes one; being rate limited pauses the handler instead. A hit whose fitting candidates all break the rules of `ProviderLyricsInput` starts one and is reported as an error. Library syncs and refreshes look lyrics up. Registering the handler does so for the tracks without lyrics, as does the end of a pause that left a lookup undone; the end of a wait doesn't."),
            ..method(
                "lyrics",
                vec![
                    param("config", ty("ProviderLyricsConfig")),
                    param("handler", ty("ProviderLyricsHandler")),
                ],
                vec![],
            )
        },
        method(
            "similar_releases",
            vec![
                param("config", ty("SimilarReleasesConfig")),
                param("handler", ty("SimilarReleasesHandler")),
            ],
            vec![],
        ),
        method(
            "refresh",
            vec![
                param("entity", ty("EntityType")),
                param("handler", ty("ProviderRefreshHandler")),
                param("filter", opt(ty("ProviderRefreshFilter"))),
            ],
            vec![],
        ),
        method(
            "declare_option",
            vec![param("config", ty("OptionConfig"))],
            vec![],
        ),
        MethodDescriptor {
            description: Some("Returns the public id of the artist holding the request's value, saving the request's fields as the provider's layer on it. Without one, and unless `match_by_name` is false, an artist going by `artist_name`, or the single artist a merge gave that name, takes the value, unless it holds another value of the ID type, kept one from a merged duplicate, or the provider recorded no match for it; without such an artist, a new one is created."),
            ..method(
                "ensure_artist",
                vec![param("request", ty("EnsureArtistRequest"))],
                vec![string()],
            )
        },
        method(
            "mark_unmatched",
            vec![
                param("node_id", string()),
                param("id_types", array(string())),
            ],
            vec![],
        ),
        method(
            "layer",
            vec![
                param("node_id", string()),
                param("options", opt(ty("LayerOptions"))),
            ],
            vec![ty("Layer")],
        ),
    ]);
    class
}

#[cfg(feature = "docgen")]
fn alias(name: &'static str, ty: LuauType) -> TypeAliasDescriptor {
    TypeAliasDescriptor::new(name, ty, None)
}

#[cfg(feature = "docgen")]
fn interface(name: &'static str, fields: Vec<FieldDescriptor>) -> InterfaceDescriptor {
    InterfaceDescriptor {
        name,
        description: None,
        fields,
    }
}

#[cfg(feature = "docgen")]
fn field(name: &'static str, ty: LuauType) -> FieldDescriptor {
    FieldDescriptor {
        name,
        ty,
        description: None,
    }
}

#[cfg(feature = "docgen")]
fn described_field(name: &'static str, ty: LuauType, description: &'static str) -> FieldDescriptor {
    FieldDescriptor {
        name,
        ty,
        description: Some(description),
    }
}

#[cfg(feature = "docgen")]
fn method(
    name: &'static str,
    params: Vec<ParameterDescriptor>,
    returns: Vec<LuauType>,
) -> MethodDescriptor {
    MethodDescriptor {
        name,
        description: None,
        params,
        returns,
        yields: matches!(
            name,
            "id" | "search"
                | "cover"
                | "lyrics"
                | "similar_releases"
                | "refresh"
                | "declare_option"
                | "ensure_artist"
                | "mark_unmatched"
                | "save"
        ),
        kind: MethodKind::Instance,
    }
}

#[cfg(feature = "docgen")]
fn param(name: &'static str, ty: LuauType) -> ParameterDescriptor {
    ParameterDescriptor {
        name,
        ty,
        description: None,
        variadic: false,
    }
}

#[cfg(feature = "docgen")]
fn fn_param(name: &'static str, ty: LuauType) -> FunctionParameter {
    FunctionParameter {
        name: Some(name),
        ty,
        variadic: false,
    }
}

#[cfg(feature = "docgen")]
fn boolean() -> LuauType {
    bool::luau_type()
}

#[cfg(feature = "docgen")]
fn string() -> LuauType {
    String::luau_type()
}

#[cfg(feature = "docgen")]
fn number() -> LuauType {
    LuauType::literal("number")
}

#[cfg(feature = "docgen")]
fn ty(name: &'static str) -> LuauType {
    LuauType::literal(name)
}

#[cfg(feature = "docgen")]
fn opt(ty: LuauType) -> LuauType {
    LuauType::optional(ty)
}

#[cfg(feature = "docgen")]
fn array(ty: LuauType) -> LuauType {
    LuauType::array(ty)
}

#[cfg(feature = "docgen")]
fn map(key: LuauType, value: LuauType) -> LuauType {
    LuauType::map(key, value)
}

#[cfg(feature = "docgen")]
fn union<const N: usize>(types: [LuauType; N]) -> LuauType {
    LuauType::union(types.into())
}
