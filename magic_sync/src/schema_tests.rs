//! The schemas of the answers (feature `utoipa`) held to what a stranger
//! reading a host's OpenAPI document is owed — every type and property
//! described, in words and not in code — and to what the engine answers:
//! each fixture the dashboard reads validates against its schema, every
//! property it has is declared, and every property declared is required,
//! since every answer carries each of its fields, `null` where it has none.

use super::*;
use crate::bulk::{BulkLoad, Loads};
use serde_json::{Map, Value};
use utoipa::openapi::{schema::Schema, RefOr};
use utoipa::ToSchema;

/// Every schema of the answers, by name, as a document lays them out.
fn schemas() -> Map<String, Value> {
    let mut all: Vec<(String, RefOr<Schema>)> = Vec::new();
    fn add<T: ToSchema>(all: &mut Vec<(String, RefOr<Schema>)>) {
        all.push((T::name().into_owned(), T::schema()));
        T::schemas(all);
    }
    add::<Overview>(&mut all);
    add::<Listing>(&mut all);
    add::<States>(&mut all);
    add::<Progress>(&mut all);
    add::<RowProgress>(&mut all);
    add::<WishListing>(&mut all);
    add::<Loads>(&mut all);
    add::<BulkLoad>(&mut all);
    add::<Retention>(&mut all);
    add::<Health>(&mut all);
    add::<Baseline>(&mut all);
    // A list's entries are inlined in it; a host that answers one alone
    // names it.
    add::<ReplicaOverview>(&mut all);
    add::<WishEntry>(&mut all);
    all.into_iter()
        .map(|(name, schema)| (name, serde_json::to_value(schema).unwrap()))
        .collect()
}

/// What is wrong with a description, for a reader of the document.
fn unfit(text: &str) -> Option<&'static str> {
    if text.trim().is_empty() {
        Some("is empty")
    } else if text.contains("::") || text.contains("](") {
        Some("names the code")
    } else if ["serde", "utoipa", "rustdoc", "crate"]
        .iter()
        .any(|w| text.split(|c: char| !c.is_alphanumeric()).any(|x| x == *w))
    {
        Some("names the implementation")
    } else {
        None
    }
}

/// Every place under `schema` a description is missing or unfit, and every
/// object whose properties are not all required. A part of a whole (`allOf`,
/// `oneOf`) is described by the whole.
fn breaches(at: &str, schema: &Value, part: bool, out: &mut Vec<String>) {
    if schema["$ref"].is_string() || schema["type"] == "null" {
        return;
    }
    // A field that may be null is `oneOf` null and what it is, described
    // beside the reference.
    let described = schema["description"].as_str().or_else(|| {
        schema["oneOf"]
            .as_array()
            .into_iter()
            .flatten()
            .find_map(|each| each["description"].as_str())
    });
    if !part {
        if let Some(problem) = described.map_or(Some("has none"), unfit) {
            out.push(format!("{at}: its description {problem}"));
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        for (i, each) in schema[key].as_array().into_iter().flatten().enumerate() {
            breaches(&format!("{at}.{key}[{i}]"), each, true, out);
        }
    }
    if let Some(properties) = schema["properties"].as_object() {
        let required: Vec<&str> = schema["required"]
            .as_array()
            .map(|r| r.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        for (name, property) in properties {
            if !required.contains(&name.as_str()) {
                out.push(format!("{at}.{name}: answered always, and not required"));
            }
            breaches(&format!("{at}.{name}"), property, false, out);
        }
    }
    // The items of a list are described by the list, unless they are a
    // whole of their own.
    if let Some(items) = schema.get("items") {
        breaches(
            &format!("{at}[]"),
            items,
            items.get("properties").is_none(),
            out,
        );
    }
}

#[test]
fn every_answer_and_each_of_its_fields_is_described_and_required() {
    let mut out = Vec::new();
    for (name, schema) in &schemas() {
        breaches(name, schema, false, &mut out);
    }
    assert!(out.is_empty(), "{}", out.join("\n"));
}

/// The JSON types `schema` allows.
fn types(schema: &Value) -> Vec<&str> {
    match &schema["type"] {
        Value::String(t) => vec![t.as_str()],
        Value::Array(ts) => ts.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

/// Whether `value` is what `schema` says, and if not, where and why.
fn validate(
    schemas: &Map<String, Value>,
    at: &str,
    schema: &Value,
    value: &Value,
) -> Result<(), String> {
    if let Some(reference) = schema["$ref"].as_str() {
        let name = reference.trim_start_matches("#/components/schemas/");
        let named = schemas
            .get(name)
            .ok_or_else(|| format!("{at}: {name} is not in the document"))?;
        return validate(schemas, at, named, value);
    }
    if let Some(parts) = schema["oneOf"].as_array().or(schema["anyOf"].as_array()) {
        let fits: Vec<_> = parts
            .iter()
            .filter(|part| validate(schemas, at, part, value).is_ok())
            .collect();
        return match fits.len() {
            0 => Err(format!("{at}: {value} is none of {schema}")),
            _ => Ok(()),
        };
    }
    if let Some(parts) = schema["allOf"].as_array() {
        // A part flattened in: its properties and the rest's, as one object.
        let mut merged = Map::new();
        let mut required = Vec::new();
        for part in parts {
            let part = match part["$ref"].as_str() {
                Some(r) => &schemas[r.trim_start_matches("#/components/schemas/")],
                None => part,
            };
            merged.extend(part["properties"].as_object().cloned().unwrap_or_default());
            required.extend(part["required"].as_array().cloned().unwrap_or_default());
        }
        let whole =
            serde_json::json!({"type": "object", "properties": merged, "required": required});
        return validate(schemas, at, &whole, value);
    }
    let allowed = types(schema);
    let kind = match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    let fits = allowed.contains(&kind) || (kind == "integer" && allowed.contains(&"number"));
    if !allowed.is_empty() && !fits {
        return Err(format!(
            "{at}: {value} is a {kind}, the schema says {allowed:?}"
        ));
    }
    if let (Some(values), false) = (schema["enum"].as_array(), value.is_null()) {
        if !values.contains(value) {
            return Err(format!("{at}: {value} is not one of {values:?}"));
        }
    }
    match value {
        Value::Object(fields) => {
            let properties = schema["properties"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            for (name, field) in fields {
                let declared = properties
                    .get(name)
                    .ok_or_else(|| format!("{at}.{name} is answered and not declared"))?;
                validate(schemas, &format!("{at}.{name}"), declared, field)?;
            }
            for name in schema["required"].as_array().into_iter().flatten() {
                let name = name.as_str().unwrap_or_default();
                if !fields.contains_key(name) {
                    return Err(format!("{at}.{name} is required and not answered"));
                }
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                validate(schemas, &format!("{at}[{i}]"), &schema["items"], item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The JSON of the dashboard's fixture `file`.
fn fixture(file: &str) -> Value {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../dashboard/src/core/contract/fixtures")
        .join(format!("{file}.ts"));
    let text = std::fs::read_to_string(path).unwrap();
    let json = text
        .split_once("export default ")
        .and_then(|(_, rest)| rest.rsplit_once(" satisfies "))
        .map(|(json, _)| json)
        .unwrap_or_else(|| panic!("{file} is not a fixture"));
    serde_json::from_str(json).unwrap()
}

/// Each answer the dashboard's fixtures hold — every state a replica or a
/// row can be in, every kind of problem, as the engine answered them — is
/// what its schema says.
#[test]
fn every_answer_the_engine_gives_is_what_its_schema_says() {
    let schemas = schemas();
    for (file, name, many) in [
        ("overview", "Overview", false),
        ("listing", "Listing", false),
        ("states", "States", false),
        ("progress", "Progress", false),
        ("rows", "RowProgress", true),
        ("wishes", "WishListing", false),
        ("loads", "Loads", false),
        ("retention", "Retention", false),
    ] {
        let value = fixture(file);
        let schema = &schemas[name];
        let values = match many {
            true => value.as_array().unwrap().clone(),
            false => vec![value],
        };
        for value in &values {
            validate(&schemas, name, schema, value).unwrap_or_else(|e| panic!("{file}: {e}"));
        }
    }
}

/// A field the schema says is a time is an RFC 3339 one, a replica's id a
/// uuid, a state one of the engine's words: what a client generated from
/// the document reads.
#[test]
fn times_ids_and_states_are_typed() {
    let schemas = schemas();
    let overview = &schemas["ReplicaOverview"]["properties"];
    assert_eq!(overview["replica"]["format"], "uuid", "{overview}");
    assert_eq!(overview["lifecycle_since"]["format"], "date-time");
    assert_eq!(overview["marked_at"]["format"], "date-time");
    assert_eq!(types(&overview["marked_at"]), ["string", "null"]);
    let states: Vec<&str> = schemas["ReplicaState"]["enum"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert_eq!(
        states,
        [
            "awaiting_fix",
            "unreachable",
            "silent",
            "catching_up",
            "synced"
        ]
    );
}
