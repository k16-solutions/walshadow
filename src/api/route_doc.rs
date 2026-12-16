//! What the document says about each route, declared next to the route
//! table: parameters, bodies, replies and errors

use std::collections::BTreeMap;

use serde_json::{Value, json};

/// Registers a schema with its dependencies, and returns a `$ref` to it
pub type SchemaFn = fn(&mut Components) -> Value;

/// Where a parameter goes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum In {
    Query,
    Header,
}

/// A parameter's type
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    String,
    Integer,
    Boolean,
    OneOf(&'static [&'static str]),
}

/// A query or header parameter. Path parameters come from the path
#[derive(Clone, Copy, Debug)]
pub struct Param {
    pub name: &'static str,
    pub at: In,
    pub required: bool,
    pub kind: Kind,
    pub description: &'static str,
}

/// A JSON request body
#[derive(Clone, Copy)]
pub struct Body {
    pub schema: SchemaFn,
    pub required: bool,
    pub description: &'static str,
}

/// A response body's media type
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Media {
    Json,
    Text,
    OpenMetrics,
    Html,
}

impl Media {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "application/json",
            Self::Text => "text/plain; charset=utf-8",
            Self::OpenMetrics => "application/openmetrics-text; version=1.0.0; charset=utf-8",
            Self::Html => "text/html; charset=utf-8",
        }
    }
}

/// A success response
#[derive(Clone, Copy)]
pub struct Reply {
    pub status: u16,
    pub description: &'static str,
    pub media: Media,
    /// `None` for text bodies
    pub schema: Option<SchemaFn>,
    /// Carries the tenant's `ETag`
    pub etag: bool,
}

/// What the document says about one route, beyond what its `Route` says
#[derive(Clone, Copy)]
pub struct RouteDoc {
    /// Unique, stable
    pub operation_id: &'static str,
    pub tag: &'static str,
    pub summary: &'static str,
    pub description: &'static str,
    pub params: &'static [Param],
    pub body: Option<Body>,
    pub replies: &'static [Reply],
    /// The route's own `(code, status)` errors, every one in
    /// [`ERROR_CODES`](super::errors::ERROR_CODES); the guard's are added
    /// for every route
    pub errors: &'static [(&'static str, u16)],
}

impl std::fmt::Debug for RouteDoc {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RouteDoc")
            .field("operation_id", &self.operation_id)
            .finish()
    }
}

/// Schemas the document refers to, by name
#[derive(Default)]
pub struct Components {
    pub(super) schemas: BTreeMap<String, Value>,
}

/// [`SchemaFn`] for a `utoipa` type
pub fn component<T: utoipa::ToSchema>(c: &mut Components) -> Value {
    let name = T::name().into_owned();
    if !c.schemas.contains_key(&name) {
        c.schemas.insert(name.clone(), to_json(T::schema()));
        let mut nested = Vec::new();
        T::schemas(&mut nested);
        for (n, s) in nested {
            c.schemas.entry(n).or_insert_with(|| to_json(s));
        }
    }
    json!({"$ref": format!("#/components/schemas/{name}")})
}

fn to_json<T: serde::Serialize>(v: T) -> Value {
    serde_json::to_value(v).expect("utoipa schemas serialize")
}
