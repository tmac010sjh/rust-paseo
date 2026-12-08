// Keep the generated model compact. Each struct validates against its exact
// extracted schema before deriving the field layout, so standalone serde use
// has the same bounds/defaults/null semantics as complete WebSocket decoding.
macro_rules! wire_struct {
    ($name:ident, $id:literal, { $( $(#[$attr:meta])* $field:ident: $ty:ty, )* }) => {
        #[derive(Debug, Clone, PartialEq, serde::Serialize)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty, )* }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(serde::Deserialize)]
                struct Fields { $( $(#[$attr])* $field: $ty, )* }
                let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
                let normalized = crate::schema::normalize($id, value).map_err(serde::de::Error::custom)?;
                let fields: Fields = serde_json::from_value(normalized).map_err(serde::de::Error::custom)?;
                Ok(Self { $( $field: fields.$field, )* })
            }
        }
    };
}

macro_rules! wire_literals {
    ($name:ident { $( $wire:literal => $variant:ident, )* }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
        pub enum $name { $( #[serde(rename = $wire)] $variant, )* }
        impl $name {
            pub const fn as_str(&self) -> &'static str { match self { $( Self::$variant => $wire, )* } }
        }
    };
}

// Dispatch by the actual tag, rather than retrying hundreds of untagged serde
// variants. Boxed payloads keep high-frequency queue entries small.
macro_rules! wire_messages {
    ($name:ident, $tag:literal, { $( $wire:literal => $variant:ident($ty:ty), )* }) => {
        #[derive(Debug, Clone, PartialEq, serde::Serialize)]
        #[serde(untagged)]
        pub enum $name { $( $variant(Box<$ty>), )* }
        impl $name {
            pub const WIRE_TYPES: &'static [&'static str] = &[$($wire,)*];
            pub const fn wire_type(&self) -> &'static str { match self { $( Self::$variant(_) => $wire, )* } }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
                match value.get($tag).and_then(serde_json::Value::as_str) {
                    $( Some($wire) => serde_json::from_value::<$ty>(value)
                        .map(|payload| Self::$variant(Box::new(payload)))
                        .map_err(serde::de::Error::custom), )*
                    Some(_) => Err(serde::de::Error::custom(concat!("unsupported ", stringify!($name), " tag at $.", $tag))),
                    None => Err(serde::de::Error::custom(concat!("missing or invalid ", stringify!($name), " tag at $.", $tag))),
                }
            }
        }
    };
}

macro_rules! wire_union {
    ($name:ident, $id:literal, { $( $variant:ident($ty:ty), )* }) => {
        #[derive(Debug, Clone, PartialEq, serde::Serialize)]
        #[serde(untagged)]
        pub enum $name { $( $variant(Box<$ty>), )* }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                #[derive(serde::Deserialize)]
                #[serde(untagged)]
                enum Variants { $( $variant(Box<$ty>), )* }
                let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
                let normalized = crate::schema::normalize($id, value).map_err(serde::de::Error::custom)?;
                let variant: Variants = serde_json::from_value(normalized).map_err(serde::de::Error::custom)?;
                Ok(match variant { $( Variants::$variant(payload) => Self::$variant(payload), )* })
            }
        }
    };
}
